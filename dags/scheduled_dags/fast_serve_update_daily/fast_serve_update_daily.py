import datetime
import json
from functools import partial
from typing import List

import airflow
from airflow.operators.python import get_current_context
from airflow.decorators import task

from airflow_utils.bq_utils import export_dw_table, purge_bt_rows_before_date, add_rows_to_bt_tables
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    empty_gcs_bucket,
    populate_queue_generic,
    purge_collection,
    purge_queue_for_job,
    resize_pool,
)
from airflow_utils.misc import (
    CR_PSK,
    make_sleep_task,
    BT_UPDATE_TABLE_DATE_STR_PREFIX,
    store_variable_current_time,
)
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)

NODES_NUMBER = 1
PODS_NUMBER = 4

create_replicaset_wcfg = partial(create_replicaset, config=config)
delete_replicaset_wcfg = partial(delete_replicaset, config=config)

# dw-infra-gcp-admin
await_queue_exhaustion_wcfg = partial(await_queue_exhaustion, config=config)
resize_pool_wcfg = partial(resize_pool, config=config)
populate_queue_generic_wcfg = partial(populate_queue_generic, config=config)

# =======================================================================================

# Specific DAG data and tasks

BUCKET = config["queue_bucket_source"]


def populate_gcs_to_bt_queue(
    u_id: str = None,
    trigger_rule: str = "none_failed",
):
    """
    Populate the feeder queue for the ES transform as for processing repo data for an action
    in {"insert", "update", "delete"} corresponding to the bucket path
    """
    es_queue_endpoint_params = {
        "psk": CR_PSK,
        "bucket_source": config["queue_bucket_source"],
        "path_source": "",
        "path_sink": "",
        "integer_fields": "",
        "date_fields": "",
        "additional_info": "",
    }
    return populate_queue_generic_wcfg(
        config["queue_topic_id"],
        f"/populate-gcp-files-queue/{config['queue_topic_id']}",
        es_queue_endpoint_params,
        u_id=u_id,
        trigger_rule=trigger_rule,
    )


# =======================================================================================
# env_dev_github_stargazers_cumulative_weekly_by_repo
default_update_table_names = [
    # "github_prs_by_user_quine_only", ## Currently not using this table, changed strategy
    # for Issue Matching model
    "github_repository_jsonify",
    "github_stargazers_cumulative_weekly_by_repo",
    "github_language_timeseries_by_author_jsonify",
    "github_topic_timeseries_by_author_jsonify"
    # "github_stargazer_graph_by_repo", # Not added yet
    # "github_topic_aggregates_by_author", # Not added yet
    # "github_topic_timeseries_by_author" # Not added yet
]

default_purge_table_names = []

bt_table_prefix = ""
if config["current_env"] == "dev":
    # we're not using env_dev, because some table names are too long and it's a pain to change them
    bt_table_prefix = "dev_"


@task
def get_override_or_default_update_tables():
    conf = get_current_context()["dag_run"].conf or {}
    obj = conf.get("override_tables", None)
    if obj is None:
        print(
            f"get_override_or_default_update_tables default_update_table_names: {default_update_table_names}"
        )
        return default_update_table_names
    print(
        f'get_override_or_default_update_tables obj["update"]["tables"]: {obj["update"]["tables"]}'
    )
    return obj["update"]["tables"]


@task
def get_override_or_default_purge_bt_tables():
    conf = get_current_context()["dag_run"].conf or {}
    obj = conf.get("override_tables", None)
    if obj is None:
        print(
            f"get_override_or_default_purge_bt_tables default_purge_table_names: {default_purge_table_names}"
        )
        return default_purge_table_names
    print(
        f'get_override_or_default_purge_bt_tables obj["purge"]["tables"]: {obj["purge"]["tables"]}'
    )
    return obj["purge"]["tables"]


@task
def get_override_or_default_purge_bt_tables_previous_to_date_str(**context):
    conf = get_current_context()["dag_run"].conf or {}
    obj = conf.get("override_tables", None)
    if obj is None:
        ts_nodash_value = [context["task"].render_template("{{ ts_nodash }}", context)]
        print(
            f"get_override_or_default_purge_bt_tables_previous_to_date_str nodash: {ts_nodash_value}"
        )
        return ts_nodash_value
    print(
        f'get_override_or_default_purge_bt_tables_previous_to_date_str obj["purge"]["previous_to_date_str"]: {obj["purge"]["previous_to_date_str"]}'
    )
    return obj["purge"]["previous_to_date_str"]


@task
def for_each_export_dw_table(update_table_names: List[str], **context):
    for index, table in enumerate(update_table_names):
        print(f"[{index/len(update_table_names)}] Exporting table: {table}...")
        export_dw_table(
            config=config,
            dataset="serving_prod",
            data_format="CSV",
            compression=None,
            table_name=table,
            bucket_uri=f"{BUCKET}/{bt_table_prefix}{table}_*.csv",
        ).execute(context)
        print(f"[{index/len(update_table_names)}] Finished exporting table: {table}")


@task
def purge_bt_rows_before_date_wrapper(table_update_date: str, table_names: List[str], **context):
    print(
        f"purge_bt_rows_before_date_wrapper update_date: "
        f"{table_update_date}, table names: {table_names}"
    )
    table_names_dict = {"table_names": table_names}
    purge_bt_rows_before_date(
        config=config,
        date_str=table_update_date,
        date_str_prefix="doestr_",
        previous_days_to_delete=20,
        table_names_dict=table_names_dict,
    ).execute(context)


@task
def add_update_date_to_bt_table(table_update_date: str, table_names: List[str], **context):
    print(
        f"add_update_date_to_bt_table update_date: "
        f"{table_update_date}, table names: {table_names}"
    )

    payload = {"values": []}
    for table_name in table_names:
        payload["values"].append(
            {
                "table": table_name,
                "key": table_name,
                "family_col_value_tuples": [
                    ["cf1", "table_name", table_name],
                    ["cf1", "str", f"{BT_UPDATE_TABLE_DATE_STR_PREFIX}{table_update_date}"],
                ],
            }
        )
    add_rows_to_bt_tables(
        config=config, bt_table_name="_internal_tables_update_date_str", payload=payload
    ).execute(context)


with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 3, 29),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
        "email_on_retry": False,
        "email_on_failure": True,
        "email": alert_email_recipients,
    },
) as dag:
    override_with_tables = False

    # if it's called by another DAG, ignore current tables list and use the one outputted
    # by the dag
    if config.get("parent_dag") is not None:
        tables = json.loads("{{ti.xcom_pull(task_ids='push_value', dag_id='" + config[""] + "')}}")

    purge_collection_task = purge_collection(config["deduplicator_collection_name"], config)
    empty_gcs_bucket_task = empty_gcs_bucket(BUCKET, config)

    to_update_tables = get_override_or_default_update_tables()
    to_purge_tables = get_override_or_default_purge_bt_tables()
    to_purge_except_date = get_override_or_default_purge_bt_tables_previous_to_date_str()

    (
        empty_gcs_bucket_task
        >> purge_collection_task
        >> purge_queue_for_job(job_type=config["k8s_job_config_name"], config=config)
        >> for_each_export_dw_table(update_table_names=to_update_tables)
        >> create_replicaset_wcfg(
            display_name="dw_fast_serve_bt_import",
            endpoint="/kube-entity/replicaset/create/fast_serve_bt_import",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
        )
        >> populate_gcs_to_bt_queue()
        >> resize_pool_wcfg("up", config["node_pool"], to_size=3)
        >> make_sleep_task(num_seconds=300)
        >> await_queue_exhaustion_wcfg(
            subscription_id=config["queue_sub_id"],
            poke_interval=5,
            empty_for=3,
            task_id="await_gcs_to_bt_queue_finish",
        )
        >> delete_replicaset_wcfg(
            display_name="dw_fast_serve_bt_import",
            endpoint="/kube-entity/replicaset/delete/fast_serve_bt_import",
        )
        >> resize_pool_wcfg("down", config["node_pool"], to_size=0)
        >> add_update_date_to_bt_table(
            table_update_date=to_purge_except_date, table_names=to_update_tables
        )
        >> purge_bt_rows_before_date_wrapper(
            table_update_date=to_purge_except_date, table_names=to_purge_tables
        )
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
