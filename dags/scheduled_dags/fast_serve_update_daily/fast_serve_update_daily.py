import datetime
import json
from functools import partial
from typing import List

import airflow
from airflow.operators.python import get_current_context, BranchPythonOperator, PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.decorators import task

from airflow_utils.bq_utils import export_dw_table, purge_bt_rows_by_date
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
from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)

NODES_NUMBER = 1
PODS_NUMBER = 1

create_replicaset_wcfg = partial(create_replicaset, config=config)
delete_replicaset_wcfg = partial(delete_replicaset, config=config)

purge_bt_rows_by_date_wcfg = partial(purge_bt_rows_by_date, config=config)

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

    # "github_stargazer_graph_by_repo", # Not added yet
    # "github_topic_aggregates_by_author", # Not added yet
    # "github_topic_timeseries_by_author" # Not added yet
]

default_purge_table_names = []
default_purge_bt_tables_except_date = None

bt_table_prefix = ""
if config["current_env"] == "dev":
    # we're not using env_dev, because some table names are too long and it's a pain to change them
    bt_table_prefix = "dev_"


default_empty_override_conf_obj = {
    "override_tables": {
        "update": {"tables": []},
        "purge": {"except_date_str": None, "tables": []}},
}


@task
def get_override_or_default_update_tables():
    conf = get_current_context()["dag_run"].conf or {}
    obj = conf.get("override_tables", None)
    if obj is None:
        return default_update_table_names
    return obj["update"]["tables"]


@task
def get_override_or_default_purge_bt_tables():
    conf = get_current_context()["dag_run"].conf or {}
    obj = conf.get("override_tables", None)
    if obj is None:
        return default_purge_table_names
    return obj["purge"]["tables"]


@task
def get_override_or_default_purge_bt_tables_except_date():
    conf = get_current_context()["dag_run"].conf or {}
    obj = conf.get("override_tables", None)
    if obj is None:
        return default_purge_bt_tables_except_date
    return obj["purge"]["except_date_str"]


def use_override_tables_if_present_else_default(override_tables: List[str]):
    def inner_fn(**context):
        if len(override_tables) > 0:
            return "base_tables_dummy_op"
        return "overridden_tables_dummy_op"

    return inner_fn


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
    # execute these in parallel
    context = get_current_context()
    override_with_tables = False

    # if it's called by another DAG, ignore current tables list and use the one outputted
    # by the dag
    if config["parent_dag"]:
        tables = json.loads("{{ti.xcom_pull(task_ids='push_value', dag_id='" + config[""] + "')}}")

    purge_collection_task = purge_collection(config["deduplicator_collection_name"], config)
    empty_gcs_bucket_task = empty_gcs_bucket(BUCKET, config)

    to_update_tables = get_override_or_default_update_tables()
    to_purge_tables = get_override_or_default_purge_bt_tables()
    to_purge_except_date = get_override_or_default_purge_bt_tables_except_date()

    # use_override_tables_if_present_else_default_op = BranchPythonOperator(
    #     task_id='continue_if_pr_table_not_empty',
    #     python_callable=use_override_tables_if_present_else_default(to_update_tables),
    # )

    # base_tables_dummy_op = DummyOperator(task_id="base_tables_dummy_op")
    # overridden_tables_dummy_op = DummyOperator(task_id="overridden_tables_dummy_op")

    # if len(update_tables) > 0:
    #
    # else:
    #     for table_name in table_names:
    #         (
    #                 empty_gcs_bucket_task
    #                 >> export_dw_serving_prod_table(table_name=table_name)
    #                 >> purge_collection_task
    #         )

    # >> use_override_tables_if_present_else_default_op \
    # >> base_tables_dummy_op \

    # empty_gcs_bucket_task \
    # >> purge_collection_task \
    # >> use_override_tables_if_present_else_default_op \
    # >> base_tables_dummy_op \
    # >> export_dw_table_wcfg.partial(
    #     dataset="serving_prod",
    #     # table_name= str,
    #     data_format="CSV",
    #     compression=None,
    # ).expand(
    #     table_name=default_update_table_names,
    #     # bucket_uri=f"{BUCKET}/{bt_table_prefix}{table_name}_*.csv"
    #     bucket_uri=list(map(
    #         lambda table_name: f"{BUCKET}/{bt_table_prefix}{table_name}_*.csv",
    #         default_update_table_names)
    #     )
    # ) \
    # >> purge_collection_task
    #
    # use_override_tables_if_present_else_default_op \
    # >> overridden_tables_dummy_op \
    # >> export_dw_table_wcfg.partial(
    #     dataset="serving_prod",
    #     # table_name= str,
    #     data_format="CSV",
    #     compression=None,
    # ).expand(
    #     table_name=update_tables,
    #     # bucket_uri=f"{BUCKET}/{bt_table_prefix}{table_name}_*.csv"
    #     bucket_uri=list(map(
    #         lambda table_name: f"{BUCKET}/{bt_table_prefix}{table_name}_*.csv",
    #         update_tables)
    #     )
    # ) >> purge_collection_task

    empty_gcs_bucket_task \
    >> purge_collection_task \
    >> export_dw_table.partial(
        config=config,
        dataset="serving_prod",
        # table_name= str,
        data_format="CSV",
        compression=None,
    ).expand(
        table_name=to_update_tables,
        # bucket_uri=f"{BUCKET}/{bt_table_prefix}{table_name}_*.csv"
        bucket_uri=list(map(
            lambda table_name: f"{BUCKET}/{bt_table_prefix}{table_name}_*.csv",
            to_update_tables)
        )
    ) \
    >> purge_collection_task \
    >> purge_queue_for_job(job_type=config["k8s_job_config_name"], config=config) \
    >> create_replicaset_wcfg(
        display_name="dw_fast_serve_bt_import",
        endpoint="/kube-entity/replicaset/create/fast_serve_bt_import",
        num_pods=PODS_NUMBER,
        image_label=config["pods_image_version"],
    ) \
    >> make_sleep_task(num_seconds=120) \
    >> populate_gcs_to_bt_queue() \
    >> resize_pool_wcfg("up", config["node_pool"], to_size=1) \
    >> make_sleep_task(num_seconds=300) \
    >> await_queue_exhaustion_wcfg(
        subscription_id=config["queue_sub_id"],
        poke_interval=5,
        empty_for=3,
        task_id="await_gcs_to_bt_queue_finish",
    ) \
    >> delete_replicaset_wcfg(
        display_name="dw_fast_serve_bt_import",
        endpoint="/kube-entity/replicaset/delete/fast_serve_bt_import",
    ) \
    >> resize_pool_wcfg("down", config["node_pool"], to_size=0) \
    >> purge_bt_rows_by_date.partial(
        config=config,
        date=to_purge_except_date
    ).expand(tables=to_purge_tables)
