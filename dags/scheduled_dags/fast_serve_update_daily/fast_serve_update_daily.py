import datetime
from functools import partial

import airflow

from airflow_utils.bq_utils import export_dw_table, run_sql_update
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

export_dw_table_wcfg = partial(export_dw_table, config=config)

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
table_names = [
    # "github_prs_by_user_quine_only", ## Currently not using this table, changed strategy
    # for Issue Matching model
    "github_repository_jsonify",
    "github_stargazers_cumulative_weekly_by_repo",
    "gh_issues_issues_cnt_for_user_by_repo", # issue recommendations
    "gh_issues_sorted_by_score_for_user_by_repo", # issue recommendations,
    "gh_issues_count_for_user_by_repo_filtered" # issue recommendations
    # "github_stargazer_graph_by_repo", # Not added yet
    # "github_topic_aggregates_by_author", # Not added yet
    # "github_topic_timeseries_by_author" # Not added yet
]

bt_table_prefix = ""
if config["current_env"] == "dev":
    # we're not using env_dev, because some table names are too long and it's a pain to change them
    bt_table_prefix = "dev_"


def export_dw_serving_prod_table(table_name: str):
    return export_dw_table_wcfg(
        "serving_prod", table_name, "CSV", None, f"{BUCKET}/{bt_table_prefix}{table_name}_*.csv"
    )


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
    purge_collection_task = purge_collection(config["deduplicator_collection_name"], config)
    empty_gcs_bucket_task = empty_gcs_bucket(BUCKET, config)

    for table_name in table_names:
        (
            empty_gcs_bucket_task
            >> export_dw_serving_prod_table(table_name=table_name)
            >> purge_collection_task
        )

    (
        purge_collection_task
        >> purge_queue_for_job(job_type=config["k8s_job_config_name"], config=config)
        >> create_replicaset_wcfg(
            display_name="dw_fast_serve_bt_import",
            endpoint="/kube-entity/replicaset/create/fast_serve_bt_import",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
        )
        >> make_sleep_task(num_seconds=120)
        # create the replicaset first, so we have a higher chance of its pods populating
        >> populate_gcs_to_bt_queue()
        >> resize_pool_wcfg("up", config["node_pool"], to_size=1)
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
    )
