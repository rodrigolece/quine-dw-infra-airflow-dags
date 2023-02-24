import datetime
from functools import partial

import airflow

from airflow_utils.bq_utils import (
    export_dw_table,
    get_table_num_rows,
    run_sql_delete_internal,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_bucket_to_bucket_queue,
    resize_pool,
)
from airflow_utils.misc import make_sleep_task

config = get_dag_config(__file__)
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "ML team",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "start_date": YESTERDAY,
}


NODES_NUMBER = 2
PODS_NUMBER = 2
PODS_IMAGE_VERSION = config["pods_image_version"]

# Pass endpoint ID and bearer token to bq_utils functions for ease of use
# dw-bigquery-ops
get_table_num_rows_wcfg = partial(get_table_num_rows, config=config)
run_sql_update_wcfg = partial(run_sql_update, config=config)
run_sql_delete_internal_wcfg = partial(run_sql_delete_internal, config=config)

# dw-infra-gcp-admin
await_queue_exhaustion_wcfg = partial(await_queue_exhaustion, config=config)
resize_pool_wcfg = partial(resize_pool, config=config)
create_replicaset_wcfg = partial(create_replicaset, config=config)
delete_replicaset_wcfg = partial(delete_replicaset, config=config)
export_dw_table_wcfg = partial(export_dw_table, config=config)

# =======================================================================================
CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")
BUCKET = config["queue_bucket_source"]
GS_BUCKET = f"gs://{BUCKET}/"
RAW_BUCKETPATH = f"issues_bq_dump/raw/{CUR_YYYY_MM_DD}"
PROC_BUCKETPATH = f"issues_bq_dump/embeddings/{CUR_YYYY_MM_DD}"
RAW_BUCKET = f"{GS_BUCKET}{RAW_BUCKETPATH}/*.jsonl.gz"
PROC_BUCKET = f"{GS_BUCKET}{PROC_BUCKETPATH}/*.jsonl.gz"


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    max_active_runs=1,
    default_args=default_args,
) as dag:

    (
        run_sql_delete_internal_wcfg("source_issue_embeddings", not_found_ok=False)  # TODO
        >> run_sql_update_wcfg("_internal", "source_issue_embeddings")  # TODO
        >> resize_pool_wcfg("up", config["node_pool"], to_size=NODES_NUMBER)
        >> export_dw_table_wcfg(
            "_internal", "source_issue_embeddings", "JSON", "GZIP", bucket_uri=RAW_BUCKET
        )
        >> populate_bucket_to_bucket_queue(
            topic_id=config["queue_topic_id"],
            bucket_source=BUCKET,
            path_source=RAW_BUCKETPATH,
            bucket_sink=BUCKET,
            path_sink=PROC_BUCKETPATH,
            config=config,
        )
        >> create_replicaset_wcfg(
            "issue_dumptruck",
            endpoint="/issue-dumptruck-replicaset/create",
            num_pods=PODS_NUMBER,
            image_label=PODS_IMAGE_VERSION,
        )
        >> make_sleep_task(num_seconds=300)
        >> await_queue_exhaustion_wcfg(
            subscription_id=config["queue_sub_id"],
            poke_interval=5,
            empty_for=4,
            task_id="await_topic_queue_finish",
        )
        >> delete_replicaset_wcfg(
            "issue_dumptruck",
            endpoint="/issue-dumptruck-replicaset/delete",
        )
        >> resize_pool_wcfg("down", config["node_pool"], to_size=0)
    )
