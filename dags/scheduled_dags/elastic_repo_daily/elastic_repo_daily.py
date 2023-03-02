import datetime
import os
from functools import partial

import airflow
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.utils.edgemodifier import Label

from airflow_utils.bq_utils import export_dw_table, run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    gcs_copy_files,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 1
PODS_NUMBER = 3


# Pass endpoint ID and bearer token to bq_utils functions for ease of use
# dw-bigquery-ops
run_sql_update_wcfg = partial(run_sql_update, config=config)
export_dw_table_wcfg = partial(export_dw_table, config=config)

# dw-infra-gcp-admin
await_queue_exhaustion_wcfg = partial(await_queue_exhaustion, config=config)
resize_pool_wcfg = partial(resize_pool, config=config)
create_replicaset_wcfg = partial(create_replicaset, config=config)
delete_replicaset_wcfg = partial(delete_replicaset, config=config)
gcs_copy_files_wcfg = partial(gcs_copy_files, config=config)
populate_queue_generic_wcfg = partial(populate_queue_generic, config=config)

# =======================================================================================

# Specific DAG data and tasks

CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")
BUCKET = config["queue_bucket_source"]
GS_BUCKET = f"gs://{BUCKET}/"
BUCKET_PREFIX = config["queue_bucket_source_prefix"]
RAW_BUCKETPATH_URI_FMTSTR = os.path.join(BUCKET_PREFIX, "raw/{date:s}/{action:s}")
PROCESSED_BUCKETPATH_URI_FMTSTR = os.path.join(BUCKET_PREFIX, "processed/{date:s}/{action:s}")
RAW_BUCKETPATH = partial(RAW_BUCKETPATH_URI_FMTSTR.format, date=CUR_YYYY_MM_DD)
PROC_BUCKETPATH = partial(PROCESSED_BUCKETPATH_URI_FMTSTR.format, date=CUR_YYYY_MM_DD)
RAW_BUCKET = partial(
    (GS_BUCKET + RAW_BUCKETPATH_URI_FMTSTR + "/*.jsonl.gz").format, date=CUR_YYYY_MM_DD
)
PROC_BUCKET = partial(
    (GS_BUCKET + PROCESSED_BUCKETPATH_URI_FMTSTR + "/*.jsonl.gz").format, date=CUR_YYYY_MM_DD
)
REPO_FIELDS_INT = ["repo_id", "_id", "num_stars"]
DATE_FIELDS = ["last_updated"]


def populate_es_transform_queue(
    action: str,
    u_id: str = None,
    trigger_rule: str = "none_failed",
):
    """
    Populate the feeder queue for the ES transform as for processing repo data for an action
    in {"insert", "update", "delete"} corresponding to the bucket path
    """
    u_id = u_id if u_id else action
    es_queue_endpoint_params = {
        "psk": CR_PSK,
        "bucket_source": "elasticsearch_ingestion",
        "path_source": RAW_BUCKETPATH(action=action),
        "path_sink": PROC_BUCKETPATH(action=action),
        "integer_fields": ",".join(REPO_FIELDS_INT),
        "date_fields": ",".join(DATE_FIELDS),
        "additional_info": "update_schema" if action.lower() == "update" else "",
    }
    return populate_queue_generic_wcfg(
        config["queue_topic_id"],
        f"/populate-elasticsearch-preproc-queue/{config['queue_topic_id']}",
        es_queue_endpoint_params,
        u_id=u_id,
        trigger_rule=trigger_rule,
    )


@task.branch(task_id="branch_if_reingestion")
def branch_if_reingestion(**context):
    conf = context["dag_run"].conf or {}
    is_reingestion = str(conf.get("reingestion", "False")).lower() == "true"
    return (
        "cr_export_table_temp--es_index_repo_dump_insert"
        if not is_reingestion
        else "cr_run_sql__internal--es_index_repo_reingestion"
    )


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 2, 23),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
    },
) as dag:

    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")

    branch_instance = branch_if_reingestion()
    # TASK SCHEDULE GRAPH
    (
        run_sql_update_wcfg("_internal", "es_index_repo_dump")
        >> resize_pool_wcfg("up", config["node_pool"], to_size=1)
        >> branch_instance
    )

    # (Option 1) Daily update path
    (
        branch_instance
        >> Label("default")
        >> export_dw_table_wcfg(
            "temp",
            "es_index_repo_dump_insert",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="insert"),
        )
        >> export_dw_table_wcfg(
            "temp",
            "es_index_repo_dump_update",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="update"),
            trigger_rule="all_success",
        )
        >> export_dw_table_wcfg(
            "temp",
            "es_index_repo_dump_delete",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="delete"),
            trigger_rule="all_success",
        )
        >> populate_es_transform_queue(action="insert")
        >> populate_es_transform_queue(action="update")
        >> populate_es_transform_queue(action="delete")
        >> join
    )

    # (Option 2) Complete reingestion path
    (
        branch_instance
        >> Label("reingestion=true")
        >> run_sql_update_wcfg("_internal", "es_index_repo_reingestion")
        >> export_dw_table_wcfg(
            "temp",
            "es_index_repo_reingestion",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="insert"),
            trigger_rule="all_success",
        )
        >> populate_es_transform_queue(
            action="insert", u_id="reingestion", trigger_rule="all_success"
        )
        >> join
    )

    # Remaining graph tasks (run transform pod)
    (
        join
        >> create_replicaset_wcfg(
            display_name="es_transform",
            endpoint="/es-transform-replicaset/create",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
        )
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue_exhaustion_wcfg(
            subscription_id=config["queue_sub_id"],
            poke_interval=4,
            empty_for=3,
            task_id="await_es_transform_queue_finish",
        )
        >> delete_replicaset_wcfg(
            "es_transform",
            endpoint="/es-transform-replicaset/delete",
        )
        >> resize_pool_wcfg("down", config["node_pool"], to_size=0)
        >> gcs_copy_files_wcfg(
            BUCKET,
            path_from=f"scout_repository/processed/{CUR_YYYY_MM_DD}",
            path_to="scout_repository/feedme",
        )
    )
