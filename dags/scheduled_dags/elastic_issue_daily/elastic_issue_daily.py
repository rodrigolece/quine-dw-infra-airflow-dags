import datetime
import logging
import os
from functools import partial

import airflow
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators import trigger_dagrun

from airflow_utils.bq_utils import (
    export_dw_table,
    load_gcs_to_bq,
    run_sql_delete_internal,
    run_sql_insert,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    gcs_copy_files,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, run_gh_workflow
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 1
PODS_NUMBER = 3


# Pass endpoint ID and bearer token to bq_utils functions for ease of use
# dw-bigquery-ops
run_sql_update_wcfg = partial(run_sql_update, config=config)
run_sql_insert_wcfg = partial(run_sql_insert, config=config)
export_dw_table_wcfg = partial(export_dw_table, config=config)
load_gcs_to_bq_wcfg = partial(load_gcs_to_bq, config=config)
run_sql_delete_internal_wcfg = partial(run_sql_delete_internal, config=config)

# dw-infra-gcp-admin
await_queue_exhaustion_wcfg = partial(await_queue_exhaustion, config=config)
resize_pool_wcfg = partial(resize_pool, config=config)
create_replicaset_wcfg = partial(create_replicaset, config=config)
delete_replicaset_wcfg = partial(delete_replicaset, config=config)
gcs_copy_files_wcfg = partial(gcs_copy_files, config=config)
populate_queue_generic_wcfg = partial(populate_queue_generic, config=config)


# =======================================================================================

# Specific DAG data and tasks

# Transformations of config variables
CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")
BUCKET = config["queue_bucket_source"]
BUCKET_PREFIX = config["queue_bucket_source_prefix"]
GS_BUCKET_PATH = f"gs://{BUCKET}/"
RAW_BUCKETPATH_URI_FMTSTR = os.path.join(BUCKET_PREFIX, "raw/{date:s}/{action:s}")
PROCESSED_BUCKETPATH_URI_FMTSTR = os.path.join(BUCKET_PREFIX, "processed/{date:s}/{action:s}")
RAW_BUCKETPATH = partial(RAW_BUCKETPATH_URI_FMTSTR.format, date=CUR_YYYY_MM_DD)
PROC_BUCKETPATH = partial(PROCESSED_BUCKETPATH_URI_FMTSTR.format, date=CUR_YYYY_MM_DD)
RAW_BUCKET = partial(
    (GS_BUCKET_PATH + RAW_BUCKETPATH_URI_FMTSTR + "/*.jsonl.gz").format, date=CUR_YYYY_MM_DD
)
PROC_BUCKET_NO_EXT = partial(
    (GS_BUCKET_PATH + PROCESSED_BUCKETPATH_URI_FMTSTR).format, date=CUR_YYYY_MM_DD
)
TBL_INTERNAL_GCS_UPLOAD = config["tbl_embeddings_ingestion"]
TBL_INTERNAL_GCS_UPLOAD_OPENAI = config["tbl_eopnai_ingestion"]
BUCKET_ISSUES = config["bucket_issues"]
ISSUES_EMB_BUCKETPATH = f"issues_bq_dump/embeddings/{CUR_YYYY_MM_DD}"
ISSUES_OPENAI_BUCKETPATH = f"{ISSUES_EMB_BUCKETPATH}_openai"

# Input variables (but fixed while schema is fixed)
REPO_FIELDS_INT = ["repo_id", "issue_number", "num_comments"]
DATE_FIELDS = ["opened_date"]


def es_crud_service_issues_inputs(action: str):
    """
    Generate a dict for the inputs to the `es-crud-service` workflow for the Issues index.
    This is to populate the `inputs` argument to `run_gh_workflow` for quine-sh/es-crud-service
    """
    return {
        "bucket": PROC_BUCKET_NO_EXT(action=action),
        "action": action,
        "index": config["elastic_index_name"],
        "mapping": "issue",
        "batch_size": "10000",
    }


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
        f"/populate-gcp-files-queue/{config['queue_topic_id']}",
        es_queue_endpoint_params,
        u_id=u_id,
        trigger_rule=trigger_rule,
    )


@task(task_id=f"get_reingestion_status", provide_context=True)
def read_reingestion_status_from_conf(**context):
    conf = context["dag_run"].conf or {}
    if "reingestion" not in conf:
        logging.warning(
            "No 'reingestion' key found in config. Found: {:s}".format(",".join(conf.keys()))
        )
    reingestion = conf.get("reingestion", "False")
    Variable.set("elastic_issue_reingestion", reingestion.upper())


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 4, 26),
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
    # [5a. Rewrite the issues dump to include embeddings from this table, like repo ES]
    # 5b. Run the query to create the insert, update, delete tables
    # 6. continue with standard path below including exports etc.
    # TASK SCHEDULE GRAPH
    (  # type: ignore
        read_reingestion_status_from_conf()
        >> make_sleep_task(60, doc_md="wait for user to check reingestion status is correct.")
        >> run_sql_update_wcfg(
            "_internal",
            "es_index_issue_dump_part1",
            reingestion="{{ var.value.elastic_issue_reingestion }}",
        )
        # --- Subtask: Dumptruck
        >> trigger_dagrun.TriggerDagRunOperator(
            task_id=config["dag_name_issue_dumptruck"],
            trigger_dag_id=config["dag_name_issue_dumptruck"],
            wait_for_completion=True,
            poke_interval=60 * 5,
            retries=1,
            conf={
                "dumptruck_from_dataset": "temp",
                "dumptruck_from_table": "es_index_issue_dump_for_inference",
            },
        )
        # --- Subtask complete: load data to BQ and insert into `scraper.github_issue_embeddings`
        >> load_gcs_to_bq_wcfg(
            BUCKET_ISSUES,
            ISSUES_EMB_BUCKETPATH,
            f"_internal.{TBL_INTERNAL_GCS_UPLOAD}",
            doc_md_addl="Load issue dumptruck Data",
        )
        >> load_gcs_to_bq_wcfg(
            BUCKET_ISSUES,
            ISSUES_OPENAI_BUCKETPATH,
            f"_internal.{TBL_INTERNAL_GCS_UPLOAD_OPENAI}",
            doc_md_addl="Load issue openai Data",
        )
        >> run_sql_insert_wcfg("scraper", "github_issue_embeddings")
        >> run_sql_insert_wcfg("scraper", "github_issue_embeddings_openai")
        # ---
        # --- set up GCS dumps and --> queue, for ES transform pods to process
        # ---
        >> run_sql_update_wcfg("_internal", "es_index_issue_dump_part2")
        >> export_dw_table_wcfg(
            "temp",
            "es_index_issue_dump_insert",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="insert"),
        )
        >> export_dw_table_wcfg(
            "temp",
            "es_index_issue_dump_update_metadata",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="update"),
            trigger_rule="all_success",
        )
        >> export_dw_table_wcfg(
            "temp",
            "es_index_issue_dump_delete",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="delete"),
            trigger_rule="all_success",
        )
        >> populate_es_transform_queue(action="insert")
        >> populate_es_transform_queue(action="update")
        >> populate_es_transform_queue(action="delete")
        >> resize_pool_wcfg("up", config["node_pool"], to_size=1)
        >> run_sql_delete_internal_wcfg(TBL_INTERNAL_GCS_UPLOAD, not_found_ok=False)
        # ---
        # --- Spin up ES transform replicaset
        # ---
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
        >> run_gh_workflow(
            repo_name="quine-sh/es-crud-service",
            workflow="eks_manual_op_apply.yaml",
            ref="main",
            inputs=es_crud_service_issues_inputs("insert"),
            u_id="insert",
        )
        >> run_gh_workflow(
            repo_name="quine-sh/es-crud-service",
            workflow="eks_manual_op_apply.yaml",
            ref="main",
            inputs=es_crud_service_issues_inputs("update"),
            u_id="update",
        )
        >> run_gh_workflow(
            repo_name="quine-sh/es-crud-service",
            workflow="eks_manual_op_apply.yaml",
            ref="main",
            inputs=es_crud_service_issues_inputs("delete"),
            u_id="delete",
        )
    )
