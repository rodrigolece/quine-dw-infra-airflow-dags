import datetime

import airflow
from airflow.decorators import task
from airflow.models import Variable

from airflow_utils.bq_utils import (
    export_dw_table,
    load_gcs_to_bq,
    run_sql_update,
    export_dw_table,
    get_table_num_rows,
    TR_NONE_FAILED,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
    CR_PSK,
)
from airflow_utils.misc import make_sleep_task, store_variable_current_time
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "ML team",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "start_date": YESTERDAY,
    "pre_execute": skip_if_specified,
    "trigger_rule": "none_failed",
    "email_on_retry": False,
    "email_on_failure": True,
    "email": alert_email_recipients,
}


NODES_NUMBER = 2
PODS_NUMBER = 2
NUSERS_PER_MSG = 20

# =======================================================================================
CUR_YYYY_MM_DD_HH_MM = datetime.datetime.utcnow().strftime("%Y-%m-%d-%H-%M")
BUCKET = config["gcs_bucket"]
GS_BUCKET = f"gs://{BUCKET}"
VAR_DT = f"{{{{ var.value.{config['var_cur_datetime']} }}}}"
BUCKETPATH_ISSUES = f"{GS_BUCKET}/model_scoring_dumps/{VAR_DT}/*.pq.gz"
BUCKETPATH_PRS = f"{GS_BUCKET}/model_scoring_user_prs/{VAR_DT}/*.pq.gz"
BUCKETPATH_LBRY = f"{GS_BUCKET}/model_scoring_user_library_items/{VAR_DT}/*.pq.gz"
GCS_PREFIX_OUTPUT = f"model_scoring_output/{VAR_DT}/"

SOURCE_DATASET = "_internal"
SOURCE_TABLE_NM = "source_issuemodel_posthoc"
SOURCE_TABLE_ID = ".".join((SOURCE_DATASET, SOURCE_TABLE_NM))


@task(task_id="get_variable_values")
def get_variable_values():
    """
    Setup the datetime key to synchronise all processing buckets
    """
    cur_datetime = datetime.datetime.utcnow().strftime("%Y-%m-%d-%H-%M")
    Variable.set(config["var_cur_datetime"], cur_datetime)


XCOM_SRC_NROWS = f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-{SOURCE_TABLE_ID}') }}}}"

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    internal_cfg = {"dataset": "_internal", "config": config}
    export_cfg = {
        "data_format": "Parquet",
        "compression": "GZIP",
        "trigger_rule": TR_NONE_FAILED,
        **internal_cfg,
    }
    (
        get_variable_values()
        >> run_sql_update(query_name="issuemodel_posthoc_dump_issues", **internal_cfg)
        >> run_sql_update(query_name="issuemodel_posthoc_dump_prs", **internal_cfg)
        >> run_sql_update(query_name="issuemodel_posthoc_dump_lbry", **internal_cfg)
        >> export_dw_table(
            table_name="issuemodel_posthoc_dump_issues",
            bucket_uri=BUCKETPATH_ISSUES,
            **export_cfg,
        )
        >> export_dw_table(
            table_name="issuemodel_posthoc_dump_prs",
            bucket_uri=BUCKETPATH_PRS,
            **export_cfg,
        )
        >> export_dw_table(
            table_name="issuemodel_posthoc_dump_lbry",
            bucket_uri=BUCKETPATH_LBRY,
            **export_cfg,
        )
        >> run_sql_update(
            query_name="source_issuemodel_posthoc",
            gcs_location_prefix=VAR_DT,
            **internal_cfg,
        )
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> get_table_num_rows(table_name=SOURCE_TABLE_NM, **internal_cfg)
        >> populate_queue_generic(
            topic_id=config["queue_topic_id"],
            endpoint=f"/populate-paginated-repos-queue/generic/{config['queue_topic_id']}",
            params={
                "psk": CR_PSK,
                "source_table": SOURCE_TABLE_ID,
                "num_repos": XCOM_SRC_NROWS,
                "repos_per_message": NUSERS_PER_MSG,
            },
            config=config,
        )
        >> create_replicaset(
            "issuemodel_posthoc",
            endpoint="/kube-entity/replicaset/create/issuemodel_posthoc",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
            config=config,
        )
        >> make_sleep_task(num_seconds=300)
        >> await_queue_exhaustion(
            subscription_id=config["queue_sub_id"],
            poke_interval=5,
            empty_for=4,
            task_id="await_topic_queue_finish",
            config=config,
        )
        >> delete_replicaset(
            "issuemodel_posthoc",
            endpoint="/kube-entity/replicaset/delete/issuemodel_posthoc",
            config=config,
        )
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> load_gcs_to_bq(
            bucket_name=BUCKET,
            bucket_prefix=GCS_PREFIX_OUTPUT,
            destination_table="_internal.issuemodel_posthoc_ingestion",
            source_format="PARQUET",
            config=config,
            doc_md_addl="(generated by k8s pods)",
        )
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
