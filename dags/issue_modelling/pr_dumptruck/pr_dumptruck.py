import datetime
from functools import partial
from typing import Optional

import airflow
from airflow.decorators import task
from airflow.hooks.base_hook import BaseHook
from airflow.models import Variable
from airflow.providers.http.operators.http import SimpleHttpOperator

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
    get_auth_token_cloud_run,
    populate_bucket_to_bucket_queue,
    resize_pool,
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

NODES_NUMBER = 1
PODS_NUMBER = 1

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


def gcs_util_split(
    bucket_source: str,
    prefix_source: str,
    prefix_sink: str,
    nlines: int,
    gunzip: bool,
    http_conn_id: str,
    bucket_sink: Optional[str] = None,
    u_id: Optional[str] = None,
):
    """
    Split files in a bucket/prefix into multiple smaller files via `dw-gcs-util`.

    Arguments
    ----------
    bucket_source: str
        The bucket in which the current files reside
    prefix_source: str
        The 'directory' in which the current files reside (note this is recursive)
    bucket_sink: str
        The destination bucket (default = bucket_source)
    prefix_sink: str
        The destination 'directory'
    nlines: int
        The max number of lines per file
    gunzip: bool
        Whether to gunzip the files first (in case they are .gz files). Note that the result will
        not be re-gzipped at the end.
    http_conn_id: str
        The name of the Connection within Airflow
    u_id: str
        Unique ID for the task name in case of name clashes (default: "")
    """
    # fill in reqd values
    bucket_sink = bucket_sink if bucket_sink else bucket_source
    u_id = "_" + u_id if u_id else ""

    # Create operator
    return SimpleHttpOperator(
        task_id=f"cr_gcs_split_{bucket_source}{u_id}",
        doc_md="Split all files in a bucket/prefix into smaller files",
        http_conn_id=http_conn_id,
        endpoint="/split",
        method="GET",
        data={
            "bucket_source": bucket_source,
            "prefix_source": prefix_source,
            "bucket_sink": bucket_sink,
            "prefix_sink": prefix_sink,
            "nlines": nlines,
            "gunzip": gunzip,
        },
        headers={"Authorization": "Bearer {{ var.value.cr_gcs_token }}"},
    )


@task(task_id=f"read_tbl_from_conf", provide_context=True)
def read_tbl_from_conf(**context):
    conf = context["dag_run"].conf or {}
    pr_dumptruck_dataset = conf["dumptruck_from_dataset"]
    pr_dumptruck_table = conf["dumptruck_from_table"]
    gcs_prefix = conf.get("gcs_prefix", "")
    print("Got tbl from conf:")
    print(f"pr_dumptruck_dataset: {pr_dumptruck_dataset}")
    print(f"pr_dumptruck_table: {pr_dumptruck_table}")
    print(f"gcs_prefix: {gcs_prefix}")
    Variable.set("pr_dumptruck_dataset", pr_dumptruck_dataset)
    Variable.set("pr_dumptruck_table", pr_dumptruck_table)
    Variable.set("gcs_prefix", gcs_prefix)


@task(task_id=f"store_cr_token", provide_context=True)
def store_gcs_auth_token(**kwargs):
    cr_token = kwargs["ti"].xcom_pull(task_ids="get_gsutil_auth_token")
    Variable.set("cr_gcs_token", cr_token)


# =======================================================================================
CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")
BUCKET = config["queue_bucket_source"]
GS_BUCKET = f"gs://{BUCKET}/"
RAW_BUCKETPATH = f"prs_bq_dump/raw/{CUR_YYYY_MM_DD}{{{{ var.value.gcs_prefix }}}}"
SPLIT_BUCKETPATH = f"prs_bq_dump/split/{CUR_YYYY_MM_DD}{{{{ var.value.gcs_prefix }}}}"
PROC_BUCKETPATH = f"prs_bq_dump/embeddings/{CUR_YYYY_MM_DD}{{{{ var.value.gcs_prefix }}}}"
RAW_BUCKET = f"{GS_BUCKET}{RAW_BUCKETPATH}/*.jsonl.gz"
LINES_PER_FILE = 10000

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    (
        # run_sql_delete_internal_wcfg("daily_quine_users_pr_dump", not_found_ok=True)  # TODO
        # >> run_sql_update_wcfg("_internal", "daily_quine_users_pr_dump")  # TODO
        read_tbl_from_conf()
        >> resize_pool_wcfg("up", config["node_pool"], to_size=NODES_NUMBER)
        >> export_dw_table_wcfg(
            "{{ var.value.pr_dumptruck_dataset }}",
            "{{ var.value.pr_dumptruck_table }}",
            "JSON",
            "GZIP",
            bucket_uri=RAW_BUCKET,
        )
        >> get_auth_token_cloud_run(
            BaseHook.get_connection(config["cloudrun_dw_gcsutil_http_conn_id"]).host,
            "get_gsutil_auth_token",
        )
        >> store_gcs_auth_token()
        >> gcs_util_split(
            BUCKET,
            RAW_BUCKETPATH,
            prefix_sink=SPLIT_BUCKETPATH,
            nlines=LINES_PER_FILE,
            gunzip=True,
            http_conn_id=config["cloudrun_dw_gcsutil_http_conn_id"],
        )
        >> populate_bucket_to_bucket_queue(
            topic_id=config["queue_topic_id"],
            bucket_source=BUCKET,
            path_source=SPLIT_BUCKETPATH,
            bucket_sink=BUCKET,
            path_sink=PROC_BUCKETPATH,
            config=config,
        )
        >> create_replicaset_wcfg(
            "pr_dumptruck",
            endpoint="/kube-entity/replicaset/create/pr_dumptruck",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
        )
        >> make_sleep_task(num_seconds=300)
        >> await_queue_exhaustion_wcfg(
            subscription_id=config["queue_sub_id"],
            poke_interval=5,
            empty_for=4,
            task_id="await_topic_queue_finish",
        )
        >> delete_replicaset_wcfg(
            "pr_dumptruck",
            endpoint="/kube-entity/replicaset/delete/pr_dumptruck",
        )
        >> resize_pool_wcfg("down", config["node_pool"], to_size=0)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
