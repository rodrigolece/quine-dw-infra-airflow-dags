import datetime
import math
from functools import partial
from typing import List, Optional

import airflow
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.edgemodifier import Label

from airflow_utils.dag_configs import get_dag_config
from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)  # Not used
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 1
PODS_NUMBER = 3


# ============================ HTTP --> BQ SQL OPERATIONS ===============================


def run_sql_script(
    dataset: str,
    query_name: str,
    num_days_prior: Optional[int] = 7,
    trigger_rule: str = "none_failed",
):
    return SimpleHttpOperator(
        task_id=f"cr_run_sql_{dataset}--{query_name}",
        doc_md=f"Run the script {dataset}--{query_name} within BQ",
        http_conn_id=config[
            "cloudrun_dw_sql_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "query": query_name,
            "num_days_prior": num_days_prior,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def export_dw_table(
    dataset: str,
    table_name: str,
    data_format: str,
    compression: str,
    bucket_uri: str,
    trigger_rule: str = "none_failed",
):
    return SimpleHttpOperator(
        task_id=f"cr_export_table_{dataset}--{table_name}",
        doc_md=f"Export the table {dataset}--{table_name} from BQ",
        http_conn_id=config[
            "cloudrun_dw_sql_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/export-table",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "table": table_name,
            "bucket_uri": bucket_uri,
            "data_format": data_format,
            "compression": compression,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


# ============================ HTTP --> K8S / PUBSUB OPERATIONS ==================================


def resize_pool(direction: str, pool_name: str, to_size: int, trigger_rule: str = "none_failed"):
    assert direction in ["up", "down"]
    eng_direction = {"up": "Increase", "down": "Decrease"}[direction]
    return SimpleHttpOperator(
        task_id=f"resize_{direction}_{pool_name}",
        doc_md=f"{eng_direction} the size of nodepool {pool_name} in GKE",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/resize-node-pool/{pool_name}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": to_size},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def populate_es_transform_queue(
    topic_id: str,
    path_source: str,
    path_sink: str,
    integer_fields: List,
    date_fields: List,
    is_update: bool = False,
    u_id: str = None,
    trigger_rule: str = "none_failed",
):
    task_id = f"populate_queue_{topic_id}_{u_id}" if u_id else f"populate_queue_{topic_id}"
    return SimpleHttpOperator(
        task_id=task_id,
        doc_md=f"Populate the ES Transform Pub/Sub queue '{topic_id}' processing '{path_source}' -> {path_sink}.",
        http_conn_id="cloudrun_k8s",  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/populate-elasticsearch-preproc-queue/{topic_id}",
        method="GET",
        data={
            "psk": CR_PSK,
            "bucket_source": "elasticsearch_ingestion",
            "path_source": path_source,
            "path_sink": path_sink,
            "integer_fields": ",".join(integer_fields),
            "date_fields": ",".join(date_fields),
            "additional_info": "update_schema" if is_update else "",
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def copy_files(
    bucket: str,
    path_from: str,
    path_to: str,
    task_uid: Optional[str] = None,
    trigger_rule: str = "none_failed",
):
    task_uid = task_uid if task_uid else path_to.replace("/", "")
    return SimpleHttpOperator(
        task_id=f"copy_files_{task_uid}",
        doc_md=f"Copy files in gs://{bucket} from {path_from} to {path_to}",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/gcs-copy-files",
        method="GET",
        data={"psk": CR_PSK, "bucket": bucket, "path_from": path_from, "path_to": path_to},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


# ---------- Sensor / "block-until" operations


def check_queue_is_empty(response) -> bool:
    """Check that queue metric response -> current_size=0, and no recent removals"""
    queue_size = response.json()

    def is_zero(val: float):
        """Endpoint historically returned floating point number, so we should account for floating point error"""
        return math.isclose(val, 0)

    return is_zero(queue_size["now"]) and is_zero(queue_size["delta"])


def await_queue_exhaustion(
    subscription_id: str,
    poke_interval: int,
    empty_for: int,
    task_id: str,
    doc_md: str,
    trigger_rule: str = "none_failed",
):
    assert poke_interval > 1, "if poke_interval <= 1, change mode to 'poke'"
    return HttpSensor(
        task_id=task_id,
        doc_md=doc_md,
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/queue-messages/{subscription_id}",
        request_params={"psk": CR_PSK, "interval": empty_for},
        response_check=check_queue_is_empty,
        poke_interval=poke_interval * 60,
        mode="reschedule",
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


# =======================================================================================
CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")
BUCKET = config["queue_bucket_source"]
GS_BUCKET = f"gs://{BUCKET}/"
RAW_BUCKETPATH_URI_FMTSTR = "scout_repository/raw/{date:s}/{action:s}"
PROCESSED_BUCKETPATH_URI_FMTSTR = "scout_repository/processed/{date:s}/{action:s}"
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


def populate_repo_transform_queue(action, u_id=None, trigger_rule="none_failed"):
    """
    Populate the feeder queue for the ES transform as for processing repo data for an action
    in {"insert", "update", "delete"} corresponding to the bucket path
    """
    u_id = action if u_id is None else u_id
    return populate_es_transform_queue(
        config["queue_topic_id"],
        RAW_BUCKETPATH(action=action),
        PROC_BUCKETPATH(action=action),
        integer_fields=REPO_FIELDS_INT,
        date_fields=DATE_FIELDS,
        is_update=action.lower() == "update",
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

    # LARGER TASK SPECS
    task_create_rs_es_transform = SimpleHttpOperator(
        task_id="cr_k8s_create_es_transform_replicaset",
        doc_md="Start a ReplicaSet of ES Transform pods in the DW Kubernetes cluster",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/es-transform-replicaset/create",
        method="GET",
        data={
            "psk": CR_PSK,
            "num_pods": PODS_NUMBER,
            "image_label": config["pods_image_version"],
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )

    task_delete_rs_es_transform = SimpleHttpOperator(
        task_id="cr_k8s_delete_gql_repo_replicaset",
        doc_md="Destroy a ReplicaSet of GQL Repo Metadata pods in the DW Kubernetes cluster",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/es-transform-replicaset/delete",
        method="GET",
        data={"psk": CR_PSK},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )

    await_es_transform_queue_exhaustion = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=4,
        empty_for=3,
        task_id="await_es_transform_queue_finish",
        doc_md="Block until the ES Transform Pub/Sub queue has been empty for 4 mins",
    )

    branch_instance = branch_if_reingestion()
    # TASK SCHEDULE GRAPH
    (
        run_sql_script("_internal", "es_index_repo_dump")
        >> resize_pool("up", config["node_pool"], to_size=1)
        >> branch_instance
    )

    # (Option 1) Daily update path
    (
        branch_instance
        >> Label("default")
        >> export_dw_table(
            "temp",
            "es_index_repo_dump_insert",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="insert"),
        )
        >> export_dw_table(
            "temp",
            "es_index_repo_dump_update",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="update"),
            trigger_rule="all_success",
        )
        >> export_dw_table(
            "temp",
            "es_index_repo_dump_delete",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="delete"),
            trigger_rule="all_success",
        )
        >> populate_repo_transform_queue(action="insert")
        >> populate_repo_transform_queue(action="update")
        >> populate_repo_transform_queue(action="delete")
        >> join
    )

    # (Option 2) Complete reingestion path
    (
        branch_instance
        >> Label("reingestion=true")
        >> run_sql_script("_internal", "es_index_repo_reingestion")
        >> export_dw_table(
            "temp",
            "es_index_repo_reingestion",
            "JSON",
            "GZIP",
            RAW_BUCKET(action="insert"),
            trigger_rule="all_success",
        )
        >> populate_repo_transform_queue(
            action="insert", u_id="reingestion", trigger_rule="all_success"
        )
        >> join
    )

    # Remaining graph tasks (run transform pod)
    (
        join
        >> task_create_rs_es_transform
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_es_transform_queue_exhaustion
        >> task_delete_rs_es_transform
        >> resize_pool("down", config["node_pool"], to_size=0)
        >> copy_files(
            BUCKET,
            path_from=f"scout_repository/processed/{CUR_YYYY_MM_DD}",
            path_to="scout_repository/feedme",
        )
    )
