import datetime
import math
from typing import Optional

from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

import airflow
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow_utils.dag_configs import get_dag_config
from airflow.models import Variable

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)  # Not used
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 1
PODS_NUMBER = 8
PODS_IMAGE_VERSION = config["pods_image_version"]


# ============================ HTTP --> BQ SQL OPERATIONS ===============================


def run_sql_delete_internal(table_name: str, not_found_ok: Optional[bool] = False):
    return SimpleHttpOperator(
        task_id=f"cr_bq_delete_{table_name}",
        doc_md=f"Delete the table _internal.{table_name} from BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/delete-internal-table",
        method="GET",
        data={"psk": CR_PSK, "table_name": table_name, "not_found_ok": not_found_ok},
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"},
    )


def run_sql_script(dataset: str, query_name: str, num_days_prior: Optional[int] = 7):
    return SimpleHttpOperator(
        task_id=f"cr_run_sql_{dataset}--{query_name}",
        doc_md=f"Run the script {dataset}--{query_name} within BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "query": query_name,
            "num_days_prior": num_days_prior,
        },
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"},
    )


def get_table_num_rows(dataset: str, table_name: str):
    return SimpleHttpOperator(
        task_id=f"cr_bq_numrows-{dataset}.{table_name}",
        doc_md=f"Get number of rows of table {dataset}.{table_name} from BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/num-table-rows",
        method="GET",
        data={"psk": CR_PSK, "dataset": dataset, "table_name": table_name},
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"},
    )


# ============================ HTTP --> K8S / PUBSUB OPERATIONS ==================================


def resize_pool(direction: str, pool_name: str, to_size: int):
    assert direction in ["up", "down"]
    eng_direction = {"up": "Increase", "down": "Decrease"}[direction]
    return SimpleHttpOperator(
        task_id=f"resize_{direction}_{pool_name}",
        doc_md=f"{eng_direction} the size of nodepool {pool_name} in GKE",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/resize-node-pool/{pool_name}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": to_size},
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )


def populate_gql_queue(topic_id: str, source_table: str, num_repos: int, repos_per_message: int):
    # NB: compared to the other copies of this function, we have the 'repos_per_message' argument
    return SimpleHttpOperator(
        task_id=f"populate_queue_{topic_id}_from_{source_table}",
        doc_md=f"Populate the Pub/Sub queue '{topic_id}' with '{source_table}' ({num_repos} rows; {repos_per_message} per message).",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/populate-paginated-repos-queue/gql-scraper/{topic_id}",
        method="GET",
        data={
            "psk": CR_PSK,
            "source_table": source_table,
            "num_repos": num_repos,
            "repos_per_message": repos_per_message,
        },
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )


# ---------- Sensor / "block-until" operations


def check_queue_is_empty(response) -> bool:
    """Check that queue metric response -> current_size=0, and no recent removals"""
    queue_size = response.json()

    def is_zero(val: float):
        """Endpoint historically returned floating point number, so we should account for floating point error"""
        return math.isclose(val, 0)

    return is_zero(queue_size["now"]) and is_zero(queue_size["delta"])


def await_queue_exhaustion(subscription_id: str, poke_interval: int, empty_for: int, task_id: str, doc_md: str):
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
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
        "start_date": YESTERDAY,
        "email_on_retry": False,
        "email_on_failure": True,
        "email": alert_email_recipients
    },
) as dag:

    # XCOM
    data_gql_source_nrows = (
        "{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-_internal.source_gql_issue_events_arrays') }}"
    )

    # LARGER TASK SPECS
    task_create_rs_gql_issue_node_ids = SimpleHttpOperator(
        task_id="cr_k8s_create_gql_issue_node_ids_replicaset",
        doc_md="Start a ReplicaSet of GQL Issue Node IDs pods in the DW Kubernetes cluster",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/gql-scraper-replicaset/create/gql_issue_node_ids",
        method="GET",
        data={
            "psk": CR_PSK,
            "num_pods": PODS_NUMBER,
            "image_label": PODS_IMAGE_VERSION,
        },
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )

    await_gql_issue_nodes_queue_exhaustion = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=11,
        empty_for=10,
        task_id="await_gql_issue_nodes_queue_finish",
        doc_md="Block until the GQL Issue Node IDs Pub/Sub queue has been empty for 10 mins",
    )

    populate_queue = populate_gql_queue(
        config["queue_topic_id"],
        "_internal.source_gql_issue_events_arrays",
        num_repos=data_gql_source_nrows,
        repos_per_message=1,
    )

    task_delete_rs_gql_issue_node_ids = SimpleHttpOperator(
        task_id="cr_k8s_delete_gql_issue_node_ids_replicaset",
        doc_md="Destroy a ReplicaSet of GQL Issue Node IDs pods in the DW Kubernetes cluster",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/gql-scraper-replicaset/delete/gql_issue_node_ids",
        method="GET",
        data={"psk": CR_PSK},
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )

    # TASK SCHEDULE GRAPH
    (
        run_sql_delete_internal("source_gql_issue_events_arrays", not_found_ok=True)
        >> run_sql_script("_internal", "source_gql_issue_events_arrays")
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER)
        >> make_sleep_task(num_seconds=30)
        >> get_table_num_rows("_internal", "source_gql_issue_events_arrays")
        >> populate_queue
        >> task_create_rs_gql_issue_node_ids
        >> make_sleep_task(num_seconds=300)  # can take a few minutes for the monitoring service to notice messages
        >> await_gql_issue_nodes_queue_exhaustion
        >> task_delete_rs_gql_issue_node_ids
        >> resize_pool("down", config["node_pool"], to_size=0)
    )
