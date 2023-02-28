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
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 1
PODS_NUMBER = 1

# ============================ HTTP --> BQ SQL OPERATIONS ===============================


# def run_sql_delete_internal(table_name: str, not_found_ok: Optional[bool] = False):
#     return SimpleHttpOperator(
#         task_id=f"cr_bq_delete_{table_name}",
#         doc_md=f"Delete the table _internal.{table_name} from BQ",
#         http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
#         endpoint="/delete-internal-table",
#         method="GET",
#         data={"psk": CR_PSK, "table_name": table_name, "not_found_ok": not_found_ok},
#         headers={
#             "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
#         },
#     )


def run_sql_update(
    dataset: str,
    query_name: str,
    num_days_prior: Optional[int] = 7,
    param_num_days_prior: bool = False,
):
    return SimpleHttpOperator(
        task_id=f"cr_run_sql_{dataset}--{query_name}",
        doc_md=f"Run the script {dataset}--{query_name} within BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "query": query_name,
            "num_days_prior": num_days_prior,
            "param_num_days_prior": param_num_days_prior,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
    )


# ============================ HTTP --> K8S / PUBSUB OPERATIONS ==================================


def resize_pool(direction: str, pool_name: str, to_size: int):
    assert direction in ["up", "down"]
    eng_direction = {"up": "Increase", "down": "Decrease"}[direction]
    return SimpleHttpOperator(
        task_id=f"resize_{direction}_{pool_name}",
        doc_md=f"{eng_direction} the size of nodepool {pool_name} in GKE",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/resize-node-pool/{pool_name}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": to_size},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def populate_queue_from_table(topic_id: str, table_name: str):
    return SimpleHttpOperator(
        task_id=f"populate_devrank_queue_{topic_id}_from_devrank.{table_name}",
        doc_md=f"Populate Devrank's Pub/Sub queue '{topic_id}' with 'devrank.{table_name}'",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/populate-queue-from-table/devrank-lang-topics/{topic_id}",
        # NB: lang-topics above is not a mistake, there are inconsistent names throughout
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": "devrank",
            "query": table_name,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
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
    subscription_id: str, poke_interval: int, empty_for: int, task_id: str, doc_md: str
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
    )


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 2, 23),
    schedule_interval=None,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
    },
) as dag:

    # LARGER TASK SPECS
    sql_update_pagination_source = run_sql_update(
        "devrank",
        "source_pagination_langs_topics",
        num_days_prior=6,
        param_num_days_prior=True,
    )

    populate_queue = populate_queue_from_table(
        config["queue_topic_id"], "source_pagination_langs_topics"
    )

    await_languages_topics_queue_exhaustion = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=5,
        empty_for=4,
        task_id="await_job_languages_topics_queue_finish",
        doc_md="Block until the Pub/Sub queue has been empty for 4 mins",
    )

    task_create_rs = SimpleHttpOperator(
        task_id="cr_k8s_create_devrank_languages_topics_replicaset",
        doc_md="Start a ReplicaSet for the devrank languages and topics job in the DW Kubernetes cluster",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint="/devrank-job-replicaset/create/devrank_language_topics",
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

    task_delete_rs = SimpleHttpOperator(
        task_id="cr_k8s_delete_devrank_languages_topics_replicaset",
        doc_md="Destroy a ReplicaSet for the devrank languages and topics job in the DW Kubernetes cluster",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint="/devrank-job-replicaset/delete/devrank_language_topics",
        method="GET",
        data={"psk": CR_PSK},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )

    (
        run_sql_update("devrank", "authorship_by_repos")
        >> sql_update_pagination_source
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER)
        >> make_sleep_task(num_seconds=30)
        >> populate_queue
        >> task_create_rs
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_languages_topics_queue_exhaustion
        >> task_delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0)
    )
