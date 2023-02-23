import datetime
from typing import Optional

from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

import airflow
from airflow.providers.http.operators.http import SimpleHttpOperator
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


def run_sql_update(dataset: str, query_name: str, num_days_prior: Optional[int] = 7):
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


# def run_sql_export(dataset: str, query_name: str, filter_repos_table: str, input_bucket_name: str):
#     return SimpleHttpOperator(
#         task_id=f"cr_export_sql_{dataset}--{query_name}",
#         doc_md=f"Export data to GCS using {dataset}--{query_name}",
#         http_conn_id=config["cloudrun_dw_sql_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
#         endpoint="/export",
#         method="GET",
#         data={
#             "psk": CR_PSK,
#             "dataset": dataset,
#             "query": query_name,
#             "repos_table": filter_repos_table,
#             "bucket_name": input_bucket_name,
#         },
#         headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"},
#     )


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
    task_create_rs = SimpleHttpOperator(
        task_id="cr_k8s_create_devrank_languages_topics_replicaset",
        doc_md="Start a ReplicaSet for the devrank languages and topics job in the DW Kubernetes cluster",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/devrank-job-replicaset/create/devrank_language_topics",
        method="GET",
        data={
            "psk": CR_PSK,
            "num_pods": PODS_NUMBER,
            "image_label": config["pods_image_version"],
        },
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )
    task_delete_rs = SimpleHttpOperator(
        task_id="cr_k8s_delete_devrank_languages_topics_replicaset",
        doc_md="Destroy a ReplicaSet for the devrank languages and topics job in the DW Kubernetes cluster",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/devrank-job-replicaset/delete/devrank_language_topics",
        method="GET",
        data={"psk": CR_PSK},
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )

    (
        run_sql_update("devrank", "authorship_by_repos")
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER)
        >> make_sleep_task(num_seconds=30)
        >> task_create_rs
        >> make_sleep_task(num_seconds=3600)
        >> task_delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0)
    )
