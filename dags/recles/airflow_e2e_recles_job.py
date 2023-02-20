import datetime
from typing import Optional

import airflow
from airflow.operators import bash
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.models.param import Param
from airflow_utils.dag_configs import get_dag_config
from airflow.models import Variable

config = get_dag_config(__file__)
_IX_SLEEP_TASKS = 0

YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "Tudor Test",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "start_date": YESTERDAY,
}

_RECLES_NODE_POOL_NAME = "pool-recles"

# during our 300k run, we've had peaks of

# [for small scrapers]
# 840 nodes
# 300gb ram, 400 CPUs

# [for large scrapers]
# 252 nodes
# 220 cpus
# 480GB ram

recles_env_job_type_nodes_number_map = {
    "dev": 3,
    "prod": 20
}

recles_env_job_type_pods_number_map = {
    "dev": {
        "small": 40,
        "large": 10,
    },
    "prod": {
        "small": 800,
        # "medium": 640,
        "large": 500,
    }
}

recles_env_repos_per_message = {
    "dev": 25,
    "prod": 75
}

recles_env_queues_map = {
    "dev": {
        "main": "dev-recles-main-queue"
    },
    "prod": {
        "main": "prod-recles-main-queue"
    }
}

# recles_job_type_pods_number_map = {
#     "small": 125,
#     # "medium": 640,
#     "large": 100
# }

recles_env_job_type_map = {
    "dev": {
        "small": "dev_recles_small_job",
        "large": "dev_recles_large_job"
    },
    "prod": {
        "small": "recles_small_repos_job",
        "medium": "recles_medium_repos_job",
        "large": "recles_large_repos_job"
    }
}

CR_PSK = "2d1haXDq5mtlkPk8FTHS8SpMbmTTLsAS3z4dTGc8sAYHiIQqx6ibaO98KUH6pbaq"

PODS_IMAGE_VERSION = "latest"  # "0.0.2"

headers={"Authorization": f"Bearer {Variable.get(config['dw_admin_token_key_name'], None)}"},
airflow_run_id = "{{ run_id }}"
# ---------- Sensor / "block-until" operations


def purge_queue(job_type: str, env_type: str):
    return SimpleHttpOperator(
        task_id=f"purge_recles_{job_type}_queue",
        doc_md="Purge the queue used by recles jobs. Depends on {job_type} and {env_type}",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/purge_job_queue/{recles_env_job_type_map[env_type][job_type]}",
        method="GET",
        data={"psk": CR_PSK},
        headers=auth_token_header,
    )


def purge_collection(job_type: str, env_type: str):
    print(f'ENV TYPE: {env_type}')
    return SimpleHttpOperator(
        task_id=f"purge_recles_{job_type}_collection",
        doc_md="Purge the firestore collection used by recles jobs. Depends on {job_type} and {env_type}",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/purge_job_collection/{recles_env_job_type_map[env_type][job_type]}",
        method="GET",
        data={"psk": CR_PSK},
        headers=auth_token_header,
    )


def make_sleep_task(num_seconds: int):
    global _IX_SLEEP_TASKS
    task = bash.BashOperator(task_id=f"delay_{_IX_SLEEP_TASKS}_{num_seconds}s", bash_command=f"sleep {num_seconds}s")
    _IX_SLEEP_TASKS += 1
    return task


def check_job_is_finished(response) -> bool:
    """Check that queue metric response -> current_size=0, and no recent removals"""
    status = response.json()

    return status["is_finished"]


def mark_pods_as_evictable_until_job_finished(job_type: str, env_type: str, poke_interval: int, task_id: str):
    return HttpSensor(
        task_id=task_id,
        doc_md=f"Marks the pods that finished processing as safe to evict. Does this until the job has ended.",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/allow_evict_on_job_finished_pods/{recles_env_job_type_map[env_type][job_type]}",
        request_params={"psk": CR_PSK},
        response_check=check_job_is_finished,
        poke_interval=min(poke_interval * 60, 300),
        headers=auth_token_header,
        mode="reschedule",
    )


def await_job_finalisation(job_type: str, env_type: str, poke_interval: int, task_id: str):
    return HttpSensor(
        task_id=task_id,
        doc_md=f"Check checking the kube {job_type} job's status. Stop when it's finished.",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/check_job_finished/{recles_env_job_type_map[env_type][job_type]}",
        request_params={"psk": CR_PSK},
        response_check=check_job_is_finished,
        poke_interval=min(poke_interval * 60, 300),
        headers=auth_token_header,
        mode="reschedule",
    )


def resize_recles_pool_up(num_nodes: int):
    return SimpleHttpOperator(
        task_id=f"resize_up_recles_pool",
        doc_md=f"Increase the nodepool size for recles scrapers",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/resize-node-pool/{_RECLES_NODE_POOL_NAME}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": num_nodes},
        headers=auth_token_header,
    )


def resize_recles_pool_down():
    return SimpleHttpOperator(
        task_id=f"resize_down_recles_pool",
        doc_md=f"Decrease the nodepool size for recles scrapers",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/resize-node-pool/{_RECLES_NODE_POOL_NAME}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": 0},
        headers=auth_token_header,
    )


def delete_recles_job(job_type: str, env_type: str):
    return SimpleHttpOperator(
        task_id=f"delete_recles_{recles_env_job_type_map[env_type][job_type]}_job",
        doc_md="Delete a recles job. Depends on {job_type}.",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/recles-job/delete/{recles_env_job_type_map[env_type][job_type]}",
        method="GET",
        data={"psk": CR_PSK},
        headers=auth_token_header,
    )


def create_recles_job(job_type: str, env_type: str, airflow_run_id: str):
    if job_type not in recles_env_job_type_map[env_type].keys():
        raise ValueError(f"Can't create recles job. Invalid job_type '{job_type}'")
    return SimpleHttpOperator(
        task_id=f"cloudrun_k8s_create_recles_{job_type}_job",
        doc_md=f"Start a {job_type} recles scraper job in the DW Kubernetes cluster",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/recles-job/create/{recles_env_job_type_map[env_type][job_type]}",
        method="GET",
        data={
            "psk": CR_PSK,
            "num_pods": recles_env_job_type_pods_number_map[env_type][job_type],
            "image_label": PODS_IMAGE_VERSION,
            "airflow_run_id": airflow_run_id,
        },
        headers=auth_token_header,
    )


def populate_recles_paginated_queue(num_repos: int, env_type: str):
    return SimpleHttpOperator(
        task_id=f"populate_queue_{recles_env_queues_map[env_type]['main']}",
        doc_md=f"Populate the Pub/Sub queue with ({num_repos} repos).",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/populate-paginated-repos-queue/recles/{recles_env_queues_map[env_type]['main']}",
        method="GET",
        # NOTE: source_table is defined in env variables for recles
        data={
            "psk": CR_PSK,
            "source_table": "Nope",
            "num_repos": num_repos,
            "repos_per_message": recles_env_repos_per_message[env_type]
        },
        headers=auth_token_header,
    )


def get_input_table_num_rows(dataset: str, table_name: str):
    return SimpleHttpOperator(
        task_id=f"recles_input_table_numrows-{dataset}.{table_name}",
        doc_md=f"Get number of rows of table {dataset}.{table_name} from BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/num-table-rows",
        method="GET",
        data={"psk": CR_PSK, "dataset": dataset, "table_name": table_name},
        headers=auth_token_header,
    )


with airflow.DAG(
        "recles_flow",
        "catchup=False",
        schedule_interval=None,
        is_paused_upon_creation=True,
        default_args=default_args,
        max_active_runs=1,
        # TODO: figure out how the hell this works
        # params={
        #     "current_env": Param(
        #         default="dev",
        #         type="string"
        #     ),
        # }
) as dag:
    current_env="prod"
    # TODO: figure out how the hell this works
    # current_env = (
    #     "{{ params.current_env }}"
    # )

    # data_input_table_nrows = (
    #     "{{ task_instance.xcom_pull(task_ids='recles_input_table_numrows-_internal.source_recles') }}"
    # )

    data_input_table_nrows_prod = (
        "{{ task_instance.xcom_pull(task_ids='recles_input_table_numrows-_internal.source_recles') }}"
    )
    data_input_table_nrows_dev = (
        "{{ task_instance.xcom_pull(task_ids='recles_input_table_numrows-tudor_recles_tmp.1min_test') }}"
    )
    if current_env == "prod":
        data_input_table_nrows = data_input_table_nrows_prod
        input_table_dataset = "_internal"
        input_table = "source_recles"
    else:
        data_input_table_nrows = data_input_table_nrows_dev
        input_table_dataset = "tudor_recles_tmp"
        input_table = "1min_test"

    env_sleep_duration_map = {
        "dev": {
            "post_startup_cleanup": 60,
            "post_populate_paginated_queue": 60,
            "post_small_job_creation": 900,
            "post_large_job_creation": 900
        },
        "prod": {
            "post_startup_cleanup": 60,
            "post_populate_paginated_queue": 60,
            "post_small_job_creation": 3600,
            "post_large_job_creation": 3600
        }
    }

    task_populate_recles_paginated_queue = populate_recles_paginated_queue(data_input_table_nrows, current_env)

    (
        # task_cloudrun_token
        # !!!! CAREFUL TO UPDATE data_input_table_nrows TOO, if you're playing with the input table !!!!
        # The table name is hardcoded there
        purge_collection("small", current_env)
        >> purge_collection("large", current_env)
        >> purge_queue("small", current_env)
        >> purge_queue("large", current_env)
        >> resize_recles_pool_up(recles_env_job_type_nodes_number_map[current_env])
        >> make_sleep_task(num_seconds=env_sleep_duration_map[current_env]["post_startup_cleanup"])
        >> get_input_table_num_rows(input_table_dataset, input_table)
        >> task_populate_recles_paginated_queue
        >> delete_recles_job("small", current_env)
        >> delete_recles_job("large", current_env)
        >> make_sleep_task(num_seconds=env_sleep_duration_map[current_env]["post_populate_paginated_queue"])
        >> create_recles_job("small", current_env, airflow_run_id)
        #
        >> make_sleep_task(num_seconds=env_sleep_duration_map[current_env]["post_small_job_creation"])
        # >> make_sleep_task(num_seconds=1200)
        #
        # # TODO: when we have the 3rd queue, handle medium too
        # >> resize_recles_pool_up()
        # >> make_sleep_task(num_seconds=60)
        >> create_recles_job("large", current_env, airflow_run_id)
        >> make_sleep_task(num_seconds=env_sleep_duration_map[current_env]["post_large_job_creation"])
        >> mark_pods_as_evictable_until_job_finished("small", current_env, 10, "recles_await_small_job_finalisation")
        # TODO: drain the main queue into the retry queue after small jobs have finished, in case we've missed some repos
        >> mark_pods_as_evictable_until_job_finished("large", current_env, 10, "recles_await_large_job_finalisation")
        # just an extra precaution, in case the autoscaler acts up
        >> resize_recles_pool_down()
        # # TODO: add a delete job step, once this is stable enough that we don't need debugging
    )
