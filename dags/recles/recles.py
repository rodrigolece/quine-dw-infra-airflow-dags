import datetime
from typing import Union

import airflow
from airflow.operators import bash
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow_utils.dag_configs import get_dag_config
from airflow.models import Variable

from airflow_utils.gcp_admin_utils import purge_collection
from airflow_utils.misc import store_variable_current_time

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
_IX_SLEEP_TASKS = 0

YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "email_on_retry": False,
    "email_on_failure": True,
    "email": alert_email_recipients,
    "owner": "ML Team",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "start_date": YESTERDAY,
}

# during our 300k run, we've had peaks of

# [for small scrapers]
# 840 nodes
# 300gb ram, 400 CPUs

# [for large scrapers]
# 252 nodes
# 220 cpus
# 480GB ram


recles_job_type_name_map = {
    "small": "recles_small_repos_job",
    "medium": "recles_medium_repos_job",
    "large": "recles_large_repos_job",
}

CR_PSK = "2d1haXDq5mtlkPk8FTHS8SpMbmTTLsAS3z4dTGc8sAYHiIQqx6ibaO98KUH6pbaq"

airflow_run_id = "{{ run_id }}"
# ---------- Sensor / "block-until" operations


def purge_queue(job_type: str, env_type: str):
    return SimpleHttpOperator(
        task_id=f"purge_recles_{job_type}_queue",
        doc_md="Purge the queue used by recles jobs. Depends on {job_type} and {env_type}",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/purge_job_queue/{recles_job_type_name_map[job_type]}",
        method="GET",
        data={"psk": CR_PSK},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def make_sleep_task(num_seconds: int):
    global _IX_SLEEP_TASKS
    task = bash.BashOperator(
        task_id=f"delay_{_IX_SLEEP_TASKS}_{num_seconds}s", bash_command=f"sleep {num_seconds}s"
    )
    _IX_SLEEP_TASKS += 1
    return task


def check_job_is_finished(response) -> bool:
    """Check that queue metric response -> current_size=0, and no recent removals"""
    status = response.json()

    return status["is_finished"]


def mark_pods_as_evictable_until_job_finished(job_type: str, poke_interval: int):
    return HttpSensor(
        task_id=f"recles_await{job_type}_job_finalisation",
        doc_md=f"Marks the pods that finished processing as safe to evict. Does this until the job has ended.",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/allow_evict_on_job_finished_pods/{recles_job_type_name_map[job_type]}",
        request_params={"psk": CR_PSK},
        response_check=check_job_is_finished,
        poke_interval=min(poke_interval * 60, 300),
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
        mode="reschedule",
    )


def await_job_finalisation(job_type: str, env_type: str, poke_interval: int, task_id: str):
    return HttpSensor(
        task_id=task_id,
        doc_md=f"Check checking the kube {job_type} job's status. Stop when it's finished.",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/check_job_finished/{recles_job_type_name_map[job_type]}",
        request_params={"psk": CR_PSK},
        response_check=check_job_is_finished,
        poke_interval=min(poke_interval * 60, 300),
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
        mode="reschedule",
    )


def resize_recles_pool_up(num_nodes: int):
    return SimpleHttpOperator(
        task_id=f"resize_up_recles_pool",
        doc_md=f"Increase the nodepool size for recles scrapers",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/resize-node-pool/{config['node_pool']}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": num_nodes},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def resize_recles_pool_down():
    return SimpleHttpOperator(
        task_id=f"resize_down_recles_pool",
        doc_md=f"Decrease the nodepool size for recles scrapers",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/resize-node-pool/{config['node_pool']}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": 0},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def delete_recles_job(job_type: str):
    return SimpleHttpOperator(
        task_id=f"delete_recles_{recles_job_type_name_map[job_type]}_job",
        doc_md="Delete a recles job. Depends on {job_type}.",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/recles-job/delete/{recles_job_type_name_map[job_type]}",
        method="GET",
        data={"psk": CR_PSK},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def create_recles_job(job_type: str, airflow_run_id: str, num_pods: int):
    if job_type not in recles_job_type_name_map.keys():
        raise ValueError(f"Can't create recles job. Invalid job_type '{job_type}'")
    return SimpleHttpOperator(
        task_id=f"cloudrun_dw_admin_create_recles_{job_type}_job",
        doc_md=f"Start a {job_type} recles scraper job in the DW Kubernetes cluster",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/recles-job/create/{recles_job_type_name_map[job_type]}",
        method="GET",
        data={
            "psk": CR_PSK,
            "num_pods": num_pods,
            "image_label": config["pods_image_version"],
            "airflow_run_id": airflow_run_id,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def populate_recles_paginated_queue(num_repos: Union[int, str]):
    return SimpleHttpOperator(
        task_id=f"populate_queue_{config['main_queue_name_topic_id']}",
        doc_md=f"Populate the Pub/Sub queue with ({num_repos} repos).",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/populate-paginated-repos-queue/recles/{config['main_queue_name_topic_id']}",
        method="GET",
        # NOTE: source_table is defined in env variables for recles
        data={
            "psk": CR_PSK,
            "source_table": "Nope",
            "num_repos": num_repos,
            "repos_per_message": config["main_queue_repos_per_message"],
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def get_input_table_num_rows(dataset: str, table_name: str):
    return SimpleHttpOperator(
        task_id=f"recles_input_table_numrows-{dataset}.{table_name}",
        doc_md=f"Get number of rows of table {dataset}.{table_name} from BQ",
        http_conn_id=config[
            "cloudrun_dw_sql_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/num-table-rows",
        method="GET",
        data={"psk": CR_PSK, "dataset": dataset, "table_name": table_name},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
    )


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    schedule_interval=None,
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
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
    current_env = "prod"
    # TODO: figure out how the hell this works
    # current_env = (
    #     "{{ params.current_env }}"
    # )

    # data_input_table_nrows = (
    #     "{{ task_instance.xcom_pull(task_ids='recles_input_table_numrows-_internal.source_recles') }}"
    # )

    # if current_env == "prod":
    data_input_table_nrows = "{{ task_instance.xcom_pull(task_ids='recles_input_table_numrows-_internal.source_recles') }}"
    input_table_dataset = "_internal"
    input_table = "source_recles"
    # else:
    #     data_input_table_nrows = data_input_table_nrows_dev
    #     input_table_dataset = "tudor_recles_tmp"
    #     input_table = "1min_test"

    sleep_duration_map = {
        # "dev": {
        #     "post_startup_cleanup": 60,
        #     "post_populate_paginated_queue": 60,
        #     "post_small_job_creation": 900,
        #     "post_large_job_creation": 900
        # },
        "post_startup_cleanup": 60,
        "post_populate_paginated_queue": 60,
        "post_small_job_creation": 3600,
        "post_large_job_creation": 3600,
    }

    task_populate_recles_paginated_queue = populate_recles_paginated_queue(data_input_table_nrows)

    (
        # task_cloudrun_token
        # !!!! CAREFUL TO UPDATE data_input_table_nrows TOO, if you're playing with the input table !!!!
        # The table name is hardcoded there
        purge_collection(config["deduplicator_main_queue_collection_name"], config)
        >> purge_collection(config["deduplicator_retry_queue_collection_name"], config)
        >> purge_queue("small", current_env)
        >> purge_queue("large", current_env)
        >> resize_recles_pool_up(config["nodes_number"])
        >> make_sleep_task(num_seconds=sleep_duration_map["post_startup_cleanup"])
        >> get_input_table_num_rows(input_table_dataset, input_table)
        >> task_populate_recles_paginated_queue
        >> delete_recles_job("small")
        >> delete_recles_job("large")
        >> make_sleep_task(num_seconds=sleep_duration_map["post_populate_paginated_queue"])
        >> create_recles_job("small", airflow_run_id, config["pods_number_small"])
        #
        >> make_sleep_task(num_seconds=sleep_duration_map["post_small_job_creation"])
        # >> make_sleep_task(num_seconds=1200)
        #
        # # TODO: when we have the 3rd queue, handle medium too
        # >> resize_recles_pool_up()
        # >> make_sleep_task(num_seconds=60)
        >> create_recles_job("large", airflow_run_id, config["pods_number_large"])
        >> make_sleep_task(num_seconds=sleep_duration_map["post_large_job_creation"])
        >> mark_pods_as_evictable_until_job_finished("small", 10)
        # TODO: drain the main queue into the retry queue after small jobs have finished, in case we've missed some repos
        >> mark_pods_as_evictable_until_job_finished("large", 10)
        # just an extra precaution, in case the autoscaler acts up
        >> resize_recles_pool_down()
        # # TODO: add a delete job step, once this is stable enough that we don't need debugging
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
