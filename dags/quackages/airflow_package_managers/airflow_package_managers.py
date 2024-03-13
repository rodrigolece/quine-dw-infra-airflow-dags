import datetime

import airflow

from airflow_utils.bq_utils import get_table_num_rows, run_sql_update, run_sql_delete_internal
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
    purge_queue_for_job,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time

config = get_dag_config_unsafe(__file__)
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)


NODES_NUMBER = 1
PODS_NUMBER = 1
PODS_IMAGE_VERSION = config["pods_image_version"]


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=config["dag_schedule_interval"],
    default_args=make_dag_args(config=config, start_date=YESTERDAY),
) as dag:
    RS_NAME = "gql_package_managers"
    SOURCE_DATASET = "sandbox"
    SOURCE_TABLE = "source_package_managers"
    SOURCE_TABLE_ID = ".".join((SOURCE_DATASET, SOURCE_TABLE))
    TOPIC_ID = config["queue_topic_id"]

    # XCOM
    xcom_source_nrows = (
        f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-{SOURCE_TABLE_ID}') }}}}"
    )

    # LARGER TASK SPECS

    populate_queue = populate_queue_generic(
        topic_id=TOPIC_ID,
        endpoint=f"/populate-paginated-repos-queue/gql-scraper/{TOPIC_ID}",
        params={
            "psk": CR_PSK,
            "source_table": SOURCE_TABLE_ID,
            "num_repos": xcom_source_nrows,
            "repos_per_message": 30,
        },
        config=config,
    )

    await_queue = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=5,
        empty_for=4,
        task_id="await_package_manager_queue_finish",
        config=config,
    )

    create_rs = create_replicaset(
        display_name=RS_NAME,
        endpoint=f"/gql-scraper-replicaset/create/{RS_NAME}",
        num_pods=PODS_NUMBER,
        image_label=PODS_IMAGE_VERSION,
        config=config,
    )

    delete_rs = delete_replicaset(
        display_name=RS_NAME,
        endpoint=f"/gql-scraper-replicaset/delete/{RS_NAME}",
        config=config,
    )

    # TASK SCHEDULE GRAPH

    # pylint: disable=expression-not-assigned
    (
        purge_queue_for_job(job_type=RS_NAME, config=config)
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)
        >> get_table_num_rows(SOURCE_DATASET, SOURCE_TABLE, config=config)
        >> populate_queue
        >> create_rs
        >> make_sleep_task(num_seconds=300)  # can take a few minutes for the monitoring service to notice messages
        >> await_queue
        >> delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
