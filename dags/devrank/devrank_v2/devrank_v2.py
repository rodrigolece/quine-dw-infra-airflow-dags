import datetime

import airflow

from airflow_utils.bq_utils import run_sql_delete_internal, run_sql_insert, run_sql_update
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    purge_queue_for_job,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time

config = get_dag_config_unsafe(__file__)


NODES_NUMBER = 3
PODS_NUMBER = 3


RS_NAME = "devrank_language_topics"
SOURCE_TABLE_FIRST_PASS = "source_pagination_github2"
SOURCE_TABLE_SECOND_PASS = "source_pagination_languages"

DEVRANK_CONFIG = {"dataset": "devrank", "config": config}

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2024, 1, 10),
    schedule_interval=None,
    max_active_runs=1,
    default_args=make_dag_args(config=config),
) as dag:
    # LARGER TASK SPECS

    populate_queue_first_pass = populate_queue_generic(
        topic_id=config["queue_topic_id"],
        endpoint=f"/populate-queue-from-table/devrank-lang-topics/{config['queue_topic_id']}",
        params={"psk": CR_PSK, "source_table": f"devrank.{SOURCE_TABLE_FIRST_PASS}"},
        config=config,
        u_id="first-pass",
    )

    populate_queue_second_pass = populate_queue_generic(
        topic_id=config["queue_topic_id"],
        endpoint=f"/populate-queue-from-table/devrank-lang-topics/{config['queue_topic_id']}",
        params={"psk": CR_PSK, "source_table": f"devrank.{SOURCE_TABLE_SECOND_PASS}"},
        config=config,
        u_id="second-pass",
    )

    await_queue = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=6,
        empty_for=5,
        task_id="await_devrank_job_queue_finish",
        config=config,
    )

    create_rs = create_replicaset(
        display_name=RS_NAME,
        endpoint=f"/devrank-job-replicaset/create/{RS_NAME}",
        num_pods=PODS_NUMBER,
        image_label=config["pods_image_version"],
        config=config,
    )

    delete_rs = delete_replicaset(
        display_name=RS_NAME,
        endpoint=f"/devrank-job-replicaset/delete/{RS_NAME}",
        config=config,
    )

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    (
        purge_queue_for_job(job_type=RS_NAME, config=config)  # can take a while
        >> run_sql_delete_internal(
            table_name="devrank_results_staging_ready", not_found_ok=True, config=config
        )
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> run_sql_update(query_name=SOURCE_TABLE_FIRST_PASS, **DEVRANK_CONFIG)
        >> run_sql_update(query_name=SOURCE_TABLE_SECOND_PASS, **DEVRANK_CONFIG)
        >> create_rs
        >> populate_queue_first_pass
        >> make_sleep_task(num_seconds=30)
        >> populate_queue_second_pass
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue
        >> delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> run_sql_insert(query_name="postprocess_results", **DEVRANK_CONFIG)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
