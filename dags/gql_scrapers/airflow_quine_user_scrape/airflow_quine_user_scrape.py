import datetime

import airflow

from airflow_utils.bq_utils import get_table_num_rows, run_sql_delete_internal, run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time

config = get_dag_config(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

alert_email_recipients = config["alert_emails_csv"].split(",")
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "Alex",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "start_date": YESTERDAY,
    "email_on_retry": False,
    "email_on_failure": True,
    "email": alert_email_recipients,
}


NODES_NUMBER = 1
PODS_NUMBER = 1
PODS_IMAGE_VERSION = config["pods_image_version"]


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    "catchup=True",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args=default_args,
) as dag:
    # XCOM
    data_quine_user_source_nrows = "{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-_internal.source_quine_user_commits') }}"

    # TASK SCHEDULE GRAPH
    (
        run_sql_delete_internal(
            "source_quine_user_commits",
            not_found_ok=True,
            config=config,
        )
        >> run_sql_update(
            "_internal",
            "source_quine_user_commits",
            config=config,
        )
        >> resize_pool(
            "up",
            config["node_pool"],
            to_size=NODES_NUMBER,
            config=config,
        )
        >> make_sleep_task(num_seconds=30)
        >> get_table_num_rows(
            "_internal",
            "source_quine_user_commits",
            config=config,
        )
        >> populate_queue_generic(
            config["queue_topic_id"],
            f"/populate-paginated-repos-queue/generic/{config['queue_topic_id']}",
            params={
                "psk": CR_PSK,
                "source_table": "_internal.source_quine_user_commits",
                "num_repos": data_quine_user_source_nrows,
                "repos_per_message": 4,
            },
            config=config,
        )
        >> create_replicaset(
            display_name="user_commits",
            endpoint="/gql-scraper-replicaset/create/gql_quine_user_commits",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
            config=config,
        )
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue_exhaustion(
            subscription_id=config["queue_sub_id"],
            poke_interval=5,
            empty_for=4,
            task_id="await_user_commit_queue_finish",
            config=config,
        )
        >> delete_replicaset(
            display_name="user_commits",
            endpoint="/gql-scraper-replicaset/delete/gql_quine_user_commits",
            config=config,
        )
        >> resize_pool(
            "down",
            config["node_pool"],
            to_size=0,
            config=config,
        )
        >> run_sql_update(
            "quine",
            "notifications_user_commit",
            config=config,
        )
        >> populate_queue_generic(
            config["queue_notification_topic_id"],
            f"/populate-queue-from-table/generic/{config['queue_notification_topic_id']}",
            params={"psk": CR_PSK, "source_table": "quine.notifications_user_commit"},
            config=config,
        )
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
        # NOTE THAT the queue subscriber here is of "PUSH" type and has a serverless function
        # listening attentively that will process all messages automatically. So this is the
        # end of the DAG.
    )  # type: ignore
