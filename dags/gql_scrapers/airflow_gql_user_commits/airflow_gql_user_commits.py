import datetime

import airflow

from airflow_utils.bq_utils import get_table_num_rows, run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import (
    CR_PSK,
    make_sleep_task,
    store_variable_current_time,
)
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "Alex",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "pre_execute": skip_if_specified,
    "start_date": YESTERDAY,
    "email_on_retry": False,
    "email_on_failure": True,
    "email": alert_email_recipients,
}


NODES_NUMBER = 1
PODS_NUMBER = 1
PODS_IMAGE_VERSION = config["pods_image_version"]
SOURCE_TABLE_NAME = "source_user_commit_scrape"
GQL_SCRAPER_TYPE_1 = "gql_user_commits_activity"
GQL_SCRAPER_TYPE_2 = "gql_quine_user_commits"
DISPLAY_NAME_1 = GQL_SCRAPER_TYPE_1.replace("_", "-")
DISPLAY_NAME_2 = GQL_SCRAPER_TYPE_2.replace("_", "-")

# XCOM
data_source_nrows = (
    f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-_internal.{SOURCE_TABLE_NAME}') }}}}"
)
queue_params = {
    "psk": CR_PSK,
    "source_table": f"_internal.{SOURCE_TABLE_NAME}",
    "num_repos": data_source_nrows,
    "repos_per_message": 75,
}

with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args=default_args,
) as dag:
    # pylint: disable=expression-not-assigned
    (
        run_sql_update("_internal", SOURCE_TABLE_NAME, config=config)
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)
        >> get_table_num_rows("_internal", SOURCE_TABLE_NAME, config=config)
        >> populate_queue_generic(
            config["queue_topic_id"],
            endpoint=f"/populate-paginated-repos-queue/gql-scraper/{config['queue_topic_id']}",
            params=queue_params,
            config=config,
        )
        >> create_replicaset(
            display_name=DISPLAY_NAME_1,
            endpoint=f"/gql-scraper-replicaset/create/{GQL_SCRAPER_TYPE_1}",
            num_pods=PODS_NUMBER,
            image_label=PODS_IMAGE_VERSION,
            config=config,
        )
        >> create_replicaset(
            display_name=DISPLAY_NAME_2,
            endpoint=f"/gql-scraper-replicaset/create/{GQL_SCRAPER_TYPE_2}",
            num_pods=PODS_NUMBER,
            image_label=PODS_IMAGE_VERSION,
            config=config,
        )
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue_exhaustion(
            subscription_id=config["queue_sub_id"],
            poke_interval=5,
            empty_for=4,
            task_id="await_user_has_commit_queue",
            config=config,
        )
        >> delete_replicaset(
            display_name=DISPLAY_NAME_1,
            endpoint=f"/gql-scraper-replicaset/delete/{GQL_SCRAPER_TYPE_1}",
            config=config,
        )
        >> await_queue_exhaustion(
            subscription_id=config["queue_details_sub_id"],
            poke_interval=5,
            empty_for=4,
            task_id="await_user_commit_details_queue",
            config=config,
        )
        >> delete_replicaset(
            display_name=DISPLAY_NAME_2,
            endpoint=f"/gql-scraper-replicaset/delete/{GQL_SCRAPER_TYPE_2}",
            config=config,
        )
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
