import datetime

import airflow

from airflow_utils.bq_utils import get_table_num_rows, run_sql_update, run_sql_delete_internal
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

alert_email_recipients = config["alert_emails_csv"].split(",")
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "ML team",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "pre_execute": skip_if_specified,
    "start_date": YESTERDAY,
    "email_on_retry": False,
    "email_on_failure": True,
    "email": alert_email_recipients,
}


NODES_NUMBER = 1
PODS_NUMBER = 8
PODS_IMAGE_VERSION = config["pods_image_version"]


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    default_args=default_args,
) as dag:
    RS_NAME = "gql_issue_node_ids"
    SOURCE_DATASET = "_internal"
    SOURCE_TABLE = "source_gql_issue_events_arrays"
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
            "repos_per_message": 1,
        },
        config=config,
    )

    await_queue = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=11,
        empty_for=10,
        task_id="await_gql_issue_nodes_queue_finish",
        config=config,
    )

    create_rs = create_replicaset(
        display_name=RS_NAME,
        endpoint=f"/gql-scraper-replicaset/create/{RS_NAME}",
        num_pods=PODS_NUMBER,
        image_label=config["pods_image_version"],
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
        run_sql_delete_internal(SOURCE_TABLE, not_found_ok=True, config=config)
        >> run_sql_update(SOURCE_DATASET, SOURCE_TABLE, config=config)
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)
        >> get_table_num_rows(SOURCE_DATASET, SOURCE_TABLE, config=config)
        >> populate_queue
        >> create_rs
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue
        >> delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
