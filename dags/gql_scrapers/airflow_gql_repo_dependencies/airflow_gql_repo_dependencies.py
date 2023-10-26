import datetime

import airflow

from airflow_utils.bq_utils import get_table_num_rows, run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    purge_queue_for_job,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

alert_email_recipients = config["alert_emails_csv"].split(",")

# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)

NODES_NUMBER = 2
PODS_NUMBER = 15
PODS_IMAGE_VERSION = config["pods_image_version"]


# ---------- Sensor / "block-until" operations


with airflow.DAG(
    config["dag_name"],
    catchup=config["dag_catchup"],
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 6, 27),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=2,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
        "email_on_retry": False,
        "email_on_failure": True,
        "email": alert_email_recipients,
    },
) as dag:
    GQL_SCRAPER_TYPE = "gql_repo_dependencies"
    DISPLAY_NAME = GQL_SCRAPER_TYPE.replace("_", "-")

    TOPIC_ID = config["queue_topic_id"]

    SOURCE_TABLE_NAME = "source_gql_repo_dependencies"
    ROWS_PER_MESSAGE = 10

    # XCOM
    data_source_nrows = (
        f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-_internal.{SOURCE_TABLE_NAME}') }}}}"
    )
    # NB: after interpolation the string is surrounded by double brackets

    queue_params = {
        "psk": CR_PSK,
        "source_table": f"_internal.{SOURCE_TABLE_NAME}",
        "num_repos": data_source_nrows,
        "repos_per_message": ROWS_PER_MESSAGE,
    }

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    (
        purge_queue_for_job("gql_repo_dependencies", config=config)
        >> make_sleep_task(num_seconds=660)
        >> run_sql_update("_internal", SOURCE_TABLE_NAME, config=config)
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)
        >> get_table_num_rows("_internal", SOURCE_TABLE_NAME, config=config)
        >> populate_queue_generic(
            TOPIC_ID,
            endpoint=f"/populate-paginated-repos-queue/gql-scraper/{TOPIC_ID}",
            params=queue_params,
            config=config,
        )
        >> create_replicaset(
            display_name=DISPLAY_NAME,
            endpoint=f"/gql-scraper-replicaset/create/{GQL_SCRAPER_TYPE}",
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
            task_id="await_gql_repo_dependencies_queue_finish",
            config=config,
        )
        >> delete_replicaset(
            display_name=DISPLAY_NAME,
            endpoint=f"/gql-scraper-replicaset/delete/{GQL_SCRAPER_TYPE}",
            config=config,
        )
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
