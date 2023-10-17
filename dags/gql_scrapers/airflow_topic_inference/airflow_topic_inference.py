import datetime

import airflow
from airflow.decorators import task
from airflow.models import Variable

from airflow_utils.bq_utils import (
    get_table_num_rows,
    run_sql_update,
    run_sql_delete_internal,
    TR_NONE_FAILED,
)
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
    get_str_from_datetime,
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


NODES_NUMBER = 20
PODS_NUMBER = 40
PODS_IMAGE_VERSION = config["pods_image_version"]

NUM_DAYS_PRIOR: int = 15  # TODO: fix this to 7 days
"""
Previously being passed as argument to the '/' endpoint that would set 'day_start' and 'day_end'.

The general calculation was taken out of the new '/update' endpoint so instead
we need to pass the two parameters directly.
"""


@task(task_id="get_variable_values")
def get_values_from_conf():
    """
    Get the script input parameters from config -> Variables:
        * `day_start`, `day_end are timestamps used to define the date range within the tables
    """
    c_date = datetime.datetime.utcnow()
    date_start = c_date - datetime.timedelta(days=NUM_DAYS_PRIOR)

    EOD = datetime.timedelta(days=1) - datetime.timedelta(microseconds=1)
    date_end = c_date + EOD

    TIMESTAMP_FMT = "%Y-%m-%d %H:%M:%S.%f"
    day_start_tmstp = get_str_from_datetime(date_start, TIMESTAMP_FMT) + "+00"
    day_end_tmstp = get_str_from_datetime(date_end, TIMESTAMP_FMT) + "+00"

    Variable.set(config["variable_day_start"], day_start_tmstp)
    Variable.set(config["variable_day_end"], day_end_tmstp)


def get_date_kwargs():
    return {
        "day_start": f"{{{{ var.value.{config['variable_day_start']} }}}}",
        "day_end": f"{{{{ var.value.{config['variable_day_end']} }}}}",
    }


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    SOURCE_DATASET = "_internal"
    SOURCE_TABLE = "source_topic_inference"
    SOURCE_TABLE_ID = ".".join((SOURCE_DATASET, SOURCE_TABLE))
    TOPIC_ID = config["queue_topic_id"]

    # XCOM
    xcom_source_nrows = (
        f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-{SOURCE_TABLE_ID}') }}}}"
    )

    # LARGER TASK SPECS

    populate_queue = populate_queue_generic(
        topic_id=TOPIC_ID,
        endpoint=f"/populate-paginated-repos-queue/topic-inference/{TOPIC_ID}",
        params={"psk": CR_PSK, "source_table": SOURCE_TABLE_ID, "num_repos": xcom_source_nrows},
        config=config,
    )

    await_queue = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=5,
        empty_for=4,
        task_id="await_topic_queue_finish",
        config=config,
    )

    create_rs = create_replicaset(
        display_name="topic_inf",
        endpoint="/topic-batch-replicaset/create",
        num_pods=PODS_NUMBER,
        image_label=config["pods_image_version"],
        config=config,
    )

    delete_rs = delete_replicaset(
        display_name="topic_inf",
        endpoint="/topic-batch-replicaset/delete",
        config=config,
    )

    date_kwargs = get_date_kwargs()

    # TASK SCHEDULE GRAPH

    # pylint: disable=expression-not-assigned
    (
        get_values_from_conf()
        >> run_sql_delete_internal(SOURCE_TABLE, not_found_ok=True, config=config)
        >> run_sql_update(
            SOURCE_DATASET, SOURCE_TABLE, config=config, trigger_rule=TR_NONE_FAILED, **date_kwargs
        )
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
