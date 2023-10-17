import datetime

import airflow
from airflow.decorators import task
from airflow.utils.task_group import TaskGroup

from airflow_utils.bq_utils import run_sql_delete_internal, run_sql_insert, run_sql_update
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
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 3
PODS_NUMBER = 3


@task(task_id="get_variable_values")
def get_current_date():
    # kwargs["task_instance"].xcom_push(key="current_date", value=c_date)
    # if a task returns a value that value is automatically pushed
    return datetime.date.today().strftime("%Y-%m-%d")


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 3, 6),
    schedule_interval=None,
    max_active_runs=1,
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
    task_groups = {}

    RS_NAME = "devrank_language_topics"
    SOURCE_TABLE_FIRST_PASS = "source_pagination_github"
    SOURCE_TABLE_SECOND_PASS = "source_pagination_langs_topics"
    TOPIC_ID = config["queue_topic_id"]
    # NB: lang-topics (lang in singular) is not a mistake, there are inconsistent names throughout

    # XCOM
    CURRENT_DATE = "{{task_instance.xcom_pull(task_ids='get_variable_values')}}"

    # LARGER TASK SPECS

    populate_queue_first_pass = populate_queue_generic(
        TOPIC_ID,
        endpoint=f"/populate-queue-from-table/devrank-lang-topics/{TOPIC_ID}",
        params={"psk": CR_PSK, "source_table": f"devrank.{SOURCE_TABLE_FIRST_PASS}"},
        config=config,
        u_id="first-pass",
    )

    # Same check as above
    populate_queue_second_pass = populate_queue_generic(
        TOPIC_ID,
        endpoint=f"/populate-queue-from-table/devrank-lang-topics/{TOPIC_ID}",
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

    update_authorship = run_sql_update(
        dataset="_internal",
        query_name="devrank_authorship_by_repo",
        config=config,
        network_date=CURRENT_DATE,
    )

    with TaskGroup(group_id="semi_long_running_sql_tasks") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(
                dataset="_internal",
                query_name="devrank_repo_lang_sizes",
                config=config,
                network_date=CURRENT_DATE,
            )
            >> run_sql_update(dataset="devrank", query_name=SOURCE_TABLE_FIRST_PASS, config=config)
            >> run_sql_update(dataset="devrank", query_name=SOURCE_TABLE_SECOND_PASS, config=config)
        )  # type: ignore
    task_groups[taskg.group_id] = taskg

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    (
        get_current_date()
        # Cleaning
        >> purge_queue_for_job(job_type=RS_NAME, config=config)  # can take a while
        >> run_sql_delete_internal(
            table_name="devrank_results_staging_ready", not_found_ok=True, config=config
        )
        # Resize pool and do the long running operations
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> [
            update_authorship,
            task_groups["semi_long_running_sql_tasks"],
        ]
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
        >> [
            run_sql_insert(dataset="devrank", query_name="postprocess_results", config=config),
            run_sql_insert(dataset="devrank", query_name="authorship_by_repo", config=config),
        ]
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
