import datetime

import airflow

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
from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 3
PODS_NUMBER = 3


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
    # LARGER TASK SPECS
    RS_NAME = "devrank_language_topics"
    SOURCE_TABLE_FIRST_PASS = "source_pagination_github"
    SOURCE_TABLE_SECOND_PASS = "source_pagination_langs_topics"
    TOPIC_ID = config["queue_topic_id"]
    # NB: the topic name lang-topics (lang is singular) is not a mistake, there are inconsistent names throughout
    NUM_DAYS_PRIOR = 6

    src_tab_update_kwargs = {
        "dataset": "devrank",
        "config": config,
        "num_days_prior": NUM_DAYS_PRIOR,
        "param_num_days_prior": True,
    }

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

    # pylint: disable=expression-not-assigned
    (
        purge_queue_for_job(job_type=RS_NAME, config=config)
        >> run_sql_update(
            dataset="_internal", query_name="devrank_authorship_by_repo", config=config
        )
        >> run_sql_delete_internal(
            table_name="devrank_results_staging_ready", not_found_ok=True, config=config
        )
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)
        >> create_rs
        >> run_sql_update(query_name=SOURCE_TABLE_FIRST_PASS, **src_tab_update_kwargs)
        >> populate_queue_first_pass
        >> make_sleep_task(num_seconds=30)
        >> run_sql_update(query_name=SOURCE_TABLE_SECOND_PASS, **src_tab_update_kwargs)
        >> populate_queue_second_pass
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue
        >> delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> run_sql_insert(dataset="devrank", query_name="postprocess_results", config=config)
        >> run_sql_insert(dataset="devrank", query_name="authorship_by_repo", config=config)
    )
