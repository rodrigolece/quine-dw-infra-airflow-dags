import datetime

import airflow
from airflow.utils.task_group import TaskGroup

from airflow_utils.bq_utils import run_sql_update, run_sql_insert
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import populate_queue_generic
from airflow_utils.misc import CR_PSK, run_sub_dag
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)

# --------- DAG definition

with airflow.DAG(
    config["dag_name"],
    catchup=config["dag_catchup"],
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 4, 10),
    schedule_interval=config["dag_schedule_interval"],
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

    with TaskGroup(group_id="update_detail_current_tables") as taskg:
        kwargs = {
            "dataset": "devrank",
            "config": config,
        }

        update_dates = run_sql_insert(query_name="dates", **kwargs)

        # pylint: disable=expression-not-assigned
        (
            run_sql_insert(query_name="detail_devrank_repos", **kwargs)
            >> run_sql_insert(query_name="detail_devrank_users", **kwargs)
            >> update_dates
            >> run_sql_update(query_name="current_devrank_repos", **kwargs)
            >> run_sql_update(query_name="current_devrank_users", **kwargs)
        )

        # Below is the table that is used to save on calculation costs of user degrees
        # in Explain-my-DevRank queries
        update_dates >> run_sql_update(
            dataset="_internal", query_name="devrank_current_stars_by_lang", config=config
        )  # NB: depends on devrank.dates and _internal.devrank_authorship_by_repo

        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="update_serving_prod") as taskg:
        kwargs = {
            "dataset": "serving_prod",
            "config": config,
        }

        # pylint: disable=expression-not-assigned
        (
            (
                run_sql_update(
                    query_name="devrank_users_famous_for", dataset="_internal", config=config
                )
                >> run_sql_update(
                    query_name="devrank_users_top_lang", dataset="_internal", config=config
                )
                >> (
                    run_sql_update(query_name="devrank_github_user_scores", **kwargs),
                    run_sql_update(query_name="devrank_quine_user_scores", **kwargs),
                )
            ),
            (
                run_sql_update(query_name="devrank_current_repos_user_contribs", **kwargs)
                >> run_sql_update(query_name="devrank_repo_timeseries", **kwargs)
            ),
            (
                run_sql_update(query_name="devrank_current_users_repo_contribs", **kwargs)
                >> run_sql_update(query_name="devrank_user_timeseries", **kwargs)
            ),
        )
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="update_notifications") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(
                dataset="quine",
                query_name="notifications_devrank_deltas",
                config=config,
            )
            >> populate_queue_generic(
                topic_id=config["queue_notification_topic_id"],
                endpoint=f"/populate-queue-from-table/generic/{config['queue_notification_topic_id']}",
                params={"psk": CR_PSK, "source_table": "quine.notifications_devrank_deltas"},
                config=config,
            )
        )
        task_groups[taskg.group_id] = taskg

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    (
        run_sub_dag(config["dag_name_devrank"])
        >> task_groups["update_detail_current_tables"]
        >> task_groups["update_serving_prod"]
        >> task_groups["update_notifications"]
    )
