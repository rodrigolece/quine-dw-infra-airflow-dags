import datetime

import airflow
from airflow.utils.task_group import TaskGroup

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.skip_utils import skip_if_specified
from airflow_utils.misc import store_variable_current_time

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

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
    start_date=datetime.datetime(2023, 3, 10),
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
    kwargs = {"dataset": "serving_analytics", "config": config}
    with TaskGroup(group_id="auxiliary_tables") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="_time_series_daily", **kwargs)
            >> run_sql_update(query_name="_github_topic_aggregates_by_author", **kwargs)
            >> run_sql_update(query_name="_quine_topic_repo_prevalence", **kwargs)
            >> run_sql_update(query_name="current_github_repos", **kwargs)
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="main_tables") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="dependent_repo_profile", **kwargs)
            >> run_sql_update(query_name="github_time_series_metrics", **kwargs)
            >> run_sql_update(query_name="github_repo_metrics_mom", **kwargs)
            >> run_sql_update(query_name="github_repo_users", **kwargs)
            >> run_sql_update(query_name="github_users", **kwargs)
            >> run_sql_update(query_name="github_users_denorm", **kwargs)
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="auxiliary_tables2") as taskg:
        # pylint: disable=expression-not-assigned
        # This depends on `serving_analytics.github_users`
        (run_sql_update(query_name="_quine_topic_user_prevalence", **kwargs))
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="library_tables") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="_library_adjacent_data", **kwargs)
            >> run_sql_update(query_name="_library_adoption_repos", **kwargs)
            >> run_sql_update(query_name="_library_adoption_users", **kwargs)
            >> run_sql_update(query_name="_library_basic_stats", **kwargs)
            >> run_sql_update(query_name="_library_item_usage_metrics", **kwargs)
            >> run_sql_update(query_name="_library_item_usage_monthly_users", **kwargs)
            >> run_sql_update(query_name="_library_user_stats_per_client", **kwargs)
            >> run_sql_update(query_name="_library_user_stats_per_library", **kwargs)
            # depends on _library_user_stats_per_client
            >> run_sql_update(query_name="_library_user_metrics_per_client", **kwargs)
            # depends on _library_user_stats_per_library
            >> run_sql_update(query_name="_library_user_metrics_per_library", **kwargs)
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    (
        task_groups["auxiliary_tables"]
        >> task_groups["main_tables"]
        >> task_groups["auxiliary_tables2"]
        >> task_groups["library_tables"]
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
