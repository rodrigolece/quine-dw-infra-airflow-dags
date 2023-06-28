import datetime
import logging
from typing import Dict, Any

import airflow
from airflow.decorators import task
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.misc import (
    get_str_from_datetime,
    make_sleep_task_random,
    run_sub_dag,
)
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)

# --------- Variable configuration


@task(task_id="get_is_daily_value", provide_context=True)
def get_is_daily_value_from_conf(**context):
    """
    Get the script input parameters from config -> Variables:
        * num_days_prior: how many prior days to scan when updating from GHA
        * is_daily: whether to hit the table (view) of a single day in GHA and hence incur much
          less cost than the monthly views (is_daily=False).
    """
    conf = context["dag_run"].conf or {}

    if "is_daily" not in conf:
        data_interval_start = context["ds"]  # not pendulum.DateTime, string yyyy-mm-dd
        day_of_week = (
            datetime.date.weekday(datetime.datetime.strptime(data_interval_start, "%Y-%m-%d")) + 1
        )

        if day_of_week in (2, 3, 5, 6):
            is_daily, num_days_prior = True, 1

        else:  # 0 (or 7, it doesn't matter) and 4
            is_daily, num_days_prior = False, 6

    else:
        is_daily = conf["is_daily"]
        num_days_prior = 1 if is_daily else 6

    if "num_days_prior" in conf:
        num_days_prior = conf["num_days_prior"]
        if num_days_prior > 1 and is_daily:
            logging.warning("Cannot set num_days_prior > 1 for is_daily run")
            num_days_prior = 1

    Variable.set(config["variable_is_daily"], is_daily)
    Variable.set(config["variable_num_days_prior"], num_days_prior)


def get_gha_params() -> Dict[str, Any]:
    """
    Make standard query parameters for the daily/weekly update scripts.

    Previously these arguments were generated inside dw-bigquery-ops and they were moved
    here to make way for a more general `/update` endpoint. The exception is the parameter
    `mod_env` (the modulus used to determine the subsample) which was kept in its original place.

    Parameters
    ----------
    num_days_prior: int
        The number of days to subtract to the current date which are going to count towards the update.
        Typically 1 or 6 days.
    is_daily: bool
        Is this for a daily update (as opposed to a weekly one)?

    NB: the parameters above aren't passed as function arguments but instead they are set using
    Airflow Variables.

    Returns
    ----------
    query_params: Dict[str, Any]
        A dictionary of future BQ parameters: month_start, month_end, day_start, day_end, daily_flag.
        * `month_start`, `month_end` are used to define the tables reqd for weekly updates
        * `day_start`, `day_end are timestamps used to define the date range within the tables
        * `daily_flag` defines whether to instead update a single day (`is_daily`) from the GHA
          view rather than the weekly update from the prior tables.
        * `view_yyymmdd`, the name of the view corresponding to the date before `date_end` for
          a daily query (note that this will normally be interpolated as an unsafe param outside BQ).
    """
    num_days_prior = f"{{{{ var.value.{config['variable_num_days_prior']} }}}}"
    is_daily = f"{{{{ var.value.{config['variable_is_daily']} }}}}"

    c_date = datetime.datetime.now()
    date_start = c_date - datetime.timedelta(days=num_days_prior)

    EOD = datetime.timedelta(days=1) - datetime.timedelta(microseconds=1)
    PREV_DAY = -datetime.timedelta(days=1)
    date_endm1 = c_date + PREV_DAY
    date_end = c_date + EOD

    TIMESTAMP_FMT = "%Y-%m-%d %H:%M:%S.%f"

    query_params = {
        "month_start": get_str_from_datetime(date_start, "%Y%m"),
        "month_end ": get_str_from_datetime(date_end, "%Y%m"),
        "day_start": get_str_from_datetime(date_start, TIMESTAMP_FMT) + "+00",
        "day_end": get_str_from_datetime(date_end, TIMESTAMP_FMT) + "+00",
        "daily_flag": is_daily,
        "view_yyyymmdd": get_str_from_datetime(date_endm1, "%Y%m%d"),
    }

    return query_params


def make_kwargs(dataset: str, **overrides):
    """Make keyword arguments for `run_sql_update` calls"""
    kwargs = {
        "dataset": dataset,
        "config": config,
    }
    kwargs.update(get_gha_params())
    kwargs.update(overrides)
    return kwargs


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
    with TaskGroup(group_id="detail_dataset") as taskg:
        kwargs = make_kwargs("detail")

        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="github_user_events", **kwargs)
            >> run_sql_update(query_name="github_pr_events", **kwargs)
            >> run_sql_update(query_name="github_pr_text", **kwargs)
            >> run_sql_update(query_name="github_repo_events", **kwargs)
            >> run_sql_update(query_name="github_forks", **kwargs)
            >> run_sql_update(query_name="github_stargazers", **kwargs)
            >> run_sql_update(query_name="github_repos_from_forks", **kwargs)
            >> run_sql_update(query_name="github_push_events", **kwargs)
            >> run_sql_update(query_name="github_issue_events", **kwargs)
            >> run_sql_update(query_name="github_issue_pr_comments", **kwargs)
            >> run_sql_update(
                query_name="github_issue_pr_comment_aggregates", **make_kwargs("_internal")
            )
            >> run_sql_update(
                query_name="github_repository_trending_repos", **make_kwargs("_internal")
            )
        )
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="current_dataset") as taskg:
        kwargs = make_kwargs("current")

        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="monitoring_github_users", **kwargs)
            >> run_sql_update(query_name="github_users", **kwargs)
            >> run_sql_update(query_name="github_repos", **kwargs)
            >> run_sql_update(query_name="github_prs", **kwargs)
            >> run_sql_update(query_name="github_issues", **kwargs)
            >> run_sql_update(query_name="github_repo_dependencies", **kwargs)
            >> run_sql_update(query_name="monitoring_github_repos", **kwargs)
            # >> run_sql_update(query_name="monitoring_github_commits", **kwargs)
            # expensive, and can be done on-demand before a RECLES run
            >> run_sql_update(query_name="monitoring_github_tables", **kwargs)
            # The monitoring table used in the GQL scrapers of issues and PRs
            # (num_days_prior and is_daily are ignored)
            >> run_sql_update(query_name="monitoring_github_issue_nodes", **kwargs)
            >> run_sql_update(query_name="monitoring_github_issues", **kwargs)
            >> run_sql_update(query_name="monitoring_github_prs", **kwargs)
        )
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="serving_prod_dataset") as taskg:
        kwargs = {
            "dataset": "serving_prod",
            "config": config,
        }

        # pylint: disable=expression-not-assigned
        ## Currently not using the user PR tables, changes Issue Matching model strategy
        (
            # run_sql_update(query_name="github_prs_by_user", **kwargs)
            # >> run_sql_update(query_name="github_prs_by_user_quine_only", **kwargs) >>
            run_sql_update(query_name="github_stargazers_cumulative_weekly_by_repo", **kwargs)
            >> run_sql_update(query_name="serving_github_repository", **make_kwargs("_internal"))
            >> run_sql_update(query_name="github_repository", **kwargs)
            >> run_sql_update(query_name="github_repository_jsonify", **kwargs)
            >> run_sql_update(query_name="library_usage_quine_users", **kwargs)
        )
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="misc_dataset") as taskg:
        run_sql_update(query_name="bad_repos", **make_kwargs(dataset="scraper", is_daily=False))
        task_groups[taskg.group_id] = taskg

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    doc_sleep = (
        "Random sleep task to avoid CREATE OR REPLACE temp.table_name "
        + "errors when exactly 24 hours apart"
    )
    (
        make_sleep_task_random(num_seconds_max=600, doc_md=doc_sleep)
        >> get_is_daily_value_from_conf()
        >> task_groups["detail_dataset"]
        >> task_groups["current_dataset"]
        >> run_sub_dag(config["dag_name_i12_lang_id"])
        >> task_groups["serving_prod_dataset"]
        >> task_groups["misc_dataset"]
        >> [
            run_sub_dag(config["dag_name_serving_analytics"], sync=False),
            run_sub_dag(config["dag_name_user_issue_recommendations"], sync=False),
        ]
    )
