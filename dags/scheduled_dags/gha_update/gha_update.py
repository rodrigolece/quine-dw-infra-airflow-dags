import datetime
import logging

import airflow
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup

from airflow_utils.bq_utils import run_sql_update, run_sql_insert
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.misc import (
    get_str_from_datetime,
    make_sleep_task_random,
    run_sub_dag,
    run_sub_dag_v2,
    store_variable_current_time,
)
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

alert_email_recipients = config["alert_emails_csv"].split(",")

# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)


# --------- Variable configuration


@task(task_id="get_variable_values", provide_context=True)
def get_values_from_conf(**context):
    """
    Get the script input parameters from config -> Variables.

    Previously these arguments were generated inside dw-bigquery-ops and they were moved
    here to make way for a more general `/update` endpoint. The exception is the parameter
    `mod_env` (the modulus used to determine the subsample) which was kept in its original place.

        * `month_start`, `month_end` are used to define the tables reqd for weekly updates
        * `day_start`, `day_end are timestamps used to define the date range within the tables
        * `daily_flag` defines whether to instead update a single day from the GHA view rather
          than the weekly update from the prior tables.
        * `view_yyyymmdd`, the name of the view corresponding to the date before `date_end` for
          a daily query (note that this will normally be interpolated as an unsafe param outside BQ).
    """
    # data_interval_start = context["ds"]  # DAG run’s logical date as YYYY-MM-DD string
    # logical_date = datetime.datetime.strptime(data_interval_start, "%Y-%m-%d")
    c_date = datetime.datetime.utcnow()

    conf = context["dag_run"].conf or {}

    # the starting point is num_days_prior and is_daily
    if "is_daily" not in conf:
        day_of_week = datetime.date.weekday(c_date)

        if day_of_week not in (0, 3):
            is_daily, num_days_prior = True, 1
        else:
            is_daily, num_days_prior = False, 6

    else:
        is_daily = conf["is_daily"]
        num_days_prior = 1 if is_daily else 6

    if "num_days_prior" in conf:
        num_days_prior = conf["num_days_prior"]
        if num_days_prior > 1 and is_daily:
            logging.warning("Cannot set num_days_prior > 1 for is_daily run")
            num_days_prior = 1

    # set GHA arguments
    date_start = c_date - datetime.timedelta(days=num_days_prior)

    EOD = datetime.timedelta(days=1) - datetime.timedelta(microseconds=1)
    PREV_DAY = -datetime.timedelta(days=1)
    date_endm1 = c_date + PREV_DAY
    date_end = c_date + EOD

    TIMESTAMP_FMT = "%Y-%m-%d %H:%M:%S.%f"
    day_start_tmstp = get_str_from_datetime(date_start, TIMESTAMP_FMT) + "+00"
    day_end_tmstp = get_str_from_datetime(date_end, TIMESTAMP_FMT) + "+00"

    Variable.set(config["variable_month_start"], get_str_from_datetime(date_start, "%Y%m"))
    Variable.set(config["variable_month_end"], get_str_from_datetime(date_end, "%Y%m"))
    Variable.set(config["variable_day_start"], day_start_tmstp)
    Variable.set(config["variable_day_end"], day_end_tmstp)
    Variable.set(config["variable_daily_flag"], is_daily)
    Variable.set(config["variable_view_yyyymmdd"], get_str_from_datetime(date_endm1, "%Y%m%d"))
    Variable.set(config["variable_day_of_week"], day_of_week)


def make_kwargs(dataset: str, **overrides):
    """Make keyword arguments for `run_sql_update` calls"""
    kwargs = {
        "dataset": dataset,
        "config": config,
        "month_start": f"{{{{ var.value.{config['variable_month_start']} }}}}",
        "month_end": f"{{{{ var.value.{config['variable_month_end']} }}}}",
        "day_start": f"{{{{ var.value.{config['variable_day_start']} }}}}",
        "day_end": f"{{{{ var.value.{config['variable_day_end']} }}}}",
        "daily_flag": f"{{{{ var.value.{config['variable_daily_flag']} }}}}",
        "view_yyyymmdd": f"{{{{ var.value.{config['variable_view_yyyymmdd']} }}}}",
    }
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
            >> run_sql_update(query_name="github_repo_i12_lang_id", **kwargs)
            >> run_sql_update(
                query_name="github_issue_pr_comment_aggregates", **make_kwargs("_internal")
            )
            >> run_sql_update(
                query_name="github_repository_trending_repos", **make_kwargs("_internal")
            )
        )  # type: ignore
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
            # The monitoring table used in the GQL scrapers of issues and PRs
            # (num_days_prior and is_daily are ignored)
            >> run_sql_update(query_name="monitoring_github_issue_nodes", **kwargs)
            >> run_sql_update(query_name="monitoring_github_issues", **kwargs)
            >> run_sql_update(query_name="monitoring_github_prs", **kwargs)
        )  # type: ignore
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
            >> run_sql_update(query_name="github_organization_stats", **kwargs)
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="misc_dataset") as taskg:
        run_sql_update(query_name="bad_repos", **make_kwargs(dataset="scraper", is_daily=False))
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="monitoring_dataset") as taskg:
        kwargs = {"dataset": "monitoring", "config": config}

        insert_snapshot_metrics = run_sql_insert(query_name="table_snapshot_metrics", **kwargs)

        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="table_records", **kwargs)
            >> run_sql_update(query_name="table_records_scraper", **kwargs)
            >> run_sql_update(query_name="table_updates", **kwargs)
            >> insert_snapshot_metrics
        )  # type: ignore

        @task(task_id="decide_to_run_devrank_monitoring")
        def skip_except_wednesday():
            # dow = int(f"{{{{ var.value.{config['variable_day_of_week']} }}}}")
            # for some reason casting as int doesn't work with template above
            dow = int(Variable.get(config["variable_day_of_week"]))
            if dow != 2:  # wed
                raise AirflowSkipException

        # NB: we change the trigger rule
        kwargs.update({"trigger_rule": "all_success"})
        # pylint: disable=expression-not-assigned
        (
            insert_snapshot_metrics
            >> skip_except_wednesday()
            >> run_sql_update(query_name="devrank_results", **kwargs)
            >> run_sql_update(query_name="devrank_detail_repos", **kwargs)
            # >> run_sql_update(query_name="devrank_detail_users", **kwargs)
        )  # type: ignore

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
        >> get_values_from_conf()
        >> task_groups["detail_dataset"]
        >> task_groups["current_dataset"]
        >> [
            run_sub_dag_v2(config["dag_name_i12_lang_id"]),
            run_sub_dag_v2(config["dag_name_devrank_bonuses"], conf={"is_daily": True}, sync=False),
        ]
        >> task_groups["serving_prod_dataset"]
        >> task_groups["misc_dataset"]
        >> task_groups["monitoring_dataset"]
        >> [
            # run_sub_dag_v2(config["dag_name_serving_analytics"], sync=False),
            run_sub_dag_v2(config["dag_name_user_issue_recommendations"], sync=False),
            run_sub_dag_v2(config["dag_name_gql_repo_metadata"], sync=False),
        ]
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
