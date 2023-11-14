import datetime

import airflow
from airflow.decorators import task
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator, get_current_context
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from airflow_utils.bq_utils import run_sql_insert, run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import populate_queue_generic
from airflow_utils.misc import CR_PSK, run_sub_dag_v2, store_variable_current_time
from airflow_utils.skip_utils import skip_if_specified

TR_ALL_SUCCESS = TriggerRule.ALL_SUCCESS

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)


@task(task_id="xcom_daily_flag_from_conf", provide_context=True)
def get_daily_flag_from_conf(**context):
    conf = context["dag_run"].conf or {}
    flag = conf.get("is_daily", False)
    # kwargs["task_instance"].xcom_push(key="is_daily_flag", value=flag)
    return flag  # if a task returns a value that value is automatically pushed


def get_branch_from_conf():
    task_instance = get_current_context()["task_instance"]
    task_id = (
        "bonuses_branch_entrypoint"
        if task_instance.xcom_pull(task_ids="xcom_daily_flag_from_conf")
        else "devrank_branch_entrypoint"
    )

    return task_id


# =======================================================================================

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

    with TaskGroup(group_id="run_devrank") as taskg:
        kwargs = {
            "dataset": "devrank",
            "config": config,
            "trigger_rule": TR_ALL_SUCCESS,
        }

        update_dates = run_sql_insert(query_name="dates", **kwargs)

        # pylint: disable=expression-not-assigned
        (
            run_sub_dag_v2(
                config["dag_name_devrank"],
                caller_task_group="run_devrank",
                trigger_rule=TR_ALL_SUCCESS,
            )
            >> run_sql_insert(query_name="detail_devrank_repos", **kwargs)
            >> run_sql_insert(query_name="detail_devrank_users", **kwargs)
            >> update_dates
            # The line below should be moved out of this task group and into the join
            # if there is ever a need to update current repo scores AFTER calculating
            # bonuses.
            # For the time being there isn't and so we group the task with the
            # pure DevRank calculation.
            >> run_sql_update(query_name="current_devrank_repos", **kwargs)
        )  # type: ignore

        # Below is the table that is used to save on calculation costs of user degrees
        # in Explain-my-DevRank queries
        update_dates >> run_sql_update(
            dataset="_internal",
            query_name="devrank_current_stars_by_lang",
            config=config,
            trigger_rule=TR_ALL_SUCCESS,
        )  # type: ignore NB: depends on devrank.dates and _internal.devrank_authorship_by_repo

        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="update_bonuses") as taskg:
        kwargs = {
            "config": config,
            "trigger_rule": TR_ALL_SUCCESS,
        }

        # pylint: disable=expression-not-assigned
        (
            run_sql_insert(dataset="_internal", query_name="prs_scanned_for_devrank", **kwargs)
            >> run_sql_insert(dataset="devrank", query_name="pr_bonuses", **kwargs)
        )  # type: ignore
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
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="update_notifications") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(
                dataset="quine",
                query_name="notifications_devrank_deltas",
                config=config,
            )
            # ~~~~~~~~ DISABLE QUEUE PUSH - NOTIFICATIONSAPI IS NOT BEING USED ATM ~~~~~~~~~~~~~~~~
            # See slack https://quine-sh.slack.com/archives/C064GNWB4NM/p1699000652114209
            # in #notifications_api channel (GP owner)
            #
            # >> populate_queue_generic(
            #     topic_id=config["queue_notification_topic_id"],
            #     endpoint=f"/populate-queue-from-table/generic/{config['queue_notification_topic_id']}",
            #     params={"psk": CR_PSK, "source_table": "quine.notifications_devrank_deltas"},
            #     config=config,
            # )
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    select_branch = BranchPythonOperator(
        task_id="select_branch_for_update",
        python_callable=get_branch_from_conf,
    )

    devrank_dummy = DummyOperator(task_id="devrank_branch_entrypoint")
    bonuses_dummy = DummyOperator(task_id="bonuses_branch_entrypoint")

    # The flag is also passed as a BQ argument to the devrank.current_devrank_users update
    UPDATE_USERS_IS_DAILY = "{{ task_instance.xcom_pull(task_ids='xcom_daily_flag_from_conf') }}"

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    get_daily_flag_from_conf() >> select_branch >> [devrank_dummy, bonuses_dummy]  # type: ignore

    # pylint: disable=pointless-statement
    devrank_dummy >> task_groups["run_devrank"]  # type: ignore

    # pylint: disable=pointless-statement
    bonuses_dummy >> task_groups["update_bonuses"]  # type: ignore

    # pylint: disable=expression-not-assigned
    # Common to both branches
    (
        [
            task_groups["run_devrank"],
            task_groups["update_bonuses"],
        ]
        >> run_sql_update(
            dataset="devrank",
            query_name="current_devrank_users",
            config=config,
            is_daily=UPDATE_USERS_IS_DAILY,
        )
        >> task_groups["update_serving_prod"]
        >> task_groups["update_notifications"]
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
