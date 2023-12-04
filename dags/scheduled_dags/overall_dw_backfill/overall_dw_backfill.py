import datetime
import random
import string

import airflow
from airflow.decorators import task
from airflow.operators import trigger_dagrun
from airflow.utils.task_group import TaskGroup
from airflow_utils.misc import run_sub_dag_v2

from airflow_utils.bq_utils import (
    load_gcs_to_bq,
    run_sql_delete_internal,
    run_sql_insert,
    run_sql_rename,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)


@task(task_id="recles_run_id")
def get_recles_run_id(**context):
    """Generate the run_id to supply to RECLES - allowing the caller (this) to keep track of outputs"""

    def rand_str(size=6, chars=string.ascii_lowercase + string.digits):
        return "".join(random.choice(chars) for _ in range(size))

    conf = context["dag_run"].conf or {}
    skip_tasks = conf.get("skip_tasks", [])
    recles_is_skipped = f"recles.{config['dag_name_recles']}" in skip_tasks

    if recles_is_skipped:
        assert "skipped_recles_run_id" in conf
        return conf["skipped_recles_run_id"]

    return datetime.datetime.now().strftime("%Y-%m-%d_%H-%M-%S-") + rand_str(3)


# @task(task_id=f"recles_run_id")
# def manual_run_id(specify_run_id: str):
#     """This is a function to manually specify the run_id"""
#     return specify_run_id


with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 2, 23),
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
    run_dag_gql_user = run_sub_dag_v2(config["dag_name_gql_user_emails"])
    run_dag_topics = run_sub_dag_v2(config["dag_name_topic_inference"])

    task_groups = {}
    with TaskGroup(group_id="recles") as taskg:
        # pylint: disable=expression-not-assigned
        (
            get_recles_run_id()
            >> run_sql_delete_internal(
                "source_recles", not_found_ok=True, config=config
            )
            # >> run_sql_update("current", "monitoring_github_commits", config=config)
            >> run_sql_update("_internal", "source_recles_backfill", config=config)
            >> run_sub_dag_v2(
                config["dag_name_recles"],
                caller_task_group="recles",
                trigger_run_id="{{ task_instance.xcom_pull(task_ids='recles.recles_run_id') }}",
            )
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="commits_load") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_delete_internal(
                "commits_ingestion", not_found_ok=True, config=config
            )
            >> run_sql_delete_internal(
                "commits_ingestion_pruned", not_found_ok=True, config=config
            )
            >> load_gcs_to_bq(
                bucket_name=config["recles_output_bucket"],
                bucket_prefix="{{ task_instance.xcom_pull(task_ids='recles.recles_run_id') }}",
                destination_table="_internal.commits_ingestion",
                config=config,
            )
            # >> load_data_gcs_to_bq(config["recles_output_bucket"], "_internal.commits_ingestion")
            >> run_sql_update("_internal", "commits_ingestion_pruned", config=config)
            >> run_sql_insert("scraper", "github_commits", config=config)
            >> run_sql_delete_internal(
                "commits_repo_sha_current", not_found_ok=False, config=config
            )  # from commits_ingestion_pr
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="commits_post_proc") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(
                "_internal",
                "commits_proc_complete",
                config=config,
                source_table="_internal.commits_ingestion_pruned",
            )
            >> run_sql_insert("detail", "github_commits_by_repo", config=config)
            >> run_sql_insert("detail", "github_commits_by_author", config=config)
            >> run_sql_delete_internal(
                "last_commits_proc", not_found_ok=True, config=config
            )
            >> run_sql_rename(
                "_internal", "commits_proc_complete", "last_commits_proc", config=config
            )  # safe: no 2x+ insertion
            >> run_sql_delete_internal(
                "commits_proc_lang", not_found_ok=False, config=config
            )
            >> run_sql_delete_internal(
                "commits_ingestion", not_found_ok=False, config=config
            )
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="bq_final") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update("current", "github_repos", config=config)
            >> run_sql_update("current", "monitoring_github_repos", config=config)
            >> run_sql_update("current", "monitoring_github_commits", config=config)
        )  # type: ignore
        # expect user scoring to go here
        task_groups[taskg.group_id] = taskg

    # TASK SCHEDULE GRAPH
    # --------------------
    # Run GHA, then start RECLES & GQL Repo Metadata

    # pylint: disable=pointless-statement
    # Once RECLES has finished, load the data to BQ, run the initial ingestion processing, and begin email <> user GQL
    (
        task_groups["recles"]
        >> task_groups["commits_load"]
        >> run_dag_gql_user
        >> task_groups["commits_post_proc"]
    )  # type: ignore

    # When both RECLES AND GQL Repo Metadata are complete, run the topic inference
    task_groups["recles"] >> run_dag_topics  # type: ignore

    # When both commits are fully processed/inserted and topics complete, finalise BQ table updates
    (task_groups["commits_post_proc"], run_dag_topics) >> task_groups["bq_final"]  # type: ignore
