# pylint: disable=pointless-statement,expression-not-assigned
import datetime
import random
import string

import airflow
from airflow.decorators import task
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable

# from airflow.sensors.base import PokeReturnValue
from airflow.sensors.python import PythonSensor
from airflow_utils.bq_utils import (
    load_gcs_to_bq,
    run_sql_delete_internal,
    run_sql_insert,
    run_sql_rename,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.misc import run_sub_dag_v2, store_variable_current_time
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")

# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False


# ============================ MISC OPERATIONS ==========================================


@task(task_id="recles_run_id")
def get_recles_run_id(**context):
    """This generates the run_id to supply to RECLES - allowing the caller (this) to keep track of outputs"""

    def rand_str(size=6, chars=string.ascii_lowercase + string.digits):
        return "".join(random.choice(chars) for _ in range(size))

    conf = context["dag_run"].conf or {}
    skip_tasks = conf.get("skip_tasks", [])
    recles_is_skipped = f"recles.{config['dag_name_recles']}" in skip_tasks

    if recles_is_skipped:
        assert "skipped_recles_run_id" in conf
        return conf["skipped_recles_run_id"]

    return datetime.datetime.now().strftime("%Y-%m-%d_%H-%M-%S-") + rand_str(3)


def _wait_for_partial_repo_metadata(dag_date: str) -> bool:
    """Await the gql_repo_metadata subtask to complete the recent new/changed repo scrape."""
    repo_m_queue_last_completed = Variable.get(
        config["var_repo_metadata_1_complete"], "2000-01-01T00:00:00.000000"
    )
    finish_date = datetime.datetime.fromisoformat(repo_m_queue_last_completed).strftime(
        "%Y-%m-%d"
    )
    # current_date = "{{ dag_run.get_task_instance('start').start_date | ds }}"
    print(f"queue_finish_date: {finish_date}")
    print(f"current_date (templated): {dag_date}")
    return finish_date == dag_date


# @task(task_id=f"recles_run_id")
# def manual_run_id(specify_run_id: str):
#     """This is a function to manually specify the run_id"""

#     return specify_run_id


# =======================================================================================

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
        "email_on_retry": True,
        "email_on_failure": True,
        "email": alert_email_recipients,
    },
) as dag:
    # run_gha_update = SimpleHttpOperator(
    #     task_id=f"gha_data_update",
    #     doc_md=f"Refresh all data from GitHub Archive via the GCP workflow: 'ml-data-update-all'. Takes 20-30 mins",
    #     http_conn_id=config["cloudrun_dw_admin_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
    #     endpoint=f"/execute-workflow",
    #     method="GET",
    #     data={"psk": CR_PSK, "location": "us-central1", "workflow_name": "ml-data-update-all"},
    #     headers={"Authorization": f"Bearer {Variable.get(config['dcloudrun_w_admin_token_key_name'], None)}"},
    #     retries=0,
    # )
    wait_for_partial_repo_metadata = PythonSensor(
        task_id="wait_for_partial_repo_metadata",
        poke_interval=300,
        timeout=3600 * 5,
        mode="reschedule",
        python_callable=_wait_for_partial_repo_metadata,
        op_kwargs={
            "dag_date": "{{ dag_run.get_task_instance('recles.recles_run_id').start_date | ds }}"
        },
    )
    """ Task Sensor version of the above python code (_wait_for_partial_repo_metadata)"""

    run_dag_gql_user = run_sub_dag_v2(config["dag_name_gql_user_emails"])
    run_dag_topics = run_sub_dag_v2(config["dag_name_topic_inference"])
    run_dag_i12_lang_id = run_sub_dag_v2(config["dag_name_i12_lang_id"])
    run_dag_devrank_dw_update = run_sub_dag_v2(
        config["dag_name_devrank_bonuses"], conf={"is_daily": False}, sync=False
    )

    internal_config = {"dataset": "_internal", "config": config}
    detail_config = {"dataset": "detail", "config": config}
    current_config = {"dataset": "current", "config": config}
    analytics_config = {"dataset": "serving_analytics", "config": config}

    task_groups = {}

    with TaskGroup(group_id="recles") as taskg:
        (
            get_recles_run_id()
            >> run_sql_delete_internal(
                table_name="source_recles", not_found_ok=True, config=config
            )
            >> run_sql_update(query_name="monitoring_github_commits", **current_config)
            >> run_sql_update(query_name="source_recles", **internal_config)
            >> run_sub_dag_v2(
                config["dag_name_recles"],
                trigger_run_id="{{ task_instance.xcom_pull(task_ids='recles.recles_run_id') }}",
                caller_task_group="recles",
            )
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="commits_load") as taskg:
        (
            run_sql_delete_internal(
                table_name="commits_ingestion", not_found_ok=True, config=config
            )
            >> run_sql_delete_internal(
                table_name="commits_ingestion_pruned", not_found_ok=True, config=config
            )
            >> load_gcs_to_bq(
                bucket_name=config["recles_output_bucket"],
                bucket_prefix="{{ task_instance.xcom_pull(task_ids='recles.recles_run_id') }}",
                destination_table="_internal.commits_ingestion",
                config=config,
                doc_md_addl="(generated by RECLES)",
            )
            >> run_sql_update(query_name="commits_ingestion_pruned", **internal_config)
            >> run_sql_insert(
                dataset="scraper", query_name="github_commits", config=config
            )
            >> run_sql_delete_internal(
                table_name="commits_repo_sha_current", not_found_ok=False, config=config
            )  # from commits_ingestion_pr
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="commits_post_proc") as taskg:
        (
            run_sql_update(
                query_name="commits_proc_complete",
                source_table="_internal.commits_ingestion_pruned",
                **internal_config,
            )
            >> run_sql_insert(query_name="github_commits_by_repo", **detail_config)
            >> run_sql_insert(query_name="github_commits_by_author", **detail_config)
            >> run_sql_update(query_name="github_commits_daily", **internal_config)
            >> run_sql_update(query_name="github_user_recles_max", **internal_config)
            >> run_sql_update(
                query_name="github_repository_num_commits", **internal_config
            )
            >> run_sql_delete_internal(
                table_name="last_commits_proc", not_found_ok=True, config=config
            )
            >> run_sql_rename(
                table_name="commits_proc_complete",
                new_name="last_commits_proc",
                **internal_config,
            )  # safe: no 2x+ insertion
            >> run_sql_delete_internal(
                table_name="commits_proc_lang", not_found_ok=False, config=config
            )
            >> run_sql_delete_internal(
                table_name="commits_ingestion", not_found_ok=False, config=config
            )
        )  # type: ignore
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="bq_final") as taskg:
        (
            run_sql_update(query_name="github_repo_i12_lang_id", **detail_config)
            >> run_sql_update(query_name="github_repos", **current_config)
            >> run_sql_update(query_name="monitoring_github_repos", **current_config)
            >> run_sql_update(query_name="monitoring_github_commits", **current_config)
            >> run_sql_update(
                query_name="monitoring_github_issue_nodes", **current_config
            )
            >> run_sql_update(query_name="monitoring_github_issues", **current_config)
            >> run_sql_update(query_name="monitoring_github_prs", **current_config)
            >> run_sql_update(
                query_name="github_trending_star_growth_percentiles", **internal_config
            )
            >> run_sql_insert(query_name="github_commits_first", **internal_config)
            >> run_sub_dag_v2(
                config["dag_name_serving_prod_weekly_update"],
                caller_task_group="bq_final",
                poke_interval=60 * 2,
            )
        )  # type: ignore
        # expect user scoring to go here
        task_groups[taskg.group_id] = taskg

    # with TaskGroup(group_id="serving_analytics") as taskg:
    #     (
    #         run_sql_update(query_name="_time_series_weekly", **analytics_config)
    #         >> run_sql_update(
    #             query_name="github_time_series_metrics", **analytics_config
    #         )
    #         >> run_sql_update(query_name="github_repo_metrics_mom", **analytics_config)
    #     )  # type: ignore
    #     task_groups[taskg.group_id] = taskg

    # TASK SCHEDULE GRAPH
    # --------------------

    # Once RECLES has finished, load the data to BQ, run the initial ingestion processing, and begin email <> user GQL
    task_groups["recles"] >> task_groups["commits_load"] >> run_dag_gql_user  # type: ignore

    # When both RECLES AND GQL Repo Metadata are complete, run the topic inference and language inference
    (wait_for_partial_repo_metadata, task_groups["recles"]) >> run_dag_topics  # type: ignore
    (wait_for_partial_repo_metadata, task_groups["recles"]) >> run_dag_i12_lang_id  # type: ignore

    # When both GQL repo metadata AND GQL user ids (+ hence RECLES) are complete, perform commit processing
    # and insert -> `detail`
    (wait_for_partial_repo_metadata, run_dag_gql_user) >> task_groups["commits_post_proc"]  # type: ignore

    # When both commits are fully processed/inserted and topics complete, finalise BQ table updates + serving_analytics
    (
        (task_groups["commits_post_proc"], run_dag_topics, run_dag_i12_lang_id)
        >> task_groups["bq_final"]
        # >> task_groups["serving_analytics"]
    )  # type: ignore

    # Finally, trigger DevRank's master DAG asynchronously
    (
        task_groups["bq_final"]
        >> run_dag_devrank_dw_update
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
