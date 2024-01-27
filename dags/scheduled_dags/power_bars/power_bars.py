import datetime

import airflow
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args
from airflow_utils.misc import run_sub_dag_v2

config = get_dag_config_unsafe(__file__)

internal_config = {"dataset": "_internal", "config": config}
devrank_config = {"dataset": "devrank", "config": config}
serving_prod_config = {"dataset": "serving_prod", "config": config}


with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 12, 8),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args=make_dag_args(config=config),
) as dag:
    task_groups = {}

    with TaskGroup(group_id="devrank_prereqs") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="devrank_authorship_share_by_lang", **internal_config)
            >> run_sql_update(query_name="devrank_starred_repos_by_lang", **internal_config)
            >> run_sql_update(query_name="devrank_repo_dependency_edges", **internal_config)
            >> run_sql_update(query_name="devrank_finetune_repo_deps_by_lang", **internal_config)
        )
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="devrank_temporary_version") as taskg:
        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="github2_user_voting_power", **devrank_config)
            >> run_sql_update(query_name="github2_repo_local_weighted_centrality", **devrank_config)
            >> run_sql_update(query_name="github2_user_local_weighted_centrality", **devrank_config)
            >> run_sql_update(query_name="github2_user_power_bars", **devrank_config)
        )
        task_groups[taskg.group_id] = taskg

    with TaskGroup(group_id="devrank_post_processing") as taskg:
        user_scores = run_sql_update(
            query_name="github_user_local_weighted_centrality", **devrank_config
        )
        power_bars_end = DummyOperator(task_id="branch_power_bars_finished")
        leaderboard_extras_end = DummyOperator(task_id="branch_leaderboard_extras_finished")

        # pylint: disable=expression-not-assigned
        (
            run_sql_update(query_name="github_user_voting_power", **devrank_config)
            >> run_sql_update(query_name="github_repo_local_weighted_centrality", **devrank_config)
            >> user_scores
        )

        # pylint: disable=expression-not-assigned
        (
            user_scores
            >> run_sql_update(query_name="github_user_power_bars", **devrank_config)
            >> run_sql_update(query_name="github_user_power_bars_main", **serving_prod_config)
            >> power_bars_end
        )

        # pylint: disable=expression-not-assigned
        (
            user_scores
            >> run_sql_update(
                query_name="github_user_centrality_comparison", is_daily=False, **devrank_config
            )
            >> run_sql_update(query_name="quine_user_ranking_percentiles", **devrank_config)
            >> run_sql_update(query_name="github_user_devrank_top_lang", **internal_config)
            >> run_sql_update(
                query_name="github_user_devrank_percentile_evidence", **internal_config
            )
            >> run_sql_update(query_name="devrank_user_leaderboards_extras", **internal_config)
            >> leaderboard_extras_end
        )

        # pylint: disable=expression-not-assigned
        (
            (power_bars_end, leaderboard_extras_end)
            >> run_sql_update(
                query_name="devrank_quine_user_leaderboards_main", **serving_prod_config
            )
        )

        task_groups[taskg.group_id] = taskg

    # TASK SCHEDULE GRAPH
    # --------------------

    # pylint: disable=expression-not-assigned
    (  # type: ignore
        run_sql_update(query_name="github_programming_commits_by_author_agg", **internal_config)
        >> run_sql_update(query_name="github_author_highlights", **devrank_config)
        >> run_sql_update(query_name="github_repo_commits_primary_vs_non", **internal_config)
        >> run_sql_update(query_name="github_commits_authorship_share2", **internal_config)
        >> task_groups["devrank_prereqs"]
        >> run_sub_dag_v2(config["dag_name_devrank"], trigger_rule=TriggerRule.ALL_SUCCESS)
        >> (task_groups["devrank_temporary_version"], task_groups["devrank_post_processing"])
    )
