import datetime

import airflow

from airflow_utils.bq_utils import (
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args

config = get_dag_config_unsafe(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")


# =======================================================================================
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
    default_args=make_dag_args(email=alert_email_recipients),
) as dag:
    (  # type: ignore
        run_sql_update(query_name="github_programming_commits_by_author_agg", **internal_config)
        >> run_sql_update(query_name="github_repo_commits_primary_vs_non", **internal_config)
        >> run_sql_update(query_name="github_commits_authorship_share2", **internal_config)
        >> run_sql_update(query_name="github2_user_voting_power", **devrank_config)
        >> run_sql_update(query_name="github2_repo_local_weighted_centrality", **devrank_config)
        >> run_sql_update(query_name="github2_user_local_weighted_centrality", **devrank_config)
        >> run_sql_update(query_name="github2_user_power_bars", **devrank_config)
        >> run_sql_update(query_name="github_user_power_bars_main", **serving_prod_config)
    )
