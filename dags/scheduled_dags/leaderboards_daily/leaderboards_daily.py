import datetime

import airflow

from airflow_utils.bq_utils import run_sql_insert, run_sql_update
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args

config = get_dag_config_unsafe(__file__)

internal_config = {"dataset": "_internal", "config": config}
devrank_config = {"dataset": "devrank", "config": config}
serving_prod_config = {"dataset": "serving_prod", "config": config}


with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2024, 1, 29),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args=make_dag_args(config=config),
) as dag:
    # pylint: disable=expression-not-assigned
    (
        run_sql_insert(query_name="prs_scanned_for_devrank", **internal_config)
        >> run_sql_update(
            query_name="github_user_centrality_comparison", is_daily=True, **devrank_config
        )
        >> run_sql_update(query_name="devrank_user_leaderboards_extras", **internal_config)
        >> run_sql_update(query_name="devrank_quine_user_leaderboards_main", **serving_prod_config)
    )
