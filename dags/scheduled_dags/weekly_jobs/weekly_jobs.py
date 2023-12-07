import datetime

import airflow

from airflow_utils.bq_utils import run_sql_proc
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args
from airflow_utils.misc import store_variable_current_time

config = get_dag_config_unsafe(__file__)


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    start_date=datetime.datetime(2023, 6, 7),
    schedule_interval=config["dag_schedule_interval"],
    default_args=make_dag_args(config=config),
) as dag:
    kwargs = {
        "dataset": "detail",
        "config": config,
    }
    (
        run_sql_proc(query_name="github_pr_text", **kwargs)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
