import datetime

import airflow

from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args
from airflow_utils.misc import run_sub_dag, store_variable_current_time, run_sub_dag_v2
from airflow.models.baseoperator import chain

# from airflow_utils.misc import CR_PSK, make_sleep_task

config = get_dag_config_unsafe(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    catchup=config["dag_catchup"],
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 3, 6),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args=make_dag_args(email=alert_email_recipients),
) as dag:
    chain(
        run_sub_dag_v2(config["dag_name_gql_issue_node_ids"]),
        [
            run_sub_dag_v2(config["dag_name_gql_issue_metadata"]),
            run_sub_dag_v2(config["dag_name_gql_pr_metadata"]),
        ],
        store_variable_current_time(f"finished_dag_{config['dag_name']}"),
    )  # type: ignore
