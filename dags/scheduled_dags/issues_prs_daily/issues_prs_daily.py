import datetime

import airflow

from airflow_utils.dag_configs import get_dag_config
from airflow_utils.skip_utils import skip_if_specified
from airflow_utils.misc import run_sub_dag, store_variable_current_time

# from airflow_utils.misc import CR_PSK, make_sleep_task

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)  # Not used


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    catchup=config["dag_catchup"],
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 3, 6),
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
    run_dag_issue_nodes = run_sub_dag(config["dag_name_gql_issue_node_ids"])
    run_dag_issue_metadata = run_sub_dag(config["dag_name_gql_issue_metadata"])
    run_dag_pr_metadata = run_sub_dag(config["dag_name_gql_pr_metadata"])

    (
        run_dag_issue_nodes
        >> (run_dag_issue_metadata, run_dag_pr_metadata)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
