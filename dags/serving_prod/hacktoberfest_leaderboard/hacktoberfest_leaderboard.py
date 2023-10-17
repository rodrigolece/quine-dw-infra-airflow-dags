import datetime

import airflow
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.models import Variable

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.skip_utils import skip_if_specified
from airflow_utils.misc import CR_PSK, store_variable_current_time

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


with airflow.DAG(
    config["dag_name"],
    catchup=config["dag_catchup"],
    start_date=datetime.datetime(2023, 9, 29),
    schedule_interval=config["dag_schedule_interval"],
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
    users_update = run_sql_update("serving_prod", "hacktoberfest_leaderboard_users", config=config)
    repos_update = run_sql_update("serving_prod", "hacktoberfest_leaderboard_repos", config=config)
    orgs_update = run_sql_update("serving_prod", "hacktoberfest_leaderboard_orgs", config=config)

    execute_workflow = SimpleHttpOperator(
        task_id="trigger-workflow_update-hacktoberfest-cache",
        doc_md="Trigger the workflow that updates the hacktoberfest cache.",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint="/execute-workflow",
        method="GET",
        data={
            "psk": CR_PSK,
            "location": "us-central1",
            "workflow_name": config["workflow_name"],
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
        trigger_rule="none_failed",
    )

    # pylint: disable=expression-not-assigned
    (
        run_sql_update("_internal", "hacktoberfest_github_repos", config=config)
        >> run_sql_update("_internal", "hacktoberfest_github_prs", config=config)
        >> (users_update, repos_update)
    )  # type: ignore

    # pylint: disable=pointless-statement
    (repos_update >> orgs_update)  # type: ignore

    (
        (orgs_update, users_update)
        >> execute_workflow
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
