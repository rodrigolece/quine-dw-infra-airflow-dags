import datetime

import airflow

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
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
    repos_update = run_sql_update("serving_prod", "hacktoberfest_leaderboard_repos", config=config)

    # pylint: disable=expression-not-assigned
    (
        run_sql_update("_internal", "hacktoberfest_github_repos", config=config)
        >> (
            run_sql_update("serving_prod", "hacktoberfest_leaderboard_users", config=config),
            repos_update,
        )
    )

    (
        repos_update
        >> run_sql_update("serving_prod", "hacktoberfest_leaderboard_orgs", config=config)
    )
