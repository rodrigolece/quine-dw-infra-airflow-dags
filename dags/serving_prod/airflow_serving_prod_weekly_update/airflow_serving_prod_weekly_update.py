import datetime

import airflow

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.skip_utils import skip_if_specified
from airflow_utils.misc import store_variable_current_time

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    start_date=datetime.datetime(2023, 2, 23),
    schedule_interval=None,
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
    # pylint: disable=expression-not-assigned
    (
        run_sql_update("serving_prod", "github_programming_commits_by_author", config=config)
        >> (
            run_sql_update("serving_prod", "github_language_aggregates_by_author", config=config),
            run_sql_update("serving_prod", "github_topic_aggregates_by_author", config=config),
            run_sql_update("serving_prod", "github_language_timeseries_by_author", config=config),
            run_sql_update(
                "serving_prod", "github_language_timeseries_by_author_jsonify", config=config
            ),
            run_sql_update("serving_prod", "github_topic_timeseries_by_author", config=config),
            run_sql_update(
                "serving_prod", "github_topic_timeseries_by_author_jsonify", config=config
            ),
        )
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
