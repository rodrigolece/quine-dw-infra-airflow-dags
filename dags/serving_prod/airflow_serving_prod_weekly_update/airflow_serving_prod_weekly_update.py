import datetime

import airflow

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args
from airflow_utils.misc import store_variable_current_time

config = get_dag_config_unsafe(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    start_date=datetime.datetime(2023, 2, 23),
    schedule_interval=None,
    default_args=make_dag_args(email=alert_email_recipients),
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
