import datetime
from typing import Optional

from airflow_utils.misc import CR_PSK
from airflow_utils.skip_utils import skip_if_specified

import airflow
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow_utils.dag_configs import get_dag_config
from airflow.models import Variable

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


# ============================ HTTP --> BQ SQL OPERATIONS ===============================


def run_sql_update(dataset: str, query_name: str, num_days_prior: Optional[int] = 7):
    return SimpleHttpOperator(
        task_id=f"cr_run_sql_{dataset}--{query_name}",
        doc_md=f"Run the script {dataset}--{query_name} within BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "query": query_name,
            "num_days_prior": num_days_prior,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
    )


# =======================================================================================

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
        "email": alert_email_recipients
    },
) as dag:

    (
        run_sql_update("serving_prod", "github_programming_commits_by_author")
        >> (
            run_sql_update("serving_prod", "github_language_aggregates_by_author"),
            run_sql_update("serving_prod", "github_topic_aggregates_by_author"),
            run_sql_update("serving_prod", "github_language_timeseries_by_author"),
            # [disabled until fix in bq - ops] run_sql_update("serving_prod", "github_language_timeseries_by_author_jsonify"),
            run_sql_update("serving_prod", "github_topic_timeseries_by_author"),
            # [disabled until fix in bq - ops] run_sql_update("serving_prod", "github_topic_timeseries_by_author_jsonify"),
        )
    )
