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
SKIPPED_AS_SUCCESS = False  # Not used


# ============================ HTTP --> BQ SQL OPERATIONS ===============================


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    start_date=datetime.datetime(2023, 8, 22),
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
    kwargs = {
        "dataset": "recommend",
        "config": config,
    }
    (
        run_sql_update(query_name="repo_language_scores", **kwargs)
        >> run_sql_update(query_name="repo_topic_embeddings", **kwargs)
        >> run_sql_update(query_name="repo_dependencies", **kwargs)
        >> run_sql_update(query_name="repo_complexity_scores", **kwargs)
        >> run_sql_update(query_name="user_language_scores", **kwargs)
        >> run_sql_update(query_name="user_topic_embeddings", **kwargs)
        >> run_sql_update(query_name="user_dependencies", **kwargs)
        >> run_sql_update(query_name="user_complexity_scores", **kwargs)
        >> run_sql_update(query_name="quine_product_language_scores", **kwargs)
        >> run_sql_update(query_name="quine_product_topic_scores", **kwargs)
        >> run_sql_update(query_name="quine_product_dependency_scores", **kwargs)
        >> run_sql_update(query_name="quine_product_complexity_scores", **kwargs)
        >> run_sql_update(query_name="quine_product_main", **kwargs)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
