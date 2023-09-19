"""
Used to regenerate the CloudRun auth token every 30 minutes for all other tasks.

DO NOT DELETE! :)
"""

from airflow import models
from airflow.decorators import task
from airflow.models.variable import Variable
from airflow.operators import bash
from airflow.utils.dates import days_ago
from airflow_utils.dag_configs import get_dag_config
from airflow.models import Variable
from airflow.hooks.base_hook import BaseHook  # type: ignore

config = get_dag_config(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

alert_email_recipients = config["alert_emails_csv"].split(",")

with models.DAG(
    config["dag_name"],
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=config["dag_schedule_interval"],  # every 30 mins
    start_date=days_ago(1),
    tags=["regular", "indefinite"],
    default_args={
        "email_on_retry": False,
        "email_on_failure": True,
        "email": alert_email_recipients,
    },
) as dag:
    task_dw_admin_token = bash.BashOperator(
        task_id="get_gcloudrun_dw_admin_token",
        doc_md="Get an auth token for GCP Cloud Run (dw-kube-administrator)",
        bash_command=f'gcloud auth print-identity-token "--audiences={BaseHook.get_connection(config["cloudrun_dw_admin_http_conn_id"]).host}"',
    )

    task_dw_sql_token = bash.BashOperator(
        task_id="get_gcloudrun_dw_sql_token",
        doc_md="Get an auth token for GCP Cloud Run (dw-bigquery-ops)",
        bash_command=f'gcloud auth print-identity-token "--audiences={BaseHook.get_connection(config["cloudrun_dw_sql_http_conn_id"]).host}"',
    )

    @task(task_id=f"store_cr_tokens", provide_context=True)
    def store_tokens(**kwargs):
        dw_admin_token = kwargs["ti"].xcom_pull(task_ids="get_gcloudrun_dw_admin_token")
        dw_sql_token = kwargs["ti"].xcom_pull(task_ids="get_gcloudrun_dw_sql_token")
        Variable.set(config["cloudrun_dw_admin_token_key_name"], dw_admin_token)
        Variable.set(config["cloudrun_dw_sql_token_key_name"], dw_sql_token)

    task_dw_admin_token >> task_dw_sql_token >> store_tokens()  # type: ignore
