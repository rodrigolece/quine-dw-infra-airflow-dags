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

config = get_dag_config(__file__)
URL_CLOUD_RUN_K8S = "https://env-prod-dw-kube-administrator-zxnkewquuq-uw.a.run.app"


with models.DAG(
    "cloudrun_auth_token",
    schedule_interval="*/30 * * * *",  # every 30 mins
    start_date=days_ago(1),
    tags=["regular", "indefinite"],
) as dag:

    task_cloudrun_token = bash.BashOperator(
        task_id="get_gcloudrun_token",
        doc_md="Get an auth token for GCP Cloud Run (dw-kube-administrator)",
        bash_command=f'gcloud auth print-identity-token "--audiences={URL_CLOUD_RUN_K8S}"',
    )

    @task(task_id=f"store_cr_token", provide_context=True)
    def store_cr_token(**kwargs):
        cr_token = kwargs["ti"].xcom_pull(task_ids="get_gcloudrun_token")
        Variable.set("cr_auth_token", cr_token)

    task_cloudrun_token >> store_cr_token()
