# DAG that handles alerting about DAGs that take too long or too little to finish
#
# How it works:
#
# 0) get list of all (ignorable) problematic run ids in the last 30 days from XCOM
#    (we name this `tracked_tasks`)
# 1) get all tasks that took longer than last month's average + 15%
#   (avg without list of run_ids at 0)
# 2) for each task in 1), look in `tracked_tasks`.
#   2.0) If we don't have an entry in tracked_tasks, send email alert and add an entry
#   2.1) If we do have an entry:
#       2.1.0) if last_alerted_run_id is different from our run_id, send alert, replace
#             last_alerted_run_id with our run_id, update other fields
#       2.1.0) if it's the same run_id, send an alert if alert_sent_date > 24h. Otherwise, ignore
#             (so we don't spam for nothing)

import datetime
import json

from airflow import DAG
from airflow.models import TaskInstance
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils import timezone
from airflow.utils.session import provide_session
from airflow.utils.state import State
from airflow_utils.dag_configs import get_dag_config

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")

OWNER = "ML team"

# def get_too_fast_or_too_slow_dags():
#     # dag_ids = DagBag(include_examples=False).dag_ids
#     # script to get average task dag time in the last 30 days


sql_cmd = """
    SELECT * FROM (
        SELECT 
            dag_id, task_id, AVG(duration) AS avg_duration
        FROM task_instance 
        WHERE 
            start_date < (current_date - interval '30' day) 
            AND state = 'success' 
        GROUP BY "dag_id", "task_id"
    ) average_values
    INNER JOIN (
        SELECT dag_id, task_id, extract ('epoch' from (NOW() - start_date)) AS current_duration
        FROM task_instance
        WHERE state = 'running'
    ) current_values
    ON (average_values.dag_id = current_values.dag_id AND average_values.task_id = current_values.task_id)
    WHERE current_values.current_duration > 1.15 * average_values.avg_duration;
    """


tracked_tasks = {
    "[dag_id][task_id]": {
        "alert_sent_date": "",
        "last_alerted_run_id": "",
        "ignorable_run_ids_in_last_30_days": ["run_id0", "run_id1", "run_id2"]
    }
}

with DAG(
        dag_id=config["dag_name"],
        max_active_runs=1,
        start_date=datetime.datetime(2023, 3, 6),
        schedule_interval=None,
        default_args={
            "owner": OWNER,
            "retries": 0,
            "retry_delay": datetime.timedelta(minutes=10),
            "trigger_rule": "none_failed",
            "email_on_retry": False,
            "email_on_failure": True,
            "email": alert_email_recipients,
        },
        # schedule_interval="@daily"
) as dag:

    first = EmptyOperator(task_id="first")

    @provide_session
    def _fetch_too_fast_or_too_slow_tasks(session=None):
        tasks = session.execute(sql_cmd)
        for task in tasks:
            print(task)
        print('----')
        # print(json.dumps(tasks))

    fetch_too_fast_or_too_slow_tasks = PythonOperator(
        task_id="fetch_too_fast_or_too_slow_tasks",
        python_callable=_fetch_too_fast_or_too_slow_tasks
    )

    first >> fetch_too_fast_or_too_slow_tasks

# for dag in dags:
#     dag_id = dag["dag_id"]
#     dag_run_url = f"{airflow_server}/dags/{dag_id}/dagRuns?limit=100&state=success"
#     response = requests.get(dag_run_url, auth=auth)
#     dag_runs = response.json()["dag_runs"]
#     for dag_run in dag_runs:
#         execution_date = datetime.datetime.fromisoformat(dag_run['execution_date'])
#         end_date = datetime.datetime.fromisoformat(dag_run['end_date'])
#         duration = end_date - execution_date
#         duration_in_s = duration.total_seconds()
#         print(duration_in_s)


# def get_dag_subtasks():
#     "https://localhost:8080/api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances"

# for dag_id in dag_ids:
#     sql_cmd = f"""
#     """
#
#     # run sql_cmd
#
#     # "http://localhost:8080/api/v1/dags/{dag_id}/dagRuns?limit=100&state=success"
#     get_dag_subtasks()
