from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator

from airflow_utils.dag_configs import get_dag_config
from airflow_utils.emails import send_email
from airflow_utils.misc import make_sleep_task

config = get_dag_config(__file__)

alert_email_recipients = config["alert_emails_csv"].split(",")

with DAG(
    dag_id=config["dag_name"],
    schedule_interval=None,
    dagrun_timeout=timedelta(minutes=10),
    catchup=False,
    start_date=datetime(2023, 4, 3),
    default_args={
        "on_success_callback": None,
        "email_on_failure": True,
        "email_on_retry": True,
        "email": alert_email_recipients
    }
) as dag:

    email_success_task = send_email(
        recipients=alert_email_recipients,
        email_message=f'This is to inform you that {config["dag_name"]} executed successfully!',
        email_subject=f'🎊{config["dag_name"]} made it to the end🎊',
        subtitle="Great success",
        task_id_suffix="end_of_dag_success",
        trigger_rule="all_done"
    )
    (
        DummyOperator(task_id="task1")
        >> DummyOperator(task_id="task2")
        >> make_sleep_task(num_seconds=180)
        >> DummyOperator(task_id="task3")
        >> BashOperator(
            task_id="forced_fail",
            bash_command="exit 1"
            # on_failure_callback=_alarm,
        )
        >> email_success_task
    )
