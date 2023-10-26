import datetime

from airflow_utils.misc import CR_PSK
from airflow_utils.skip_utils import skip_if_specified

import airflow
from airflow.operators import bash
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow_utils.dag_configs import get_dag_config
from airflow.models import Variable
from airflow_utils.misc import store_variable_current_time

config = get_dag_config(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

alert_email_recipients = config["alert_emails_csv"].split(",")
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False

_IX_SLEEP_TASKS = 0


def delete_job(recles_job_type):
    return SimpleHttpOperator(
        task_id=f"delete_recles_{recles_job_type}_job",
        doc_md="Delete a recles job. Depends on {job_type}.",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=f"/recles-job/delete/{recles_job_type}",
        method="GET",
        data={"psk": CR_PSK},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def make_sleep_task(num_seconds: int):
    global _IX_SLEEP_TASKS
    task = bash.BashOperator(
        task_id=f"delay_{_IX_SLEEP_TASKS}_{num_seconds}s", bash_command=f"sleep {num_seconds}s"
    )
    _IX_SLEEP_TASKS += 1
    return task


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(year=2023, month=9, day=21),
    # Should be coupled with recles' run schedule (see overall_dw_backfill and overall_dw_update)
    # The idea is to not have recles jobs run for more than 4 hrs
    # We have a delete-job step in recles too, at startup, to make sure that recles is never blocked,
    # should this dag fail/be skipped, etc
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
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
    (
        make_sleep_task(90)  # just so we have time to scramble/cancel if erroneously called
        >> delete_job(config["recles_small_job_name"])
        >> delete_job(config["recles_large_job_name"])
        >> store_variable_current_time(
            f"finished_dag_{config['dag_name_recles']}"
        )  # n.b. this is for the RECLES DAG, not this present DAG.
    )  # type: ignore
