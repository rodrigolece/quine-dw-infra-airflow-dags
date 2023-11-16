import datetime
import json
from typing import List, Tuple
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

from airflow_utils.dag_configs import get_dag_config

from airflow_utils.execution_supervisor import get_previous_problematic_tasks, \
    BaseProblematicTaskInstance

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")

PROBLEMATIC_TIS_VAR_NAME = "too_lazy_or_too_speedy_tis"
OWNER = "ML team"
one_day_in_seconds = 86400
TOO_SLOW_GIF = "https://i.giphy.com/media/LnKa2WLkd6eAM/giphy.gif"
TOO_FAST_GIF = "https://i.giphy.com/media/p26ylSePJM12g/giphy.gif"

with DAG(
        dag_id=config["dag_name"],
        max_active_runs=1,
        start_date=datetime.datetime(2023, 10, 25),
        # only run this in prod
        schedule_ineterval=None,
        default_args={
            "owner": OWNER,
            "retries": 0,
            "retry_delay": datetime.timedelta(minutes=10),
            "trigger_rule": "none_failed",
            "email_on_retry": False,
            "email_on_failure": True,
            "email": "", # alert_email_recipients,
        },
) as dag:
    def do_stuff(**context):
        conf = context["dag_run"].conf or {}
        print('too slow:')
        print(context["too_slow"])
        print('too fast:')
        print(context["too_fast"])
        print('000000')
        print('too slow:')
        print(conf.get("too_slow", []))
        print('too fast:')
        print(conf.get("too_fast", []))
        # print('too slow:')
        # print(context["too_slow"])
        # print('too fast:')
        # print(context["too_fast"])

    PythonOperator(task_id="do_stuff", python_callable=do_stuff)

    def context_params_to_base_problematic_task_instances(params: dict):
        new_too_slow_tasks: List[BaseProblematicTaskInstance] = []
        new_too_fast_tasks: List[BaseProblematicTaskInstance] = []

        for too_slow_task_dict in params["too_slow"]:
            new_too_slow_tasks.append(BaseProblematicTaskInstance(
                dag_id=too_slow_task_dict["dag_id"],
                task_id=too_slow_task_dict["task_id"],
                run_id=too_slow_task_dict["run_id"],
                ignorable_run_ids_in_last_60_days=[],
                last_acknowledged_problematic_run_id=None
            ))
        for too_fast_task_dict in params["too_fast"]:
            new_too_fast_tasks.append(BaseProblematicTaskInstance(
                dag_id=too_fast_task_dict["dag_id"],
                task_id=too_fast_task_dict["task_id"],
                run_id=too_fast_task_dict["run_id"],
                ignorable_run_ids_in_last_60_days=[],
                last_acknowledged_problematic_run_id=None
            ))

        return new_too_slow_tasks, new_too_fast_tasks

    def save_subsequent_dags_state(too_slow_state: dict, too_fast_state: dict):
        new_state = {
            "too_fast": too_fast_state,
            "too_slow": too_slow_state
        }
        print(f"Saving new state... {json.dumps(new_state)}")
        Variable.set(PROBLEMATIC_TIS_VAR_NAME, json.dumps(new_state))


    def get_old_ignorable_tasks() -> Tuple[
        List[BaseProblematicTaskInstance],
        List[BaseProblematicTaskInstance]
    ]:
        raw_storage_str = Variable.get(PROBLEMATIC_TIS_VAR_NAME, None)
        if raw_storage_str is not None:
            old_raw_storage = json.loads(raw_storage_str)
        else:
            old_raw_storage = {
                "too_fast": {},
                "too_slow": {}
            }
        return get_previous_problematic_tasks(
            old_raw_storage=old_raw_storage
        )

    def add_new_task_to_ignorable_tasks(
            new_task: BaseProblematicTaskInstance,
            prev_tasks: List[BaseProblematicTaskInstance]
    ) -> None:
        new_task_added_to_ignore_list = False
        for prev_task in prev_tasks:
            if prev_task.dag_id == new_task.dag_id and prev_task.task_id == new_task.task_id:
                # if we had a previous run of this same task fail, add the new run id to the list
                # of the task's ignorable run ids, if it's not already present
                prev_ignorable_run_ids = prev_task.ignorable_run_ids_in_last_60_days + [prev_task.run_id]
                if not new_task.run_id in prev_ignorable_run_ids:
                    prev_ignorable_run_ids.append(new_task.run_id)
                    new_task_added_to_ignore_list = True
                    # no need to check for other entries, if we already found one
                    break
        if not new_task_added_to_ignore_list:
            # if we didn't have a previous run of this same task fail, add a new entry for it
            prev_tasks.append(new_task)

    def add_ignorable_tasks_to_prev_tasks(
        prev_too_slow_task_instances: List[BaseProblematicTaskInstance],
        prev_too_fast_task_instances: List[BaseProblematicTaskInstance],
        new_too_slow_task_instances: List[BaseProblematicTaskInstance],
        new_too_fast_task_instances: List[BaseProblematicTaskInstance]
    ) -> None:
        for new_too_slow_task_instance in new_too_slow_task_instances:
            add_new_task_to_ignorable_tasks(
                new_too_slow_task_instance, prev_too_slow_task_instances
            )
        for new_too_fast_task_instance in new_too_fast_task_instances:
            add_new_task_to_ignorable_tasks(
                new_too_fast_task_instance, prev_too_fast_task_instances
            )


