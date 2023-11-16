# EXAMPLE payload when running this manually:
{
   "too_fast":[
        {
            "dag_id":"my_dag_id",
            "task_id":"fast_recles_that_works_all_the_time",
            "run_id":"manual-2023-11-12-08:03:05T432"
        }, {
            "dag_id":"env_dev_devrank_job_languages_topics",
            "task_id":"await_devrank_job_queue_finish",
            "run_id":"woopboop__2023-11-05T11:05:18.966711+00:000"
        }
   ],
   "too_slow":[
        {
            "dag_id": "my_slow_dag_id",
            "task_id": "slow_recles_that_works_all_the_time",
            "run_id": "manual-2022-12-11-08:03:05T432"
        }, {
             "dag_id":"my_slow_dag_id",
             "task_id":"slow_recles_that_works_all_the_time",
             "run_id":"nonmanual-2023-12-11-08:03:05T432"
       }
   ]
}

import datetime
import time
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

with DAG(
        dag_id=config["dag_name"],
        max_active_runs=1,
        start_date=datetime.datetime(2023, 10, 25),
        # only run this in prod
        schedule_interval=None,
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
    def add_ignorable_run_id_and_date_to_ti_storage_dict(
            ti_storage_dict: dict, ignorable_run_ids_in_last_60_days: List[str]
    ):
        new_run_id_and_dates = []
        for possibly_new_run_id in ignorable_run_ids_in_last_60_days:
            previously_present = False
            for ignorable_run_id_and_date in ti_storage_dict["ignorable_run_id_and_date_in_last_60_days"]:
                if possibly_new_run_id == ignorable_run_id_and_date["run_id"]:
                    ignorable_run_id_and_date["alert_muted"] = True
                    previously_present = True
                    break
            if not previously_present:
                new_run_id_and_dates.append({
                    "run_id": possibly_new_run_id,
                    "run_date": time.time(),
                    "alert_muted": True
                })
        ti_storage_dict["ignorable_run_id_and_date_in_last_60_days"] = \
            ti_storage_dict["ignorable_run_id_and_date_in_last_60_days"] + new_run_id_and_dates


    def add_problematic_task_instance_to_storage_sub_dict(
            problematic_ti: BaseProblematicTaskInstance,
            storage_sub_dict: dict
    ) -> dict:
        dag_task_key = f"{problematic_ti.dag_id}#{problematic_ti.task_id}"

        if dag_task_key in storage_sub_dict:
            print("before:")
            print(dag_task_key)
            print(storage_sub_dict[dag_task_key])
            print(problematic_ti.ignorable_run_ids_in_last_60_days)
            add_ignorable_run_id_and_date_to_ti_storage_dict(
                ti_storage_dict=storage_sub_dict[dag_task_key],
                ignorable_run_ids_in_last_60_days=problematic_ti.ignorable_run_ids_in_last_60_days
            )
            print("after:")
            print(storage_sub_dict[dag_task_key])
            print(problematic_ti.ignorable_run_ids_in_last_60_days)
        else:
            storage_sub_dict[dag_task_key] = {
                "last_alerted_run_id": problematic_ti.run_id,
                "alert_sent_date": time.time(), # actually mock. this will be ignored, since the same run_id is also present below, in ignorable_run_id_and_date_in_last_60_days
                "last_acknowledged_problematic_run_id": problematic_ti.run_id,
                "ignorable_run_id_and_date_in_last_60_days": problematic_ti.ignorable_run_ids_in_last_60_days
            }
        return storage_sub_dict

    def context_params_to_ignorable_base_problematic_task_instances(params: dict) -> Tuple[
        List[BaseProblematicTaskInstance],
        List[BaseProblematicTaskInstance]
    ]:
        new_too_slow_tasks: List[BaseProblematicTaskInstance] = []
        new_too_fast_tasks: List[BaseProblematicTaskInstance] = []

        for too_slow_task_dict in params["too_slow"]:
            new_too_slow_tasks.append(BaseProblematicTaskInstance(
                dag_id=too_slow_task_dict["dag_id"],
                task_id=too_slow_task_dict["task_id"],
                run_id=too_slow_task_dict["run_id"],
                ignorable_run_ids_in_last_60_days=[too_slow_task_dict["run_id"]],
                last_acknowledged_problematic_run_id=None
            ))
        for too_fast_task_dict in params["too_fast"]:
            new_too_fast_tasks.append(BaseProblematicTaskInstance(
                dag_id=too_fast_task_dict["dag_id"],
                task_id=too_fast_task_dict["task_id"],
                run_id=too_fast_task_dict["run_id"],
                ignorable_run_ids_in_last_60_days=[too_fast_task_dict["run_id"]],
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
                if new_task.run_id not in prev_ignorable_run_ids:
                    prev_task.ignorable_run_ids_in_last_60_days.append(new_task.run_id)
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

    def main(**context):
        conf = context["dag_run"].conf or {}
        new_too_slow_tasks, new_too_fast_tasks = context_params_to_ignorable_base_problematic_task_instances(
            conf
        )
        print("new_too_slow_tasks:")
        print(new_too_slow_tasks)
        print("new_too_fast_tasks:")
        print(new_too_fast_tasks)

        raw_storage_str = Variable.get(PROBLEMATIC_TIS_VAR_NAME, None)
        prev_raw_storage = {
            "too_fast": {},
            "too_slow": {}
        }
        if raw_storage_str is not None:
            prev_raw_storage = json.loads(raw_storage_str)
        prev_too_slow_tasks, prev_too_fast_tasks = get_previous_problematic_tasks(
            old_raw_storage=prev_raw_storage
        )
        print("prev_too_slow_tasks:")
        print(prev_too_slow_tasks)
        print("prev_too_fast_tasks:")
        print(prev_too_fast_tasks)

        add_ignorable_tasks_to_prev_tasks(
            prev_too_slow_task_instances=prev_too_slow_tasks,
            prev_too_fast_task_instances=prev_too_fast_tasks,
            new_too_slow_task_instances=new_too_slow_tasks,
            new_too_fast_task_instances=new_too_fast_tasks
        )

        print('0000000000000000')
        print("prev_too_slow_tasks:")
        print(prev_too_slow_tasks)
        print("prev_too_fast_tasks:")
        print(prev_too_fast_tasks)

        for too_slow_task in prev_too_slow_tasks:
            add_problematic_task_instance_to_storage_sub_dict(
                problematic_ti=too_slow_task, storage_sub_dict=prev_raw_storage["too_slow"])

        for too_fast_task in prev_too_fast_tasks:
            add_problematic_task_instance_to_storage_sub_dict(
                problematic_ti=too_fast_task, storage_sub_dict=prev_raw_storage["too_fast"])

        print("AAAAAAAAAAAAAAAAAAAA")
        print(prev_raw_storage)
    PythonOperator(task_id="main", python_callable=main)
