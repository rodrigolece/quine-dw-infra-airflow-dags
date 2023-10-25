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
import time
from dataclasses import dataclass
from airflow.operators.python import BranchPythonOperator, get_current_context
from typing import List, Tuple, Literal, Optional
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.session import provide_session
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.emails import send_email

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")

PROBLEMATIC_TIS_VAR_NAME = "too_lazy_or_too_speedy_tis"
OWNER = "ML team"
one_day_in_seconds = 86400
TOO_SLOW_GIF = "https://i.giphy.com/media/LnKa2WLkd6eAM/giphy.gif"
TOO_FAST_GIF = "https://i.giphy.com/media/p26ylSePJM12g/giphy.gif"

@dataclass
class ProblematicTaskInstance:
    dag_id: str
    task_id: str
    run_id: str
    ignorable_run_ids_in_last_30_days: List[str]
    last_acknowledged_problematic_run_id: Optional[str]


@dataclass
class ProblematicTaskInstanceWithDurations(ProblematicTaskInstance):
    current_duration: int
    average_duration: int


# VALUES ('env_prod_issues_prs_daily', 'env_prod_subtask_gql_issue_node_ids', 'scheduled__2023-10-19T08:00:00+00:00'), ('env_prod_issues_prs_daily', 'env_prod_subtask_gql_issue_node_ids', 'scheduled__2023-10-19T08:00:00+00:00')
sql_cmd = """
    WITH ignorable_slow_ti AS (
        SELECT * FROM (
            VALUES ('env_prod_issues_prs_daily', 'env_prod_subtask_gql_issue_node_ids', 'scheduled__2023-10-19T08:00:00+00:00'), ('env_prod_issues_prs_daily', 'env_prod_subtask_gql_issue_node_ids', 'scheduled__2023-10-19T08:00:00+00:00')
        ) AS t ("dag_id", "task_id", "run_id")
    ),
    ignorable_fast_ti AS (
        SELECT * FROM (
            VALUES ('env_prod_issues_prs_daily', 'env_prod_subtask_gql_issue_node_ids', 'scheduled__2023-10-19T08:00:00+00:00'), ('env_prod_issues_prs_daily', 'env_prod_subtask_gql_issue_node_ids', 'scheduled__2023-10-19T08:00:00+00:00')
        ) AS t ("dag_id", "task_id", "run_id")
    )
    (SELECT 
        all_slow_tis.dag_id as dag_id,
        all_slow_tis.task_id AS task_id,
        all_slow_tis.run_id AS run_id,
        current_duration,
        avg_duration,
        all_slow_tis.state AS state,
        'too_slow' AS reason
    FROM (
        SELECT current_values.dag_id AS dag_id, current_values.task_id AS task_id, current_values.run_id AS run_id, current_duration, avg_duration, state FROM (
            SELECT 
                dag_id, task_id, AVG(duration) AS avg_duration
            FROM task_instance 
            WHERE 
                start_date < (current_date - interval '60' day) 
                AND state = 'success' 
            GROUP BY "dag_id", "task_id"
        ) average_values
        INNER JOIN (
            SELECT dag_id, task_id, run_id, extract ('epoch' from (NOW() - start_date)) AS current_duration, state
            FROM task_instance
            WHERE state = 'running'
        ) current_values
        ON (average_values.dag_id = current_values.dag_id AND average_values.task_id = current_values.task_id)
    ) all_slow_tis
    LEFT JOIN ignorable_slow_ti ON (
        all_slow_tis.dag_id = ignorable_slow_ti.dag_id 
        AND all_slow_tis.task_id = ignorable_slow_ti.task_id 
        AND all_slow_tis.run_id = ignorable_slow_ti.run_id
    ) WHERE ignorable_slow_ti.dag_id IS NULL AND current_duration > (1.2 * avg_duration))
    UNION (SELECT 
        all_fast_tis.dag_id as dag_id,
        all_fast_tis.task_id AS task_id,
        all_fast_tis.run_id AS run_id,
        current_duration,
        avg_duration,
        all_fast_tis.state AS state,
        'too_fast' AS reason
    FROM (
        SELECT current_values.dag_id AS dag_id, current_values.task_id AS task_id, current_values.run_id AS run_id, current_duration, avg_duration, state FROM (
            SELECT 
                dag_id, task_id, AVG(duration) AS avg_duration
            FROM task_instance
            WHERE 
                start_date < (current_date - interval '60' day) 
                AND state = 'success' 
            GROUP BY "dag_id", "task_id"
        ) average_values
        INNER JOIN (
            WITH tmp_subquery AS (
                SELECT 
                    dag_id, 
                    task_id, 
                    run_id, 
                    EXTRACT('epoch' FROM (NOW() - start_date)) AS current_duration, 
                    state,
                    ROW_NUMBER() OVER (PARTITION BY dag_id, task_id ORDER BY start_date DESC) AS rn
                    
                FROM task_instance
                WHERE state = 'success'
            ) SELECT *
            FROM tmp_subquery
            WHERE rn  = 1
        ) current_values
        ON (average_values.dag_id = current_values.dag_id AND average_values.task_id = current_values.task_id)
    ) all_fast_tis
    LEFT JOIN ignorable_fast_ti ON (
        all_fast_tis.dag_id = ignorable_fast_ti.dag_id 
        AND all_fast_tis.task_id = ignorable_fast_ti.task_id 
        AND all_fast_tis.run_id = ignorable_fast_ti.run_id
    ) WHERE ignorable_fast_ti.dag_id IS NULL AND current_duration < (0.8 * avg_duration));
    """
        # WHERE current_values.current_duration > 1.15 * average_values.avg_duration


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
            "email": None #alert_email_recipients,
        },
) as dag:
    def save_subsequent_dags_state(too_slow_state: dict, too_fast_state: dict):
        new_state = {
            "too_fast": too_fast_state,
            "too_slow": too_slow_state
        }
        print(f"Saving new state... {json.dumps(new_state)}")
        Variable.set(PROBLEMATIC_TIS_VAR_NAME, json.dumps(new_state))


    def get_previous_problematic_tasks(
            old_raw_storage: dict
    ) -> Tuple[List[ProblematicTaskInstance], List[ProblematicTaskInstance]]:
        previous_too_slow_tasks: List[ProblematicTaskInstance] = []
        previous_too_fast_tasks: List[ProblematicTaskInstance] = []
        print("Old raw storage:")
        print(json.dumps(old_raw_storage))
        if old_raw_storage is not None:
            for task_key in old_raw_storage["too_slow"].keys():
                previous_too_slow_tasks.append(ProblematicTaskInstance(
                    dag_id=task_key.split("#")[0],
                    task_id=task_key.split("#")[1],
                    run_id=old_raw_storage[task_key]["last_alerted_run_id"],
                    ignorable_run_ids_in_last_30_days=old_raw_storage[task_key][
                        "ignorable_run_ids_in_last_30_days"],
                    last_acknowledged_problematic_run_id=old_raw_storage[task_key][
                        "last_acknowledged_problematic_run_id"]
                ))
            for task_key in old_raw_storage["too_fast"].keys():
                previous_too_fast_tasks.append(ProblematicTaskInstance(
                    dag_id=task_key.split("#")[0],
                    task_id=task_key.split("#")[1],
                    run_id=old_raw_storage[task_key]["last_alerted_run_id"],
                    ignorable_run_ids_in_last_30_days=old_raw_storage[task_key][
                        "ignorable_run_ids_in_last_30_days"],
                    last_acknowledged_problematic_run_id=old_raw_storage[task_key][
                        "last_acknowledged_problematic_run_id"]
                ))

        return previous_too_slow_tasks, previous_too_fast_tasks


    def get_to_alert_problematic_tasks_and_new_state(
            old_storage: dict, new_problematic_task_instances: List[ProblematicTaskInstance]
    ) -> Tuple[List[ProblematicTaskInstance], dict]:
        too_slow_tasks: List[ProblematicTaskInstance] = []
        current_time = time.time()
        if old_storage is None:
            old_storage = {}
        for problematic_ti in new_problematic_task_instances:
            task_key = f"{problematic_ti.dag_id}#{problematic_ti.task_id}"
            if task_key in old_storage:
                if old_storage[task_key]["last_alerted_run_id"] == problematic_ti.run_id:
                    if (current_time - old_storage[task_key]["alert_sent_date"]) > one_day_in_seconds:
                        # we handle DAGs which had an error on *the same run id* here
                        # this means this task took longer than average +15% and has still been running
                        # for 24h, since we first triggered the alert

                        if "last_acknowledged_problematic_run_id" not in old_storage[task_key]:
                            old_storage[task_key]["last_acknowledged_problematic_run_id"] = None
                        too_slow_tasks.append(problematic_ti)
                        old_storage[task_key]["alert_sent_date"] = time.time()
                else:
                    # we handle DAGs which had problems before here. Current run_id is new, however
                    old_storage[task_key]["alert_sent_date"] = time.time()
                    old_storage[task_key]["last_alerted_run_id"] = problematic_ti.run_id
                    if "last_acknowledged_problematic_run_id" not in old_storage[task_key]:
                        old_storage[task_key]["last_acknowledged_problematic_run_id"] = None
                    # keep track of this run id, so we don't count it in when computing averages
                    old_storage[task_key]["ignorable_run_ids_in_last_30_days"].append(
                        problematic_ti.run_id)
                    too_slow_tasks.append(problematic_ti)
            else:
                # completely new problematic DAG here
                # send_alert(too_slow_text, problematic_ti)
                too_slow_tasks.append(problematic_ti)
                old_storage[task_key] = {
                    "alert_sent_date": current_time,
                    "last_alerted_run_id": problematic_ti.run_id,
                    "ignorable_run_ids_in_last_30_days": [problematic_ti.run_id],
                    "last_acknowledged_problematic_run_id": []
                }
                if "last_acknowledged_problematic_run_id" not in old_storage[task_key]:
                    old_storage[task_key]["last_acknowledged_problematic_run_id"] = None

            # send_alert(too_slow_text, problematic_ti))
            too_slow_tasks.append(problematic_ti)
        # TODO: remove TIs older than 60 days from old_storage

        # print(f"SENDING ALERT: {alert_text} for dag_id: {problematic_ti.dag_id}, "
        #       f"task_id: {problematic_ti.task_id}, "
        #       f"run_id: {problematic_ti.run_id}"
        #       )

        print(f"returning problematic tasks: {too_slow_tasks}")
        # It's actually the new storage new. Don't shoot (:
        return too_slow_tasks, old_storage

    def build_email_body(too_slow_tasks: List[ProblematicTaskInstanceWithDurations]) -> str:
        list_of_tasks_strs = []
        for task in too_slow_tasks:
            list_of_tasks_strs.append(f"""
<h3>{task.task_id}</h3>
<div>
    <br>👉DAG: <a href="{{ conf.get('webserver', 'BASE_URL') }}/dags/{task.dag_id}/grid">Link</a>👈
    <br>⏱️ Average execution time in last 60 days: {task.average_duration}s
    <br>⏱️ Current execution time: {task.current_duration}s
    <br>🪪 Run id: {task.run_id}
</div>
""")
        return '\n\n'.join(list_of_tasks_strs)

    def build_ignorable_tasks_sql_values_str(
            too_slow_tasks: List[ProblematicTaskInstance],
            too_fast_tasks: List[ProblematicTaskInstance]
    ) -> Tuple[str, str]:
        too_slow_partial_strs = []
        too_slow_sql_str = "(NULL, NULL, NULL)"
        too_fast_partial_strs = []
        too_fast_sql_str = "(NULL, NULL, NULL)"
        if len(too_slow_tasks) > 0:
            for task in too_slow_tasks:
                too_slow_partial_strs.append(
                    f"('{task.dag_id}', '{task.task_id}', '{task.run_id}')")
            too_slow_sql_str = ", ".join(too_slow_partial_strs)
        if len(too_fast_tasks) > 0:
            for task in too_fast_tasks:
                too_fast_partial_strs.append(
                    f"('{task.dag_id}', '{task.task_id}', '{task.run_id}')")

            too_fast_sql_str = ", ".join(too_fast_partial_strs)
        return too_slow_sql_str, too_fast_sql_str


    # @task(task_id=f"store_cr_tokens", provide_context=True)
    # def store_tokens(**kwargs):
    #     dw_admin_token = kwargs["ti"].xcom_pull(task_ids="get_gcloudrun_dw_admin_token")


    @provide_session
    def _fetch_too_fast_or_too_slow_tasks(session=None, **kwargs):
        print("Getting previous problematic tasks and raw storage...")
        raw_storage_str = Variable.get(PROBLEMATIC_TIS_VAR_NAME, None)
        if raw_storage_str is not None:
            old_raw_storage = json.loads(raw_storage_str)
        else:
            old_raw_storage = {
                "too_fast": {},
                "too_slow": {}
            }
        too_slow_ignorable_tasks, too_fast_ignorable_tasks = get_previous_problematic_tasks(old_raw_storage)
        # we ignore these when we build the average execution time statistic
        print("Getting list of lazy dags...")
        print(f"Ignorable too slow tasks: {too_slow_ignorable_tasks}")
        print(f"Ignorable too fast tasks: {too_fast_ignorable_tasks}")
        # TODO: format with ignorable_slow_tasks and ignorable_fast_tasks
        slow_tasks_sql_str, fast_tasks_sql_str = build_ignorable_tasks_sql_values_str(
            too_slow_tasks=too_slow_ignorable_tasks,
            too_fast_tasks=too_fast_ignorable_tasks
        )
        sql_query = sql_cmd.format(
            too_slow_ignorable_tasks=slow_tasks_sql_str,
            too_fast_ignorable_tasks=fast_tasks_sql_str
        )

        print(f"Raw sql query: {sql_query}")

        raw_new_problematic_tasks = session.execute(sql_query)

        new_too_slow_task_instances = []
        new_too_fast_task_instances = []
        print("Fetching list of all problematic tasks from DB.")
        for task in raw_new_problematic_tasks:
            print(task)
            problematic_task_instance = ProblematicTaskInstanceWithDurations(
                dag_id=task[0],
                task_id=task[1],
                run_id=task[2],
                average_duration=task[3],
                current_duration=task[4],
                # we don't know these yet
                ignorable_run_ids_in_last_30_days=[],
                last_acknowledged_problematic_run_id=None
            )
            if task[6] == "too_slow":
                new_too_slow_task_instances.append(problematic_task_instance)
            elif task[6] == "too_fast":
                new_too_fast_task_instances.append(problematic_task_instance)
            else:
                raise ValueError("Cannot categorize problematic task instance. Expected type "+
                                 "'too_fast' or 'too_slow'. Got: '" + task[6] + "'")

        print("Sending alerts and storing problematic task instances states...")
        to_alert_slow_tasks, too_slow_state = get_to_alert_problematic_tasks_and_new_state(
            old_raw_storage["too_slow"], new_too_slow_task_instances
        )
        to_alert_fast_tasks, too_fast_state = get_to_alert_problematic_tasks_and_new_state(
            old_raw_storage["too_fast"], new_too_fast_task_instances
        )

        save_subsequent_dags_state(too_slow_state=too_slow_state, too_fast_state=too_fast_state)

        too_slow_tasks_dict_list = list(map(lambda a: a.__dict__, to_alert_slow_tasks))
        too_fast_tasks_dict_list = list(map(lambda a: a.__dict__, to_alert_fast_tasks))

        # make the list of problematic tasks available to subsequent (send email) tasks
        kwargs['ti'].xcom_push(
            key="execution_supervisor_too_slow_tasks",
            value=json.dumps(too_slow_tasks_dict_list)
        )

        kwargs['ti'].xcom_push(
            key="execution_supervisor_too_fast_tasks",
            value=json.dumps(too_fast_tasks_dict_list)
        )

        print("Aight, I'm out.")

    fetch_too_fast_or_too_slow_tasks = PythonOperator(
        task_id="fetch_too_fast_or_too_slow_tasks",
        python_callable=_fetch_too_fast_or_too_slow_tasks,
        provide_context=True
    )

    # ti.xcom_push(key="problematic_tasks", value=json.dumps(to_alert_problematic_tasks))
    # problematic_tasks_str = "{{ task_instance.xcom_pull(key='execution_supervisor_problematic_tasks') }}"

    # task_instance = get_current_context()["task_instance"]
    # problematic_tasks_str = task_instance.xcom_pull(key="execution_supervisor_problematic_tasks")
    #
    # print(f"problematic_tasks_str: {problematic_tasks_str}")
    # # ti.xcom_push(key="execution_supervisor_problematic_tasks",
    # #              value=json.dumps(to_alert_problematic_tasks))

    @task(task_id=f"send_too_slow_email")
    def send_too_slow_email():
        task_instance = get_current_context()["task_instance"]
        too_slow_tasks_str = task_instance.xcom_pull(key="execution_supervisor_too_slow_tasks")
        too_fast_tasks_str = task_instance.xcom_pull(key="execution_supervisor_too_fast_tasks")
        too_slow_tasks: List[ProblematicTaskInstanceWithDurations] = []
        too_fast_tasks: List[ProblematicTaskInstanceWithDurations] = []
        too_slow_tasks_raw = json.loads(too_slow_tasks_str)
        too_fast_tasks_raw = json.loads(too_fast_tasks_str)

        for tst in too_slow_tasks_raw:
            problematic_task = ProblematicTaskInstanceWithDurations(**tst)
            too_slow_tasks.append(problematic_task)

        for tft in too_fast_tasks_raw:
            problematic_task = ProblematicTaskInstanceWithDurations(**tft)
            too_fast_tasks.append(problematic_task)

        print(f"too_slow_tasks: {too_slow_tasks}")
        print(f"too_fast_tasks: {too_fast_tasks}")

        if len(too_slow_tasks) > 0:
            send_email(
            # # recipients="dw-suboptimal-news-aaaajf2ppypwkq4lgvdnyzprbu@quine-sh.slack.com",
                recipients="tudor@quine.sh",
                email_message=build_email_body(too_slow_tasks=too_slow_tasks),
                email_subject=f'🐌 DAG tasks too slow',
                title="Today in DW's Airflow suboptimal news:",
                subtitle="🐌 Some DAG tasks are too slow",
                task_id_suffix="dags_too_slow",
                gif_url=TOO_SLOW_GIF
            ).execute(dict())

        if len(too_fast_tasks) > 0:
            send_email(
            # # recipients="dw-suboptimal-news-aaaajf2ppypwkq4lgvdnyzprbu@quine-sh.slack.com",
                recipients="tudor@quine.sh",
                email_message=build_email_body(too_slow_tasks=too_fast_tasks),
                email_subject=f'🤨 DAG tasks suspiciously fast',
                title="Today in DW's Airflow suboptimal news:",
                subtitle="🤨 DAG tasks suspiciously fast",
                task_id_suffix="dags_too_fast",
                gif_url=TOO_FAST_GIF
            ).execute(dict())
    #
    # send_too_slow_dags_email = send_email(
    #     # recipients="dw-suboptimal-news-aaaajf2ppypwkq4lgvdnyzprbu@quine-sh.slack.com",
    #     recipients="tudor@quine.sh",
    #     email_message=build_email_body(too_slow_tasks=too_slow_tasks),
    #     email_subject=f'🐌 DAG tasks too slow',
    #     title="Today in DW's Airflow suboptimal news:",
    #     subtitle="🐌 Some DAG tasks are too slow",
    #     task_id_suffix="dags_too_slow",
    #     gif_url=TOO_SLOW_GIF
    # )

    # send_too_fast_dags_email = send_email(
    #     recipients="dw-suboptimal-news-aaaajf2ppypwkq4lgvdnyzprbu@quine-sh.slack.com",
    #     email_message=build_email_body(),
    #     email_subject=f'🤨 DAG tasks too fast',
    #     title="Today in DW's Airflow suboptimal news:",
    #     subtitle="🤨 Some DAG tasks are suspiciously fast",
    #     task_id_suffix="dags_too_slow",
    #     gif_url=TOO_FAST_GIF
    # )

    fetch_too_fast_or_too_slow_tasks >> send_too_slow_email()
