# DAG that handles alerting about DAGs that take too long or too little to finish
#
# How it works:
#
# 0) get list of all (ignorable) problematic run ids in the last 60 days from Airflow variables
#    (we name this `too_lazy_or_too_speedy_tis`)
# 1) get all tasks that took less or more than last month's average +- 20%
#   (avg is computed while excluding list of run_ids at 0)
# 2) for each task in 1), look in `too_lazy_or_too_speedy_tis`.
#   2.0) If we don't have an entry in too_lazy_or_too_speedy_tis, send email alert and add an entry
#   2.1) If we do have an entry:
#       2.1.0) if last_alerted_run_id is different from our run_id, send alert, replace
#             last_alerted_run_id with our run_id, update other fields
#       2.1.1) if it's the same run_id, send an alert if alert_sent_date > 24h. Otherwise, ignore
#             (so we don't spam for nothing)
#       2.1.3) If an email needs to be sent, add this run_id and its date to `ignorable_run_id_and_date_in_last_60_days`
#       2.1.4) Remove any entry that's older than 60 days from `ignorable_run_id_and_date_in_last_60_days`

import datetime
import json
import time
from dataclasses import dataclass
from airflow.operators.python import get_current_context
from typing import List, Tuple, Optional, Any, Literal
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.session import provide_session
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.emails import send_email
from dateutil import parser

from airflow_utils.execution_supervisor import BaseProblematicTaskInstance, \
    get_previous_problematic_tasks, MutedProblematicTaskInstance, \
    ProblematicTaskInstanceWithDurations, ProblematicTaskInstanceMuteRule

config = get_dag_config(__file__)
alert_email_recipients = config["alert_emails_csv"].split(",")

PROBLEMATIC_TIS_VAR_NAME = "too_lazy_or_too_speedy_tis"
OWNER = "ML team"
one_day_in_seconds = 86400
TOO_SLOW_GIF = "https://i.giphy.com/media/LnKa2WLkd6eAM/giphy.gif"
TOO_FAST_GIF = "https://i.giphy.com/media/p26ylSePJM12g/giphy.gif"


sql_cmd_average_and_current_durations_still_running = """
WITH previous_problematic_tis AS (
        SELECT * FROM (
            VALUES {ignorable_slow_tis}
        ) AS t ("dag_id", "task_id", "run_id")
    ),
last_60_days_valid_tis AS (
  SELECT * FROM task_instance ti
    WHERE start_date > (current_date - interval '60' day)
    AND state = 'success'
    AND NOT EXISTS (
        SELECT 1 FROM previous_problematic_tis ist WHERE ti.dag_id = ist.dag_id AND ti.task_id = ist.task_id AND ti.run_id = ist.run_id
    )
    AND task_id='await_gql_repo_dependencies_queue_finish'
),
aggregate_values AS (
    SELECT
        dag_id,
        task_id,
        AVG(duration) AS avg_duration,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY duration) as median_duration
    FROM last_60_days_valid_tis
    GROUP BY "dag_id", "task_id"
),
last_run_values AS (
    SELECT dag_id, task_id, run_id, state, "operator", extract ('epoch' from (NOW() - start_date)) AS current_duration
    FROM task_instance
    WHERE state = 'running'
)
SELECT
    last_run_values.dag_id as dag_id,
    last_run_values.task_id AS task_id,
    last_run_values.run_id as run_id,
    last_run_values.current_duration as current_duration,
    CASE WHEN aggregate_values.avg_duration IS NULL THEN last_run_values.current_duration ELSE aggregate_values.avg_duration END AS avg_duration,
    CASE WHEN aggregate_values.median_duration IS NULL THEN last_run_values.current_duration ELSE aggregate_values.median_duration END AS median_duration
FROM
last_run_values
  LEFT JOIN aggregate_values ON (
    aggregate_values.dag_id = last_run_values.dag_id
    AND aggregate_values.task_id = last_run_values.task_id
);
"""

sql_cmd_average_and_last_duration_finished_running = """
WITH previous_problematic_tis AS (
        SELECT * FROM (
            VALUES {ignorable_fast_tis}
        ) AS t ("dag_id", "task_id", "run_id")
    ),
last_60_days_valid_tis AS (
  SELECT * FROM task_instance ti
    WHERE start_date > (current_date - interval '60' day)
    AND state = 'success'
    AND NOT EXISTS (
        SELECT 1 FROM previous_problematic_tis ist WHERE ti.dag_id = ist.dag_id AND ti.task_id = ist.task_id AND ti.run_id = ist.run_id
    )
),
aggregate_values AS (
    SELECT
        dag_id,
        task_id,
        AVG(duration) AS avg_duration,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY duration) as median_duration
    FROM last_60_days_valid_tis
    GROUP BY "dag_id", "task_id"
),
last_run_values AS (
  WITH tmp_subquery AS (
    SELECT
        dag_id,
        task_id,
        run_id,
        state,
        duration as current_duration,
        ROW_NUMBER() OVER (PARTITION BY dag_id, task_id ORDER BY start_date DESC) AS rn
    FROM last_60_days_valid_tis
    WHERE state = 'success'
  ) SELECT *
  FROM tmp_subquery
  WHERE rn  = 1
)
SELECT
    aggregate_values.dag_id as dag_id,
    aggregate_values.task_id AS task_id,
    last_run_values.run_id as run_id,
    last_run_values.current_duration as current_duration,
    aggregate_values.avg_duration,
    aggregate_values.median_duration
FROM
aggregate_values
  LEFT JOIN last_run_values ON (
    aggregate_values.dag_id = last_run_values.dag_id
    AND aggregate_values.task_id = last_run_values.task_id
);
"""

# Get a list of all previous rescheduled runs
# - the final list includes a median and an average execution time
# - both the final list, the mean and average values DO NOT include past task instances that had problems
# - only includes runs in the past 60 days
sql_cmd_rescheduled_tasks = """
WITH previous_problematic_tis AS (
    SELECT * FROM (
        VALUES {previous_problematic_runs}
    ) AS t ("dag_id", "task_id", "run_id")
),
valid_rescheduled_tis AS (
    SELECT
        task_instance.dag_id,
        task_instance.task_id,
        task_instance.run_id,
        EXTRACT('epoch' FROM (
            (CASE WHEN task_instance.end_date IS NULL THEN NOW() ELSE task_instance.end_date END) - rescheduled_tis.min_start_date)
        ) AS current_duration,
        state,
        min_start_date
    FROM (
        SELECT dag_id, task_id, run_id, MIN(start_date) as min_start_date
        FROM task_reschedule tr
        WHERE start_date > (current_date - interval '60' day)
            AND NOT EXISTS (
                SELECT 1 FROM previous_problematic_tis ist WHERE tr.dag_id = ist.dag_id AND tr.task_id = ist.task_id AND tr.run_id = ist.run_id
            )
        GROUP BY dag_id, task_id, run_id
    ) rescheduled_tis
    JOIN task_instance
    ON (rescheduled_tis.dag_id = task_instance.dag_id AND rescheduled_tis.task_id = task_instance.task_id AND rescheduled_tis.run_id = task_instance.run_id)
),
aggregate_values AS (
    SELECT
        dag_id,
        task_id,
        AVG(current_duration) AS avg_duration,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY current_duration) as median_duration
    FROM valid_rescheduled_tis
    GROUP BY "dag_id", "task_id"
)
SELECT
    valid_rescheduled_tis.dag_id as dag_id,
    valid_rescheduled_tis.task_id as task_id,
    valid_rescheduled_tis.run_id as run_id,
    valid_rescheduled_tis.current_duration as current_duration,
    aggregate_values.avg_duration as avg_duration,
    aggregate_values.median_duration as median_duration,
    valid_rescheduled_tis.min_start_date as min_start_date
FROM valid_rescheduled_tis 
LEFT JOIN aggregate_values
ON (aggregate_values.dag_id = valid_rescheduled_tis.dag_id AND aggregate_values.task_id = valid_rescheduled_tis.task_id) ORDER BY valid_rescheduled_tis.min_start_date DESC;
"""
        # WHERE current_values.current_duration > 1.15 * average_values.avg_duration

def mute_rule_await_gcs_to_bt_queue(
    current_duration: float,
    average_duration: float,
    median_duration: float,
    all_past_scheduled_runs: List[ProblematicTaskInstanceWithDurations]
) -> bool:
    # the median duration is either ~25 min or ~1hr:53 min, depending on the day it runs
    # this method mutes the alert if the previous run took closer to

    # get a list of previous runs. Note: all_past_scheduled_runs already comes ordered DESC by
    # min(start_date) (grouped by dag_id, task_id, run_id)
    past_runs = list(filter(
        lambda x: x.dag_id == "env_prod_fast_serve_update_daily" and x.task_id == "await_gcs_to_bt_queue_finish",
        all_past_scheduled_runs
    ))

    # take the previous run if exists
    previous_run = None
    if len(past_runs) >= 1:
        previous_run = past_runs[1]
    if previous_run is None:
        # can't apply rule, since we don't have a prev run; therefore, the mute rule should not apply
        return False

    in_seconds_25_min = 25 * 60
    in_seconds_1_hr_53_min = (60 * 60) + (53 * 60)
    prev_is_around_25_min = previous_run.current_duration < (1.2 * in_seconds_25_min)
    prev_is_around_1hr_53min = previous_run.current_duration > (0.8 * in_seconds_1_hr_53_min)

    # if the previous run was around 1 hr 53 min and the current one is faster than it should be, then it's a valid alert
    cur_is_faster_than_should_be = (current_duration < (0.8 * in_seconds_25_min))
    cur_is_slower_than_should_be = (current_duration > (1.2 * in_seconds_25_min))
    if prev_is_around_1hr_53min and (cur_is_faster_than_should_be or cur_is_slower_than_should_be):
            return False

    # if the previous run was around 25 min and the current one is faster or slow than it should be, then it's a valid alert
    cur_is_faster_than_should_be = (current_duration < (0.8 * in_seconds_1_hr_53_min))
    cur_is_slower_than_should_be = (current_duration > (1.2 * in_seconds_1_hr_53_min))
    if prev_is_around_25_min and (cur_is_faster_than_should_be or cur_is_slower_than_should_be):
        return False

    # Invalid alert. Mute it.
    return True


custom_rules: List[ProblematicTaskInstanceMuteRule] = [
    ProblematicTaskInstanceMuteRule(
        dag_id="env_prod_fast_serve_update_daily",
        task_id="await_gcs_to_bt_queue_finish",
        should_mute=mute_rule_await_gcs_to_bt_queue
    )
]


def apply_custom_mute_rules(
        all_past_scheduled_runs: List[ProblematicTaskInstanceWithDurations],
    to_alert_task_instances: List[ProblematicTaskInstanceWithDurations]
) -> List[ProblematicTaskInstanceWithDurations]:
    def mute_rule_exists_and_applies(task: ProblematicTaskInstanceWithDurations) -> bool:
        for custom_rule in custom_rules:
            if custom_rule.dag_id == task.dag_id and custom_rule.task_id == task.task_id:
                return custom_rule.should_mute(
                    task.current_duration,
                    task.average_duration,
                    task.median_duration,
                    all_past_scheduled_runs
                )
        return False

    # select all alerts that should NOT be muted
    return list(filter(
        lambda x: not mute_rule_exists_and_applies(x),
        to_alert_task_instances)
    )


with DAG(
        dag_id=config["dag_name"],
        max_active_runs=1,
        start_date=datetime.datetime(2023, 10, 25),
        # only run this in prod
        schedule_interval=config["dag_schedule_interval"] if config["current_env"] == "prod" else None,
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
    def save_subsequent_dags_state(too_slow_state: dict, too_fast_state: dict):
        new_state = {
            "too_fast": too_fast_state,
            "too_slow": too_slow_state
        }
        print(f"Saving new state... {json.dumps(new_state)}")
        Variable.set(PROBLEMATIC_TIS_VAR_NAME, json.dumps(new_state))


    def get_to_alert_problematic_tasks_and_new_state(
            old_storage: dict, new_problematic_task_instances: List[ProblematicTaskInstanceWithDurations]
    ) -> Tuple[List[ProblematicTaskInstanceWithDurations], dict]:
        too_slow_tasks: List[ProblematicTaskInstanceWithDurations] = []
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
                    old_storage[task_key]["ignorable_run_id_and_date_in_last_60_days"].append({
                        "run_date": time.time(),
                        "run_id": problematic_ti.run_id
                    })
                    too_slow_tasks.append(problematic_ti)
            else:
                # completely new problematic DAG here
                # send_alert(too_slow_text, problematic_ti)
                too_slow_tasks.append(problematic_ti)
                old_storage[task_key] = {
                    "alert_sent_date": current_time,
                    "last_alerted_run_id": problematic_ti.run_id,
                    "ignorable_run_id_and_date_in_last_60_days": [{
                        "run_date": time.time(),
                        "run_id": problematic_ti.run_id
                    }],
                    "last_acknowledged_problematic_run_id": None
                }
                if "last_acknowledged_problematic_run_id" not in old_storage[task_key]:
                    old_storage[task_key]["last_acknowledged_problematic_run_id"] = None

            # remove TIs older than 60 days from old_storage
            old_storage[task_key]["ignorable_run_id_and_date_in_last_60_days"] = [
                old_run for old_run in old_storage[task_key]["ignorable_run_id_and_date_in_last_60_days"] if current_time - old_run["run_date"] < 60 * one_day_in_seconds
            ]

        print(f"returning problematic tasks: {too_slow_tasks}")
        # It's actually the new storage new. Don't shoot (:
        return too_slow_tasks, old_storage

    def build_email_body(base_url: str, tasks: List[ProblematicTaskInstanceWithDurations]) -> str:
        list_of_tasks_strs = []
        for task in tasks:
            print(f"EMAIL LINK: {base_url}/dags/{task.dag_id}/grid")
            list_of_tasks_strs.append(f"""
<h3>DAG: {task.dag_id}</h3>
<div>
    <br>👉 <b>Task</b>: {task.task_id} <a href="{base_url}/dags/{task.dag_id}/grid">Link</a>👈
    <br>⏱️ <b>Current execution time</b>: {str(datetime.timedelta(seconds=task.current_duration)).split(".")[0]}
    <br>⏱️ <b>Median execution time in last 60 days</b>: {str(datetime.timedelta(seconds=task.median_duration)).split(".")[0]}
    <br>⏱️ <b>Average execution time in last 60 days</b>: {str(datetime.timedelta(seconds=task.average_duration)).split(".")[0]}
    <br>🪪 <b>Run id</b>: {task.run_id}
</div>
""")
        return '\n\n'.join(list_of_tasks_strs)

    def build_ignorable_tasks_sql_values_str(
            too_slow_tasks: List[BaseProblematicTaskInstance],
            too_fast_tasks: List[BaseProblematicTaskInstance]
    ) -> Tuple[str, str]:
        too_slow_partial_strs = []
        too_slow_sql_str = "(NULL, NULL, NULL)"
        too_fast_partial_strs = []
        too_fast_sql_str = "(NULL, NULL, NULL)"
        if len(too_slow_tasks) > 0:
            for task in too_slow_tasks:
                too_slow_partial_strs.append(
                    f"('{task.dag_id}', '{task.task_id}', '{task.run_id}')")
                for prev_task_run_ids in task.ignorable_run_ids_in_last_60_days:
                    too_slow_partial_strs.append(
                        f"('{task.dag_id}', '{task.task_id}', '{prev_task_run_ids}')")
            too_slow_sql_str = ", ".join(too_slow_partial_strs)
        if len(too_fast_tasks) > 0:
            for task in too_fast_tasks:
                too_fast_partial_strs.append(
                    f"('{task.dag_id}', '{task.task_id}', '{task.run_id}')")
                for prev_task_run_ids in task.ignorable_run_ids_in_last_60_days:
                    too_fast_partial_strs.append(
                        f"('{task.dag_id}', '{task.task_id}', '{prev_task_run_ids}')")

            too_fast_sql_str = ", ".join(too_fast_partial_strs)
        return too_slow_sql_str, too_fast_sql_str


    def find_first_rescheduled_task(
            mixed_task: ProblematicTaskInstanceWithDurations,
            rescheduled_tasks: List[ProblematicTaskInstanceWithDurations]
    ) -> Optional[ProblematicTaskInstanceWithDurations]:
        for rescheduled_task in rescheduled_tasks:
            if (
                mixed_task.dag_id == rescheduled_task.dag_id and
                mixed_task.task_id == rescheduled_task.task_id and
                mixed_task.run_id == rescheduled_task.run_id
            ):
                return rescheduled_task
        return None


    def correct_rescheduled_tasks_durations(
            mixed_tasks: List[ProblematicTaskInstanceWithDurations],
            rescheduled_tasks: List[ProblematicTaskInstanceWithDurations]
    ) -> List[ProblematicTaskInstanceWithDurations]:
        """
        Scheduled tasks feature their last instance execution time, when coming straight out of the
        DB. We need to replace it with the difference between the last scheduled task's instance
        end time and the first's start time
        :param mixed_tasks:
        :param rescheduled_tasks:
        :return:
        """
        processed_tasks = []
        for mixed_task in mixed_tasks:
            is_rescheduled_task = False
            # try to find a corresponding rescheduled task and replace its durations with the ones
            # from the rescheduled task
            for rescheduled_task in rescheduled_tasks:
                if (
                        mixed_task.dag_id == rescheduled_task.dag_id
                        and mixed_task.task_id == rescheduled_task.task_id
                        and mixed_task.run_id == rescheduled_task.run_id
                ):
                    processed_task = ProblematicTaskInstanceWithDurations(
                        dag_id=mixed_task.dag_id,
                        task_id=mixed_task.task_id,
                        run_id=mixed_task.run_id,
                        ignorable_run_ids_in_last_60_days=mixed_task.ignorable_run_ids_in_last_60_days,
                        last_acknowledged_problematic_run_id=mixed_task.last_acknowledged_problematic_run_id,
                        current_duration=rescheduled_task.current_duration,
                        average_duration=rescheduled_task.average_duration,
                        median_duration=rescheduled_task.median_duration
                    )
                    processed_tasks.append(processed_task)
                    is_rescheduled_task = True
                    if processed_task.dag_id is None:
                        print('processed_task: ')
                        print(processed_task)
                        print('mixed_task: ')
                        print(mixed_task)
                        print('rescheduled task: ')
                        print(rescheduled_task)
                        print("ALOALOALOALOALOALOALOALOALOALOALOALOALOALOALOALOALOALOALOALOALOALO")
                    break
            # if it's not a rescheduled task, then the durations we have are correct
            if not is_rescheduled_task:
                processed_task = ProblematicTaskInstanceWithDurations(
                    dag_id=mixed_task.dag_id,
                    task_id=mixed_task.task_id,
                    run_id=mixed_task.run_id,
                    ignorable_run_ids_in_last_60_days=mixed_task.ignorable_run_ids_in_last_60_days,
                    last_acknowledged_problematic_run_id=mixed_task.last_acknowledged_problematic_run_id,
                    current_duration=mixed_task.current_duration,
                    average_duration=mixed_task.average_duration,
                    median_duration=mixed_task.median_duration
                )
                processed_tasks.append(processed_task)

                if processed_task.dag_id is None:
                    print('processed_task: ')
                    print(processed_task)
                    print('mixed_task: ')
                    print(mixed_task)
                    print("ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2ALO2")

        return processed_tasks


    def sql_task_to_task_with_durations(raw_scheduled_tasks: List[Any]) -> List[ProblematicTaskInstanceWithDurations]:
        sts = []
        for st in raw_scheduled_tasks:
            sts.append(ProblematicTaskInstanceWithDurations(
                dag_id=st[0],
                task_id=st[1],
                run_id=st[2],
                current_duration=st[3],
                average_duration=st[4],
                median_duration=st[5],
                ignorable_run_ids_in_last_60_days=[],
                last_acknowledged_problematic_run_id=None
            ))
        return sts

    def sql_problematic_tasks_to_ti_with_avg_duration(raw_new_problematic_tasks: List[Any]):
        tis = []
        for tsk in raw_new_problematic_tasks:
            if tsk[0] is None:
                print('ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0ALO0')
                print(tsk)
            tis.append(ProblematicTaskInstanceWithDurations(
                dag_id=tsk[0],
                task_id=tsk[1],
                run_id=tsk[2],
                current_duration=tsk[3],
                average_duration=tsk[4],
                median_duration=tsk[5],
                # we don't know these yet
                ignorable_run_ids_in_last_60_days=[],
                last_acknowledged_problematic_run_id=None
            ))
        return tis


    def compare_multiplied_datetime(
            date1: int,
            operator: Literal['<', '>'],
            second_date_multiplier: float,
            date2: int
    ):
        if operator == '>':
            return date1 > (second_date_multiplier * date2)
        if operator == '<':
            return date1 < (second_date_multiplier * date2)
        raise ValueError(f"Can't compare datetime_percentages. Unknown operator '{operator}'.")


    def check_ti_muted(ti: BaseProblematicTaskInstance, muted_tasks: List[MutedProblematicTaskInstance]) -> bool:
        for muted_task in muted_tasks:
            if ti.dag_id == muted_task.dag_id and ti.task_id == muted_task.task_id and ti.run_id == muted_task.run_id and muted_task.alert_muted:
                return True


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
        too_slow_ignorable_tasks, \
        too_fast_ignorable_tasks, \
        alert_muted_tasks = get_previous_problematic_tasks(old_raw_storage)
        # we ignore these when we build the average execution time statistic
        # print("Getting list of lazy dags...")
        # print(f"Ignorable too slow tasks: {too_slow_ignorable_tasks}")
        # print(f"Ignorable too fast tasks: {too_fast_ignorable_tasks}")
        # TODO: format with ignorable_slow_tasks and ignorable_fast_tasks
        slow_tasks_sql_str, fast_tasks_sql_str = build_ignorable_tasks_sql_values_str(
            too_slow_tasks=too_slow_ignorable_tasks,
            too_fast_tasks=too_fast_ignorable_tasks
        )

        sql_tasks_still_running = session.execute(
            sql_cmd_average_and_current_durations_still_running.format(
                ignorable_slow_tis=slow_tasks_sql_str)
        )

        sql_tasks_finished_running = session.execute(
            sql_cmd_average_and_last_duration_finished_running.format(
                ignorable_fast_tis=fast_tasks_sql_str)
        )
        sql_tasks_rescheduled = session.execute(sql_cmd_rescheduled_tasks.format(
            previous_problematic_runs=slow_tasks_sql_str + ', ' + fast_tasks_sql_str
        ))

        # print('-------------------------------------------------------')
        # print('raw_average_and_current_durations_still_running:')
        # print(raw_average_and_current_durations_still_running)
        # for t in raw_average_and_current_durations_still_running:
        #     print(t)
        # print('-------------------------------------------------------')
        # print('raw_average_and_last_durations_finished_running:')
        # print(raw_average_and_last_durations_finished_running)
        # for t in raw_average_and_last_durations_finished_running:
        #     print(t)
        # print('-------------------------------------------------------')
        # print('raw_min_start_date_rescheduled_tasks:')
        # print(raw_min_start_date_rescheduled_tasks)
        # for t in raw_min_start_date_rescheduled_tasks:
        #     print(t)
        # print('-------------------------------------------------------')
        # print(f"Raw sql query: {sql_query}")

        # TODO: uncomment this
        # raw_new_problematic_tasks = session.execute(sql_query)

        rescheduled_tasks_with_durations = sql_task_to_task_with_durations((
            sql_tasks_rescheduled
        ))

        print('ALO: sql_tasks_still_running, rescheduled_tasks_with_durations')
        still_running_tasks_with_durations = correct_rescheduled_tasks_durations(
            mixed_tasks=sql_problematic_tasks_to_ti_with_avg_duration(
                sql_tasks_still_running
            ),
            rescheduled_tasks=rescheduled_tasks_with_durations
        )

        # print('AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA')
        for tsk in still_running_tasks_with_durations:
            print(f"{tsk.dag_id}, {tsk.task_id}, {tsk.run_id}, {tsk.current_duration}, {tsk.median_duration}, {tsk.average_duration}")

        print('ALO: sql_tasks_finished_running, rescheduled_tasks_with_durations')
        last_finished_tasks_with_durations = correct_rescheduled_tasks_durations(
            mixed_tasks=sql_problematic_tasks_to_ti_with_avg_duration(
                sql_tasks_finished_running
            ),
            rescheduled_tasks=rescheduled_tasks_with_durations
        )
        # print('AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA')
        for tsk in last_finished_tasks_with_durations:
            print(f"{tsk.dag_id}, {tsk.task_id}, {tsk.run_id}, {tsk.current_duration}, {tsk.median_duration}, {tsk.average_duration}")

        longer_than_10_min_running_tasks_with_duration: List[
            ProblematicTaskInstanceWithDurations] = list(filter(
                lambda x: print(x) or x.median_duration > 600,
                still_running_tasks_with_durations
        ))
        # print('AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA')
        longer_than_10_min_finished_tasks_with_duration: List[
            ProblematicTaskInstanceWithDurations] = list(filter(
                lambda x: print(x) or x.median_duration > 600,
                last_finished_tasks_with_durations
        ))

        print('BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB')
        print('longer_than_10_min_running_tasks_with_duration:')
        for tsk in longer_than_10_min_running_tasks_with_duration:
            print(f"{tsk.dag_id}, {tsk.task_id}, {tsk.run_id}, {tsk.current_duration}, {tsk.median_duration}, {tsk.average_duration}")

        print('BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB')
        print('longer_than_10_min_finished_tasks_with_duration:')
        for tsk in longer_than_10_min_finished_tasks_with_duration:
            print(f"{tsk.dag_id}, {tsk.task_id}, {tsk.run_id}, {tsk.current_duration}, {tsk.median_duration}, {tsk.average_duration}")

        too_slow_tasks_with_durations: List[ProblematicTaskInstanceWithDurations] = list(filter(
            lambda x: "wait" in x.task_id and compare_multiplied_datetime(x.current_duration, '>', 1.2, x.median_duration),
            longer_than_10_min_running_tasks_with_duration
        ))

        too_fast_tasks_with_durations: List[ProblematicTaskInstanceWithDurations] = list(filter(
            lambda x: "wait" in x.task_id and compare_multiplied_datetime(x.current_duration, '<', 0.8, x.median_duration),
            # lambda x: x.current_duration.total_seconds() < (0.8 * x.average_duration.total_seconds()),
            longer_than_10_min_finished_tasks_with_duration
        ))

        print('000000000000000000000000000000000000000000000000000000')
        print("too_slow_tasks_with_durations: ")
        print(too_slow_tasks_with_durations)
        print("too_fast_tasks_with_durations: ")
        print(too_fast_tasks_with_durations)
        print('000000000000000000000000000000000000000000000000000000')


        # print("Getting and storing problematic task instances states...")
        to_alert_slow_tasks, too_slow_state = get_to_alert_problematic_tasks_and_new_state(
            old_raw_storage["too_slow"], too_slow_tasks_with_durations
        )
        to_alert_fast_tasks, too_fast_state = get_to_alert_problematic_tasks_and_new_state(
            old_raw_storage["too_fast"], too_fast_tasks_with_durations
        )

        to_alert_not_muted_slow_tasks = list(filter(lambda x: not check_ti_muted(x, alert_muted_tasks), to_alert_slow_tasks))
        to_alert_not_muted_fast_tasks = list(filter(lambda x: not check_ti_muted(x, alert_muted_tasks), to_alert_fast_tasks))

        save_subsequent_dags_state(too_slow_state=too_slow_state, too_fast_state=too_fast_state)

        too_slow_tasks_dict_list = list(map(lambda a: a.__dict__, to_alert_not_muted_slow_tasks))
        too_fast_tasks_dict_list = list(map(lambda a: a.__dict__, to_alert_not_muted_fast_tasks))

        print(f'pushing slow tasks to xcom {json.dumps(too_slow_tasks_dict_list)}')
        # # make the list of problematic tasks available to subsequent (send email) tasks
        kwargs['ti'].xcom_push(
            key="execution_supervisor_too_slow_tasks",
            value=json.dumps(too_slow_tasks_dict_list)
        )
        print(f'pushing fast tasks to xcom {json.dumps(too_fast_tasks_dict_list)}')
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

    @task(task_id=f"send_problematic_tasks_email")
    def send_problematic_tasks_email():
        current_ctx = get_current_context()
        task_instance = current_ctx["task_instance"]
        conf = current_ctx["conf"]
        base_url = conf.get('webserver', 'BASE_URL')
        print(base_url)
        too_slow_tasks_str = task_instance.xcom_pull(key="execution_supervisor_too_slow_tasks", default="{}")
        too_fast_tasks_str = task_instance.xcom_pull(key="execution_supervisor_too_fast_tasks", default="{}")
        too_slow_tasks: List[ProblematicTaskInstanceWithDurations] = []
        too_fast_tasks: List[ProblematicTaskInstanceWithDurations] = []
        too_slow_tasks_raw = json.loads(too_slow_tasks_str)
        too_fast_tasks_raw = json.loads(too_fast_tasks_str)

        print(f"raw too_slow_tasks from xcom: {too_slow_tasks_str}")
        print(f"raw too_fast_tasks from xcom: {too_fast_tasks_str}")

        for tst in too_slow_tasks_raw:
            problematic_task = ProblematicTaskInstanceWithDurations(**tst)
            too_slow_tasks.append(problematic_task)

        for tft in too_fast_tasks_raw:
            problematic_task = ProblematicTaskInstanceWithDurations(**tft)
            too_fast_tasks.append(problematic_task)

        print(f"parsed too_slow_tasks from xcom: {too_slow_tasks}")
        print(f"parsed too_fast_tasks from xcom: {too_fast_tasks}")

        if len(too_slow_tasks) > 0:
            send_email(
                recipients="dw-suboptimal-news-aaaajf2ppypwkq4lgvdnyzprbu@quine-sh.slack.com",
                email_message=build_email_body(base_url=base_url, tasks=too_slow_tasks),
                email_subject=f'🐌 DAG tasks too slow',
                title="Today in DW's Airflow suboptimal news:",
                subtitle="🐌 Some DAG tasks are too slow",
                task_id_suffix="dags_too_slow",
                gif_url=TOO_SLOW_GIF
            ).execute(dict())

        if len(too_fast_tasks) > 0:
            send_email(
                recipients="dw-suboptimal-news-aaaajf2ppypwkq4lgvdnyzprbu@quine-sh.slack.com",
                email_message=build_email_body(base_url=base_url, tasks=too_fast_tasks),
                email_subject=f'🤨 DAG tasks suspiciously fast',
                title="Today in DW's Airflow suboptimal news:",
                subtitle="🤨 DAG tasks suspiciously fast",
                task_id_suffix="dags_too_fast",
                gif_url=TOO_FAST_GIF
            ).execute(dict())

    fetch_too_fast_or_too_slow_tasks >> send_problematic_tasks_email()
