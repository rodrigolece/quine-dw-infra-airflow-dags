from datetime import datetime
from typing import List

import airflow
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.decorators import task
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context

TR_NONE_FAILED = TriggerRule.NONE_FAILED

def run_sub_dag(
    trigger_dag_id: str,
    conf: dict = None,
    sync: bool = True,
    poke_interval: int = 300,
    retries: int = 1,
    trigger_rule: TriggerRule = TR_NONE_FAILED,
):
    """
    Trigger a sub DAG

    Arguments
    ----------
    trigger_dag_id: str
        The name of the sub-dag
    conf: dict | None
        conf dict to pass to child dag
    sync: bool
        Whether to wait for completion (sync=True, default) or to continue flow asynchronously.
    poke_interval: int
        How often to check if the sub DAG has completed
    retries: int
        Highly recommended this is left at the default value (1). Trying to run a sub DAG multiple
        times can cause problems
    """
    return TriggerDagRunOperator(
        task_id=trigger_dag_id,
        trigger_dag_id=trigger_dag_id,
        wait_for_completion=sync,
        poke_interval=poke_interval,
        retries=retries,
        trigger_rule=trigger_rule,
        conf=conf
    )

@task
def get_update_table_names():
    conf = get_current_context()["dag_run"].conf or {}
    obj = conf.get("override_tables", None)
    if obj is None:
        print(f"get_override_or_default_update_tables default_update_table_names: {[]}")
        return []
    print(
        f'get_override_or_default_update_tables obj["update"]["tables"]: {obj["update"]["tables"]}')
    return obj["update"]["tables"]


@task
def generate_table_tasks(table_name: str):
    return DummyOperator(task_id=f"middle_dummy_{table_name}")

@task
def for_loop_wrapper(update_table_names: List[str], **context):
    for index, table in enumerate(update_table_names):
        print(f"index: {index}, table: {table}")
        # DummyOperator(task_id=f"secondary_dummy_op_{index}").execute()
        BashOperator(
            task_id=f"echo_msg_{index}",
            bash_command=f"echo '{index} {table}'"
        ).execute(context)


with airflow.DAG(
    "test_tudor_child_dag",
    catchup=False,
    is_paused_upon_creation=True,
    start_date=datetime(2023, 5, 26),
    schedule_interval=None,
    max_active_runs=1,
    default_args={
        "owner": "tudor",
        "retries": 0
    },
) as dag:
    first_dummy_op = DummyOperator(task_id="first_dummy")
    update_table_names = get_update_table_names()

    first_dummy_op >> for_loop_wrapper(update_table_names) >> DummyOperator(task_id="last_dummy")

    # if update_table_names:
    #     for index, table in enumerate(update_table_names):
    #         secondary_dummy_op = DummyOperator(task_id=f"secondary_dummy_op_{index}")
    #         prev_op >> secondary_dummy_op
    #         prev_op = secondary_dummy_op


