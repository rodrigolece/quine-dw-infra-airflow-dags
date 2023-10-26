import datetime
import time
from typing import Dict, Optional

from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.github.operators.github import GithubOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule
from airflow.decorators import task, task_group
from airflow.models import Variable

TR_NONE_FAILED = TriggerRule.NONE_FAILED

CR_PSK = "2d1haXDq5mtlkPk8FTHS8SpMbmTTLsAS3z4dTGc8sAYHiIQqx6ibaO98KUH6pbaq"

_IX_SLEEP_TASKS = 0

MAX_INT = 92233720368547758
BT_UPDATE_TABLE_DATE_STR_PREFIX = "doestr_"


def make_sleep_task(
    num_seconds: int, doc_md: str = "", send_email_on_failure: bool = False
) -> BashOperator:
    """
    Return a Task which sleeps for the specified num_seconds.
    """
    global _IX_SLEEP_TASKS
    task = BashOperator(
        task_id=f"delay_{_IX_SLEEP_TASKS}_{num_seconds}s",
        bash_command=f"sleep {num_seconds}s",
        doc_md=doc_md,
        email_on_failure=send_email_on_failure,
    )
    _IX_SLEEP_TASKS += 1
    return task


def make_sleep_task_random(num_seconds_max: int, doc_md: str = "") -> BashOperator:
    """
    Return a Task which sleeps for a random number in the (integral) interval [1, num_seconds_max].

    This is superior to creating `make_sleep_task` with a random number generated in python since
    the latter will be effectively a new task every time the DAG is run.
    """
    global _IX_SLEEP_TASKS
    assert num_seconds_max < 32767, "cannot use for max seconds >= 32767"
    task = BashOperator(
        task_id=f"delay_{_IX_SLEEP_TASKS}_rand_{num_seconds_max}s",
        bash_command=f"sleep $((1 + $RANDOM % {num_seconds_max}))",
        doc_md=doc_md,
    )
    _IX_SLEEP_TASKS += 1
    return task


def run_gh_workflow(
    repo_name: str,
    workflow: str,
    ref: str,
    inputs: Dict,
    u_id: Optional[str] = None,
    trigger_rule: TriggerRule = TR_NONE_FAILED,
):
    """
    Run a GitHub (Action) Workflow on quine-sh user account.

    The API simply returns an "OK" or "Failed" status, and the workflow is triggered asyncronously.

    Arguments
    ---------
    repo_name: str
        The name_with_owner (e.g. "quine-sh/foo") of the repo which hosts the workflow
    workflow: str
        The name of the workflow, can be id, or the name of the file (incl. ext)
    ref: str
        The branch or tag within the specified repo on which to run the workflow
    inputs: Dict
        The inputs/arguments to the workflow itself
    """
    u_id = "_" + u_id if u_id else ""
    return GithubOperator(
        task_id=f"github_workflow_{repo_name.replace('/','_')}{u_id}",
        github_conn_id="github_api_conn",
        github_method="get_repo",
        github_method_args={"full_name_or_id": repo_name},
        result_processor=lambda repo: repo.get_workflow(workflow).create_dispatch(
            ref=ref,
            inputs=inputs,
        ),
        trigger_rule=trigger_rule,
    )


def run_sub_dag(
    trigger_dag_id: str,
    sync: bool = True,
    poke_interval: int = 300,
    retries: int = 0,
    trigger_rule: TriggerRule = TR_NONE_FAILED,
    **kwargs,
):
    """
    Trigger a sub DAG

    Arguments
    ----------
    trigger_dag_id: str
        The name of the sub-dag
    sync: bool
        Whether to wait for completion (sync=True, default) or to continue flow asynchronously.
    poke_interval: int
        How often to check if the sub DAG has completed
    retries: int
        Highly recommended this is left at the default value (0). Trying to run a sub DAG multiple
        times can cause problems
    """
    return TriggerDagRunOperator(
        task_id=trigger_dag_id,
        trigger_dag_id=trigger_dag_id,
        wait_for_completion=sync,
        poke_interval=poke_interval,
        retries=retries,
        trigger_rule=trigger_rule,
        **kwargs,
    )


def run_sub_dag_v2(
    trigger_dag_id: str,
    sync: bool = True,
    caller_task_group: str = "",
    poke_interval: int = 300,
    retries: int = 0,
    timeout: int = 3600 * 24,
    trigger_rule: TriggerRule = TR_NONE_FAILED,
    **kwargs,
):
    """
    Trigger a sub DAG

    Arguments
    ----------
    trigger_dag_id: str
        The name of the sub-dag
    sync: bool
        Whether to wait for completion (sync=True, default) or to continue flow asynchronously.
    caller_task_group: str
        The name of the current TaskGroup from which this operator is called. Leave blank if the
        operator is called without a TaskGroup, as is typically the case. This is only relevant
        if `sync=True`, otherwise it's ignored.
    poke_interval: int
        How often to check if the sub DAG has completed
    retries: int
        Highly recommended this is left at the default value (0). Trying to run a sub DAG multiple
        times can cause problems
    """

    def _dag_run_factory():
        """Create an async DagRunOperator with the spec given by the external kwargs"""
        return TriggerDagRunOperator(
            task_id=trigger_dag_id,
            trigger_dag_id=trigger_dag_id,
            wait_for_completion=False,  # always False, we use `wait_for_sub_dag` now.
            poke_interval=poke_interval,
            retries=retries,
            trigger_rule=trigger_rule,
            **kwargs,
        )

    if sync:
        # Create a task group of the DAG run and a second task to wait for the
        # "finish" variable to be created (at the end of the DAG run)
        parent_task_group = f"{caller_task_group}." if caller_task_group else ""
        short_name = trigger_dag_id.replace("env_prod_", "").replace("env_dev_", "")

        @task_group(group_id=short_name)
        def tg1():
            dag_run = _dag_run_factory()
            wait_for_dag = wait_for_sub_dag(
                trigger_dag_id,
                dagrun_task_id=f"{parent_task_group}{short_name}.{trigger_dag_id}",
                poke_interval=poke_interval,
                retries=retries,
                timeout=timeout,
                trigger_rule=trigger_rule,
            )
            dag_run >> wait_for_dag  # type: ignore

        return tg1()
    else:
        # Simply create a task corr. to the TriggerDagRunOperator
        return _dag_run_factory()


def wait_for_sub_dag(
    trigger_dag_id: str,
    dagrun_task_id: str,
    variable_name: Optional[str] = None,
    poke_interval: int = 300,
    timeout: int = 3600 * 24,
    retries: int = 0,
    trigger_rule: TriggerRule = TR_NONE_FAILED,
    **kwargs,
):
    def _wait_for_subdag(variable_name: str, dag_datetime: str) -> bool:
        """Await the gql_repo_metadata subtask to complete the recent new/changed repo scrape."""
        finish_datetime = Variable.get(variable_name, "2000-01-01T00:00:00.000000")
        print(f"most recent subdag finish datetime: {finish_datetime}")
        print(f"current task run datetime: {dag_datetime}")
        return finish_datetime > dag_datetime

    variable_name = f"finished_dag_{trigger_dag_id}" if variable_name is None else variable_name
    wait_for_dag_var = PythonSensor(
        task_id=f"wait_for_var_{trigger_dag_id}",
        poke_interval=poke_interval,
        timeout=timeout,
        mode="reschedule",
        python_callable=_wait_for_subdag,
        op_kwargs={
            "variable_name": variable_name,
            "dag_datetime": f"{{{{ dag_run.get_task_instance('{dagrun_task_id}').start_date | ts }}}}",
        },
        trigger_rule=trigger_rule,
        retries=retries,
    )
    return wait_for_dag_var


def store_variable_current_time(variable_name: str, task_id: Optional[str] = None):
    task_id = f"varstore_{variable_name}" if task_id is None else task_id

    @task(task_id=task_id, provide_context=True)
    def _store_variable(**kwargs):
        Variable.set(variable_name, datetime.datetime.utcnow().isoformat())

    return _store_variable()  # instantiate the operator at return time for consistent "API"


def get_inversed_now_timestamp() -> int:
    return MAX_INT - int(time.time())


def get_str_from_datetime(dt: datetime.datetime, fmt: str) -> str:
    return datetime.datetime.strftime(dt, fmt)
