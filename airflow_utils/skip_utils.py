from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.utils.state import State


def skip_if_specified(context):
    """
    If the task is specified within dag_run.conf value :: "skip_tasks"
    then skip the task. Example DAG config file:

    {
        "skip_tasks": ["sleep_task"]
    }
    """
    task_id = context["task"].task_id
    conf = context["dag_run"].conf or {}
    skip_tasks = conf.get("skip_tasks", [])
    if task_id in skip_tasks:
        raise AirflowSkipException


def skip_if_specified__type_success(context):
    """
    If the task is specified within dag_run.conf value :: "skip_tasks"
    then skip the task. Example DAG config file:

    {
        "skip_tasks": ["sleep_task"]
    }

    This variant marks the "skipped" tasks as "SUCCESS" rather than "SKIPPED"
    """
    task_id = context["task"].task_id
    conf = context["dag_run"].conf or {}
    skip_tasks = conf.get("skip_tasks", [])
    if task_id in skip_tasks:
        ti = context["dag_run"].get_task_instance(task_id)
        ti.set_state(State.SUCCESS)
        raise AirflowException
