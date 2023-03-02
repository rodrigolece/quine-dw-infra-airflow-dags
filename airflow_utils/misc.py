from airflow.operators.bash import BashOperator

CR_PSK = "2d1haXDq5mtlkPk8FTHS8SpMbmTTLsAS3z4dTGc8sAYHiIQqx6ibaO98KUH6pbaq"

_IX_SLEEP_TASKS = 0


def make_sleep_task(num_seconds: int, doc_md: str = ""):
    global _IX_SLEEP_TASKS
    task = BashOperator(
        task_id=f"delay_{_IX_SLEEP_TASKS}_{num_seconds}s",
        bash_command=f"sleep {num_seconds}s",
        doc_md=doc_md,
    )
    _IX_SLEEP_TASKS += 1
    return task
