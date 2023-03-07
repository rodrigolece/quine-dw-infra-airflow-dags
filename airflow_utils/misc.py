from typing import Dict, Optional

from airflow.operators.bash import BashOperator
from airflow.providers.github.operators.github import GithubOperator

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


def run_gh_workflow(
    repo_name: str,
    workflow: str,
    ref: str,
    inputs: Dict,
    u_id: Optional[str] = None,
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
    )
