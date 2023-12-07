import yaml
import os
import datetime
from typing import Dict, Optional

from airflow_utils.skip_utils import skip_if_specified


def get_dag_config(parent_dag_file_ref: str) -> Optional[Dict]:
    """
    To be used when declaring dags. All dag configs, e.g. name, schedule cron string, etc should be placed in
    airflow_utils/dags_config.yml. They should all be loaded using this method.
    """
    print(f"in dag_config: {os.getcwd()}")
    config_path = os.path.join(
        os.path.dirname(os.path.abspath(parent_dag_file_ref)), "dag_config.yml"
    )
    with open(config_path, "r") as stream:
        try:
            return yaml.safe_load(stream)
        except yaml.YAMLError as exc:
            print(exc)


def get_dag_config_unsafe(parent_dag_file_ref: str) -> Dict:
    """
    Thin wrapper around `get_dag_config` which throws error if the file doesn't exist, and most
    importantly, it keeps type validation happy
    """
    config = get_dag_config(parent_dag_file_ref)
    if config is None:
        raise Exception("DAG config not found - see logs")
    return config


def make_dag_args(**kwargs):
    """
    Make standard DAG default args that are used in almost every DAG
    """
    args = {
        "owner": "ML team",
        "retries": 1,
        "retry_delay": datetime.timedelta(minutes=10),
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
        "email_on_retry": False,
        "email_on_failure": True,
        "email": "",
    }
    args.update(kwargs)
    return args
