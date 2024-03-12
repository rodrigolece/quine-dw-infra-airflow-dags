import copy
import yaml
import os
import datetime
import inspect
from typing import Dict, Optional


import airflow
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

    def _process_config_var(config: Dict):
        """Special variable corresponding to contents of config.yml"""
        config = copy.deepcopy(config)
        if "alert_emails_csv" in config:
            assert (
                "email" not in config
            ), "Cannot have both 'email' and 'alert_emails_csv' in config"
            config["email"] = config.pop("alert_emails_csv").split(",")
        config = {
            key[4:] if key.startswith("dag_") else key: value for key, value in config.items()
        }  # config.yml DAG keys are prefixed with "dag_"
        return config

    if "config" in kwargs:
        config = _process_config_var(kwargs.pop("config"))
        kwargs.update(config)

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

    allowed_keys = set(inspect.signature(airflow.DAG).parameters.keys())
    allowed_keys |= set(args.keys())
    arg_overrides = {key: value for key, value in kwargs.items() if key in allowed_keys}

    args.update(arg_overrides)
    return args
