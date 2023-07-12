import yaml
import os
from typing import Dict, Optional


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
