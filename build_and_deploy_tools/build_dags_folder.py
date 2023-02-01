import os
import shutil
import yaml
import argparse
from typing import List


def change_dag_name_in_config_according_to_env(dag_file_path: str, current_env: str):
    with open(dag_file_path) as f:
        doc = yaml.safe_load(f)
    doc["dag_name"] = f'env_{current_env}_{doc["dag_name"]}'
    with open(dag_file_path, "w") as f:
        yaml.dump(doc, f)


def check_file_is_dag_config(filename: str):
    return filename == "dag_config.yml" or filename == "dag_config.yaml"


def get_dag_dir_data(files: List[str]):
    has_dag_config = False
    dag_file_name = ""
    for file in files:
        filename = os.path.basename(file)
        if check_file_is_dag_config(filename):
            has_dag_config = True
            if len(files) > 3:
                raise ValueError("Error while expanding DAG. More than one .py file in directory containing "
                                 "DAG config.")
    return [
        has_dag_config,
        dag_file_name,
    ]


def recursive_overwrite(src: str, dest: str, current_dir_has_dag_config: bool, current_env: str):
    if os.path.isdir(src):
        if not os.path.isdir(dest):
            os.makedirs(dest)
        files = os.listdir(src)
        [has_dag_config] = get_dag_dir_data(files)
        for f in files:
            recursive_overwrite(os.path.join(src, f),
                                os.path.join(dest, f),
                                has_dag_config,
                                current_env
                                )
    else:
        if current_dir_has_dag_config:
            filename = os.path.basename(src)
            dag_folder_for_current_env = os.path.join(os.path.dirname(dest), f"env_{current_env}")
            if not os.path.isdir(dag_folder_for_current_env):
                os.makedirs(dag_folder_for_current_env)
            dest = os.path.join(dag_folder_for_current_env, filename)
            shutil.copyfile(src, dest)
            if check_file_is_dag_config(filename):
                change_dag_name_in_config_according_to_env(dest, current_env)

        else:
            shutil.copyfile(src, dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--env', dest='env', type=str, help='Current environment. DAG renaming and dir creation relies'
                                                            ' on this')
    parser.add_argument('--src', dest='src', type=str, help='DAG src folder')
    parser.add_argument('--dest', dest='dest', type=str, help='DAG dest folder')

    args = parser.parse_args()
    recursive_overwrite(src=args.src, dest=args.dest, current_dir_has_dag_config=False, current_env=args.env)
