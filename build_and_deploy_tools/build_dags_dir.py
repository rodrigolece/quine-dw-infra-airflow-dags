import os
import shutil
import yaml
import argparse
from typing import List, Optional
from pathlib import Path


def get_dict_key_occurrences_map(key_suffix: str, dic: dict) -> dict[str, int]:
    """
    Recurrent function that returns flattened key occurrences map. E.g. input dictionary:
    {
      k1: "v1",
      k2: {
        k21: "v2"
        k22: {
          k221: "v3"
        }
      }
    }
    output:
    {
      "k1": 1,
      "k2": 1
      "k2.k21": 1,
      "k2.k22": 1
      "k2.k22.k221": 1
    }
    :param key_suffix: should always be "" at initial call. This is used during recursion to keep
    track of how deep we are within a dict
    :param dic: the dictionary you want to build the key occurences map for
    :return: occurences map
    """
    occurrences_map = {}
    for key in dic:
        if key_suffix == "":
            suffixed_key = key
        else:
            suffixed_key = key_suffix + "." + key
        if suffixed_key in occurrences_map:
            occurrences_map[suffixed_key] += 1
        else:
            occurrences_map[suffixed_key] = 1
        if isinstance(dic[key], dict):
            # get occurrences map from children
            child_dict_occurrences_map = get_dict_key_occurrences_map(
                key_suffix=suffixed_key,
                dic=dic[key]
            )
            for child_key in child_dict_occurrences_map:
                if child_key in occurrences_map:
                    raise ValueError(f"Error while parsing DAG. Key '{child_key}' is defined twice"
                                     f"within the same environment")
                occurrences_map[child_key] = child_dict_occurrences_map[child_key]

    return occurrences_map


def check_dag_config_keys_defined_in_all_envs(env_configs: [dict], config_path: str) -> bool:
    required_key_occurrences = len(env_configs)
    occurrences_map: dict[str: int] = {}
    for env_config in env_configs:
        env_oc_map = get_dict_key_occurrences_map("", env_config)
        for key in env_oc_map.keys():
            if key in occurrences_map:
                occurrences_map[key] += 1
            else:
                occurrences_map[key] = 1

    should_fail = False
    problematic_keys = []
    for key, occ in occurrences_map.items():
        if occ != required_key_occurrences:
            should_fail = True
            problematic_keys.append(key)
    if should_fail:
        problematic_keys_err_string = '\n'.join(problematic_keys)
        raise ValueError(f"Problem while parsing DAG config. The following keys are not defined in "
                         f"all envs: \n {problematic_keys_err_string}."
                         f"\n DAG config path: file://{Path(config_path).absolute()}")
    return True


def validate_dag_config_content(doc: dict, config_path: str) -> bool:
    if not doc["envs"]:
        raise ValueError(f"Invalid DAG config. No envs specified. File path: {config_path}")
    if not doc["envs"]["dev"]:
        raise ValueError(f"Invalid DAG config. No dev env specified. File path: {config_path}")
    if not doc["envs"]["prod"]:
        raise ValueError(f"Invalid DAG config. No prod env specified. File path: {config_path}")
    check_dag_config_keys_defined_in_all_envs(doc["envs"].values(), config_path)
    return True


def adapt_dag_config_to_env(original_dag_config_path: str, env_dag_config_path: str, current_env: str) -> None:
    """
    Adds a env_{current_env}_ prefix to dag_name
    Keeps the config definition corresponding to env

    E.g.
    # both_envs_doc:
    dag_name: "test_1_separate_config"
    envs:
      dev:
        some_value: "value_for_dev"
      prod:
        some_value: "value_for_prod"

    # when run on dev, it gets turned into
    dag_name: "env_dev_test_1_separate_config"
    some_value: "value_for_dev"


    :param env_dag_config_path:
    :param current_env:
    :return:
    """
    with open(env_dag_config_path) as f:
        both_envs_doc = yaml.safe_load(f)
    validate_dag_config_content(both_envs_doc, original_dag_config_path)
    env_doc = both_envs_doc["envs"][current_env]
    env_doc["dag_name"] = f'env_{current_env}_{both_envs_doc["dag_name"]}'
    if not env_doc["dag_name"]:
        raise ValueError(f"Cannot adapt DAG config to env. dag_name not specified in f{env_dag_config_path}.")
    with open(env_dag_config_path, "w") as f:
        yaml.dump(env_doc, f)


def check_file_is_dag_config(filename: str):
    return filename == "dag_config.yml"


def check_has_dag_config(files: List[str]):
    has_dag_config = False
    for file in files:
        filename = os.path.basename(file)
        if check_file_is_dag_config(filename):
            has_dag_config = True
            if len(files) > 3:
                raise ValueError(f"Error while expanding DAG. More than one .py file in directory "
                                 f"containing DAG config. File: {file}")
    return has_dag_config

def recursive_overwrite(
        src: str,
        dest: str,
        current_dir_has_dag_config: bool,
        current_env: str,
        skip_build: Optional[bool] = False
):
    if os.path.isdir(src):
        if not os.path.isdir(dest):
            os.makedirs(dest)
            print(os.path.join(dest, "__init__.py"))
            open(os.path.join(dest, "__init__.py"), 'w').close()
        files = os.listdir(src)
        for f in files:
            recursive_overwrite(
                os.path.join(src, f),
                os.path.join(dest, f),
                check_has_dag_config(files),
                current_env,
                skip_build
            )
    else:
        if current_dir_has_dag_config:
            filename = os.path.basename(src)
            dag_folder_for_current_env = os.path.join(os.path.dirname(dest), f"env_{current_env}")
            if not os.path.isdir(dag_folder_for_current_env):
                os.makedirs(dag_folder_for_current_env)
            dest = os.path.join(dag_folder_for_current_env, filename)
            shutil.copyfile(src, dest)
            print ('skip build value: ', skip_build)
            if not skip_build:
                if check_file_is_dag_config(filename):
                    adapt_dag_config_to_env(src, dest, current_env)

        else:
            shutil.copyfile(src, dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--env', dest='env', type=str, help='Current environment. DAG renaming and dir creation relies'
                                                            ' on this')
    parser.add_argument('--src', dest='src', type=str, help='DAG src folder')
    parser.add_argument('--dest', dest='dest', type=str, help='DAG dest folder')

    args = parser.parse_args()
    recursive_overwrite(
        src=args.src,
        dest=args.dest,
        current_dir_has_dag_config=False,
        current_env=args.env
    )
