import subprocess
import argparse
import json
import os

from typing import List, Tuple
from simple_term_menu import TerminalMenu

GCS_CACHE_FILE = os.path.abspath(
    os.path.dirname(os.path.abspath(__file__))+'/gcs_files_cache.json'
)

def create_new_main_menu(files: List[str]):
    return TerminalMenu(
        files,
        title="Select the files you want to delete",
        multi_select=True,
        show_multi_select_hint=True,
    )


def fetch_and_cache_gcs_file_names():
    print("🔍 Fetching full file list from Airflow GCS bucket. This might take a while (>20s)...")
    cmd = f"gsutil ls -r gs://us-west1-airflow-us-west1-ad2f5a64-bucket/dags"
    process = subprocess.Popen(cmd, shell=True, stdin=None, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE)
    # The output from your shell command
    result = process.stdout.readlines()
    parsed_res = []

    if len(result) >= 1:
        for line in result:
            parsed_res.append(line.decode("utf-8").replace('\n', ''))
    output_json = { "values": parsed_res }
    with open(GCS_CACHE_FILE, 'w') as outfile:
        json.dump(output_json, outfile)


def find_dag_name_occurrences(dag_name: str):
    print(f"🔍 Scanning Airflow GCS bucket for dags named '{dag_name}'...")

    f = open(GCS_CACHE_FILE, "r")
    data = json.loads(f.read())
    parsed_res = []
    for file in data["values"]:
        if dag_name in file:
            parsed_res.append(file)
    return parsed_res


def is_truthy_input(input_str: str):
    return input_str in ["Y", "y", "yes", "true", "True", "aye", "ye boy", "maybe", "why not", True]


def delete_files(files_list: Tuple[str]):
    sorted_desc_files_list = list(files_list)
    sorted_desc_files_list.sort(key=len, reverse=True)
    for file in sorted_desc_files_list:
        print(f"🔪 Deleting {file}...")
        process = subprocess.Popen(f"gsutil rm {file}", shell=True, stdin=None, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE)
        gcs_cli_output = process.stdout.readlines()
        if len(gcs_cli_output) > 0:
            print(gcs_cli_output)


def render_menu_and_get_chosen_files(opts: List[str]):
    main_menu = create_new_main_menu(opts)
    menu_entry_indices = main_menu.show()
    return main_menu.chosen_menu_entries


def decide_and_maybe_use_cache():
    use_cache_file = False
    cache_file_exists = os.path.isfile(GCS_CACHE_FILE)
    if cache_file_exists:
        use_cache_file = input(f"Use GCS cache? (Y/N. Defaults to N): ")
        if not is_truthy_input(use_cache_file):
            os.remove(GCS_CACHE_FILE)
            fetch_and_cache_gcs_file_names()
    else:
        fetch_and_cache_gcs_file_names()
    return use_cache_file


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('dag_name', type=str,
                        help='Name of the dag *and its folder* that you want to remove')

    args = parser.parse_args()
    used_cache = decide_and_maybe_use_cache()

    opts = find_dag_name_occurrences(args.dag_name)

    if len(opts) == 0:
        print(f"😒 No matches for '{args.dag_name}' found in GCS bucket.")
        if used_cache:
            print("🙋‍ Maybe try again without using cache?")
    else:
        chosen_files = render_menu_and_get_chosen_files(opts)

        print("🚨️You're going to delete the following files from Airflow's GCS bucket:🚨")
        for file in chosen_files:
            print(f'💀 {file}')
        user_confirmed_deletion = input(f"Confirm? (Y/N. Defaults to N): ")
        if is_truthy_input(user_confirmed_deletion):
            delete_files(chosen_files)
            print("Done 🫡")
        else:
            print("*Puts dematerializer away*. Ok :(")

