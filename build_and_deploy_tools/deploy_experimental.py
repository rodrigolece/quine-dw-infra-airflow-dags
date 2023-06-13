# Purpose:
# 1. Builds and copies a dag to Airflow
# 2. Can also handle cleanup/its removal
#
# Good to know:
# It prefixes your dag with experimental_
#
# Why:
# Because we don't have Airflow configured to run locally. It's faster to bypass the GH
# build-and-deploy deploy pipeline and push DAG straight to Airflow
import argparse
import glob
import os

from google.cloud import storage

from build_dags_dir import recursive_overwrite, check_has_dag_config

GCS_EXPERIMENTAL_DIR_NAME = "experimental"
DAGS_BUCKET="us-west1-airflow-us-west1-ad2f5a64-bucket"
DAGS_DIR="dags"
TMP_BUILD_DIR=os.path.abspath(os.path.dirname(os.path.abspath(__file__))+'/../tmp_experimental_dags')
DAG_SRC_DIR=os.path.abspath(os.path.dirname(os.path.abspath(__file__))+'/../dags')

# def caca():
#     print(DAG_SRC_DIR)
# caca()


gcs_client = storage.Client(project='quine-ml-data')


def gcs_create_dir(dir_name: str):
    bucket = gcs_client.get_bucket('some_bucket')
    blob = bucket.blob('some/folder/name/')

    blob.upload_from_string('', content_type='application/x-www-form-urlencoded;charset=UTF-8')
    print(f'creating dir... {dir_name}')



def gcs_upload_dir(dag_dir_path: str):
    rel_paths = glob.glob(dag_dir_path + '/**', recursive=True)
    bucket = gcs_client.get_bucket(DAGS_BUCKET)
    for local_file in rel_paths:
        remote_path = f'{DAGS_DIR}/dags/cli_test/{"/".join(local_file.split(os.sep)[1:])}'
        if os.path.isfile(local_file):
            blob = bucket.blob(remote_path)
            blob.upload_from_filename(local_file)


def gcs_check_or_create_experimental_dir():
    dir_exists = False
    if not dir_exists:
        gcs_create_dir(GCS_EXPERIMENTAL_DIR_NAME)



def upload_to_airflow_bucket(src_path, dest_path):
    bucket = gcs_client.get_bucket(DAGS_BUCKET)
    if os.path.isfile(src_path):
        blob = bucket.blob(os.path.join(dest_path, os.path.basename(src_path)))
        blob.upload_from_filename(src_path)
        return
    for item in glob.glob(src_path + '/*'):
        if os.path.isfile(item):
            blob = bucket.blob(os.path.join(dest_path, os.path.basename(item)))
            blob.upload_from_filename(item)
        else:
            upload_to_airflow_bucket(
                item, os.path.join(dest_path, os.path.basename(item))
            )
#
# def deploy_dag(dag_name: str, dag_dir_path: str):
#
#     bucket = gcs_client.get_bucket('mybucket')
#
#     # local_path_to_dag = ''
#     # blob = bucket.blob('myfile')
#     # blob.upload_from_filename(f"{DAGS_DIR}/{local_path_to_dag}")
#
#     assert os.path.isdir(dag_dir_path)
#     for local_file in glob.glob(dag_dir_path + '/**'):
#         if not os.path.isfile(local_file):
#            deploy_dag(dag_name, local_file)
#     else:
#         gcs_path = f'{DAGS_BUCKET}/{DAGS_DIR}{os.path.basename(local_file)}'
#         remote_path = os.path.join(gcs_path, local_file[1 + len(local_path):])
#         blob = bucket.blob(remote_path)
#         blob.upload_from_filename(local_file)
#     print(f'⚙️ Uploading {dag_name}...')
#     print(f'👌 Successfully uploaded {dag_name}')


def delete_dag(dag_name: str):
    print(f'Deleting {dag_name}...')


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument('dag_name', type=str,
                        help='Name of the dag *and its folder* that you want to deploy')
    parser.add_argument('--skip-build', dest='skip_build', action='store_true',
                        help='Should skip the build step and upload dag dir as is')

    args = parser.parse_args()

    compiled_dag_path = f'{TMP_BUILD_DIR}/{args.dag_name}'
    recursive_overwrite(
        src=f'{DAG_SRC_DIR}/{args.dag_name}',
        dest=compiled_dag_path,
        current_dir_has_dag_config=False,
        current_env="experimental",
        skip_build=args.skip_build
    )

    print(f'⚙️ Uploading {args.dag_name}...')
    upload_to_airflow_bucket(
        src_path=compiled_dag_path,
        dest_path=f'dags/dags/{compiled_dag_path}',
    )
    print(f'👌 Successfully uploaded {args.dag_name}')