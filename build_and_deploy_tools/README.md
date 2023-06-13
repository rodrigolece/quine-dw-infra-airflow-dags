
# build_dags_dir.py:
Used in the GitHub workflow to build dags. Not intended for manual usage

# deploy_experimental.py:
Utility script for quick-and-dirty deployments while doing experiments 
Use this when you want something deployed straight to our cloud Airflow instance

## Prereqs:
- pip3 install requirements.txt
- gcp console installed and authenticated locally

## Usage:
`python3 build_and_deploy_tools/deploy_experimental.py```
- pushes the code as is, aka dumb copy
or
`python3 build_and_deploy_tools/deploy_experimental.py --skip-build`
- runs the build step and compiles your `dag_config.yml` for the `experimental` env 
  - 🚨 Make sure you have an `experimental` environment subsection in your `dag_config.yml`. Same as you do for dev or prod
- uploads the above output to Airflow's GCS bucket

# cleanup.py:
Utility script that searches for all occurrences of supplied string in the Airflow GCS bucket
Can also handle their deletion

## Usage:
`python3 build_and_deploy_tools/cleanup.py my_dag_name`
- use the included CLI selector tool to specify which files you want to delete
- confirm -> delete
