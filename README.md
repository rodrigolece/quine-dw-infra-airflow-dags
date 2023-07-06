## Contribution guide
TL;DR (doubles as checklist):
- Each DAG should live in a separate subdirectory in `/dags`
- Each DAG dir must have at least a `.py` file for the DAG
- The DAG file above **must** declare the DAG name using 
`get_dag_config(os.path.join(os.path.dirname(os.path.abspath(__file__)), "dag_config.yml"))["dag_name"]` imported as
such `from airflow_utils.dag_configs import get_dag_config`
🚨 **Do not use static strings when declaring DAG names** 🚨
- Each DAG dir must have a `dag_config.yml` file for the DAG
  - the YAML file must have a `dag_name: ` key. The value can be anything you want

## Tools
Check out `./build_and_deploy_tools` for two cli scripts that handle:
- quick upload to Airflow for experimenting
- cleanup of old DAGs

## To test build step locally 
In the rood of the project, run 
`python3 build_and_deploy_tools/build_dags_dir.py --env=prod --src=./dags --dest=./tmp-dags`
Note: ./tmp-dags is already added to .gitignore


### 📝 Important to know
The build and deploy workflows get triggered on dev and prod branches
It creates different DAGs depending on the branch that you've pushed to
The build workflow takes every DAG directory in `/dags` and expands it according to the env it builds for (works recursively)
Build steps:
- if dir contains a `dag_config.yml` file:
  - creates a `/dag/env_{env_name}/{dag_dir_name}` dir containing all the files in `/dag/{dag_dir_name}`
  - **renames the `dag_name: {dag_name_value}` value in corresponding `dag_config.yml` to `env_{env_name}_{dag_name_value}`
- otherwise, it copies everything else keeping the same dir structure

Example 1:
We have a `/dags/example_dag` dir, with `/dags/example_dag/dag_config.yml`, `/dags/example_dag/__init__.py` and 
`/dags/example_dag/actual_dag_code.py`
`dag_config.yml` contains two lines:

```dotenv
dag_name: test_1_separate_config
some_other_value_1: foo
some_other_value_2: bar
```

When **building on dev branch**:
- We'll end up with a `/dags/example_dag/env_dev` dir, containing:
  - `/dags/example_dag/env_dev/__init__.py` (unchanged)
  - `/dags/example_dag/env_dev/actual_dag_code.py` (unchanged)
  - `/dags/example_dag/env_dev/dag_config.yml` only `dag_name` line changes as below:
```dotenv
dag_name: env_dev_test_1_separate_config
some_other_value_1: foo
some_other_value_2: bar
```

When **building on prod branch**:
- We'll end up with a `/dags/example_dag/env_prod` dir, containing:
  - `/dags/example_dag/env_prod/__init__.py` (unchanged)
  - `/dags/example_dag/env_prod/actual_dag_code.py` (unchanged)
  - `/dags/example_dag/env_prod/dag_config.yml` only `dag_name` line changes as below:

```dotenv
dag_name: env_prod_test_1_separate_config
some_other_value_1: foo
some_other_value_2: bar
```

## Airflow orchestration

Airflow does much of the heavy lifting for us in running the tasks, and this is not the place to provide a general introduction to this tool. Please take a look at the many and varied tutorials and documentation available online. However, a minimal amount of instructions are provided below to get you started.

We currently host Airflow via GCP Composer, and the environment can be found [here](https://console.cloud.google.com/composer/environments?project=quine-ml-data). From this list, open the web UI. From within the UI, one can run the overall flow by clicking on the "run" button next to `overall_dw_update` and select "Trigger DAG".

### Run a subset tasks

![Airflow Run](./assets/img/airflow_run.png)

Frequently one may wish to skip tasks, and while this cannot be done interactively, it can be specified a priori. In this case, select "Trigger DAG with config". Here, supply a JSON of tasks that you want to skip, as e.g. below:

E.g. to skip the GHA update, and to use an existing `_internal.source_recles` table as the source for the RECLES job, supply:
```json
{
  "skip_tasks": ["gha_data_update", "recles.cr_bq_delete_source_recles", "recles.cr_run_sql__internal--source_recles", "recles.cr_run_sql_current--monitoring_github_commits"]
}
```

Alternatively if one wishes to skip RECLES, supply the following, where the `skipped_recles_run_id` should be given as the last RECLES run whose data you want to pick up instead. (If you have no such previous run, you can't really skip RECLES.)
```json
{
  "skip_tasks": ["gha_data_update", "recles.subtask_recles", "gha_data_update"],
  "skipped_recles_run_id": "manual__2022-10-27T09:00:33.967661+00:00"
}
```


### Our Airflow workflow setup
Most of our tasks run in our GKE cluster, and it is something of a pain to authenticate and run arbitrary commands against an external k8s cluster from Airflow. This is the reason that the `dw-kube-administrator` service exists (the sibling folder [here](../dw-kube-administrator/)) -- we can setup any endpoint we like there to speak to our GKE cluster via the `kubernetes` Python client. Airflow is then effectively restricted to calling endpoints to achieve its goals -- this enables a happy separation of business logic and orchestration (to a large degree, but not absolute).

#### http connections
Airflow speaks to two different endpoints, and the HTTP addresses of both connections (`dw-infra` and `dw-bigquery-ops`) are set up via the Airflow `Connections` panel (this is essentially mandatory in Airflow) -- see the image below

![Airflow Connections](./assets/img/airflow_connections.png)


#### The overall workflow

The following graph is specified by [overall_dw_update.py](dags/overall_dw_update/overall_dw_update.py)
![Airflow Overall Workflow](./assets/img/airflow_overall_dag.png)
and consists of the following steps (see the parent folder for an alternative view).

1. `gha_data_update`: using `dw-infra` to start the GCP Workflow to execute all the BigQuery scripts to update the most recent 3-7 days' of GHA data (idempotent).
1. `recles`: is a TaskGroup that runs a few SQL scripts against BQ to specify the source table, and then runs the subgraph specified in [recles/airflow_e2e_recles_job.py](dags/recles/airflow_e2e_recles_job/airflow_e2e_recles_job.py) for the large GitHub clone and log extraction job.
1. `subtask_gql_repo_metadata`: runs the subgraph specified in [airflow_gql_repo_metadata.py](dags/airflow_gql_repo_metadata/airflow_gql_repo_metadata.py) to run the GQL scraper on 8 workers for repo metadata for the most recently added repos, frequently changed repos, and a annual update cycle for the remainder.
1. `commits_load`: a sequence of BQ scripts to load data from the output of RECLES in GCS into a set of data in BQ which excludes previously loaded commits (so you can freely query for more data than you need in RECLES, and this step will remove unnecessary inserts to avoid duplication).
1. `subtask_gql_user_emails`: runs the subgraph specified in [airflow_gql_user_emails.py](dags/gql_scrapers/airflow_gql_user_emails/airflow_gql_user_emails.py) to run the GQL scraper on 8 workers to obtain any user emails specified in the RECLES data for which we have no known user associated.
1. `commits_post_proc`: is a TaskGroup that runs a number of SQL scripts to resolve commit data at a (user, language) level and then insert the result into the relevant output tables.
1. `subtask_topic_inference`: runs the subgraph specified in [airflow_topic_inference.py](dags/airflow_topic_inference/airflow_topic_inference.py) to infer Quine Topics from the description, user topics and README associated with all repos encountered during the RECLES scrape.
    * It would be sensible to add in the union here of the `subtask_gql_repo_metadata` and `recles` repos, since the description and topics may have changed too, but this is unnecessarily expensive at the time of writing since RECLES is only defined for repos with >=1 star.
1. `bq_final`: a TaskGroup which updates `current.github_repos` and a few other tables such that this workflow is (when run in its entirety) idempotent.

Much of airflow is ~ self-documenting. Almost all of the tasks defined in the above DAGs are simply calls to the endpoints mentioned above. So all business logic can be traced to the relevant endpoint, and then looked up in the respective service.

#### Skip task logic
Logic for skipping tasks is not enabled by default. See the function `skip_if_specified` within [overall_dw_update.py](dags/overall_dw_update/overall_dw_update.py), and the setup lines for the DAG e.g.

```python
with airflow.DAG(
    ...
    schedule_interval=None,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,  ## <----
        "trigger_rule": "none_failed",
    },
) as dag:
```

The `pre_execute` function is run before each task, and the `skip_if_specified` function checks to see if the current task name is within the list of specified tasks to skip.