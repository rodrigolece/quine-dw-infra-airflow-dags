import datetime
from functools import partial

import airflow
from airflow.operators import trigger_dagrun
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator

from airflow_utils.bq_utils import (
    get_table_num_rows,
    load_gcs_to_bq,
    run_sql_delete_internal,
    run_sql_insert,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.skip_utils import skip_if_specified
from airflow_utils.misc import run_sub_dag_v2, store_variable_current_time

config = get_dag_config(__file__)
if config is None:
    raise Exception("DAG Config not found")

get_table_num_rows_wcfg = partial(get_table_num_rows, config=config)

alert_email_recipients = config["alert_emails_csv"].split(",")
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 1
PODS_NUMBER = 3

# Pass endpoint ID and bearer token to bq_utils functions for ease of use
# dw-bigquery-ops
run_sql_update_wcfg = partial(run_sql_update, config=config)
run_sql_insert_wcfg = partial(run_sql_insert, config=config)
load_gcs_to_bq_wcfg = partial(load_gcs_to_bq, config=config)
run_sql_delete_internal_wcfg = partial(run_sql_delete_internal, config=config)

# =======================================================================================

# Specific DAG data and tasks

# Transformations of config variables
GCS_PREFIX = "irreg"  # FIXED DUE TO INGESTION TABLE, BE CAREFUL IF CHANGING
CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")
TBL_INTERNAL_GCS_UPLOAD = config["tbl_embeddings_ingestion"]  # FIXED DUE TO INGESTION TABLE
BUCKET_PRS = config["bucket_prs"]
PRS_EMB_BUCKETPATH = f"prs_bq_dump/embeddings/{CUR_YYYY_MM_DD}{GCS_PREFIX}"


def continue_if_nrows_not_empty(prs_table_nrows):
    def inner_fn(**context):
        print(f"nrows!!: {prs_table_nrows}")
        if prs_table_nrows == 0:
            return "No_new_PRs_dummy_op"
        # run_sub_dag_v2 wraps config["dag_name_pr_dumptruck"] in a TaskGroup
        # The task group's id the actual task's id, but with the env_{env_name}_ prefix removed
        tg_name = config["dag_name_pr_dumptruck"].replace("env_prod_", "").replace("env_dev_", "")
        return f'{tg_name}.{config["dag_name_pr_dumptruck"]}'
        # dag_run_start_date = context['dag_run'].start_date
        # if dag_run_start_date.weekday() != 0:  # check if Monday
        #     return 'task_a'
        # return 'trigger_other_dag'

    return inner_fn


store_var_finish_time = store_variable_current_time(f"finished_dag_{config['dag_name']}")

# =======================================================================================

data_new_quine_users_pr_dump_nrows = "{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-temp.quine_users_new_text_for_pr_inference') }}"

with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 6, 12),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
        "email_on_retry": False,
        "email_on_failure": True,
        "email": alert_email_recipients,
    },
) as dag:
    skip_if_no_new_prs = BranchPythonOperator(
        task_id="continue_if_pr_table_not_empty",
        python_callable=continue_if_nrows_not_empty(data_new_quine_users_pr_dump_nrows),
    )

    (
        run_sql_update_wcfg("_internal", "quine_users_new_text_for_pr_inference")
        >> get_table_num_rows_wcfg(
            dataset="temp", table_name="quine_users_new_text_for_pr_inference"
        )
        >> skip_if_no_new_prs
        >> run_sub_dag_v2(
            config["dag_name_pr_dumptruck"],
            conf={
                "dumptruck_from_dataset": "temp",
                "dumptruck_from_table": "quine_users_new_text_for_pr_inference",
                "gcs_prefix": GCS_PREFIX,
            },
        )
        >> load_gcs_to_bq_wcfg(
            BUCKET_PRS,
            PRS_EMB_BUCKETPATH,
            f"_internal.{TBL_INTERNAL_GCS_UPLOAD}_{GCS_PREFIX}",
            doc_md_addl="Load issue dumptruck Data",
        )
        >> run_sql_insert_wcfg("scraper", "github_pr_embeddings_irreg")
        >> store_var_finish_time
    )  # type: ignore

    (
        skip_if_no_new_prs >> DummyOperator(task_id="No_new_PRs_dummy_op") >> store_var_finish_time
    )  # type: ignore
