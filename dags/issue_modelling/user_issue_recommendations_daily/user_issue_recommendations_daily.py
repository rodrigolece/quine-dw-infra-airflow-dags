import datetime
from functools import partial

import airflow
from airflow.operators import trigger_dagrun
from airflow.operators.dummy import DummyOperator  # type: ignore
from airflow.operators.python import BranchPythonOperator, PythonOperator

from airflow_utils.bq_utils import (
    get_table_num_rows,
    load_gcs_to_bq,
    run_sql_delete_internal,
    run_sql_insert,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.misc import (
    BT_UPDATE_TABLE_DATE_STR_PREFIX,
    run_sub_dag_v2,
    store_variable_current_time,
)
from airflow_utils.skip_utils import skip_if_specified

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
CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")
TBL_INTERNAL_GCS_UPLOAD = config["tbl_embeddings_ingestion"]
BUCKET_PRS = config["bucket_prs"]
PRS_EMB_BUCKETPATH = f"prs_bq_dump/embeddings/{CUR_YYYY_MM_DD}"

DAG_CONF_DUMPTRUCK = {
    "dumptruck_from_dataset": "temp",
    "dumptruck_from_table": "quine_users_daily_pr_dump_for_inference",
}
DAG_CONF_BIGTABLE = {
    "override_tables": {
        "update": {
            "tables": [
                "gh_issues_sorted_by_score_for_user_by_repo",
                "gh_issues_count_for_user_by_repo_filtered",
                "gh_issues_issues_cnt_for_user_by_repo",
            ]
        },
        "purge": {
            "previous_to_date_str": "{{ts_nodash}}",
            "tables": [
                "gh_issues_sorted_by_score_for_user_by_repo",
                "gh_issues_count_for_user_by_repo_filtered",
                "gh_issues_issues_cnt_for_user_by_repo",
            ],
        },
    },
}

# !!CAREFUL WITH THIS ONE!! It gets used for both `serving_prod.github_issue_recommendations_for_users`
# and gets passed to BigTable afterwards via `bt_fast_serve`. Make sure you're using the same
# format.
DAY_OF_EXECUTION_STR = BT_UPDATE_TABLE_DATE_STR_PREFIX + "{{ts_nodash}}"


def continue_if_nrows_not_empty(prs_table_nrows):
    def inner_fn(**context):
        print(f"nrows!!: {prs_table_nrows}")
        if prs_table_nrows == 0:
            return "No_new_PRs_dummy_op"
        # run_sub_dag_v2 wraps config["dag_name_pr_dumptruck"] in a TaskGroup
        # The task group's id the actual task's id, but with the env_{env_name}_ prefix removed
        tg_name = config["dag_name_pr_dumptruck"].replace("env_prod_", "").replace("env_dev_", "")
        return f'{tg_name}.{config["dag_name_pr_dumptruck"]}'

    return inner_fn


store_var_finish_time = store_variable_current_time(f"finished_dag_{config['dag_name']}")

# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 5, 15),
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
    # >> get_table_num_rows("_internal", "source_gql_issue_metadata")
    data_daily_quine_users_pr_dump_nrows = "{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-temp.quine_users_daily_pr_dump_for_inference') }}"

    skip_if_no_new_prs = BranchPythonOperator(
        task_id="continue_if_pr_table_not_empty",
        python_callable=continue_if_nrows_not_empty(data_daily_quine_users_pr_dump_nrows),
    )

    (
        run_sql_update_wcfg("_internal", "quine_users_daily_pr_dump_for_inference")  # get new PRs
        >> get_table_num_rows_wcfg(
            dataset="temp", table_name="quine_users_daily_pr_dump_for_inference"
        )
        >> skip_if_no_new_prs
        >> run_sub_dag_v2(
            config["dag_name_pr_dumptruck"], conf=DAG_CONF_DUMPTRUCK
        )  # Run PR dumptruck DAG for new PRs
        >> load_gcs_to_bq_wcfg(  # load embeddings from GCS (output of PR dumptruck) -> BQ
            BUCKET_PRS,
            PRS_EMB_BUCKETPATH,
            f"_internal.{TBL_INTERNAL_GCS_UPLOAD}",
            doc_md_addl="Load issue dumptruck Data",
        )
        >> run_sql_insert_wcfg("scraper", "github_pr_embeddings")  # load embeddings
        # deprecated BQ tasks also shown below
        # >> run_sql_update_wcfg("_internal", "quine_user_prs_vector_prototypes")  # get user embeds
        # >> run_sql_update_wcfg("_internal", "quine_user_issue_recommendations")  # score all issues
        >> run_sub_dag_v2(config["dag_name_issuemodel_posthoc"])
        >> run_sql_update_wcfg(  # create serving_prod tables for serving Issues For You
            "serving_prod",
            "github_issue_recommendations_for_users",
            day_of_execution_str=DAY_OF_EXECUTION_STR,
        )
        >> run_sub_dag_v2(
            config["dag_name_bt_fast_serve"], conf=DAG_CONF_BIGTABLE
        )  # push to BigTable
        >> store_var_finish_time
    )  # type: ignore  (not unused: defines the DAG structure for Airflow)

    # >> add_row_to_bt_table(
    #     config=config,
    #     bt_table_name="_internal_tables_update_date_str",
    #     row_key="gh_issues_sorted_by_score_for_user_by_repo",
    #     family_col_value_tuples=[
    #         ["cf1", "table_name", "gh_issues_sorted_by_score_for_user_by_repo"],
    #         ["cf1", "str", "doestr_{{ts_nodash}}"],
    #     ]
    # ) \
    # >> add_row_to_bt_table(
    #     config=config,
    #     bt_table_name="_internal_tables_update_date_str",
    #     row_key="gh_issues_count_for_user_by_repo_filtered",
    #     family_col_value_tuples=[
    #         ["cf1", "table_name", "gh_issues_count_for_user_by_repo_filtered"],
    #         ["cf1", "str", "doestr_{{ts_nodash}}"],
    #     ]
    # ) \
    # >> add_row_to_bt_table(
    #     config=config,
    #     bt_table_name="_internal_tables_update_date_str",
    #     row_key="gh_issues_issues_cnt_for_user_by_repo",
    #     family_col_value_tuples=[
    #         ["cf1", "table_name", "gh_issues_issues_cnt_for_user_by_repo"],
    #         ["cf1", "str", "doestr_{{ts_nodash}}"],
    #     ]
    # )
    (
        skip_if_no_new_prs >> DummyOperator(task_id="No_new_PRs_dummy_op") >> store_var_finish_time
    )  # type: ignore
