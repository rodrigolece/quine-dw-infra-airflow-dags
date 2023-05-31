import datetime
from functools import partial

import airflow
from airflow.operators import trigger_dagrun
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

from airflow_utils.bq_utils import (
    get_table_num_rows,
    load_gcs_to_bq,
    run_sql_delete_internal,
    run_sql_insert,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.misc import BT_UPDATE_TABLE_DATE_STR_PREFIX
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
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


def continue_if_nrows_not_empty(prs_table_nrows):
    def inner_fn(**context):
        print(f"nrows!!: {prs_table_nrows}")
        if prs_table_nrows == 0:
            return "No_new_PRs_dummy_op"
        return config["dag_name_pr_dumptruck"]
        # dag_run_start_date = context['dag_run'].start_date
        # if dag_run_start_date.weekday() != 0:  # check if Monday
        #     return 'task_a'
        # return 'trigger_other_dag'

    return inner_fn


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

    daily_quine_users_pr_dump = run_sql_update_wcfg(
        "_internal", "quine_users_daily_pr_dump_for_inference"
    )
    get_daily_quine_users_pr_dump_table_num_rows = get_table_num_rows_wcfg(
        dataset="temp", table_name="quine_users_daily_pr_dump_for_inference"
    )

    run_pr_dumptruck = trigger_dagrun.TriggerDagRunOperator(
        task_id=config["dag_name_pr_dumptruck"],
        trigger_dag_id=config["dag_name_pr_dumptruck"],
        wait_for_completion=True,
        poke_interval=60 * 5,
        retries=1,
        conf={
            "dumptruck_from_dataset": "temp",
            "dumptruck_from_table": "quine_users_daily_pr_dump_for_inference",
        },
    )

    load_pr_dumptruck_gcs_output_to_bq = load_gcs_to_bq_wcfg(
        BUCKET_PRS,
        PRS_EMB_BUCKETPATH,
        f"_internal.{TBL_INTERNAL_GCS_UPLOAD}",
        doc_md_addl="Load issue dumptruck Data",
    )

    load_pr_embeddings = run_sql_insert_wcfg("scraper", "github_pr_embeddings")
    build_user_prs_normalized_average_user_vector = run_sql_update_wcfg(
        "_internal", "user_prs_normalized_average_vector"
    )

    build_serving_prod_table = run_sql_update_wcfg(
        "serving_prod",
        "github_issue_recommendations_for_users",
        # !!CAREFUL WITH THIS ONE!! It also gets passed down below, to bt_fast_serve. Make
        # sure you're using the same format.
        day_of_execution_str=BT_UPDATE_TABLE_DATE_STR_PREFIX + "{{ts_nodash}}",
    )
    dummy_op = DummyOperator(task_id="No_new_PRs_dummy_op")

    (
        daily_quine_users_pr_dump
        >> get_daily_quine_users_pr_dump_table_num_rows
        >> skip_if_no_new_prs
        >> run_pr_dumptruck
        >> load_pr_dumptruck_gcs_output_to_bq
        >> load_pr_embeddings
        >> build_user_prs_normalized_average_user_vector
        >> build_serving_prod_table
        >> trigger_dagrun.TriggerDagRunOperator(
            task_id=config["dag_name_bt_fast_serve"],
            trigger_dag_id=config["dag_name_bt_fast_serve"],
            wait_for_completion=True,
            poke_interval=300,
            retries=1,
            conf={
                "override_tables": {
                    "update": {
                        "tables": [
                            "gh_issues_sorted_by_score_for_user_by_repo",
                            "gh_issues_count_for_user_by_repo_filtered",
                            "gh_issues_issues_cnt_for_user_by_repo",
                        ]
                    },
                    "purge": {
                        "previous_to_date_str": str("{{ts_nodash}}"),
                        "tables": [
                            "gh_issues_sorted_by_score_for_user_by_repo",
                            "gh_issues_count_for_user_by_repo_filtered",
                            "gh_issues_issues_cnt_for_user_by_repo",
                        ],
                    },
                },
            },
        )
    )  # \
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

    skip_if_no_new_prs >> dummy_op
