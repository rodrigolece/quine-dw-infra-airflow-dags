import datetime
import logging
import os
from functools import partial

import airflow
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators import trigger_dagrun

from airflow_utils.bq_utils import (
    load_gcs_to_bq,
    run_sql_delete_internal,
    run_sql_insert,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.misc import make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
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


@task(task_id=f"get_reingestion_status", provide_context=True)
def read_reingestion_status_from_conf(**context):
    conf = context["dag_run"].conf or {}
    if "reingestion" not in conf:
        logging.warning(
            "No 'reingestion' key found in config. Found: {:s}".format(",".join(conf.keys()))
        )
    reingestion = conf.get("reingestion", "False")
    Variable.set("elastic_issue_reingestion", reingestion.upper())


# =======================================================================================

with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 4, 26),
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
        "email": alert_email_recipients
    },
) as dag:

    (
        read_reingestion_status_from_conf()
        >> make_sleep_task(60, doc_md="wait for user to check reingestion status is correct.")
        >> run_sql_update_wcfg(
            "_internal",
            "daily_quine_users_pr_dump",
            reingestion="{{ var.value.elastic_issue_reingestion }}",
        )
        # --- Subtask: Dumptruck
        >> trigger_dagrun.TriggerDagRunOperator(
            task_id=config["dag_name_pr_dumptruck"],
            trigger_dag_id=config["dag_name_pr_dumptruck"],
            wait_for_completion=True,
            poke_interval=60 * 5,
            retries=1,
            conf={
                "dumptruck_from_dataset": "temp",
                "dumptruck_from_table": "daily_quine_users_pr_dump_for_inference",
            },
        )
        # --- Subtask complete: load data to BQ and insert into `scraper.github_issue_embeddings`
        >> load_gcs_to_bq_wcfg(
            BUCKET_PRS,
            PRS_EMB_BUCKETPATH,
            f"_internal.{TBL_INTERNAL_GCS_UPLOAD}",
            doc_md_addl="Load issue dumptruck Data",
        )
        >> run_sql_insert_wcfg("scraper", "github_pr_embeddings")
        # >> run_sql_delete_internal_wcfg(TBL_INTERNAL_GCS_UPLOAD, not_found_ok=False)
    )
