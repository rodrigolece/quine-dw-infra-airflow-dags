import datetime

import airflow
from airflow.models import Variable
from airflow.decorators import task

from airflow_utils.bq_utils import get_table_num_rows, run_sql_update, run_sql_delete_internal
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

alert_email_recipients = config["alert_emails_csv"].split(",")
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "ML team",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "pre_execute": skip_if_specified,
    "start_date": YESTERDAY,
    "email_on_retry": False,
    "email_on_failure": True,
    "email": alert_email_recipients,
}


NODES_NUMBER = 1
PODS_NUMBER = 6
PODS_IMAGE_VERSION = config["pods_image_version"]


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    RS_NAME = "gql_repo_metadata"
    SOURCE_DATASET = "_internal"
    SOURCE_TABLE = {"orig": "source_gql_repo_metadata", "sched": "source_gql_repo_metadata_sched"}
    SOURCE_TABLE_ID = {key: f"{SOURCE_DATASET}.{table}" for key, table in SOURCE_TABLE.items()}
    # TOPIC_ID = {"orig": config["queue_topic_id"], "sched": config["queue_sched_topic_id"]}
    # TOPIC_SUB_ID = {"orig": config["queue_sub_id"], "sched": config["queue_sched_sub_id"]}
    TOPIC_ID = config["queue_topic_id"]  # , "sched": config["queue_sched_topic_id"]}
    TOPIC_SUB_ID = config["queue_sub_id"]  # , "sched": config["queue_sched_sub_id"]}

    # XCOM
    xcom_source_nrows = {
        key: f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-{tbl_id}') }}}}"
        for key, tbl_id in SOURCE_TABLE_ID.items()
    }

    tbl_keys = set(SOURCE_TABLE.keys())
    assert all(tbl_keys == set(x.keys()) for x in [SOURCE_TABLE_ID, xcom_source_nrows])

    # LARGER TASK SPECS

    populate_queue = {
        key: populate_queue_generic(
            topic_id=TOPIC_ID,
            endpoint=f"/populate-paginated-repos-queue/gql-scraper/{TOPIC_ID}",
            params={
                "psk": CR_PSK,
                "source_table": SOURCE_TABLE_ID[key],
                "num_repos": xcom_source_nrows[key],
            },
            u_id=key,
            config=config,
        )
        for key in tbl_keys
    }

    await_queue = {
        key: await_queue_exhaustion(
            subscription_id=TOPIC_SUB_ID,
            poke_interval=5,
            empty_for=4,
            task_id=f"await_gql_repo_queue_finish_{key}",
            config=config,
        )
        for key in tbl_keys
    }

    create_rs = create_replicaset(
        display_name=RS_NAME,
        endpoint=f"/gql-scraper-replicaset/create/{RS_NAME}",
        num_pods=PODS_NUMBER,
        image_label=config["pods_image_version"],
        config=config,
    )

    delete_rs = delete_replicaset(
        display_name=RS_NAME,
        endpoint=f"/gql-scraper-replicaset/delete/{RS_NAME}",
        config=config,
    )

    @task(task_id=f"store_gql_repo_metadata_time", provide_context=True)
    def store_gql_repo_metadata_time(**kwargs):
        Variable.set(config["var_queue_1_complete"], datetime.datetime.utcnow().isoformat())

    # TASK SCHEDULE GRAPH

    # pylint: disable=expression-not-assigned
    (
        run_sql_delete_internal(SOURCE_TABLE["orig"], not_found_ok=True, config=config)
        >> run_sql_delete_internal(SOURCE_TABLE["sched"], not_found_ok=True, config=config)
        # >> run_sql_update("current", "monitoring_github_repos", config=config)
        >> run_sql_update(SOURCE_DATASET, SOURCE_TABLE["orig"], config=config)  # sched = same file
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)
        >> get_table_num_rows(SOURCE_DATASET, SOURCE_TABLE["orig"], config=config)
        >> populate_queue["orig"]
        >> create_rs
        >> make_sleep_task(num_seconds=300)
        >> await_queue["orig"]
        >> store_gql_repo_metadata_time()
        >> get_table_num_rows(SOURCE_DATASET, SOURCE_TABLE["sched"], config=config)
        >> populate_queue["sched"]
        >> make_sleep_task(num_seconds=300)
        >> await_queue["sched"]
        >> delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore (it *is* used....)


# sleep_task => since it can take a few minutes for the monitoring service to notice messages
