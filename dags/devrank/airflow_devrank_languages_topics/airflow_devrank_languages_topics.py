import datetime

import airflow

from airflow_utils.bq_utils import run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified


config = get_dag_config(__file__)
# AIRFLOW SETUP
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)
SKIPPED_AS_SUCCESS = False  # Not used


NODES_NUMBER = 2
PODS_NUMBER = 2


# def populate_queue_from_table(topic_id: str, table_name: str):
#     return SimpleHttpOperator(
#         task_id=f"populate_devrank_queue_{topic_id}_from_devrank.{table_name}",
#         doc_md=f"Populate Devrank's Pub/Sub queue '{topic_id}' with 'devrank.{table_name}'",
#         http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
#         endpoint=f"/populate-queue-from-table/devrank-lang-topics/{topic_id}",
#         # NB: lang-topics above is not a mistake, there are inconsistent names throughout
#         method="GET",
#         data={
#             "psk": CR_PSK,
#             "source_table": f"devrank.{table_name}",
#         },
#         headers={
#             "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
#         },
#     )


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 3, 6),
    schedule_interval=None,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
    },
) as dag:

    # LARGER TASK SPECS
    RS_NAME = "devrank_language_topics"
    SOURCE_TABLE = "source_pagination_langs_topics"
    TOPIC_ID = config["queue_topic_id"]

    update_pagination_source = run_sql_update(
        dataset="devrank",
        query_name=SOURCE_TABLE,
        config=config,
        num_days_prior=6,
        param_num_days_prior=True,
    )

    populate_queue = populate_queue_generic(
        TOPIC_ID,
        endpoint=f"/populate-queue-from-table/devrank-lang-topics/{TOPIC_ID}",
        params={"psk": CR_PSK, "source_table": f"devrank.{SOURCE_TABLE}"},
        config=config,
        # u_id=f"from_devrank.{SOURCE_TABLE}",
    )

    await_queue = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=5,
        empty_for=4,
        task_id="await_devrank_job_queue_finish",
        config=config,
    )

    create_rs = create_replicaset(
        display_name=RS_NAME,
        endpoint=f"/devrank-job-replicaset/create/{RS_NAME}",
        num_pods=PODS_NUMBER,
        image_label=config["pods_image_version"],
        config=config,
    )

    delete_rs = delete_replicaset(
        display_name=RS_NAME,
        endpoint=f"/devrank-job-replicaset/delete/{RS_NAME}",
        config=config,
    )

    # pylint: disable=expression-not-assigned
    (
        run_sql_update(
            dataset="devrank", query_name="authorship_by_repos", config=config
        )
        >> update_pagination_source
        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)
        >> populate_queue
        >> create_rs
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue
        >> delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
    )
