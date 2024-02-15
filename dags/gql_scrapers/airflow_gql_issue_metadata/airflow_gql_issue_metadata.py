import datetime

import airflow
from airflow.decorators import task
from airflow.models import Variable

from airflow_utils.bq_utils import get_table_num_rows, run_sql_update, run_sql_delete_internal
from airflow_utils.dag_configs import get_dag_config_unsafe, make_dag_args
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time

config = get_dag_config_unsafe(__file__)
YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)


NODES_NUMBER = 1
PODS_NUMBER = 4
PODS_IMAGE_VERSION = config["pods_image_version"]


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    default_args=make_dag_args(config=config, start_date=YESTERDAY),
) as dag:
    RS_NAME = "gql_issue_metadata"
    SOURCE_DATASET = "_internal"
    SOURCE_TABLE = "source_gql_issue_metadata"
    SOURCE_TABLE_ID = ".".join((SOURCE_DATASET, SOURCE_TABLE))
    TOPIC_ID = config["queue_topic_id"]


    @task(task_id=f"get_source", provide_context=True)
    def read_source_from_conf(**context):
        conf = context["dag_run"].conf or {}
        if "alternate_source" in conf:
            dataset, table = conf["alternate_source"].split(".", maxsplit=1)
            Variable.set("dataset", dataset)
            Variable.set("table", table)
            Variable.set("alternate_source", True)
        else:
            Variable.set("dataset", SOURCE_DATASET)
            Variable.set("table", SOURCE_TABLE)
            Variable.set("alternate_source", False)


    # LARGER TASK SPECS

    def _populate_queue_task(dataset: str, table: str):
        xcom_source_nrows = (
            f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-{dataset}.{table}') }}}}"
        )

        return populate_queue_generic(
            topic_id=TOPIC_ID,
            endpoint=f"/populate-paginated-repos-queue/gql-scraper/{TOPIC_ID}",
            params={
                "psk": CR_PSK,
                "source_table": f"{dataset}.{table}",
                "num_repos": xcom_source_nrows,
                "repos_per_message": 64,
            },
            config=config,
        )


    await_queue = await_queue_exhaustion(
        subscription_id=config["queue_sub_id"],
        poke_interval=5,
        empty_for=4,
        task_id="await_gql_issue_metadata_queue_finish",
        config=config,
    )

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

    # TASK SCHEDULE GRAPH

    # pylint: disable=expression-not-assigned
    (
        read_source_from_conf()

        # will be skipped if an alternate source table is provided
        >> run_sql_delete_internal(
            table_name=SOURCE_TABLE,
            not_found_ok=True,
            config=config,
            skip_task=bool(Variable.get("alternate_source", False)),
        )
        >> run_sql_update(
            dataset=SOURCE_DATASET,
            query_name=SOURCE_TABLE,
            config=config,
            skip_task=bool(Variable.get("alternate_source", False)),
        )

        >> resize_pool("up", config["node_pool"], to_size=NODES_NUMBER, config=config)
        >> make_sleep_task(num_seconds=30)

        >> get_table_num_rows(
            Variable.get("dataset", SOURCE_DATASET),
            Variable.get("table", SOURCE_TABLE),
            config=config,
        )
        >> _populate_queue_task(
            Variable.get("dataset", SOURCE_DATASET),
            Variable.get("table", SOURCE_TABLE),
        )

        >> create_rs
        >> make_sleep_task(
            num_seconds=300
        )  # can take a few minutes for the monitoring service to notice messages
        >> await_queue
        >> delete_rs
        >> resize_pool("down", config["node_pool"], to_size=0, config=config)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
