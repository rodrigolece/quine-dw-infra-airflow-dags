import datetime
from functools import partial
from typing import Optional

import airflow

from airflow_utils.bq_utils import (
    export_dw_table,
    get_table_num_rows,
    run_sql_delete_internal,
    run_sql_update,
)
from airflow_utils.dag_configs import get_dag_config_unsafe
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task, store_variable_current_time
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config_unsafe(__file__)
if config is None:
    raise Exception("Unable to load config for %s", __file__)

YESTERDAY = datetime.datetime.now() - datetime.timedelta(days=1)
default_args = {
    "owner": "ML team",
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=10),
    "start_date": YESTERDAY,
    "pre_execute": skip_if_specified,
    "trigger_rule": "none_failed",
}


NODES_NUMBER = 7
PODS_NUMBER = 42

# Pass endpoint ID and bearer token to bq_utils functions for ease of use
# dw-bigquery-ops
get_table_num_rows_wcfg = partial(get_table_num_rows, config=config)
run_sql_update_wcfg = partial(run_sql_update, config=config)
run_sql_delete_internal_wcfg = partial(run_sql_delete_internal, config=config)

# dw-infra-gcp-admin
populate_queue_generic_wcfg = partial(populate_queue_generic, config=config)
await_queue_exhaustion_wcfg = partial(await_queue_exhaustion, config=config)
resize_pool_wcfg = partial(resize_pool, config=config)
create_replicaset_wcfg = partial(create_replicaset, config=config)
delete_replicaset_wcfg = partial(delete_replicaset, config=config)
export_dw_table_wcfg = partial(export_dw_table, config=config)


# =======================================================================================
CUR_YYYY_MM_DD = datetime.datetime.now().strftime("%Y-%m-%d")


def populate_i12_lang_id_queue(
    dataset: str,
    table_name: str,
    u_id: Optional[str] = None,
    trigger_rule: str = "none_failed",
):
    """
    Populate the feeder queue env-*-i12-lang-id for the i12_lang_id pods
    """
    xcom_num_rows = (
        f"{{{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-{dataset}.{table_name}') }}}}"
    )
    source_table = f"{dataset}.{table_name}"
    u_id = u_id if u_id else source_table.replace(".", "_")
    return populate_queue_generic_wcfg(
        config["queue_topic_id"],
        f"/populate-paginated-repos-queue/generic/{config['queue_topic_id']}",
        {
            "psk": CR_PSK,
            "source_table": source_table,
            # note that the endpoint param says "repos" but means "rows".
            "num_repos": xcom_num_rows,
        },
        u_id=u_id,
        trigger_rule=trigger_rule,
    )


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    schedule_interval=None,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    (
        run_sql_update_wcfg("_internal", "source_github_i12_lang_id_repo")
        >> run_sql_update_wcfg("_internal", "source_github_i12_lang_id_issue")
        # >> run_sql_update_wcfg("_internal", "source_github_i12_lang_id_pr")
        >> get_table_num_rows_wcfg("_internal", "source_github_i12_lang_id_repo")
        >> get_table_num_rows_wcfg("_internal", "source_github_i12_lang_id_issue")
        # >> get_table_num_rows_wcfg("_internal", "source_github_i12_lang_id_pr")
        >> resize_pool_wcfg("up", config["node_pool"], to_size=NODES_NUMBER)
        >> create_replicaset_wcfg(
            "i12_lang_id",
            endpoint="/kube-entity/replicaset/create/i12_lang_id",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
        )
        >> populate_i12_lang_id_queue("_internal", "source_github_i12_lang_id_repo")
        >> populate_i12_lang_id_queue("_internal", "source_github_i12_lang_id_issue")
        # >> populate_i12_lang_id_queue("_internal", "source_github_i12_lang_id_pr")
        >> make_sleep_task(num_seconds=300)
        >> await_queue_exhaustion_wcfg(
            subscription_id=config["queue_sub_id"],
            poke_interval=5,
            empty_for=4,
            task_id="await_topic_queue_finish",
        )
        >> delete_replicaset_wcfg(
            "i12_lang_id",
            endpoint="/kube-entity/replicaset/delete/i12_lang_id",
        )
        >> resize_pool_wcfg("down", config["node_pool"], to_size=0)
        >> store_variable_current_time(f"finished_dag_{config['dag_name']}")
    )  # type: ignore
