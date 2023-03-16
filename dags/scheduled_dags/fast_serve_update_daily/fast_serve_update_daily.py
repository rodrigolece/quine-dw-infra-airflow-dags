import datetime
from functools import partial
import airflow

from airflow.models import Variable
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow_utils.bq_utils import export_dw_table, run_sql_update
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.gcp_admin_utils import (
    await_queue_exhaustion,
    create_replicaset,
    delete_replicaset,
    gcs_copy_files,
    populate_queue_generic,
    resize_pool,
)
from airflow_utils.misc import CR_PSK, make_sleep_task
from airflow_utils.skip_utils import skip_if_specified

config = get_dag_config(__file__)
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)

NODES_NUMBER = 1
PODS_NUMBER = 3

create_replicaset_wcfg = partial(create_replicaset, config=config)

export_dw_table_wcfg = partial(export_dw_table, config=config)

# dw-infra-gcp-admin
await_queue_exhaustion_wcfg = partial(await_queue_exhaustion, config=config)
resize_pool_wcfg = partial(resize_pool, config=config)
populate_queue_generic_wcfg = partial(populate_queue_generic, config=config)

# =======================================================================================

# Specific DAG data and tasks

BUCKET = config["queue_bucket_source"]

def populate_gcs_to_bt_queue(
    u_id: str = None,
    trigger_rule: str = "none_failed",
):
    """
    Populate the feeder queue for the ES transform as for processing repo data for an action
    in {"insert", "update", "delete"} corresponding to the bucket path
    """
    es_queue_endpoint_params = {
        "psk": CR_PSK,
        "bucket_source": config["queue_bucket_source"],
        "path_source": None,
        "path_sink": None,
        "integer_fields": None,
        "date_fields": None,
        "additional_info": ''
    }
    return populate_queue_generic_wcfg(
        config["queue_topic_id"],
        f"/populate-gcp-files-queue/{config['queue_topic_id']}",
        es_queue_endpoint_params,
        u_id=u_id,
        trigger_rule=trigger_rule,
    )


# =======================================================================================

table_names = [
    "github_prs_by_user",
    "github_stargazers_cumulative_weekly_by_repo",
    "github_stargazer_graph_by_repo",
    "github_topic_aggregates_by_author",
    "github_topic_timeseries_by_author"
]

with airflow.DAG(
    config["dag_name"],
    f"catchup={config['dag_catchup']}",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2023, 3, 15),
    schedule_interval=config["dag_schedule_interval"],
    max_active_runs=1,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
    },
) as dag:
    (
        export_dw_table_wcfg(
            "serving_prod",
            table_names[0],
            "CSV",
            "GZIP",
            # keep the same name so they get overwritten on next edit
            # -> we don't have to care about cleanup
            f"{BUCKET}/{table_names[0]}.csv",
        )
        >> export_dw_table_wcfg(
            "serving_prod",
            table_names[1],
            "CSV",
            "GZIP",
            # keep the same name so they get overwritten on next edit
            # -> we don't have to care about cleanup
            f"{BUCKET}/{table_names[1]}.csv",
            trigger_rule="all_success",
        )
        >> export_dw_table_wcfg(
            "serving_prod",
            table_names[2],
            "CSV",
            "GZIP",
            # keep the same name so they get overwritten on next edit
            # -> we don't have to care about cleanup
            f"{BUCKET}/{table_names[2]}.csv",
            trigger_rule="all_success",
        )
        >> export_dw_table_wcfg(
            "serving_prod",
            table_names[3],
            "CSV",
            "GZIP",
            # keep the same name so they get overwritten on next edit
            # -> we don't have to care about cleanup
            f"{BUCKET}/{table_names[3]}.csv",
            trigger_rule="all_success",
        )
        >> export_dw_table_wcfg(
            "serving_prod",
            table_names[0],
            "CSV",
            "GZIP",
            # keep the same name so they get overwritten on next edit
            # -> we don't have to care about cleanup
            f"gs://{BUCKET/{table_names[0]}}.csv",
            trigger_rule="all_success",
        )
        >> resize_pool_wcfg("up", config["node_pool"], to_size=1)
        >> populate_gcs_to_bt_queue()
        >> create_replicaset_wcfg(
            display_name="dw_fast_serve_bt_import",
            endpoint="/fast_serve-replicaset/create",
            num_pods=PODS_NUMBER,
            image_label=config["pods_image_version"],
        )
        >> await_queue_exhaustion_wcfg(
            subscription_id=config["queue_sub_id"],
            poke_interval=4,
            empty_for=3,
            task_id="await_gcs_to_bt_queue_finish",
        )
        >> resize_pool_wcfg("down", config["node_pool"], to_size=0)
    )
