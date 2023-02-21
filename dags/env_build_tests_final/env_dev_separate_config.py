import datetime

from airflow_utils.misc import CR_PSK
from airflow_utils.skip_utils import skip_if_specified

import airflow
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow_utils.dag_configs import get_dag_config
from airflow_utils.dag_configs import get_dag_config
from airflow.models import Variable

config = get_dag_config(__file__)
OWNER = "ML team"
RETRIES = 1
RETRY_DELAY = datetime.timedelta(minutes=10)

# ============================ HTTP --> BQ SQL OPERATIONS ===============================

def get_table_num_rows(dataset: str, table_name: str):
    return SimpleHttpOperator(
        task_id=f"cr_bq_numrows-{dataset}.{table_name}",
        doc_md=f"Get number of rows of table {dataset}.{table_name} from BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/num-table-rows",
        method="GET",
        data={"psk": CR_PSK, "dataset": dataset, "table_name": table_name},
        headers={"Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"},
    )

# =======================================================================================


config = get_dag_config(__file__)


with airflow.DAG(
    config["dag_name"],
    "catchup=False",
    is_paused_upon_creation=config["dag_is_paused_upon_creation"],
    start_date=datetime.datetime(2022, 1, 1),
    schedule_interval=None,
    max_active_runs=1,
    default_args={
        "owner": OWNER,
        "retries": RETRIES,
        "retry_delay": RETRY_DELAY,
        "pre_execute": skip_if_specified,
        "trigger_rule": "none_failed",
    },
) as dag:
    # my_dir =
    # configuration_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dag_config.yml")
    # with open(configuration_file_path) as yaml_file:
    #     configuration = yaml.safe_load(yaml_file)

    # XCOM
    data_gql_repo_source_nrows = (
        "{{ task_instance.xcom_pull(task_ids='cr_bq_numrows-_internal.source_gql_repo_metadata') }}"
    )

    # TASK SCHEDULE GRAPH
    (
        get_table_num_rows("_internal", "source_gql_repo_metadata")
    )
