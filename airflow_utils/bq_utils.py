from typing import Dict, Optional

from airflow.models import Variable
from airflow.models.abstractoperator import DEFAULT_TRIGGER_RULE
from airflow.providers.http.operators.http import SimpleHttpOperator

from airflow_utils.misc import CR_PSK


def run_sql_delete_internal(
    table_name: str, not_found_ok: bool, config: Dict, trigger_rule: str = DEFAULT_TRIGGER_RULE
) -> SimpleHttpOperator:
    """
    Delete table `table_name` via `dw-infra-bigquery-ops`. Will throw an error if table not found
    if `not_found_ok=False`.
    """
    return SimpleHttpOperator(
        task_id=f"cr_bq_delete_{table_name}",
        doc_md=f"Delete the table _internal.{table_name} from BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/delete-internal-table",
        method="GET",
        data={"psk": CR_PSK, "table_name": table_name, "not_found_ok": not_found_ok},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def run_sql_update(
    dataset: str,
    query_name: str,
    config: Dict,
    num_days_prior: Optional[int] = 7,
    trigger_rule: str = DEFAULT_TRIGGER_RULE,
) -> SimpleHttpOperator:
    """
    Run query from `dw-infra-bigquery-ops` specified in the file `{dataset}/update/{query_name}`.
    `num_days_prior` is a standard argument to many of these queries; can be ignored if not used.
    """
    return SimpleHttpOperator(
        task_id=f"cr_run_sql_{dataset}--{query_name}",
        doc_md=f"Run the script {dataset}--{query_name} within BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "query": query_name,
            "num_days_prior": num_days_prior,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def run_sql_insert(
    dataset: str, query_name: str, config: Dict, trigger_rule: str = DEFAULT_TRIGGER_RULE
) -> SimpleHttpOperator:
    """
    Run query from `dw-infra-bigquery-ops` specified in the file `{dataset}/insert/{query_name}`.
    The only essential difference from `run_sql_update` is that the file resides in the `insert`
    directory, but semantically the query should be an INSERT rather than CREATE TABLE / UPDATE one.
    """
    return SimpleHttpOperator(
        task_id=f"cr_insert_sql_{dataset}--{query_name}",
        doc_md=f"Insert into {dataset}--{query_name} within BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/insert",
        method="GET",
        data={"psk": CR_PSK, "dataset": dataset, "query": query_name},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def run_sql_rename(
    dataset: str,
    table_name: str,
    new_name: str,
    config: Dict,
    trigger_rule: str = DEFAULT_TRIGGER_RULE,
) -> SimpleHttpOperator:
    """
    Rename a BQ table within `dataset` from `table_name` to `new_name` via `dw-infra-bigquery-ops`.
    """
    return SimpleHttpOperator(
        task_id=f"cr_rename_sql_{table_name}",
        doc_md=f"Change name of table {dataset}.{table_name} to {dataset}.{new_name} within BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/rename-table",
        method="GET",
        data={"psk": CR_PSK, "dataset": dataset, "table_name": table_name, "new_name": new_name},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def get_table_num_rows(
    dataset: str, table_name: str, config: Dict, trigger_rule: str = DEFAULT_TRIGGER_RULE
) -> SimpleHttpOperator:
    """
    Return the number of rows from the BQ table `dataset.table_name` via `dw-bigquery-ops`.
    """
    return SimpleHttpOperator(
        task_id=f"cr_bq_numrows-{dataset}.{table_name}",
        doc_md=f"Get number of rows of table {dataset}.{table_name} from BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/num-table-rows",
        method="GET",
        data={"psk": CR_PSK, "dataset": dataset, "table_name": table_name},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def export_dw_table(
    dataset: str,
    table_name: str,
    data_format: str,
    compression: str,
    bucket_uri: str,
    config: Dict,
    trigger_rule: str = DEFAULT_TRIGGER_RULE,
) -> SimpleHttpOperator:
    """
    Export the table `dataset`.`table_name` to `bucket_uri` in format `data_format` ("CSV", "JSON",
    "Parquet", "Avro") with optional compression ("GZIP", "SNAPPY", "DEFLATE", "ZSTD")
    `compression`.
    """
    return SimpleHttpOperator(
        task_id=f"cr_export_table_{dataset}--{table_name}",
        doc_md=f"Export the table {dataset}--{table_name} from BQ",
        http_conn_id=config[
            "cloudrun_dw_sql_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint="/export-table",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "table": table_name,
            "bucket_uri": bucket_uri,
            "data_format": data_format,
            "compression": compression,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )
