from __future__ import annotations

import json
from typing import Dict, Optional, Union

from airflow.models import Variable
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.empty import EmptyOperator

from airflow_utils.bash_http_operator import BashHttpOperator
from airflow_utils.misc import CR_PSK

TR_NONE_FAILED = TriggerRule.NONE_FAILED
TYPE_TR_RULE = Union[TriggerRule, str]


def run_sql_delete_internal(
    table_name: str,
    not_found_ok: bool,
    config: Dict,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
    skip_task: bool = False,
) -> SimpleHttpOperator | EmptyOperator:
    """
    Delete table `table_name` via `dw-infra-bigquery-ops`. Will throw an error if table not found
    if `not_found_ok=False`.
    """
    if skip_task is True:
        return EmptyOperator(task_id="cr_bq_delete--skipped")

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


def _run_sql_script(
    script_type: str,
    dataset: str,
    query_name: str,
    config: Dict,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
    skip_task: bool = False,
    **kwargs,
) -> BashHttpOperator | EmptyOperator:
    """
    Main function for creating the HttpOperator required for a dw-bigquery-ops script call. See
    upstream functions for more details.
    """
    script_type = script_type.lower()
    task_type = "run" if script_type == "update" else script_type
    uid = kwargs.pop("uid", "")

    if skip_task is True:
        return EmptyOperator(task_id=f"cr_{task_type}_sql_{dataset}--{query_name}{uid}--skipped")


    return BashHttpOperator(
        task_id=f"cr_{task_type}_sql_{dataset}--{query_name}{uid}",
        doc_md=f"Run the {script_type} script {dataset}--{query_name} within BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint=f"/{script_type}",
        method="GET",
        data={
            "psk": CR_PSK,
            "dataset": dataset,
            "query": query_name,
            **kwargs,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def run_sql_update(
    dataset: str,
    query_name: str,
    config: Dict,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
    **kwargs,
) -> BashHttpOperator | EmptyOperator:
    """
    Run query from `dw-infra-bigquery-ops` specified in the file `{dataset}/update/{query_name}`.
    `num_days_prior` is a standard argument to many of these queries; can be ignored if not used.

    Non-standard query parameters can be specified as kwargs.
    """
    return _run_sql_script("update", dataset, query_name, config, trigger_rule, **kwargs)


def run_sql_insert(
    dataset: str,
    query_name: str,
    config: Dict,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
    **kwargs,
) -> BashHttpOperator | EmptyOperator:
    """
    Run query from `dw-infra-bigquery-ops` specified in the file `{dataset}/insert/{query_name}`.
    The only essential difference from `run_sql_update` is that the file resides in the `insert`
    directory, but semantically the query should be an INSERT rather than CREATE TABLE / UPDATE one.
    """
    return _run_sql_script("insert", dataset, query_name, config, trigger_rule, **kwargs)


def run_sql_proc(
    dataset: str,
    query_name: str,
    config: Dict,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
    **kwargs,
) -> BashHttpOperator | EmptyOperator:
    """
    Run query from `dw-infra-bigquery-ops` specified in the file `{dataset}/proc/{query_name}`.
    """
    return _run_sql_script("proc", dataset, query_name, config, trigger_rule, **kwargs)


def run_sql_rename(
    dataset: str,
    table_name: str,
    new_name: str,
    config: Dict,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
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
    dataset: str,
    table_name: str,
    config: Dict,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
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
    compression: str | None,
    bucket_uri: str,
    config: Dict,
    task_id_custom: Optional[str] = None,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
) -> SimpleHttpOperator:
    """
    Export the table `dataset`.`table_name` to `bucket_uri` in format `data_format` ("CSV", "JSON",
    "Parquet", "Avro") with optional compression ("GZIP", "SNAPPY", "DEFLATE", "ZSTD")
    `compression`.
    """
    task_id = task_id_custom
    if not task_id_custom:
        if "{" in dataset or "{" in table_name:
            # table is specified dynamically, cannot resolve at runtime
            task_id = "export_dw_table_dynamic"
        else:
            task_id = f"cr_export_table_{dataset}--{table_name}"

    return SimpleHttpOperator(
        task_id=task_id,
        doc_md=f"Export the table {dataset}--{table_name} from BQ",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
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


def load_gcs_to_bq(
    bucket_name: str,
    bucket_prefix: str,
    destination_table: str,
    config: Dict,
    source_format: str = "JSON",
    u_id: Optional[str] = None,
    doc_md_addl: str = "",
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
) -> BashHttpOperator:
    """
    Load data from GCS -> BQ table.

    Arguments
    ---------
    bucket_name: str
        The name of the bucket to load from
    bucket_prefix: str
        The path within the bucket to load from
    destination_table: str
        The destination table, specified as 'dataset.table_name'.
    config: Dict
        The specific DAG's config dictionary (for defining auth token, http_conn_id)
    u_id: str
        A unique ID as a suffix for the task_id (optional, avoid name clashes)
    doc_md_addl: str
        Extra pieces to add to the task docstr beyond "populate the queue X"
    """
    u_id = f"_{u_id}" if u_id else ""
    return BashHttpOperator(
        task_id=f"load_gcs_to_bq-{destination_table}{u_id}",
        doc_md=f"Load data from {bucket_name} {doc_md_addl} -> BQ {destination_table}",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/load",
        method="GET",
        data={
            "psk": CR_PSK,
            "bucket_name": bucket_name,
            "path_prefix": bucket_prefix,
            "destination_table": destination_table,
            "source_format": source_format,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        check_response_callable=lambda res: "success" in res.lower(),
        trigger_rule=trigger_rule,
    )


def purge_bt_rows_before_date(
    config: Dict,
    date_str: str,
    date_str_prefix: str,
    previous_days_to_delete: int,
    table_names_dict: dict,
    task_id_custom: Optional[str] = None,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
) -> SimpleHttpOperator:
    """
    Delete all rows with indexes that start with '|#|date' in supplied BT table.
    """
    task_id = task_id_custom
    if not task_id_custom:
        task_id = f"purge_bt_rows_{'_'.join(table_names_dict['table_names'])}"

    return SimpleHttpOperator(
        task_id=task_id,
        doc_md=f"Delete old rows in the {', '.join(table_names_dict['table_names'])} tables from BT",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/bt/delete-rows-previous-to-date",
        method="GET",
        data={
            "psk": CR_PSK,
            "tables_str": json.dumps(table_names_dict),
            "date_str": date_str,
            "date_str_prefix": date_str_prefix,
            "previous_days_to_delete": previous_days_to_delete,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )


def add_rows_to_bt_tables(
    bt_table_name: str,
    config: Dict,
    payload: dict,
    task_id_custom: Optional[str] = None,
    trigger_rule: TYPE_TR_RULE = TR_NONE_FAILED,
) -> SimpleHttpOperator:
    """
    Adds a row in a given BT table
    """
    task_id = task_id_custom
    if not task_id_custom:
        task_id = f"add_bt_row_{bt_table_name}"

    return SimpleHttpOperator(
        task_id=task_id,
        doc_md=f"Add a row in the table {bt_table_name} from BT",
        http_conn_id=config["cloudrun_dw_sql_http_conn_id"],
        endpoint="/bt/add_rows_to_tables",
        method="GET",
        data={"psk": CR_PSK, "table": bt_table_name, "payload_str": json.dumps(payload)},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_sql_token_key_name'], None)}"
        },
        trigger_rule=trigger_rule,
    )
