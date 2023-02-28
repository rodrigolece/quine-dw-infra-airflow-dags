import math
from typing import Dict, Optional

from airflow.models import Variable
from airflow.operators import bash
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor

from airflow_utils.misc import CR_PSK


def resize_pool(direction: str, pool_name: str, to_size: int, config: Dict):
    """
    Resize a node pool to size `to_size`. `Direction` must be in {"up", "down"} but is for
    display purposes only.
    """
    assert direction in ["up", "down"]
    eng_direction = {"up": "Increase", "down": "Decrease"}[direction]
    return SimpleHttpOperator(
        task_id=f"resize_{direction}_{pool_name}",
        doc_md=f"{eng_direction} the size of nodepool {pool_name} in GKE",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/resize-node-pool/{pool_name}",
        method="GET",
        data={"psk": CR_PSK, "num_nodes": to_size},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def create_replicaset(
    display_name: str, endpoint: str, num_pods: int, image_label: str, config: Dict
):
    """
    Create replicaset via `dw-infra-gcp-admin` using the endpoint specified. The display name
    is used to create the task id and the doc string only.
    """
    display_name = display_name.replace(" ", "_").lower()
    return SimpleHttpOperator(
        task_id=f"cr_k8s_create_{display_name}_replicaset",
        doc_md=f"Start a ReplicaSet of {display_name} pods in the DW Kubernetes cluster",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=endpoint,
        method="GET",
        data={"psk": CR_PSK, "num_pods": num_pods, "image_label": image_label},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def delete_replicaset(display_name: str, endpoint: str, config: Dict):
    """
    Delete replicaset via `dw-infra-gcp-admin` using the endpoint specified. The display name
    is used to create the task id and the doc string only.
    """
    display_name = display_name.replace(" ", "_").lower()
    return SimpleHttpOperator(
        task_id=f"cr_k8s_delete_{display_name}_replicaset",
        doc_md="Destroy a ReplicaSet of Topic Inference pods in the DW Kubernetes cluster",
        http_conn_id=config[
            "cloudrun_dw_admin_http_conn_id"
        ],  # defined in Airflow Connections -> specific CloudRun URL
        endpoint=endpoint,
        method="GET",
        data={"psk": CR_PSK},
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def populate_bucket_to_bucket_queue(
    topic_id: str,
    bucket_source: str,
    path_source: str,
    path_sink: str,
    config: Dict,
    bucket_sink: Optional[str] = None,
    u_id: Optional[str] = None,
):
    """
    Populate queue with Bucket-to-Bucket schema. This is a standard schema that facilitates
    processing all files within a bucket/path (source) and dumps the results to a different
    bucket/path (sink)
    """
    if not bucket_sink:
        bucket_sink = bucket_source
    u_id = "_" + u_id if u_id else ""

    return SimpleHttpOperator(
        task_id=f"populate_queue_{topic_id}{u_id}",
        doc_md=f"Populate Bucket-to-Bucket Pub/Sub queue '{topic_id}' from '{bucket_source}'.",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/populate-bucket-to-bucket-queue/{topic_id}",
        method="GET",
        data={
            "psk": CR_PSK,
            "bucket_source": bucket_source,
            "path_source": path_source,
            "bucket_sink": bucket_sink,
            "path_sink": path_sink,
        },
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


# ---------- Sensor / "block-until" operations


def check_queue_is_empty(response) -> bool:
    """Check that queue metric response -> current_size=0, and no recent removals"""
    queue_size = response.json()

    def is_zero(val: float):
        """Endpoint historically returned floating point number, so we should account for floating point error"""
        return math.isclose(val, 0)

    return is_zero(queue_size["now"]) and is_zero(queue_size["delta"])


def await_queue_exhaustion(
    subscription_id: str, poke_interval: int, empty_for: int, task_id: str, config: Dict
):
    """
    Wait for a Pub/Sub subscription to become empty and to have remained empty for the past
    `empty_for` minutes. Uses `dw-infra-gcp-admin`.

    Arguments
    ---------
    subscription_id: the Pub/Sub subscription id
    poke_interval: how often we should test the number of messages (must be > 1 since we're using
        'reschedule' mode within Airflow - you'll need to create a new function to use poke mode).
    empty_for: how many minutes the queue must be empty for before returning success
    task_id: the Airflow task_id
    """
    assert poke_interval > 1, "if poke_interval <= 1, change mode to 'poke'"
    return HttpSensor(
        task_id=task_id,
        doc_md=f"Block until the Pub/Sub subscription {subscription_id} has been empty for {empty_for} mins",
        http_conn_id=config["cloudrun_dw_admin_http_conn_id"],
        endpoint=f"/queue-messages/{subscription_id}",
        request_params={"psk": CR_PSK, "interval": empty_for},
        response_check=check_queue_is_empty,
        poke_interval=poke_interval * 60,
        mode="reschedule",
        headers={
            "Authorization": f"Bearer {Variable.get(config['cloudrun_dw_admin_token_key_name'], None)}"
        },
    )


def get_auth_token_cloud_run(host: str, task_id: str, display_name: Optional[str] = None):
    """
    Get an Auth0 token to authenticate to a Cloud Run service. The token will expire after 1 hour.

    Arguments
    ---------
    host: str
        URI of the Cloud Run service
    task_id: str
        Name of the Airflow task - really important for accessing the result!
    display_name: Optional[str]
        What to call the host in the docstr (default: `host`).
    """
    display_name = host if not display_name else display_name
    return bash.BashOperator(
        task_id=task_id,
        doc_md="Get an auth token for GCP Cloud Run ({display_name})",
        bash_command=f'gcloud auth print-identity-token "--audiences={host}"',
    )
