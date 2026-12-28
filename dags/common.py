"""Shared DAG helpers: alerting, run IDs, GCP operator factories.

Every DAG:
* runs on UTC (all SLAs and cut-offs are UTC);
* has retries with exponential backoff and an execution timeout;
* uses ``max_active_runs=1`` per (DAG, logical date) so two runs for the same
  data never overlap;
* is idempotent (tasks can be cleared and re-run safely);
* alerts to a real channel with DAG, task, date, error and a log link.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

from airflow.exceptions import AirflowException
from airflow.models import DAG, Variable
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator,
    DataprocDeleteBatchOperator,
    DataprocGetBatchOperator,
)
from airflow.providers.google.cloud.sensors.gcs import (
    GCSObjectExistenceSensor,
    GCSObjectsWithPrefixExistenceSensor,
)

DEFAULT_PROJECT = os.environ.get("GCP_PROJECT_ID", "{{ var.value.gcp_project_id }}")
DEFAULT_REGION = os.environ.get("GCP_REGION", "{{ var.value.gcp_region }}")


def _var(name: str, default: str = "") -> str:
    try:
        return Variable.get(name, default_var=default)
    except Exception:  # noqa: BLE001
        return default


def project_id() -> str:
    return os.environ.get("GCP_PROJECT_ID") or _var("gcp_project_id", "local-project")


def region() -> str:
    return os.environ.get("GCP_REGION") or _var("gcp_region", "us-central1")


def bucket(name: str) -> str:
    return os.environ.get(f"{name.upper()}_BUCKET") or _var(
        f"{name}_bucket", f"{{{{ project }}}}-{name}"
    )


# ------------------------------------------------------------------ alerting --
def alert_on_failure(context: dict) -> None:
    """Alert a real channel (chat webhook and/or email) with actionable context.

    Required context: DAG, task, logical date, error, log link.
    Configured via Airflow connection/variables so nothing is hard-coded:
      * ``ALERT_WEBHOOK_URL`` (Slack/Mattermost/Teams incoming webhook)
      * ``ALERT_EMAIL`` (comma separated) via SMTP connection ``smtp_default``
    """
    ti = context.get("task_instance")
    dag_id = (
        context.get("dag", {}).dag_id
        if context.get("dag")
        else (ti.dag_id if ti else "unknown")
    )
    task_id = ti.task_id if ti else context.get("task", "unknown")
    logical_date = context.get("logical_date") or context.get("execution_date")
    exc = context.get("exception")
    log_url = ti.log_url if ti else ""
    run_id = context.get("run_id", "")
    payload = {
        "text": (
            f":rotating_light: Airflow task failed\n"
            f"DAG: {dag_id}\n"
            f"Task: {task_id}\n"
            f"Logical date: {logical_date}\n"
            f"Run: {run_id}\n"
            f"Error: {exc}\n"
            f"Logs: {log_url}"
        ),
        "dag_id": dag_id,
        "task_id": task_id,
        "logical_date": str(logical_date),
        "error": str(exc),
        "log_url": log_url,
    }
    webhook = os.environ.get("ALERT_WEBHOOK_URL") or _var("alert_webhook_url", "")
    if webhook:
        try:
            import urllib.request

            req = urllib.request.Request(
                webhook,
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
            urllib.request.urlopen(req, timeout=10)  # noqa: S310
        except Exception:  # noqa: BLE001
            # never let a broken alert channel mask the original failure
            import logging

            logging.getLogger("alerts").exception("webhook alert failed")
    email = os.environ.get("ALERT_EMAIL") or _var("alert_email", "")
    if email:
        try:
            from airflow.utils.email import send_email

            send_email(
                to=email.split(","),
                subject=f"[Airflow] {dag_id}.{task_id} failed ({logical_date})",
                html_content=f"<pre>{json.dumps(payload, indent=2)}</pre>",
            )
        except Exception:  # noqa: BLE001
            import logging

            logging.getLogger("alerts").exception("email alert failed")


# --------------------------------------------------------------- DAG factory --
def default_args(owner: str = "data-platform") -> dict:
    return {
        "owner": owner,
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=30),
        "execution_timeout": timedelta(hours=2),
        "on_failure_callback": alert_on_failure,
        "depends_on_past": False,
        "email_on_failure": False,
    }


def make_dag(
    dag_id: str,
    schedule: str,
    description: str,
    tags: list[str] | None = None,
    **kwargs,
) -> DAG:
    return DAG(
        dag_id=dag_id,
        description=description,
        schedule=schedule,
        start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        default_args=default_args(),
        tags=tags or ["ecommerce-platform"],
        doc_md=description,
        **kwargs,
    )


# ---------------------------------------------------------- operator helpers --
def run_extractor_job(
    task_id: str, dag: DAG, window_hours: int = 1
) -> CloudRunExecuteJobOperator:
    """Trigger the orders-extractor Cloud Run job for the Airflow logical date."""
    return CloudRunExecuteJobOperator(
        task_id=task_id,
        dag=dag,
        project_id=project_id(),
        region=region(),
        job_name="orders-extractor",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--logical-date",
                        "{{ logical_date.strftime('%Y-%m-%dT%H:%M:%SZ') }}",
                        "--window-hours",
                        str(window_hours),
                    ],
                    "env": [
                        {"name": "RUN_ID", "value": "{{ run_id }}"},
                        {
                            "name": "LOGICAL_DATE",
                            "value": "{{ logical_date.isoformat() }}",
                        },
                    ],
                }
            ]
        },
        deferrable=False,
    )


def spark_batch_operator(
    task_id: str,
    dag: DAG,
    main_python_file_uri: str,
    args: list[str],
    batch_id: str,
) -> DataprocCreateBatchOperator:
    return DataprocCreateBatchOperator(
        task_id=task_id,
        dag=dag,
        project_id=project_id(),
        region=region(),
        batch_id=batch_id,
        batch={
            "pyspark_batch": {
                "main_python_file_uri": main_python_file_uri,
                "args": args,
                "python_file_uris": [
                    "gs://{{ var.value.spark_bucket }}/spark/common.py",
                    "gs://{{ var.value.spark_bucket }}/spark/transforms.py",
                    "gs://{{ var.value.spark_bucket }}/spark/storage.py",
                    "gs://{{ var.value.spark_bucket }}/spark/session.py",
                ],
            },
            "environment_config": {
                "execution_config": {
                    "service_account": "{{ var.value.dataproc_sa }}",
                    "subnetwork_uri": "{{ var.value.subnetwork_uri }}",
                }
            },
            "runtime_config": {
                "version": "2.2",
                "properties": {
                    "spark.sql.session.timeZone": "UTC",
                },
            },
            "labels": {"pipeline": "ecommerce-platform"},
        },
        asynchronous=False,
        retry=None,
    )


def gcs_file_sensor(
    task_id: str,
    dag: DAG,
    bucket_name: str,
    object_name: str,
    timeout_hours: float = 8.0,
    soft_fail: bool = False,
) -> GCSObjectExistenceSensor:
    """Non-blocking file-arrival sensor with a cut-off (timeout).

    ``soft_fail=True`` means a cut-off miss skips the sensor (downstream
    branch decides what to publish) instead of failing the DAG.
    """
    return GCSObjectExistenceSensor(
        task_id=task_id,
        dag=dag,
        bucket=bucket_name,
        object=object_name,
        mode="reschedule",  # non-blocking: frees the worker slot while waiting
        poke_interval=300,
        timeout=timeout_hours * 3600,
        soft_fail=soft_fail,
        retries=0,  # the cut-off is enforced by the timeout; retry is a new schedule
        execution_timeout=timedelta(hours=timeout_hours + 1),
    )


def bigquery_insert(
    task_id: str,
    dag: DAG,
    sql: str,
    query_params: dict | None = None,
    location: str = "US",
) -> BigQueryInsertJobOperator:
    configuration: dict = {"query": {"query": sql, "useLegacySql": False}}
    if query_params:
        configuration["query"]["queryParameters"] = [
            {
                "name": k,
                "parameterType": {"type": _param_type(v)},
                "parameterValue": {"value": str(v)},
            }
            for k, v in query_params.items()
        ]
    return BigQueryInsertJobOperator(
        task_id=task_id,
        dag=dag,
        configuration=configuration,
        location=location,
    )


def _param_type(value) -> str:
    if isinstance(value, bool):
        return "BOOL"
    if isinstance(value, int):
        return "INT64"
    if isinstance(value, float):
        return "FLOAT64"
    return "STRING"


class CutoffMissException(AirflowException):
    """Raised when a file does not arrive before its cut-off."""


def log_link(context: dict) -> str:
    ti = context.get("task_instance")
    return ti.log_url if ti else ""
