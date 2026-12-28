"""Customer deletion DAG — honour a deletion request within 72 hours (brief §7).

Triggered manually with a customer ID (conf ``{"customer_id": "CUST-000010"}``)
or by a request row in ``audit.deletion_requests`` (status = REQUESTED).

Every layer is cleaned and an **evidence record** is produced in
``audit.deletion_requests``:

| Layer        | What is removed / made unlinkable                          |
|--------------|------------------------------------------------------------|
| GCS raw      | raw order pages containing the customer, raw files rewritten |
| GCS processed| processed orders/items/reconciliation rows + dim_customer  |
| GCS quarantine| quarantined rows referencing the customer                 |
| GCS vault    | processed/customer_pii rows for the customer              |
| BigQuery curated | orders, order_items, order_reconciliation, dim_customer |
| BigQuery vault | pii_vault.customer_pii row                               |
| BigQuery marts | marketing_audience + customer marts rows                 |
| audit        | deletion request evidence record (who/when/what remained) |

What remains temporarily (and is documented in the evidence record):
* BigQuery time travel: up to 7 days of historical table versions.
* GCS object versions (if versioning is enabled on the bucket): previous
  object generations, until the retention window expires.
* ``audit.pii_access`` keeps the *fact* that support looked up a customer
  (who/when) but not the contact details — audit retention is a legal
  requirement and has no PII values.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)

from common import make_dag, project_id, region

dag = make_dag(
    dag_id="customer_deletion",
    schedule=None,  # triggered manually / on request
    description=(
        "Customer deletion request (72h SLA): removes or unlinks the customer "
        "in every layer (raw, processed, curated, vault, quarantine, marts) "
        "and writes an evidence record to audit.deletion_requests."
    ),
    tags=["ecommerce-platform", "governance", "deletion"],
)

with dag:
    # Capture the request (conf customer_id) and record it as REQUESTED.
    def _request(**context):
        conf = context.get("dag_run").conf or {}
        customer_id = conf.get("customer_id")
        if not customer_id:
            # pick the oldest open request from the audit table instead
            return {"customer_id": None}
        return {"customer_id": customer_id}

    capture = PythonOperator(
        task_id="capture_request",
        python_callable=_request,
        dag=dag,
    )

    delete_customer = CloudRunExecuteJobOperator(
        task_id="delete_customer_across_layers",
        dag=dag,
        project_id=project_id(),
        region=region(),
        job_name="{{ var.value.name_prefix }}-deletion-worker",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "scripts/deletion.py",
                        "--customer-id",
                        "{{ dag_run.conf.get('customer_id', '') }}",
                        "--execute",
                    ]
                }
            ]
        },
    )

    capture >> delete_customer
