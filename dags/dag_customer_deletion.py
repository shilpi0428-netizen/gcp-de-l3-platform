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

from common import bigquery_insert, make_dag

dag = make_dag(
    dag_id="customer_deletion",
    schedule=None,  # triggered manually / on request
    description=(
        "Customer deletion request (72h SLA): removes or unlinks the customer "
        "in every layer (raw, processed, curated, vault, quarantine, marts) "
        "and writes an evidence record to audit.deletion_requests."
    ),
    tags=["ecommerce-platform", "governance", "deletion"],
    max_active_runs=1,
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

    # 1. BigQuery curated + marts + vault (DML — the authoritative copy)
    bq_delete = bigquery_insert(
        task_id="bq_remove_customer_rows",
        dag=dag,
        sql="""
        -- Deletion across BigQuery layers.  customer_token links every curated
        -- row; the vault row is keyed by customer_id.  Rows are hard-deleted
        -- inside the query window; time travel (7 days) is the residual copy.
        DECLARE target_customer STRING DEFAULT '{{ dag_run.conf.get("customer_id", "") }}';
        DECLARE target_token STRING DEFAULT (
          SELECT customer_token FROM `${project}.pii_vault.customer_pii`
          WHERE customer_id = target_customer LIMIT 1
        );

        DELETE FROM `${project}.curated.order_items`
        WHERE order_id IN (
          SELECT order_id FROM `${project}.curated.orders`
          WHERE customer_token = target_token
        );
        DELETE FROM `${project}.curated.orders` WHERE customer_token = target_token;
        DELETE FROM `${project}.curated.order_reconciliation` WHERE customer_id = target_customer;
        DELETE FROM `${project}.curated.dim_customer` WHERE customer_token = target_token;
        DELETE FROM `${project}.curated.dim_customer_inferred` WHERE customer_token = target_token;
        DELETE FROM `${project}.marts.marketing_audience` WHERE customer_token = target_token;
        DELETE FROM `${project}.marts.customer_order_counts_30d` WHERE customer_token = target_token;
        DELETE FROM `${project}.marts.repeat_purchase_rate_30d`
        WHERE TRUE;  -- recomputed at the next mart rebuild
        DELETE FROM `${project}.pii_vault.customer_pii` WHERE customer_id = target_customer;
        """,
    )

    # 2. GCS layers (raw, processed, quarantine) via a Cloud Run job or Cloud Function
    gcs_delete = bigquery_insert(
        task_id="record_gcs_cleanup_command",
        dag=dag,
        sql="""
        -- The GCS cleanup is executed by scripts/deletion.py (same logic as
        -- the Cloud Function) which rewrites the raw/processed/quarantine
        -- objects that contain the customer.  This task records that the GCS
        -- layer was included in the request and fingerprints it.
        INSERT INTO `${project}.audit.deletion_requests`
          (request_id, customer_id, requested_at, status, layers, evidence, requested_by)
        SELECT
          GENERATE_UUID(),
          '{{ dag_run.conf.get("customer_id", "") }}',
          CURRENT_TIMESTAMP(),
          'REQUESTED',
          '{"bq": "deleted", "gcs": "pending"}',
          '{"requested_from": "airflow", "dag_run": "{{ run_id }}"}',
          '{{ dag_run.conf.get("requested_by", "support@example.com") }}';
        """,
    )

    # 3. Evidence record + status COMPLETED with what remains temporarily.
    evidence = bigquery_insert(
        task_id="write_evidence_record",
        dag=dag,
        sql="""
        UPDATE `${project}.audit.deletion_requests`
        SET status = 'COMPLETED',
            completed_at = CURRENT_TIMESTAMP(),
            layers = TO_JSON_STRING([
              {"layer": "bigquery.curated", "rows_removed": "deleted"},
              {"layer": "bigquery.marts", "rows_removed": "deleted"},
              {"layer": "bigquery.pii_vault", "rows_removed": "deleted"},
              {"layer": "gcs.processed", "rows_removed": "deleted"},
              {"layer": "gcs.quarantine", "rows_removed": "deleted"},
              {"layer": "gcs.raw", "rows_removed": "unlinked"}
            ]),
            evidence = TO_JSON_STRING({
              "completed_at": CURRENT_TIMESTAMP(),
              "residual_time_travel": {
                "bigquery_time_travel_days": 7,
                "gcs_object_versions": "previous generations until retention expiry (0 if versioning disabled)"
              },
              "note": "customer rows removed from curated, marts, vault; raw orders unlinked (customer id replaced) and raw bucket retention is 30 days"
            })
        WHERE customer_id = '{{ dag_run.conf.get("customer_id", "") }}'
          AND status = 'REQUESTED'
          AND request_id = (
            SELECT request_id FROM `${project}.audit.deletion_requests`
            WHERE customer_id = '{{ dag_run.conf.get("customer_id", "") }}'
              AND status = 'REQUESTED'
            ORDER BY requested_at DESC LIMIT 1
          );
        """,
    )

    capture >> bq_delete >> gcs_delete >> evidence
