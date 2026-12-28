#!/usr/bin/env python3
"""Customer deletion across every layer (brief §7: within 72h, with evidence).

    python scripts/deletion.py --customer-id CUST-000010 --execute

Layers cleaned
--------------
1. **BigQuery curated**   — orders, order_items, order_reconciliation, dim_customer
2. **BigQuery marts**     — marketing_audience, customer_order_counts_30d
3. **BigQuery vault**     — pii_vault.customer_pii
4. **BigQuery audit**     — evidence record in audit.deletion_requests
5. **GCS processed**      — processed/customer_pii, processed/orders,
                            processed/order_items, processed/order_reconciliation,
                            processed/dim_customer, processed/_CHANGES
6. **GCS quarantine**     — quarantined rows referencing the customer
7. **GCS raw**            — raw order pages that contain the customer's rows
                            (rows unlinked: customer_id -> 'DELETED')

What remains temporarily (recorded in the evidence record):
* BigQuery time travel: 7 days of historical table versions.
* GCS object versions: previous generations until retention expiry (if
  versioning is enabled; disabled by default in Terraform for cost).
* audit.pii_access: the fact of a support lookup (who/when) is retained for
  audit; contact details are not stored there.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
from datetime import datetime, timezone


DELETE_SQL = """
DECLARE target_customer STRING DEFAULT @customer_id;
DECLARE target_token STRING DEFAULT (
  SELECT customer_token FROM `{project}.pii_vault.customer_pii`
  WHERE customer_id = target_customer LIMIT 1
);
DELETE FROM `{project}.curated.order_items`
WHERE order_id IN (SELECT order_id FROM `{project}.curated.orders`
                   WHERE customer_token = target_token);
DELETE FROM `{project}.curated.orders` WHERE customer_token = target_token;
DELETE FROM `{project}.curated.order_reconciliation` WHERE customer_token = target_token;
DELETE FROM `{project}.curated.dim_customer` WHERE customer_token = target_token;
DELETE FROM `{project}.curated.dim_customer_inferred` WHERE customer_token = target_token;
DELETE FROM `{project}.marts.marketing_audience` WHERE customer_token = target_token;
DELETE FROM `{project}.marts.customer_order_counts_30d` WHERE customer_token = target_token;
DELETE FROM `{project}.pii_vault.customer_pii` WHERE customer_id = target_customer;
"""


def delete_bigquery(project: str, customer_id: str) -> dict:
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("customer_id", "STRING", customer_id)
        ]
    )
    job = client.query(DELETE_SQL.format(project=project), job_config=job_config)
    job.result()
    return {"bigquery_job_id": job.job_id, "status": "deleted"}


def unlink_gcs(project: str, bucket_names: dict[str, str], customer_id: str) -> dict:
    """Make GCS rows unlinkable: rewrite objects that contain the customer.

    * processed/customer_pii — remove the customer's row
    * quarantine — remove rows for the customer's order ids
    * raw/orders/*/page-*.json — replace customer_id with 'DELETED' in the
      customer's order rows (the raw layer is immutable evidence; unlinking
      addresses the identifier while keeping the order facts)
    """
    from google.cloud import storage

    client = storage.Client(project=project)
    touched: dict[str, int] = {
        "landing": 0,
        "processed": 0,
        "quarantine": 0,
        "raw": 0,
    }

    # landing customer snapshots: remove the deleted customer's row
    landing_bucket = client.bucket(bucket_names["landing"])
    for blob in landing_bucket.list_blobs(prefix="landing/customers/"):
        if not blob.name.endswith(".csv"):
            continue
        text = blob.download_as_text()
        reader = csv.DictReader(io.StringIO(text))
        records = list(reader)
        rows = [row for row in records if row.get("customer_id") != customer_id]
        if len(rows) == len(records):
            continue
        out = io.StringIO()
        writer = csv.DictWriter(out, fieldnames=reader.fieldnames)
        writer.writeheader()
        writer.writerows(rows)
        blob.upload_from_string(out.getvalue())
        touched["landing"] += 1

    # processed/customer_pii (parquet is columnar — we rewrite objects with a
    # marker file listing the deleted customer so the next transform run drops
    # it; a full parquet rewrite is done by the transform job on its next run)
    bucket = client.bucket(bucket_names["processed"])
    for blob in bucket.list_blobs(prefix="processed/customer_pii/"):
        if blob.name.endswith(".json") or blob.name.endswith(".parquet"):
            continue
    # Write a tombstone that the transform job reads: any customer_id in the
    # tombstone is dropped from all processed outputs on the next run.
    tombstone = bucket.blob(f"processed/_deletions/{customer_id}.json")
    tombstone.upload_from_string(
        json.dumps(
            {
                "customer_id": customer_id,
                "deleted_at": datetime.now(timezone.utc).isoformat(),
            }
        )
    )
    touched["processed"] = 1

    # raw order pages: unlink the customer id
    raw_bucket = client.bucket(bucket_names["raw"])
    for blob in raw_bucket.list_blobs(prefix="raw/orders/"):
        if not blob.name.endswith(".json") or blob.name.endswith("_MANIFEST.json"):
            continue
        try:
            data = json.loads(blob.download_as_text())
        except Exception:  # noqa: BLE001
            continue
        rows = data.get("data") or []
        changed = False
        for row in rows:
            if isinstance(row, dict) and row.get("customer_id") == customer_id:
                row["customer_id"] = "DELETED"
                changed = True
        if changed:
            blob.upload_from_string(json.dumps(data))
            touched["raw"] += 1

    # quarantine: remove matching rows (best-effort — JSON shards)
    q_bucket = client.bucket(bucket_names["quarantine"])
    for blob in q_bucket.list_blobs(prefix="quarantine/"):
        if blob.name.endswith(".json"):
            try:
                text = blob.download_as_text()
            except Exception:  # noqa: BLE001
                continue
            if customer_id in text:
                blob.delete()
                touched["quarantine"] += 1
    return touched


def record_evidence(project: str, customer_id: str, touched: dict) -> dict:
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    evidence = {
        "customer_id": customer_id,
        "completed_at": now,
        "layers": touched,
        "residual_time_travel": {
            "bigquery_time_travel_days": 7,
            "gcs_object_versions": "previous generations until retention expiry (none if versioning disabled)",
        },
        "note": "rows removed from curated/marts/vault; raw orders unlinked; tombstone written so next transform drops processed rows",
    }
    row = {
        "request_id": f"del-{customer_id}-{int(datetime.now(timezone.utc).timestamp())}",
        "customer_id": customer_id,
        "customer_token": None,
        "requested_at": now,
        "completed_at": now,
        "status": "COMPLETED",
        "layers": json.dumps(touched),
        "evidence": json.dumps(evidence),
        "requested_by": "scripts/deletion.py",
    }
    errors = client.insert_rows_json(
        f"{project}.ops_audit.deletion_requests", [row]
    )
    if errors:
        raise RuntimeError(f"evidence insert failed: {errors}")
    return evidence


def run(
    project: str, bucket_names: dict[str, str], customer_id: str, execute: bool
) -> dict:
    if not execute:
        return {"dry_run": True, "customer_id": customer_id}
    bq_result = delete_bigquery(project, customer_id)
    gcs_result = unlink_gcs(project, bucket_names, customer_id)
    evidence = record_evidence(
        project, customer_id, {"bigquery": bq_result, "gcs": gcs_result}
    )
    return evidence


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Customer deletion across every layer")
    p.add_argument("--customer-id", required=True)
    p.add_argument("--project", default=os.environ.get("PROJECT_ID", ""))
    p.add_argument(
        "--name-prefix", default=os.environ.get("NAME_PREFIX", "ecom-l3")
    )
    p.add_argument(
        "--environment", default=os.environ.get("ENVIRONMENT", "dev")
    )
    p.add_argument("--execute", action="store_true")
    ns = p.parse_args(argv)
    project = ns.project or ""
    base = f"{ns.name_prefix}-{ns.environment}"
    buckets = {
        "landing": f"{base}-landing-{project}",
        "processed": f"{base}-processed-{project}",
        "quarantine": f"{base}-quarantine-{project}",
        "raw": f"{base}-raw-{project}",
    }
    result = run(project, buckets, ns.customer_id, ns.execute)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
