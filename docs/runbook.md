# Runbook — E-commerce Data Platform

Operational procedures for the platform. Every command assumes:

```bash
export PROJECT_ID=your-project-id
export REGION=us-central1
export NAME_PREFIX=ecom-l3
export ENVIRONMENT=dev
```

## Contents

1. [Rerun a date](#1-rerun-a-date)
2. [Run a backfill](#2-run-a-backfill)
3. [Replay quarantined rows](#3-replay-quarantined-rows)
4. [Handle a late or broken file](#4-handle-a-late-or-broken-file)
5. [Rotate the API token and the tokenisation key](#5-rotate-the-api-token-and-the-tokenisation-key)
6. [Process a deletion request](#6-process-a-deletion-request)
7. [Tear everything down](#7-tear-everything-down)
8. [Pause / resume Composer (cost)](#8-pause--resume-composer-cost)
9. [Trigger a failure scenario live](#9-trigger-a-failure-scenario-live)

---

## 1. Rerun a date

Reruns are idempotent — the extractor window comes from the Airflow logical
date, the Spark transform replaces only lookback partitions, and the BigQuery
loader MERGEs.

**From Airflow UI**: clear the `daily_files` (and `daily_finance`) tasks for
the date → they re-run with the same logical date.

**From the CLI**:

```bash
# CLI rerun for one date (no Airflow needed)
python scripts/replay.py --start 2026-12-01 --project "$PROJECT_ID" --execute

# Airflow (Composer) — trigger the daily DAG for one logical date
gcloud composer environments run ecom-l3-composer \
  --location "$REGION" --project "$PROJECT_ID" \
  dags trigger -- daily_files --exec-date 2026-12-01T02:05:00+00:00
```

Verify: `status-api /v1/datasets/order_items/partitions/2026-12-01` returns
`status` and `last_refresh_at`; `ops.partition_status` has the row.

## 2. Run a backfill

```bash
# Plan only (no calls)
python scripts/replay.py --start 2026-12-01 --end 2026-12-14 --project "$PROJECT_ID"

# Execute 14 days with bounded parallelism (client-side limiter keeps <= 4.5 rps)
python scripts/replay.py --start 2026-12-01 --end 2026-12-14 \
  --parallelism 14 --project "$PROJECT_ID" --execute
```

From Airflow: trigger `backfill` with conf
`{"start_date": "2026-12-01", "end_date": "2026-12-14", "parallelism": 14}`.

The extractor's client-side rate limiter (token bucket, 4.5 rps, shared via a
state object in the raw bucket) never exceeds the API's 5 rps hard limit even
with parallel backfills. BigQuery MERGEs are guarded by `updated_at`, so
overlapping replays produce the same result as the daily runs.

Single documented replay-from-raw command for the whole history:

```bash
python scripts/replay.py --start "$(date -u -d '60 days ago' +%F)" --end "$(date -u +%F)" \
  --parallelism 14 --project "$PROJECT_ID" --execute
```

## 3. Replay quarantined rows

Bad records are written to `gs://{quarantine_bucket}/quarantine/<source>/` with
a `reason` column. After fixing the source file (or the rule):

1. Inspect the quarantined rows:

   ```bash
   bq query --use_legacy_sql=false \
     "SELECT reason, COUNT(*) FROM \`$PROJECT_ID.quarantine_view\` GROUP BY 1"
   # or read the quarantine bucket directly with `gcloud storage cat`
   ```

2. Fix the upstream file (or ask the source owner to re-send) and place the
   corrected file in the landing bucket with a `_SUCCESS` marker (the
   file-generator does this automatically on the next run).

3. Re-run the transform for the date:

   ```bash
   python scripts/replay.py --start 2026-12-01 --project "$PROJECT_ID" --execute
   ```

4. The corrected rows now pass validation; their quarantine copies remain
   until the quarantine retention expires (audit trail).

## 4. Handle a late or broken file

**Late items file** (up to +6h after 02:00 UTC):

- At 06:00 UTC the `daily_files` sensor hits its cut-off and **soft-fails**;
  the DAG continues down the provisional path: orders/customers/FX are
  published and the day is marked `PROVISIONAL` in `ops.partition_status`.
  `status-api /v1/datasets/order_items/partitions/{date}` shows PROVISIONAL.
- When the file lands, re-trigger `daily_files` for the date (or wait for the
  next scheduled run's lookback, 7 days) — the day becomes `FINAL`.

**Corrected file for D-1..D-7**: the file-generator re-sends the day with
changed quantity/price. The daily transform reprocesses a 7-day lookback so the
corrected file is picked up automatically; the affected day's partition is
rebuilt and its status re-evaluated.

**Broken (breaking) schema change** (e.g. `unit_price` renamed to `price`):

- The Spark job fails **before processing** with exit code 2 and emits
  `{"event": "schema_drift_blocked", "source": "items", "column": "price", ...}`.
- Nothing is published; the Airflow task fails and the alert fires with the
  source, column, DAG, task and log link.
- Fix: coordinate with the source owner to restore the contract column, or
  version the contract (`contracts/items.yaml`) and ship a transform change.

**Missing FX day**: orders for that date are classified `fx_missing` and USD
totals are NULL (never silently 0). When the FX file is backfilled, re-run the
transform for that date.

## 5. Rotate the API token and the tokenisation key

```bash
# orders-api bearer token
scripts/rotate_secret.sh ecom-l3-orders-api-token
# tokenisation key (HMAC-SHA256, key in Secret Manager)
scripts/rotate_secret.sh ecom-l3-tokenisation-key
```

Notes:

- **orders-api token**: the service and the extractor both read the latest
  version from Secret Manager. Give the service a restart (deploy new
  revision) so it picks up the new version; in-flight extractor runs retry
  with the new token on the next attempt (401 is non-retryable → the DAG
  alerts; a re-run uses the new version).
- **Tokenisation key**: rotating the key **changes every customer_token**
  (HMAC keyed by the key). Only rotate with a migration: keep the old secret
  version, re-tokenise the curated tables (replay the transform) in a
  coordinated cutover. Document this in the change ticket.

## 6. Process a deletion request

```bash
# Dry run (prints the plan)
python scripts/deletion.py --customer-id CUST-000010 --project "$PROJECT_ID"
# Execute (within the 72h SLA)
python scripts/deletion.py --customer-id CUST-000010 --project "$PROJECT_ID" --execute
```

This removes the customer from every BigQuery layer (curated, marts, vault)
and unlinks them in GCS (raw order rows get `customer_id = 'DELETED'`,
processed/order/quarantine rows are tombstoned and dropped on the next
transform run), and writes an **evidence record** to
`audit.deletion_requests` (who/when/what remained).

From Airflow: trigger `customer_deletion` with conf
`{"customer_id": "CUST-000010", "requested_by": "support@example.com"}`.

**What remains temporarily** (also recorded in the evidence record):

| Residual copy | Duration |
|---|---|
| BigQuery time travel (historical table versions) | 7 days (BigQuery default) |
| GCS object versions / soft-delete | until retention expiry (versioning is disabled by default; if enabled, previous generations persist) |
| `audit.pii_access` | the fact of a support lookup (who/when/customer) is retained as an audit requirement; no contact details |

## 7. Tear everything down

```bash
scripts/teardown.sh
```

Removes: Composer env, Cloud Run services/jobs, Dataproc batches, all
buckets (force_destroy), BigQuery datasets (`delete_contents_on_destroy`),
scheduler jobs, secrets, IAM, alert policies, budget. This is the cost-stop
command.

## 8. Pause / resume Composer (cost)

```bash
scripts/pause_composer.sh     # pauses DAG scheduling (env remains, cheaper)
scripts/resume_composer.sh
```

For longer idle periods, `gcloud composer environments stop` (or destroy the
environment with `terraform destroy -target` — see `docs/design_notes.md`).

## 9. Trigger a failure scenario live

See `docs/evidence/scenarios.md` — each of the 12 brief §9 scenarios has a
trigger command and the expected evidence.
