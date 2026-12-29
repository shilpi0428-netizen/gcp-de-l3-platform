# GCP Data Engineer L3 — E-commerce Data Platform

An end-to-end, production-shaped data platform on Google Cloud that ingests e-commerce
data from an unreliable REST API and from late/corrected file drops, processes it with
Spark, orchestrates with Airflow and serves governed, analytics-ready data in BigQuery.

> **Status:** take-home build. The repository is designed to be deployed to a personal
> GCP project from an empty project in one command (`scripts/deploy.sh`), and the whole
> project can be torn down with `scripts/teardown.sh`.

## Architecture

```
                         ┌──────────────────────────────────────┐
                         │  Source systems (Cloud Run)          │
                         │  • orders-api   (REST, chaotic)      │
                         │  • file-generator (CSV/JSON drops)   │
                         └───────────────┬──────────────────────┘
                                         │
                    ┌────────────────────┴───────────────────┐
                    │                                        │
            GCS  gs://…-landing                  gs://…-raw
                    │                                        │
         ┌──────────┴───────────┐               ┌────────────┴───────────┐
         │ orders-extractor     │               │ raw/orders (JSON)      │
         │ (Cloud Run job)      │──────────────▶│ raw/items (CSV)        │
         │ retries, rate limit  │               │ raw/customers (CSV)    │
         │ resume, manifest     │               │ raw/products (CSV)     │
         └──────────┬───────────┘               │ raw/fx (JSON)          │
                    │                           └────────────┬───────────┘
                    ▼                                        │
         ┌───────────────────────────────────────────────────┴───────────┐
         │  Airflow (Composer) — hourly / daily / weekly DAGs            │
         │  sensors (cut-offs) · backfill · DQ gates · alerting          │
         └──────────────┬───────────────────────────────────────────────┘
                        │ DataprocServerlessSparkSubmitOperator
                        ▼
         ┌───────────────────────────────────────────────────────────────┐
         │  PySpark job (spark/transform_job.py) on Dataproc Serverless      │
         │  dedupe · validate · quarantine · tokenize · reconcile        │
         │  write Parquet to gs://…-processed (partitioned, idempotent)  │
         └──────────────┬───────────────────────────────────────────────┘
                        │ BigQuery load (MERGE, idempotent, out-of-order safe)
                        ▼
         ┌───────────────────────────────────────────────────────────────┐
         │  BigQuery datasets: staging · curated · marts · pii_vault     │
         │                     ops_audit                                │
         │  dim_customer SCD2 · fact tables · 8 versioned marts · DQ     │
         └──────────────┬───────────────────────────────────────────────┘
                        │
        ┌───────────────┴────────────────────┐
        ▼                                    ▼
  status-api (Cloud Run)             pii-lookup (Cloud Run)
  PROVISIONAL/FINAL · freshness      audited, support-group-only
```

## Repository layout

```
services/orders_api/         simulated upstream API (FastAPI, Cloud Run service) — deployed as orders-api
services/file_generator/     simulated file drops (Cloud Run job + Cloud Scheduler)
services/orders_extractor/   resilient Python API extractor (Cloud Run job)
services/status_api/         data-product status + freshness (Cloud Run service)
services/pii_lookup/         audited support PII access (Cloud Run service)
spark/                       PySpark transformation job (Dataproc Serverless) + local tests
jobs/                        optional standalone job entrypoints
scripts/bq_load.py           BigQuery loader (staging → MERGE → DQ gates → marts → status)
dags/                        Airflow DAGs (hourly, daily, weekly, finance, deletion, backfill)
sql/bigquery/                DDL: datasets, tables (00 staging, 01 curated/marts/ops/audit, descriptions)
sql/marts/                   8 versioned mart SQL files
sql/dq/                      Data-quality gate SQL (BigQuery)
contracts/                   Data contracts (YAML, one per source)
infra/terraform/             Terraform for every GCP resource
scripts/                     deploy, teardown, replay, deletion, rotation, evidence
 docs/                       Runbook, design notes, governance, scenario evidence
tests/                       Cross-cutting tests (loader) and fixtures
```

## Quick start (empty GCP project)

Prerequisites: `gcloud`, `terraform >= 1.5`, `python3.11+`, a billing-enabled project
(Free Trial is fine — **Budget alerts are created by Terraform**).

```bash
export PROJECT_ID=your-project-id
export REGION=us-central1
scripts/deploy.sh                 # enables APIs, terraform apply, build+push images, deploy Cloud Run
```

`scripts/deploy.sh` is idempotent. It runs in this order:

1. `gcloud services enable` for the required APIs (Terraform also declares them).
2. `terraform -chdir=infra/terraform apply` — buckets, datasets, IAM, secrets, service
   accounts, Cloud Run services/jobs, Cloud Scheduler, budget + alert policies.
3. `gcloud builds submit` / `gcloud run deploy` for the five services (source-based
   deploy; no local Docker required).
4. Triggers an initial `file-generator` run and uploads the `orders-api` seed.

To tear everything down:

```bash
scripts/teardown.sh               # terraform destroy + delete generated buckets
```

## Consumers and service levels

| Consumer | Requirement | Where implemented |
|---|---|---|
| Operations | Order status by region, ≤ 1 h behind source, 24×7 | Hourly DAG + `status-api` freshness; curated fact is `PROVISIONAL` until finalised |
| Finance | Daily sales / product / region reporting complete & reconciled by 06:00 UTC; tell whether numbers are final | Daily DAG cut-off 06:00 UTC, DQ gates, `ops_audit.partition_status`, reconciliation marts |
| Analysts | Customer-level analysis with stable key, no raw PII | `dim_customer` (SCD2) with tokenised key; column policy tags; analyst can query marts, denied on vault |
| Marketing | Lists only for `marketing_consent = Y` at time of use | `marts.marketing_audience` built from currently-consented SCD2 members, no PII |
| Customer support | Look up one customer by ID; every lookup audited | `pii-lookup` Cloud Run service, IAM-only (`roles/run.invoker` on support group) + audit table |
| Privacy / legal | Deletion within 72 h across every layer with evidence | `dags/dag_customer_deletion.py` + `scripts/deletion.py`, writes `ops_audit.deletion_requests` evidence record |

**Finality policy (daily files):**

- `06:00 UTC` daily run: items file present → partition `FINAL`; items file missing →
  publish what is available and mark `PROVISIONAL`, with a late-items SLA that finalises
  the day when the file arrives (up to `+6 h`, i.e. by `12:00 UTC`). A corrected file for
  `D-1 … D-7` re-opens and rebuilds that partition.
- The hourly operational view is always `PROVISIONAL` for the current (incomplete) day and
  converges to the finance numbers once the daily day is final.

## Table catalogue

Datasets: `staging` (load landing), `curated` (conformed dims/facts), `marts`
(consumer-facing), `pii_vault` (restricted raw PII), `ops_audit`
(access + deletion evidence).

| Table | Grain | Partition | Cluster | Load pattern | Why |
|---|---|---|---|---|---|
| `curated.orders` | 1 row per `order_id` (latest `updated_at`) | `DATE(created_at)` | `customer_token, order_status, region_code` | `MERGE` on `order_id`, update only when `updated_at >=` existing | Out-of-order-safe incremental upsert; idempotent |
| `curated.order_items` | 1 row per (`order_id`, `item_id`, latest `updated_at`) | `order_date` | `product_id, order_id` | `MERGE` on (`order_id`, `item_id`) with `updated_at` guard | Corrected files change qty/price; keep latest |
| `curated.dim_customer` | 1 row per (`customer_token`, `valid_from`) — SCD2 | `valid_from` (RANGE? no — DATE) | `customer_token, is_current` | `MERGE` insert new version + close previous | Region/segment/consent changes; point-in-time joins |
| `curated.dim_product` | 1 row per (`product_id`, `valid_from`) — SCD2 | `valid_from` | `product_id, is_current` | `MERGE` | Price/category changes; products sold before catalog exists (inferred rows) |
| `curated.fx_rates` | 1 row per (`rate_date`, `currency`) | `rate_date` | `currency` | Append + `MERGE` | Missing-day guard for USD conversion |
| `curated.order_reconciliation` | 1 row per `order_id` | `order_date` | `reconciliation_status` | `MERGE` | matched / mismatch / items_pending / order_pending |
| `processed.order_customer_pit` | 1 row per `order_id` | `order_date` | `customer_token` | Partitioned Parquet overwrite | Spark point-in-time customer SCD2 join |
| `marts.revenue_by_region_daily` | 1 row per (`order_date`, `region_code`) | `order_date` | `region_code` | Full rebuild of touched partition via SQL | Query 1 |
| `marts.customer_order_counts_30d` | 1 row per `customer_token` | — | `customer_token` | Rebuild | Query 2 |
| `marts.revenue_growth_daily` | 1 row per `order_date` | `order_date` | — | Rebuild | Query 3 (gap-safe) |
| `marts.top_products_monthly` | 1 row per (`month`, `rank`) | `month` | `product_id` | Rebuild | Query 4 (ties handled) |
| `marts.reconciliation_exceptions` | 1 row per exception | — | `exception_type` | Rebuild | Query 5 (grace window excluded) |
| `marts.revenue_region_pit_vs_current` | 1 row per (`month`, `region_code`) | `month` | `region_code` | Rebuild | Query 6 |
| `marts.repeat_purchase_rate_30d` | 1 row per (`as_of_date`, `segment`) | `as_of_date` | `segment` | Rebuild | Query 7 |
| `marts.marketing_audience` | 1 row per currently-consented `customer_token` | — | `region_code` | Rebuild | Query 8, no raw PII |
| `ops_audit.partition_status` | 1 row per (`dataset`, `partition_date`) | `partition_date` | `dataset` | `MERGE` (state machine) | PROVISIONAL/FINAL, refresh time, row counts, DQ result, run id |
| `ops_audit.dq_results` | 1 row per (run, check) | `run_date` | `check_name` | Append | DQ gate outcomes |
| `ops_audit.pipeline_runs` | 1 row per run | `run_date` | `dag_id` | Append/MERGE | Lineage: run IDs carried through |
| `ops_audit.pii_access` | 1 row per lookup | `access_date` | `caller, customer_id` | Append | Every pii-lookup call |
| `ops_audit.deletion_requests` | 1 row per deletion request | `request_date` | `customer_id` | Append | Evidence record |
| `pii_vault.customer_pii` | 1 row per `customer_id` | — | `customer_id` | `MERGE` | Restricted raw PII; policy tag + data access audit logs |

> Full column-level descriptions, owners and classification labels live in the
> `sql/bigquery/descriptions.sql` metadata script and `contracts/*.yaml`.

## Design decisions and trade-offs

- **Airflow on Cloud Composer 2/3 vs self-hosted.** Cloud Composer is the operability
  choice for a 24×7 platform: managed upgrades, built-in alerting, private networking;
  cost is controlled by a 1–2 small environment and pausing the environment when idle.
  Self-hosted Airflow on a Compute Engine VM + docker-compose is cheaper on paper but
  makes upgrades, HA and security the candidate's problem. We use **Composer** and
  document `scripts/pause_composer.sh` / `scripts/resume_composer.sh` for cost control.
- **Dataproc Serverless** for Spark: no idle cluster cost, sub-minute startup for small
  jobs, scale-to-zero; the same PySpark code runs locally for unit tests.
- **Cloud Run** for services and jobs: scale-to-zero, IAM-native auth (no API keys),
  Secret Manager integration, per-service service accounts.
- **Tokenisation** = keyed HMAC-SHA256 (not a plain hash), key in Secret Manager, rotated
  via `scripts/rotate_tokenisation_key.sh`; `customer_token = hmac_sha256(key, customer_id)`.
- **Skew handling:** the marketplace customer is ~5% of orders. In the Spark job we
  `salting`/`repartition` the join on `customer_id` (join on `(customer_id, salt % N)` or
  a two-step broadcast of the small dimension). Strategy: broadcast `dim_customer` (small
  SCD2 snapshot) and `dim_product`/`fx` (small), sort-merge for `orders ⋈ order_items`
  with bucketing on `order_id`. At 100× we would switch `orders` to clustered/partitioned
  tables, salt the hot key, and move the join to BigQuery or a bucketed table; see
  `docs/design_notes.md`.
- **Partition/file sizing:** daily partition, target 128–256 MB Parquet files, 1-hour
  partitions for raw JSON is overkill; raw is the immutable audit layer (hourly folders),
  processed is partitioned by `order_date` with compaction on write.

## Assumptions

- A personal, billing-enabled GCP project (Free Trial) is used.
- Synthetic data only (Faker); no real PII.
- Time zone for all SLAs is UTC.
- "Unknown customer" orders may arrive before the customer snapshot (inferred SCD2
  members); products may be sold before the catalog (inferred product rows).
- A billing account supports budgets (Cloud Billing Budgets API).

## Known limitations

- The repo deploys from source without a local Docker daemon; image builds are done by
  Cloud Build (`gcloud run deploy --source`).
- Cloud Composer is the largest recurring cost; the default Terraform sets a small
  environment and a budget alert at $50.
- The deletion script hard-deletes rows inside BigQuery; BigQuery time travel (default
  7 days) and object versioning are documented as the residual copies (see
  `docs/runbook.md#deletion`).

## What we would do differently at 100× scale

See `docs/design_notes.md` — salting the hot customer key, moving reconciliation to
incremental BigQuery SQL, replacing full-snapshot customer loads with CDC, CMEK
everywhere, and partition-level idempotency via MERGE on `run_id`.

## Actual GCP spend

Current-month Billing Reports screenshot captured on 2026-12-29:
[billing-current-month.png](docs/evidence/spend/billing-current-month.png).

| Item | Usage cost | Notes |
|---|---:|---|
| Cloud Run | ₹15.65 | Current-month usage |
| Cloud Composer | ₹399.20 | Current-month usage |
| Artifact | ₹0.00 | Current-month usage |
| Registry | ₹0.00 | Current-month usage |
| Secret Manager | ₹0.00 | Current-month usage |
| Cloud Logging | ₹0.00 | Current-month usage |
| Usage subtotal | ₹414.85 | Cloud Run + Cloud Composer |
| Actual billed total shown | ₹0.00 | Free Trial credits covered the charges |

Currency: INR. The screenshot shows usage costs before credits and a final
reported total of ₹0.00 because Free Trial credits covered the current-month
charges.

## Tests

Each service has its own `app` package, so its suite runs from the service directory; the
Spark suite runs from the repo root (needs a JDK 17, `JAVA_HOME`).

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
for s in orders_api file_generator orders_extractor status_api pii_lookup; do
  (cd services/$s && ../../.venv/bin/python -m pytest tests -q)
done
.venv/bin/python -m pytest spark/tests -q      # unit + integration (local Spark session)
.venv/bin/python -m pytest tests -q           # BigQuery loader with a fake gateway
```

`python scripts/collect_evidence.py` runs the suite once and regenerates
`docs/evidence/results.md` (scenario → test map).

## Docs index

| Doc | What it covers |
|---|---|
| [`docs/runbook.md`](docs/runbook.md) | rerun a date, backfill, replay quarantine, late/broken file, rotate secrets, deletion, teardown, Composer pause, scenario triggers |
| [`docs/design_notes.md`](docs/design_notes.md) | Composer vs self-hosted, join strategies, partition/file sizing, MERGE vs append, tokenisation, consent, CMEK, 100× scale |
| [`docs/governance.md`](docs/governance.md) | personas, service accounts (least privilege), classification, policy tags, contracts, lineage |
| [`docs/evidence/scenarios.md`](docs/evidence/scenarios.md) | the 12 brief §9 scenarios — trigger, behaviour, where the evidence is |
| [`docs/evidence/results.md`](docs/evidence/results.md) | automated pass/fail per scenario (regenerated by `scripts/collect_evidence.py`) |
| [`docs/evidence/spend.md`](docs/evidence/spend.md) | actual GCP spend report (budget + expected cost + capture method) |
| [`contracts/*.yaml`](contracts/) | one data contract per source: schema, frequency, cut-off, owner, DQ rules, chaos |

## Live session

The project is deployed in GCP and re-deployable from this repository in under 20
minutes via `scripts/deploy.sh`. Scenarios in brief §9 are evidenced under
`docs/evidence/`.
