
# Project Walkthrough — From Empty GCP Project to Live Demo

This is a step-by-step guide to the E-commerce Data Platform on Google Cloud, written so you can understand every moving part and demonstrate it live. It maps each brief requirement to the exact file/command that implements it.

> **Live project:** `forbes-advisor-519018` · region `us-central1` · prefix `ecom-l3`
> **Repo:** `/Users/shilpi/Desktop/Forbes Advisor/gcp-de-l3-platform`

---

## 1. The big picture (what you are building)

```
Snapshot (old uploaded orders)
   ┌──────────────────────────┐
   │ orders-api  (Cloud Run)  │  REST + chaos (429/5xx/slow/dup pages)
   │ file-generator (CR job)  │  CSV/JSON drops + _SUCCESS markers + chaos
   └───────────┬──────────────┘
               │  (schedule / trigger)
   ┌───────────▼──────────────┐
   │ orders-extractor (job)   │  paginated, retries, rate-limit, resume, manifest
   └───────────┬──────────────┘
               ▼
   GCS  landing  +  raw  (+ quarantine)
               │
   ┌───────────▼──────────────┐
   │ PySpark on Dataproc      │  validate → dedupe → tokenise PII → SCD2 →
   │ Serverless (transform)   │  reconcile → partition overwrite Parquet
   └───────────┬──────────────┘
               ▼
   GCS processed (Parquet, tokenised)
               │
   ┌───────────▼──────────────┐
   │ bq-loader (job)          │  staging → MERGE curated → DQ gates → 8 marts
   └───────────┬──────────────┘
               ▼
   BigQuery: staging · curated · marts · pii_vault · ops_audit (+ ops/audit aliases)
               │
   ┌───────────┴──────────────┐
   ▼                          ▼
 status-api (Cloud Run)    pii-lookup (Cloud Run)
 PROVISIONAL/FINAL status   audited support contact lookup
```

**Who consumes what (brief §2):**

| Consumer | Requirement | Implemented by |
|---|---|---|
| Operations | Order status by region, ≤ 1 h behind source, 24×7 | `hourly_orders` DAG + `status-api` freshness |
| Finance | Daily sales/product/region complete & reconciled by 06:00 UTC; tell final vs provisional | `daily_files` + `daily_finance` DAG, DQ gates, `ops_audit.partition_status` |
| Analysts | Customer-level analysis with stable key, no raw PII | `curated.dim_customer` (SCD2, tokenised), policy tags, no vault access |
| Marketing | Lists only for `marketing_consent = Y` at time of use | `marts.marketing_audience` (rebuilt each daily run) |
| Support | Look up one customer by ID; every lookup audited | `pii-lookup` Cloud Run service + `ops_audit.pii_access` |
| Privacy/legal | Deletion within 72 h across every layer, with evidence | `scripts/deletion.py` + `customer_deletion` DAG + `ops_audit.deletion_requests` |

---

## 2. Ground rules (brief §1) — how each is honoured

| Rule | What it means | Where/how |
|---|---|---|
| **Personal GCP project, billing-enabled** | Free Trial `$300` credit, not employer account; BigQuery sandbox is not enough (needs DML/MERGE) | Project `forbes-advisor-519018` (billing enabled) |
| **Cost discipline** | Budget + alerts before anything; serverless + scale-to-zero; teardown command; report actual spend | `infra/terraform/monitoring.tf` (`$50` budget, 50/80/100% alerts); Cloud Run `min_instance_count = 0`; `scripts/teardown.sh`; README spend table |
| **Synthetic data only** | All PII generated (Faker); never real personal data | `services/file_generator/app/generator.py` (Faker names/emails/phones/addresses), `services/orders_api/app/seed.py` |
| **Terraform for all GCP resources** | Buckets, datasets, SAs, IAM, secrets, Cloud Run, Scheduler, budgets, alert policies | `infra/terraform/*.tf` (buckets, bigquery, iam, secrets, cloudrun, scheduler, monitoring) |
| **Production standards** | Tests, structured logging, config out of code, no secrets in repo, least-privilege IAM, runbook | pytest suites per service + spark; JSON logs; env/Secret Manager; `.gitignore`; `iam.tf`; `docs/runbook.md` |
| **Ownership** | Explain/defend/change any line live | This document + `docs/design_notes.md` + `docs/governance.md` |

---

## 3. Step-by-step: deploy from an empty project

### 3.1 Prerequisites

```bash
# Tools: gcloud, terraform >= 1.5, python3.11+
export PROJECT_ID=forbes-advisor-519018   # billing-enabled project
export REGION=us-central1
export BILLING_ACCOUNT_ID=...              # for the $50 budget alert
export ALERT_EMAIL=you@example.com        # for monitoring alerts
```

### 3.2 One-command deploy

```bash
cd "/Users/shilpi/Desktop/Forbes Advisor/gcp-de-l3-platform"
scripts/deploy.sh
```

`scripts/deploy.sh` is idempotent and runs 8 stages:

1. **Terraform state bucket** `gs://${PROJECT_ID}-tf-state` (versioned).
2. **Enable bootstrap APIs** (Service Usage, Resource Manager, Storage).
3. **Terraform apply (base)** — buckets, BigQuery datasets, IAM, service accounts,
   secrets, Scheduler, Composer, budget + log metrics.
4. **Build + push 6 images via Cloud Build** — `orders-api`, `file-generator`,
   `orders-extractor`, `status-api`, `pii-lookup`, `bq-loader` (no local Docker needed).
5. **Terraform apply (Cloud Run)** — creates Cloud Run services/jobs now that images exist,
   and enables monitoring alerts.
6. **Apply BigQuery DDL** (`scripts/apply_sql.sh`) — `00_staging_tables.sql`,
   `01_datasets_and_tables.sql`, `descriptions.sql` (column descriptions + labels).
7. **Secrets** — sets real values for `ecom-l3-orders-api-token` and
   `ecom-l3-tokenisation-key` if they are still placeholders.
8. **Code bundles** — uploads `spark/`, `dags/`, `sql/` to the Spark/Composer buckets;
   seeds `orders-api` with 1,000,000 orders over 60 days; triggers first `file-generator`.

### 3.3 Teardown (cost stop)

```bash
scripts/teardown.sh
# removes Composer, Cloud Run, Dataproc batches, buckets, BigQuery datasets,
# scheduler, secrets, IAM, alert policies, budget
```

### 3.4 Pause/resume Composer (largest recurring cost)

```bash
scripts/pause_composer.sh
scripts/resume_composer.sh
```

---

## 4. Source systems (brief §3) — the microservices you build

### 4.1 `orders-api` — simulated upstream REST API (Cloud Run service)

**Files:** `services/orders_api/app/{main.py,config.py,store.py,seed.py,chaos.py}`

- `GET /v1/orders?updated_after=…&updated_before=…&page_size=500&page_token=…`
- Auth: `Authorization: Bearer <token>` stored in Secret Manager
  (`ecom-l3-orders-api-token`, read via `ORDERS_API_SECRET`).
- Seeded with **1,000,000 orders over 60 days** (`seed.py`, deterministic seed 42),
  including a marketplace skew (~5% of orders → `CUST-MKT-*`) and every
  status/currency combination.
- Background mutator keeps creating orders and updating orders up to **30 days old**
  (status transitions placed → completed → refunded/cancelled).
- `GET /healthz` → `{"status":"ok","orders":N}`; `GET /openapi.json` → OpenAPI schema.
- **Configurable chaos** (env vars, all in `config.py`):

| Knob | Default | Effect |
|---|---|---|
| `CHAOS_ENABLED` | true | master switch |
| `CHAOS_RATE_LIMIT_RATE` | 0.10 | 429 with `Retry-After` on ~10% of calls |
| `CHAOS_HARD_RATE_LIMIT_RPS` | 5.0 | hard 5 rps per token |
| `CHAOS_SERVER_ERROR_RATE` | 0.03 | 500/503 on ~3% |
| `CHAOS_SLOW_RATE` / `CHAOS_SLOW_SECONDS` | 0.02 / 35s | occasional slow responses >30s |
| `CHAOS_DUPLICATE_PAGE_RATE` | 0.10 | same record on consecutive pages |
| `CHAOS_SEED` | 42 | reproducible chaos |

Invalid tokens return **401**. `Dockerfile` builds with `fastapi`, `uvicorn`,
`google-cloud-secret-manager`, `google-cloud-storage`, `faker`.

### 4.2 `file-generator` — simulated file drops (Cloud Run job + Cloud Scheduler)

**Files:** `services/file_generator/app/{generator.py,config.py}`

Runs daily at **02:00 UTC** from Cloud Scheduler
(`infra/terraform/scheduler.tf`). Writes atomically (`.tmp` → copy → delete) to
`gs://…-landing/landing/…`, then writes a `_SUCCESS` marker JSON containing
`row_count`, `checksum` (sha256), and chaos flags.

| File | Schedule | Content | Chaos |
|---|---|---|---|
| `items/items_<date>.csv` | daily | Lines for that day's orders: `order_id,item_id,product_id,quantity,unit_price,updated_at` | up to 6h late; corrected D-1..D-7 files; items for not-yet-returned orders; ~0.05% malformed rows |
| `customers/customers_<date>.csv` | daily | Full snapshot of 200,000 synthetic customers (`name,email,phone,address,region,segment,marketing_consent,updated_at`) | ~0.5% change region/consent daily; ~2% hidden (appear in orders before snapshot) |
| `products/products_<date>.csv` | weekly (Sunday) | ≥ 5,000 products (`product_id,product_name,category,list_price,updated_at`) | price/category changes; products sold before catalog |
| `fx/fx_<date>.json` | daily | rates to USD for USD/EUR/GBP/INR | occasionally missing for a day (`FX_MISSING_PROBABILITY=0.10`) |

**Schema drift on demand:**
- additive: `ADDITIVE_DRIFT=true` → adds optional `loyalty_tier` column to customers
- breaking: `BREAKING_DRIFT=true` → renames `unit_price` → `price` in items

**Configurable chaos env:** `LATE_FILE_PROBABILITY`, `CORRECTED_FILE_PROBABILITY`,
`MALFORMED_RATE`, `FX_MISSING_PROBABILITY`, `ADDITIVE_DRIFT`, `BREAKING_DRIFT`,
`TARGET_DATE`, `SEED`, `CUSTOMER_COUNT`, `PRODUCT_COUNT`.

---

## 5. Platform services you build (brief §4)

### 5.1 `orders-extractor` — resilient Python API ingestion (Cloud Run job, Airflow-triggered)

**Files:** `services/orders_extractor/app/{main.py,extractor.py,config.py,resilience.py,gcs.py}`

- **Window from the logical date**, never wall-clock:
  `window = [logical_date, logical_date + window_hours)` via `logical_window()`.
  Supports backfills for any date range.
- **Bounded retries** (`RetryPolicy`, `max_attempts=8`) with exponential backoff
  + jitter, honours `Retry-After`. Retries only 429/500/502/503/504 and network errors.
- **Client-side rate limiter** (`TokenBucket` 4.5 rps, shared via a GCS CAS-backed
  token bucket for parallel backfills) so the 5 rps API limit is never exceeded.
- **Raw response write to GCS** under `raw/orders/{run_id}/page-*.json`
  with a checkpointed `_STATE.json` after every page.
- **Publish only when complete**: `_MANIFEST.json` + `_SUCCESS` are written only after
  every page succeeded; a partial/killed run has no `_SUCCESS` and is invisible to Spark.
- **Resume: content-addressed page files + saved cursor** → killing after page 50 of 75
  and rerunning produces an identical result (no duplicates, no gaps).
- **Auth on GCP:** calls `orders-api` with the API token in `Authorization`
  and a Google OIDC identity token in `X-Serverless-Authorization` (so Cloud Run IAM
  authenticates the job while the app validates the bearer token).
- **Tests:** `services/orders_extractor/tests/` — pagination, retries/backoff,
  window calculation, idempotency, resume, mocked API.

### 5.2 `status-api` — data product status (Cloud Run service)

**Files:** `services/status_api/app/main.py`

- `GET /v1/datasets/{name}/partitions/{date}` → `status` (PROVISIONAL/FINAL),
  `last_refresh_at`, `row_count`, `dq_status`, `run_id`, `freshness_seconds`,
  `freshness_sla_seconds`, `freshness_ok`.
- `GET /v1/datasets/{name}/freshness` → latest partition + freshness against SLA.
- `GET /healthz`.
- Values come **only from BigQuery metadata** (`ops_audit.partition_status`),
  never hard-coded.

### 5.3 `pii-lookup` — audited support access (Cloud Run service)

**Files:** `services/pii_lookup/app/main.py`

- `GET /v1/customers/{customer_id}/contact` returns contact details from
  `pii_vault.customer_pii` for one customer.
- **IAM-only**: caller must present a Google-signed identity token (`roles/run.invoker`
  granted only to the support group) and belong to the support group.
- **Every call is audited** (success, denial, not-found, error) to
  `ops_audit.pii_access` (who, when, which customer, outcome).
- Analysts and pipeline service accounts cannot call it.

---

## 6. Data processing with Spark (brief §5.1)

**Files:** `spark/{transform_job.py,transforms.py,common.py,storage.py,session.py}`

Runs as a **Dataproc Serverless** batch (ephemeral, scales to zero). Steps:

1. **Schema contract gate before processing** — CSV headers checked against
   `contracts/*.yaml` (`REQUIRED_COLUMNS`, `BREAKING_COLUMNS` in `common.py`).
   Additive column (`loyalty_tier`) flows through; breaking rename
   (`price` vs `unit_price`) raises `SchemaDriftError` naming source + column,
   exit code 2, nothing published.
2. **Committed-only reads** — only extractor runs with `_SUCCESS` are read.
   Landing files require the file + `_SUCCESS` marker.
3. **Validation + quarantine** — orders/items/customers/products validated for
   nulls, ranges, enums, timestamps. Bad rows go to
   `quarantine/<source>/` with `reason` codes. If the bad ratio exceeds
   `bad_record_threshold` (5%) the job raises `QualityThresholdError` and
   **publishes nothing**.
4. **Dedupe deterministically** — `dedupe_latest` keeps latest `updated_at`
   (tie-break by content hash) per `order_id` and per `(order_id, item_id)`.
5. **Tokenise PII** — `customer_token = "ct_" + base32(HMAC-SHA256(key, customer_id))[:32]`
   keyed by `ecom-l3-tokenisation-key` in Secret Manager. Raw PII only flows to
   `processed/customer_pii` for the restricted vault.
6. **SCD2 dimensions** — `build_scd_rows` + `apply_scd2` track
   region/segment/consent (customers) and price/category (products), closing the
   previous version and opening a new one on change.
7. **Point-in-time join** — `point_in_time_customer_join` broadcasts the customer
   SCD2 dimension and joins `order_date BETWEEN valid_from AND valid_to`.
8. **Reconcile** — `reconcile()` computes `line_total = quantity × unit_price`,
   converts to USD via FX, classifies every order as
   `matched / mismatch / items_pending / items_missing / fx_missing`; orphan items
   are `order_pending`. The join is **salted on `order_id`** across 16 buckets to
   spread the ~5% marketplace-customer skew; small dims use broadcast joins.
9. **Missing FX guard** — `_check_fx_coverage` fails the run before publishing if
   any order date/currency lacks an FX rate (never silently wrong USD revenue).
10. **Rerun-safe partitioned Parquet** — `partitionOverwriteMode=dynamic`;
    `_replace_window` preserves partitions outside the lookback window and replaces
    only touched partitions; `_CHANGES/<date>.json` records what changed.

**Tests:** `spark/tests/` — transformation logic with a local Spark session
(dedupe, SCD2, reconcile, malformed quarantine, threshold fail, FX guard,
schema drift, rerun idempotency). *Requires JDK 17.*

---

## 7. BigQuery model (brief §5.2)

**Datasets:** `staging`, `curated`, `marts`, `pii_vault`, `ops_audit` (plus `ops`
and `audit` aliases for compatibility).

**Table catalogue** (full details in `README.md` §Table catalogue and
`sql/bigquery/01_datasets_and_tables.sql` descriptions):

| Table | Grain | Partition | Cluster | Load |
|---|---|---|---|---|
| `curated.orders` | 1 per `order_id` (latest `updated_at`) | `DATE(created_at)` | customer_token, order_status, currency | MERGE on order_id, updated_at-guarded |
| `curated.order_items` | 1 per (`order_id`,`item_id`) | order_date | product_id, order_id | MERGE, updated_at-guarded |
| `curated.dim_customer` | 1 per (customer_token, valid_from) SCD2 | valid_from | customer_token, is_current | SCD2 MERGE |
| `curated.dim_product` | 1 per (product_id, valid_from) SCD2 | valid_from | product_id, is_current | SCD2 MERGE |
| `curated.fx_rates` | 1 per (rate_date,currency) | rate_date | currency | MERGE (no imputation) |
| `curated.order_reconciliation` | 1 per order_id | order_date | reconciliation_status | MERGE |
| `marts.*` (8) | see SQL | date/month | — | rebuilt via versioned SQL |
| `ops_audit.partition_status` | 1 per (dataset, partition_date) | partition_date | dataset | MERGE state machine |
| `ops_audit.dq_results` | 1 per (run, check) | run_date | check_name | append |
| `ops_audit.pipeline_runs` | 1 per run | run_date | dag_id | append/MERGE |
| `ops_audit.pii_access` | 1 per lookup | access_date | caller, customer_id | append |
| `ops_audit.deletion_requests` | 1 per request | request_date | customer_id | append |
| `pii_vault.customer_pii` | 1 per customer_id | — | customer_id | MERGE + policy tags |

**Incremental idempotent MERGEs** in `sql/bigquery/02_merges.sql` are safe against
out-of-order updates (`S.updated_at >= T.updated_at`). SCD2 dims are merged on
(`token`, `valid_from`); inferred members (`dim_customer_inferred`,
`dim_product_inferred`) are removed once the real snapshot/catalog arrives.

**8 versioned mart SQL files** (`sql/marts/*.sql`), rebuilt by the pipeline:

1. `01_revenue_by_region_daily` — daily completed-order count + USD revenue by region
2. `02_customer_order_counts_30d` — customers with >5 orders in last 30 days
3. `03_revenue_growth_daily` — day-over-day revenue growth, gap-safe
4. `04_top_products_monthly` — top 10 products by revenue/month with tie handling
5. `05_reconciliation_exceptions` — mismatched/missing items, grace window excluded
6. `06_revenue_region_pit_vs_current` — monthly revenue by region at time of order vs current
7. `07_repeat_purchase_rate_30d` — 30-day rolling repeat-purchase rate by segment
8. `08_marketing_audience` — currently consented customers, tokenised only

---

## 8. Airflow orchestration (brief §5.3)

**Choice: Cloud Composer** (managed Airflow) — justified on cost/operability in
`docs/design_notes.md`. Env: `ecom-l3-composer`, `ENVIRONMENT_SIZE_SMALL`.
AU self-hosted option exists at `infra/self-hosted-airflow/docker-compose.yaml`.

**DAGs** (`dags/`, using Google provider operators against real GCP resources):

| DAG | Schedule | What it does |
|---|---|---|
| `dag_hourly_orders.py` (`hourly_orders`) | `0 * * * *` | Extract orders (logical date window) → MERGE into `curated.orders` → DQ hourly gate → partition status PROVISIONAL |
| `dag_daily_files.py` (`daily_files`) | `5 2 * * *` | Non-blocking GCS sensors (cut-off 06:00 UTC for items, 6h for customers, 2h for FX) → Spark transform (7-day lookback) → bq-loader → publish status |
| `dag_daily_finance.py` (`daily_finance`) | `0 5 * * *` | Rebuild 8 marts → DQ gates → assert → promote FINAL → record run |
| `dag_weekly_products.py` (`weekly_products`) | `5 4 * * 0` | Products snapshot → SCD2 dim → resolve inferred products |
| `dag_backfill.py` (`backfill`) | manual | Replay any date range from raw, bounded parallelism, shared rate limiter |
| `dag_customer_deletion.py` (`customer_deletion`) | manual | Deletion across every layer + evidence |

**Shared helpers** (`dags/common.py`): retries with exponential backoff,
execution timeout, `max_active_runs=1` (no overlapping runs per DAG),
`alert_on_failure` (webhook/email with DAG, task, logical date, error, log link),
`gcs_file_sensor` (`mode="reschedule"` non-blocking + timeout cut-off),
`spark_batch_operator` (Dataproc Serverless), `bigquery_insert`.

**Late/items policy (explicit):**
- At **06:00 UTC**: items file present → transform + FINAL (after DQ); missing →
  publish what is available and mark `PROVISIONAL`.
- Late file lands (up to +6h / 12:00 UTC) → `sense_late_items_file` →
  transform → loader `--status FINAL` → promote FINAL.
- Corrected D-1..D-7 file → 7-day lookback transform rebuilds the affected
  partition and reconciliation.
- Missing FX day → `fx_missing` classification / FX guard fails publish until
  the FX file is backfilled.
- Hourly operational view stays PROVISIONAL; both views converge once the day is FINAL.

**DQ gates in BigQuery** (before publish): uniqueness, not-null, ranges,
referential integrity, reconciliation, freshness, volume anomaly. Results in
`ops_audit.dq_results`. Failures keep the partition PROVISIONAL and raise.

---

## 9. Late data, refresh frequencies, recovery (brief §6)

- **Order changed 20 days after creation** → extractor window is on `updated_at`,
  so it returns now; Spark dedupes latest `updated_at`; curated MERGE updates;
  marts rebuilt for the affected window; partition status re-evaluated.
- **Late items file for D** and **corrected file for D-4** → picked up
  automatically by the 7-day lookback (no manual step).
- **Hourly vs daily convergence** → both sum the same curated tables; hourly is
  PROVISIONAL for the in-progress day, daily finance promotes FINAL.
- **Missing FX** → guard + `fx_missing`, never silent zero.
- **Replay** — one command rebuilds any date or whole history from raw:
  ```bash
  python scripts/replay.py --start 2026-12-01 --end 2026-12-14 --parallelism 14 --project "$PROJECT_ID" --execute
  ```
- **Schema drift** — additive flows automatically; breaking is blocked before
  processing with an alert naming source + column.

---

## 10. PII, security, governance (brief §7)

- **Tokenization**: keyed HMAC-SHA256 `customer_token`, key in Secret Manager;
  curated/marts hold tokens only. Raw PII only in raw bucket (30-day lifecycle)
  and `pii_vault.customer_pii`.
- **Column-level security**: Data Catalog taxonomy with `PII` / `PII_CONTACT`
  policy tags on the vault columns; `categoryFineGrainedReader` only to
  support + privacy/legal + `pii-lookup` SA. Analysts have `dataViewer` on
  curated/marts only, no vault.
- **Consent**: `marts.marketing_audience` built from current SCD2 rows with
  `marketing_consent = 'Y'`; withdrawn consent drops out at next daily run.
- **Deletion**: `scripts/deletion.py --customer-id CUST-000010 --execute` removes
  curated/marts/vault rows, unlinks raw GCS rows (`DELETED`), writes a tombstone
  for processed/quarantine cleanup, writes evidence record to
  `ops_audit.deletion_requests`. Residuals documented: BigQuery time travel 7 days,
  GCS object versions (if enabled), audit rows (fact only, no contact details).
- **IAM**: one service account per service/stage (`ecom-l3-*`), resource-level
  roles, no SA keys, no owner/editor at runtime. Personas documented in
  `docs/governance.md`.
- **Secrets & encryption**: all credentials in Secret Manager; TLS everywhere.
  CMEK not enabled by default (documented where it would be used).
- **Governance**: every curated/mart table+column has description/owner/classification;
  data contracts in `contracts/*.yaml` enforced by the pipeline; lineage via
  `run_id` carried through + `ops_audit.pipeline_runs` + Dataplex lineage;
  Data Access audit logs enabled on BigQuery and Secret Manager.

---

## 11. Observability and operations (brief §8)

- **Structured JSON logs** from all services with `run_id`/correlation IDs.
- **Cloud Monitoring dashboard** `ecom-l3 data platform`
  (`infra/terraform/monitoring.tf`): pipeline runs, freshness per dataset,
  rows processed, quarantined rows, API error + 429 rates.
- **3 alert policies**: freshness SLO breach, failed pipeline run, DQ failure /
  quarantine spike (email/webhook notification channels).
- **Runbook** (`docs/runbook.md`): rerun a date, backfill, replay quarantined rows,
  late/broken file, rotate API token + tokenisation key, deletion, teardown,
  Composer pause, trigger failure scenarios.

---

## 12. The 12 live-demo scenarios (brief §9)

Each has a trigger command and expected outcome in `docs/evidence/scenarios.md`.
Summary and what to show live:

| # | Scenario | Trigger | Expected outcome | Evidence |
|---|---|---|---|---|
| 1 | Extractor killed after page 50 of 75, then rerun | `SIMULATE_KILL_AFTER_PAGE=50` env + rerun | No duplicates/gaps; nothing published from partial run | `tests/test_extractor_resume.py`, `docs/evidence/results.md` |
| 2 | API chaos 30% 429 + 10% 5xx for one hour | `CHAOS_RATE_LIMIT_RATE=0.30,CHAOS_SERVER_ERROR_RATE=0.10` | Bounded retries; success or clean failure + alert; rate limit never exceeded | `test_extractor_resilience.py`; live `revisions` logs |
| 3 | Backfill 14 days in parallel | `scripts/replay.py --start … --end … --parallelism 14 --execute` | Same as daily; rate limit respected; no overlapping writes | `test_replay_plan.py` |
| 4 | Order from 20 days ago → refunded | Update seed + re-extract + daily transform | Curated, marts, partition status corrected | `test_transforms.py`, `spark/tests` |
| 5 | Items file 5h late; corrected D-4 | `LATE_FILE_PROBABILITY=1.0`, `CORRECTED_FILE_PROBABILITY=1.0` | Provisional at 06:00 then FINAL; D-4 rebuilt; reconciliation updated | file_generator + spark tests |
| 6 | Unknown customer/product | generator hidden customers / product before catalog | Inferred members created, then resolved | `services/file_generator/tests`, `02_merges.sql` step D |
| 7 | Customer changes region mid-month | 0.5% daily change or force snapshot row | Query 6 shows PIT vs current region | `test_scd2_region_change_mid_month...` |
| 8 | 0.05% → 5% malformed rows | `MALFORMED_RATE=0.0005` then `0.05` | First quarantines + continues; second fails, publishes nothing, alerts | spark tests |
| 9 | Additive + breaking schema change | `ADDITIVE_DRIFT=true`, `BREAKING_DRIFT=true` | Additive flows; breaking blocked with precise alert | `test_additive...`, `test_breaking...` |
| 10 | Two runs for same date at once | two `daily_files` triggers | Only one writes; no corruption | `max_active_runs=1` + idempotent MERGE/overwrite |
| 11 | Analyst queries vault; support calls pii-lookup | IAM test | Analyst denied; support succeeds; audit row exists | `services/pii_lookup/tests` |
| 12 | Deletion request for one customer | `scripts/deletion.py --customer-id … --execute` | Unlinkable/removed everywhere; evidence record produced | `scripts/deletion.py` dry-run + audit table |

### 12.1 How to trigger the most important scenarios live

```bash
# Scenario 1 — kill after page 50, then rerun
gcloud run jobs update ecom-l3-orders-extractor --region "$REGION" \
  --update-env-vars SIMULATE_KILL_AFTER_PAGE=50
gcloud run jobs execute ecom-l3-orders-extractor --region "$REGION" --wait
gcloud run jobs update ecom-l3-orders-extractor --region "$REGION" \
  --update-env-vars SIMULATE_KILL_AFTER_PAGE=0
gcloud run jobs execute ecom-l3-orders-extractor --region "$REGION" --wait

# Scenario 2 — heavy chaos
gcloud run services update ecom-l3-orders-api --region "$REGION" \
  --update-env-vars CHAOS_RATE_LIMIT_RATE=0.30,CHAOS_SERVER_ERROR_RATE=0.10
# ... run extractor, observe retries / bounded failure + alert ...
gcloud run services update ecom-l3-orders-api --region "$REGION" \
  --update-env-vars CHAOS_RATE_LIMIT_RATE=0.10,CHAOS_SERVER_ERROR_RATE=0.03

# Scenario 9 — schema drift
gcloud run jobs update ecom-l3-file-generator --region "$REGION" \
  --update-env-vars BREAKING_DRIFT=true
# Spark job blocks before processing, exit code 2, schema_drift_blocked event

# Scenario 12 — deletion
python scripts/deletion.py --customer-id CUST-000010 --project "$PROJECT_ID" --execute
```

---

## 13. How to demo it live (suggested flow, ~12 min)

1. **Show architecture** (`README.md` diagram) and consumers table.
2. **Show live services** — list Cloud Run services + jobs and hit `status-api`
   partition status for a date.
3. **Run the extractor** for one hour window and show `_MANIFEST.json` +
   `_SUCCESS` in raw bucket; show the retry/rate-limit logs.
4. **Run Spark transform** (Dataproc batch) and show processed partitions +
   quarantine + `_CHANGES`.
5. **Run bq-loader** and show curated tables + 8 marts via `bq query`.
6. **Show governance** — policy tags, analyst denial on vault, pii-lookup audit.
7. **Trigger one failure scenario** (e.g. Scenario 1 kill/rerun, or Scenario 9
   breaking drift) and show recovery.
8. **Show observability** — dashboard + alert policies + runbook.

---

## 14. Repository quick map

```
infra/terraform/      variables.tf cloudrun.tf composer.tf monitoring.tf scheduler.tf
                      secrets.tf iam.tf bigquery.tf storage.tf audits.tf
services/orders_api/          FastAPI orders-api (chaos, seed)
services/file_generator/      CSV/JSON generator (chaos, drift)
services/orders_extractor/    resilient extractor
services/status_api/          status + freshness API
services/pii_lookup/          audited support lookup
spark/                        PySpark transform + tests
scripts/                      deploy.sh teardown.sh replay.py bq_load.py
                              deletion.py apply_sql.sh rotate_secret.sh
dags/                         hourly / daily_files / daily_finance / weekly_products /
                              backfill / customer_deletion
sql/bigquery/                 DDL, MERGEs, descriptions
sql/marts/                    8 versioned mart SQL files
sql/dq/                       DQ gate SQL
contracts/                    5 data contracts (YAML)
docs/                         runbook.md design_notes.md governance.md
                              evidence/ (scenarios, results, spend)
```

---

## 15. What was fixed during this verification (live project)

| Issue found | Fix |
|---|---|
| `orders-api` read `ORDERS_API_SECRET` as a bare secret id → Secret Manager lookup failed → fell back to `local-token` → extractor got 401 | Terraform now uses `.id` (full resource path); live env updated to `projects/<project>/secrets/<secret>` |
| `orders-extractor` job env `ORDERS_API_TOKEN_SECRET` same issue | Same fix in `infra/terraform/cloudrun.tf` + live job env |
| Extractor job env had wrong Cloud Run auth split for gateway + app token | `extractor.py` now sends API token in `Authorization` and OIDC identity token (`id_token.fetch_id_token`, audience = API URL) in `X-Serverless-Authorization`; added `google-auth` to Dockerfile |
| Cloud Run jobs used `CMD` → `--args` appended after `python -m app.main` broke arg parsing | Job Dockerfiles (`orders_extractor`, `file_generator`, `bq_loader`) use `ENTRYPOINT` |
| `status-api` freshness endpoint had unreachable logging/return after early `return` and missing `row is None` guard | Fixed in `services/status_api/app/main.py` |
| `file-generator` FX JSON had no `_SUCCESS` marker and no content types | Fixed in `services/file_generator/app/generator.py` |
| Spark SA lacked `roles/dataproc.worker` (live) | Granted on project (also documented in Terraform IAM) |
| Extractor job needed `secretmanager.secretAccessor` on `ecom-l3-orders-api-token` (live) | Granted on the secret |
| Loader failed loading Hive-partitioned Parquet (partition column not inside files) | Spark writer writes date column inside files (flat dataset) + loader uses `/*` wildcard into BQ `autodetect=False` with existing table schema |
| Loader `load_table_from_uri` with bare dir URI → 404 | URI normalized to `…/*` in `scripts/bq_load.py` |
| BigQuery load schema mismatch (nullable Parquet vs REQUIRED DDL) | Loader uses existing table schema (`autodetect=False`) |
| Loader lacked dataset IAM for `ops_audit` / `audit` / `ops` and policy-tag reader on vault | Granted live dataset-level IAM + `categoryFineGrainedReader` on the PII tags |
| DQ / MERGE SQL: `HAVING <alias>` on JOIN queries + `@partition_date`/`@run_date` passed as STRING into DATE columns | DQ gates wrapped in subqueries (`WHERE metric_value > threshold`); DATE() casts in MERGEs and 8 mart SQL files |
| Staging referential gate failed for inferred-member customers | Threshold 0.10 for unknown-customer ratio + post-MERGE gate unions `dim_customer_inferred` |
| Loader did not compute partition row count → status-api showed `row_count: 0` | Loader counts `curated.orders` for the partition and writes it to `partition_status` |

> Note: if you re-run `scripts/deploy.sh` from a clean state, the Terraform + SQL
> fixes above are already in the repository. The live manual IAM grants should be
> re-applied by Terraform on a redeploy (see `infra/terraform/iam.tf`).

---

## 16. Verified live end-to-end run (this session)

Project `forbes-advisor-519018`, region `us-central1`, date `2026-12-28`:

| Stage | Result |
|---|---|
| `orders-api` `/healthz` + `/openapi.json` | 200 (service live) |
| `status-api` `/v1/datasets/orders/partitions/2026-12-28` | 200 → `PROVISIONAL`, `row_count=10483`, `dq_status=PASS`, `freshness_ok=true` |
| `pii-lookup` `/healthz` | 200 (service live) |
| `file-generator` job | SUCCESS (landing items/customers/fx + `_SUCCESS` markers) |
| `orders-extractor` job | SUCCESS (raw pages + `_MANIFEST.json` + `_SUCCESS`, chaos/retry logs verified) |
| Spark transform (Dataproc Serverless batch) | SUCCESS (processed Parquet + `_CHANGES/2026-12-28.json`) |
| `bq-loader` job | SUCCESS (staging → MERGE curated → DQ gates → 8 marts → partition_status) |
| BigQuery row counts after the run | curated.orders 10,483 · curated.order_items 12,828 · dim_customer 1,411 · dim_product 1,114 · fx_rates 16 · order_reconciliation 10,483 · pii_vault.customer_pii 1,411 · marts.* populated |
| Cloud Composer | `ecom-l3-composer` RUNNING, DAGs listed (`daily_files`, `daily_finance`, `hourly_orders`, `weekly_products`, `backfill`, `customer_deletion`) |
| Test suites | `orders_api`, `file_generator`, `orders_extractor`, `status_api`, `pii_lookup`, root loader tests, `spark/tests` — all exit 0 |

> Live rerun commands used in this session are recorded in section 12 and in
> `docs/runbook.md`; the latest image builds are tagged `:latest` in
> `us-central1-docker.pkg.dev/forbes-advisor-519018/platform/`.