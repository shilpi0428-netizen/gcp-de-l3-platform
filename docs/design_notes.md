# Design notes — decisions, trade-offs and 100× scale

## Airflow: Cloud Composer vs self-hosted

**Choice: Cloud Composer (2/3, `ENVIRONMENT_SIZE_SMALL`), with a
self-hosted Docker/VM option at
`infra/self-hosted-airflow/docker-compose.yaml`.**

| | Cloud Composer | Self-hosted (VM + docker-compose) |
|---|---|---|
| Operability | managed upgrades, HA scheduler, IAM-native, logs/metrics wired | upgrades, HA, patching, backups are ours |
| Cost | ~$300–450/month idle (smallest env) — the largest recurring line | ~$50–80/month (1 small VM) |
| Security | private networking, service-account auth, no public UI | we manage TLS, auth, network |
| Scale | webserver/worker autoscaling per env size | manual |

For a 24×7 platform a managed Airflow is the operability choice; the cost is
controlled by pausing the environment when idle (`scripts/pause_composer.sh`)
and the $50 budget alert. For faster iteration, use the self-hosted compose
file with `docker compose up`; it uses the same provider-based DAGs and
mounts `dags/`, `sql/`, and `scripts/`. Export the GCP project/bucket variables
and Airflow Fernet/webserver secrets before starting.

## Spark: Dataproc Serverless

No idle cluster cost, sub-minute startup for small jobs, scales to zero.
`DataprocCreateBatchOperator` submits `spark/transform_job.py`; the same code
runs locally against a `local[1]` Spark session in the unit/integration tests.

## Join strategies, partition sizing and file sizing (brief §5.1)

- **Skew**: the marketplace customer owns ~5% of orders. The orders↔items
  reconciliation is salted on `order_id` across 16 buckets
  (`xxhash64(order_id) % 16`) so the shuffle spreads evenly. Customer,
  product and FX dimensions are small (< 1 GB) and joined with a broadcast
  (Spark's automatic broadcast threshold 10 MB, or explicit `F.broadcast`).
- **Point-in-time SCD2 join**: `dim_customer` is broadcast in Spark and joined
  on `customer_token` with `order_date BETWEEN valid_from AND valid_to`.
  The result is written to `processed/order_customer_pit`; the BigQuery mart
  repeats the same range join for consumer-facing point-in-time reporting.
- **Partitions**: daily `order_date` for facts (matches the consumer queries
  and the lookback window); `RANGE_BUCKET(valid_from, year)` for SCD2 dims;
  `rate_date` for FX. Raw JSON is hourly-foldered (the immutable audit layer).
- **File sizing**: target 128–256 MB Parquet per partition; `spark.sql.shuffle.partitions`
  is 8 locally (tests) and sized by Dataproc for production; the daily
  partition is small enough to stay a handful of files, and compaction is a
  `OPTIMIZE`-style rewrite if a partition accumulates many small files.
- **Rerun-safe writes**: `partitionOverwriteMode=dynamic` replaces only the
  partitions present in the DataFrame; `_replace_window` reads the existing
  dataset, keeps partitions outside the lookback window, and writes the
  touched partitions back — a rerun of the same date yields identical
  partitions.

## BigQuery load patterns (MERGE vs append) — and why

| Table | Load | Why |
|---|---|---|
| `curated.orders` | MERGE on `order_id`, `updated_at`-guarded | out-of-order-safe incremental upsert; idempotent |
| `curated.order_items` | MERGE on (`order_id`,`item_id`), `updated_at`-guarded | corrected files change qty/price — keep latest |
| `curated.dim_customer` / `dim_product` | SCD2 MERGE (close + insert on change) | point-in-time joins; inferred members fixed up on snapshot arrival |
| `curated.fx_rates` | MERGE on (`rate_date`,`currency`) | idempotent; a missing day is never imputed |
| `curated.order_reconciliation` | MERGE on `order_id` | statuses recomputed on late/corrected data |
| `pii_vault.customer_pii` | MERGE on `customer_id` (never resurrects a deleted customer) | restricted PII; deletion respected |
| `ops.partition_status` | MERGE state machine PROVISIONAL→FINAL | drives `status-api`, never hard-coded |
| `ops.dq_results`, `ops.pipeline_runs`, `audit.*` | append | immutable history / evidence |
| `marts.*` | `CREATE OR REPLACE TABLE AS SELECT` (full rebuild of touched partitions) | versioned SQL; consumer-facing, derived |

## Tokenisation

`customer_token = "ct_" + base32(HMAC-SHA256(key, customer_id))[:32]`. The key
is generated with `openssl rand -base64 32` and stored in Secret Manager
(never in the repo, never in Terraform state unless supplied). Curated and
marts hold tokens only; raw PII lives in the raw bucket (30-day retention) and
the restricted `pii_vault.customer_pii` (policy tag + Data Access audit logs).

## Consent and marketing audience

`marts.marketing_audience` is rebuilt from the customer's **current** SCD2
version with `marketing_consent = 'Y'`. A withdrawn consent flips the current
version at the next daily run and the customer disappears from the audience —
no separate deletion step needed.

## Governance

- Every curated/mart table and column has a description (BigQuery `OPTIONS`
  in `sql/bigquery/*.sql`), an owner (data contract) and a classification
  label (`contracts/*.yaml`).
- Data contracts: one YAML per source (`contracts/*.yaml`); the Spark job
  enforces the header contract before processing (breaking change blocked,
  additive change flows through).
- Lineage: `run_id` (extractor → Spark → BigQuery → mart) is carried on every
  row; `ops.pipeline_runs` records the run chain; Dataplex lineage picks up
  BigQuery table lineage automatically when the Dataplex API is enabled.
- Data Access audit logs: enabled at the project level for BigQuery and
  Secret Manager (`audit_logs.tf`).

## CMEK

Not enabled by default (cost + trial simplicity): all data is encrypted at
rest with Google-managed keys and in transit with TLS. Where we would use
CMEK: the `pii_vault` dataset, the raw bucket (PII-carrying JSON), and the
tokenisation-key secret — create a Cloud KMS key ring in the same region and
set `encryption_configuration.kms_key_name` on those three resources. The
Terraform wiring is a 3-line addition per resource; enabling it on the trial
adds ~$1–2/month per key version.

## What we would change at 100× the volume

- **Hot key**: salt the marketplace customer across N buckets in every join,
  or pre-aggregate the customer dimension per bucket and union.
- **Streaming**: replace hourly batch extraction with CDC / Change Streams
  (BigQuery CDC / Datastream) and append-only merge with sequence numbers.
- **Partitioning**: cluster facts by `customer_token` and `order_date`
  together; move reconciliation to incremental BigQuery SQL (or a
  materialised view) instead of full-window Spark joins.
- **File sizing**: compaction job (rewrite small files) and target ~512 MB
  files; separate raw into hourly partitions with a lifecycle policy.
- **Composer → Airflow managed / MWAA-style autoscaling** or move
  orchestration to Cloud Workflows for the simple paths; keep Composer for
  the complex DAGs.
- **BigQuery reservations** (slots) for predictable cost; marts as
  incremental `MERGE` instead of full rebuild.
- **Deletion at scale**: partition-level DROP + re-materialise from raw
  instead of row-level DELETEs; BigQuery time-travel 7 days remains the
  documented residual.
- **CMEK everywhere**, VPC-SC perimeter around the PII vault and the
  tokenisation secret.
