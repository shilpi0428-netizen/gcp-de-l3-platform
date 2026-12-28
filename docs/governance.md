# Governance — personas, IAM and data classification

## Personas and access

| Persona | Identity | Can do | Cannot do |
|---|---|---|---|
| Analyst | `group:analysts@example.com` (`var.analyst_group`) | `bigquery.dataViewer` on `curated` + `marts`; run BigQuery queries | read `pii_vault`; call `pii-lookup`; read raw PII columns (policy-tag denied) |
| Customer support | `group:support@example.com` (`var.support_group`) | `roles/run.invoker` on the `pii-lookup` Cloud Run service; `fineGrainedReader` on the `PII` / `PII_CONTACT` policy tags | query BigQuery directly; read the vault tables |
| Privacy / legal | `user:privacy-legal@example.com` + `group:support` | run deletion (`customer_deletion` DAG / `scripts/deletion.py`); read `audit.*` | edit pipeline code |
| Platform engineer (data engineer) | `group:data-platform-engineers@example.com` (`var.engineer_group`) | deploy (Terraform / CI), view resources; rotate secrets; operate DAGs | read PII columns (policy tags deny; break-glass only via approved IAM) |
| Service accounts | one per service/stage (`ecom-l3-*`) | only their resource-level roles (see `infra/terraform/iam.tf`) | owner/editor; keys (attached identity / Workload Identity only) |

## Service accounts (least privilege)

| Service account | Purpose | Roles (resource-scoped) |
|---|---|---|
| `ecom-l3-orders-api` | Cloud Run service | secretAccessor on `orders-api-token` |
| `ecom-l3-file-generator` | Cloud Run job | objectAdmin on the landing bucket |
| `ecom-l3-orders-extractor` | Cloud Run job | objectAdmin on raw bucket; secretAccessor on api token; run.invoker on orders-api service |
| `ecom-l3-spark-transform` | Dataproc Serverless | objectViewer on raw+landing+spark; objectAdmin on processed+quarantine; secretAccessor on tokenisation key |
| `ecom-l3-bq-loader` | Cloud Run job | objectViewer on processed; dataEditor on staging/curated/marts/ops (and pii_vault write); jobUser |
| `ecom-l3-status-api` | Cloud Run service | dataViewer on ops; jobUser |
| `ecom-l3-pii-lookup` | Cloud Run service | dataViewer on pii_vault; dataEditor on audit; jobUser |
| `ecom-l3-airflow` | Composer runner | composer.worker; run.developer; dataproc.editor; jobUser; dataEditor on staging/curated/marts/ops/audit |
| `ecom-l3-deletion-worker` | deletion DAG / script | objectAdmin raw/processed/quarantine; dataEditor curated/marts/pii_vault/audit |
| `ecom-l3-scheduler` | Cloud Scheduler | run.developer on file-generator job |

**No service account keys**: workloads run as their SA (Cloud Run / Dataproc
/ Composer attached identity) — no JSON keys are created anywhere in Terraform.

## Data classification

| Class | Examples | Where it may live |
|---|---|---|
| `PII` | customer name, email, phone, address, customer_id | raw bucket (30-day retention), `pii_vault.customer_pii` (policy tag `PII_CONTACT`), `staging.customer_pii` transiently |
| `PSEUDO` | `customer_token` (HMAC-SHA256 keyed) | curated, marts, processed Parquet |
| `INTERNAL` | order/order-item/product/fx facts, region, segment, consent | curated, marts, processed |
| `AUDIT` | `audit.pii_access`, `audit.deletion_requests` | audit dataset |

## Column-level security

- A Data Catalog taxonomy (`ecom-l3-data-classification`) with policy tags
  `PII` and `PII_CONTACT`; the tags are attached to the vault PII columns
  by the metadata script (`sql/bigquery/descriptions.sql`), and
  `roles/datacatalog.categoryFineGrainedReader` is granted only to
  `group:support` and privacy/legal.
- Analysts have dataset-level `dataViewer` on `curated`/`marts`, which hold
  tokens only — they never see raw PII columns, and they have no access to
  `pii_vault`.
- BigQuery Data Access audit logs are enabled for BigQuery and Secret Manager
  project-wide (`infra/terraform/audit_logs.tf`).

## Data contracts

One YAML per source in `contracts/`:
`orders.yaml`, `items.yaml`, `customers.yaml`, `products.yaml`, `fx_rates.yaml`.
Each defines schema (names, types, enums, nullability, classification),
frequency, cut-off, owner and DQ rules. The Spark transform enforces the
header contract before processing: additive changes flow through, breaking
changes (e.g. `unit_price` → `price`) are blocked with a precise alert.

## Lineage

- `run_id` is carried through every row: extractor run
  (`raw/orders/{run_id}`) → Spark (`processed/*/run_id`) → BigQuery
  (`curated.*.run_id`) → mart rows (`marts.*.run_id`).
- `ops.pipeline_runs` records each stage's run (dag, task, dataset, date,
  status, spark_run_id, extractor_run_id, bq_job_id, log_url) so any mart
  row can be traced back to the source run.
- Dataplex / Data Catalog lineage automatically captures BigQuery table
  lineage when the Dataplex API is enabled (it is in `apis.tf`).
