-- =============================================================================
-- E-commerce Data Platform — BigQuery DDL (brief §5.2, §7)
--
-- Datasets
--   staging    : landing for load jobs / staging of incoming partitions
--   curated    : conformed dimensions (SCD2) + facts, tokenised customer key
--   marts      : consumer-facing derived tables (rebuilt by the pipeline)
--   pii_vault  : restricted raw PII (policy tag + data access audit logs)
--   ops        : pipeline metadata (partition status, DQ results, runs)
--   audit      : PII access + deletion evidence
--
-- Every table documents grain, partitioning, clustering and load pattern.
-- This file is executed by Terraform (google_bigquery_job) or scripts/apply_sql.sh.
-- =============================================================================
-- ------------------------------------------------------------------ staging
-- Staging holds the latest landed file per source/day for validation + MERGE
-- source reads; it is truncated per run (load pattern: WRITE_TRUNCATE partition).
CREATE TABLE IF NOT EXISTS `${project}.staging.orders` (
  order_id STRING NOT NULL,
  customer_token STRING,
  order_status STRING,
  order_total NUMERIC(18, 2),
  currency STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  order_date DATE,
  source_run_id STRING,
  run_id STRING,
  loaded_at TIMESTAMP
) PARTITION BY order_date CLUSTER BY order_id OPTIONS (
  description = 'Staging: validated + tokenised orders from a transform run (one row per order_id, latest updated_at in the window). Grain: 1 row per order_id per load. Partition: order_date (DATE(created_at)). Cluster: order_id. Load: per-run append then MERGE into curated.orders.'
);
-- ------------------------------------------------------------------ curated
-- fact orders: 1 row per order_id, latest updated_at. MERGE guarded on updated_at.
CREATE TABLE IF NOT EXISTS `${project}.curated.orders` (
  order_id STRING NOT NULL,
  customer_token STRING NOT NULL,
  order_status STRING NOT NULL,
  order_total NUMERIC(18, 2) NOT NULL,
  currency STRING NOT NULL,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  order_date DATE NOT NULL,
  source_run_id STRING,
  run_id STRING,
  loaded_at TIMESTAMP
) PARTITION BY order_date CLUSTER BY customer_token,
order_status,
currency OPTIONS (
  description = 'Curated orders fact. Grain: 1 row per order_id (latest updated_at wins). Partition: order_date = DATE(created_at). Cluster: customer_token, order_status, currency. Load: incremental MERGE on order_id guarded by updated_at >= existing (idempotent, out-of-order safe). Contains customer_token only — no raw PII.'
);
-- fact order_items: 1 row per (order_id, item_id), latest updated_at.
CREATE TABLE IF NOT EXISTS `${project}.curated.order_items` (
  order_id STRING NOT NULL,
  item_id STRING NOT NULL,
  product_id STRING NOT NULL,
  quantity NUMERIC(18, 0) NOT NULL,
  unit_price NUMERIC(18, 2) NOT NULL,
  line_total NUMERIC(18, 2) NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  order_date DATE NOT NULL,
  ingest_date DATE,
  run_id STRING
) PARTITION BY order_date CLUSTER BY product_id,
order_id OPTIONS (
  description = 'Curated order items fact. Grain: 1 row per (order_id, item_id) keeping the latest updated_at across corrected files. Partition: order_date (order created date; falls back to updated_at date for items whose order has not arrived yet). Cluster: product_id, order_id. Load: incremental MERGE on (order_id, item_id) guarded by updated_at >= existing. line_total = quantity * unit_price.'
);
-- dim_customer: SCD2. 1 row per (customer_token, valid_from).
CREATE TABLE IF NOT EXISTS `${project}.curated.dim_customer` (
  customer_token STRING NOT NULL,
  region STRING,
  segment STRING,
  marketing_consent STRING,
  loyalty_tier STRING,
  valid_from DATE NOT NULL,
  valid_to DATE,
  is_current BOOL NOT NULL,
  run_id STRING
) PARTITION BY valid_from CLUSTER BY customer_token,
is_current OPTIONS (
  description = 'Customer SCD2 dimension. Grain: 1 row per (customer_token, valid_from). Partition: range on valid_from (year bucket). Cluster: customer_token, is_current. Load: MERGE inserts new version + closes previous (valid_to, is_current=false) when region/segment/consent changes. Inferred members (customers seen in orders before the snapshot) are inserted as is_current rows and fixed up when the snapshot arrives. Tokenised key only — no raw PII.'
);
-- dim_customer_inferred: customers seen in orders before their snapshot arrived
CREATE TABLE IF NOT EXISTS `${project}.curated.dim_customer_inferred` (
  customer_token STRING NOT NULL,
  source STRING,
  valid_from DATE NOT NULL,
  is_current BOOL NOT NULL,
  run_id STRING
) PARTITION BY valid_from CLUSTER BY customer_token OPTIONS (
  description = 'Inferred customer members — customer_tokens seen in orders before the customer snapshot arrived. Grain: 1 row per (customer_token, valid_from). Fixed up (removed from inferred, added to dim_customer as a real member) when the snapshot arrives.'
);
-- dim_product: SCD2. 1 row per (product_id, valid_from).
CREATE TABLE IF NOT EXISTS `${project}.curated.dim_product` (
  product_id STRING NOT NULL,
  product_name STRING,
  category STRING,
  list_price NUMERIC(18, 2),
  valid_from DATE NOT NULL,
  valid_to DATE,
  is_current BOOL NOT NULL,
  run_id STRING
) PARTITION BY valid_from CLUSTER BY product_id,
is_current OPTIONS (
  description = 'Product SCD2 dimension. Grain: 1 row per (product_id, valid_from). Partition: range on valid_from (year bucket). Cluster: product_id, is_current. Load: MERGE on price/category change; inferred (placeholder) rows for products sold before the weekly catalog arrives, fixed up when the catalog snapshot arrives.'
);
-- fx_rates: 1 row per (rate_date, currency)
CREATE TABLE IF NOT EXISTS `${project}.curated.fx_rates` (
  rate_date DATE NOT NULL,
  currency STRING NOT NULL,
  rate_to_usd NUMERIC(18, 8) NOT NULL,
  run_id STRING
) PARTITION BY rate_date CLUSTER BY currency OPTIONS (
  description = 'Daily FX rates to USD. Grain: 1 row per (rate_date, currency). Partition: rate_date. Cluster: currency. Load: MERGE on (rate_date, currency) — idempotent. A missing day is NOT imputed: orders on that day are classified fx_missing and USD revenue is NULL, never silently wrong.'
);
-- order_reconciliation: 1 row per order_id
CREATE TABLE IF NOT EXISTS `${project}.curated.order_reconciliation` (
  order_id STRING NOT NULL,
  customer_token STRING,
  order_status STRING,
  order_total NUMERIC(18, 2),
  currency STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  order_date DATE,
  item_count INT64,
  items_total NUMERIC(18, 2),
  reconciliation_status STRING NOT NULL,
  fx_rate NUMERIC(18, 8),
  usd_items_total NUMERIC(18, 2),
  usd_order_total NUMERIC(18, 2),
  run_id STRING
) PARTITION BY order_date CLUSTER BY reconciliation_status,
order_id OPTIONS (
  description = 'Order reconciliation (item totals vs order_total, with USD conversion). Grain: 1 row per order_id. Partition: order_date. Cluster: reconciliation_status. Load: MERGE on order_id — statuses matched / mismatch / items_pending / items_missing / fx_missing. (items with no matching order are in marts.reconciliation_exceptions.)'
);
-- ---------------------------------------------------------------------- marts
-- All marts are rebuilt by the pipeline (CREATE OR REPLACE TABLE ... AS SELECT)
-- so they are views of the versioned SQL under sql/marts/*.sql.
CREATE TABLE IF NOT EXISTS `${project}.marts.revenue_by_region_daily` (
  order_date DATE,
  region_code STRING,
  completed_orders INT64,
  revenue_usd NUMERIC(18, 2),
  run_id STRING
) PARTITION BY order_date CLUSTER BY region_code OPTIONS (
  description = 'Mart 1 — daily completed-order count and USD revenue by region. Grain: 1 row per (order_date, region_code). Partition: order_date. Cluster: region_code. Rebuilt by the pipeline per touched day.'
);
CREATE TABLE IF NOT EXISTS `${project}.marts.customer_order_counts_30d` (
  as_of_date DATE,
  customer_token STRING,
  order_count_30d INT64
) PARTITION BY as_of_date CLUSTER BY customer_token OPTIONS (
  description = 'Mart 2 — customers with more than five orders in the last 30 days relative to the run date. Grain: 1 row per (as_of_date, customer_token) for qualifying customers. Partition: as_of_date. Rebuilt by the pipeline.'
);
CREATE TABLE IF NOT EXISTS `${project}.marts.revenue_growth_daily` (
  order_date DATE,
  revenue_usd NUMERIC(18, 2),
  prev_day_revenue NUMERIC(18, 2),
  growth_pct NUMERIC(10, 4)
) PARTITION BY order_date OPTIONS (
  description = 'Mart 3 — daily revenue growth vs the previous calendar day, gap-safe (a day with no orders carries 0/NULL explicitly). Grain: 1 row per order_date. Partition: order_date. Rebuilt by the pipeline.'
);
CREATE TABLE IF NOT EXISTS `${project}.marts.top_products_monthly` (
  month DATE,
  rank INT64,
  product_id STRING,
  revenue_usd NUMERIC(18, 2)
) PARTITION BY month CLUSTER BY product_id OPTIONS (
  description = 'Mart 4 — top 10 products by revenue per month, ties handled with DENSE_RANK so all tied products are included. Grain: 1 row per (month, rank) or tied products. Partition: month (first day). Rebuilt by the pipeline.'
);
CREATE TABLE IF NOT EXISTS `${project}.marts.reconciliation_exceptions` (
  detected_date DATE,
  exception_type STRING,
  order_id STRING,
  item_id STRING,
  order_total NUMERIC(18, 2),
  items_total NUMERIC(18, 2),
  difference NUMERIC(18, 2),
  status STRING,
  in_grace BOOL
) PARTITION BY detected_date CLUSTER BY exception_type OPTIONS (
  description = 'Mart 5 — revenue reconciliation exceptions: mismatched order totals, orders with no items, and items with no order — excluding records still inside their arrival grace window. Grain: 1 row per exception. Partition: detected_date. Rebuilt by the pipeline.'
);
CREATE TABLE IF NOT EXISTS `${project}.marts.revenue_region_pit_vs_current` (
  month DATE,
  region_code STRING,
  revenue_pit_usd NUMERIC(18, 2),
  revenue_current_region_usd NUMERIC(18, 2)
) PARTITION BY month CLUSTER BY region_code OPTIONS (
  description = 'Mart 6 — monthly revenue by customer region at the time of each order (point-in-time SCD2 join) alongside revenue by the customer current region. Grain: 1 row per (month, region_code). Partition: month. Rebuilt by the pipeline.'
);
CREATE TABLE IF NOT EXISTS `${project}.marts.repeat_purchase_rate_30d` (
  as_of_date DATE,
  segment STRING,
  customers_total INT64,
  repeat_customers INT64,
  repeat_rate NUMERIC(10, 4)
) PARTITION BY as_of_date CLUSTER BY segment OPTIONS (
  description = 'Mart 7 — 30-day rolling repeat-purchase rate by customer segment (customers with >=2 orders in the window / customers with >=1 order). Grain: 1 row per (as_of_date, segment). Partition: as_of_date. Rebuilt by the pipeline.'
);
CREATE TABLE IF NOT EXISTS `${project}.marts.marketing_audience` (
  run_date DATE,
  customer_token STRING,
  region_code STRING,
  segment STRING
) PARTITION BY run_date CLUSTER BY region_code,
segment OPTIONS (
  description = 'Mart 8 — marketing audience: only customers with marketing_consent = Y at the time of the run, no raw PII (token only). Grain: 1 row per (run_date, customer_token). Partition: run_date. Rebuilt by the daily pipeline — withdrawn consent disappears at the next run.'
);
-- ---------------------------------------------------------------- pii vault
CREATE TABLE IF NOT EXISTS `${project}.pii_vault.customer_pii` (
  customer_id STRING NOT NULL,
  customer_token STRING NOT NULL,
  name STRING,
  email STRING,
  phone STRING,
  address STRING,
  region STRING,
  updated_at TIMESTAMP,
  loaded_at TIMESTAMP,
  run_id STRING,
  deleted_at TIMESTAMP
) CLUSTER BY customer_id OPTIONS (
  description = 'Restricted PII vault: raw contact details keyed by customer_id. Grain: 1 row per customer_id. Load: MERGE from processed/customer_pii. Access controlled by column-level policy tags + data access audit logs; only pii-lookup service account may read. deleted_at set by the deletion workflow (row purged within 72h and evidence recorded in audit.deletion_requests).'
);
-- ---------------------------------------------------------------------- ops
CREATE TABLE IF NOT EXISTS `${project}.ops.partition_status` (
  dataset STRING NOT NULL,
  partition_date DATE NOT NULL,
  status STRING NOT NULL,
  -- PROVISIONAL | FINAL
  last_refresh_at TIMESTAMP NOT NULL,
  row_count INT64,
  dq_status STRING,
  -- PASS | FAIL | UNKNOWN
  run_id STRING,
  pipeline_run STRING,
  freshness_sla_seconds INT64,
  last_refreshed_by STRING
) PARTITION BY partition_date CLUSTER BY dataset OPTIONS (
  description = 'Data-product status per dataset partition. Grain: 1 row per (dataset, partition_date). Partition: partition_date. Cluster: dataset. Load: MERGE on (dataset, partition_date) — state machine PROVISIONAL → FINAL. Drives status-api (never hard-coded).'
);
CREATE TABLE IF NOT EXISTS `${project}.ops.dq_results` (
  run_date DATE NOT NULL,
  run_id STRING,
  dag_id STRING,
  check_name STRING NOT NULL,
  dataset STRING NOT NULL,
  partition_date DATE,
  status STRING NOT NULL,
  -- PASS | FAIL | WARN
  metric_value NUMERIC(18, 4),
  threshold NUMERIC(18, 4),
  details STRING,
  checked_at TIMESTAMP
) PARTITION BY run_date CLUSTER BY check_name,
dataset OPTIONS (
  description = 'Data-quality gate results, one row per (run, check). Partition: run_date. Cluster: check_name, dataset. Load: append. Gates: uniqueness, not-null, ranges, referential integrity, reconciliation, freshness, volume anomaly.'
);
CREATE TABLE IF NOT EXISTS `${project}.ops.pipeline_runs` (
  run_id STRING NOT NULL,
  dag_id STRING,
  task_id STRING,
  dataset STRING,
  partition_date DATE,
  status STRING,
  started_at TIMESTAMP,
  finished_at TIMESTAMP,
  spark_run_id STRING,
  extractor_run_id STRING,
  bq_job_id STRING,
  log_url STRING,
  details STRING
) PARTITION BY DATE(started_at) CLUSTER BY dag_id,
status OPTIONS (
  description = 'Pipeline runs for lineage: every stage records its run IDs (extractor run → Spark run → BigQuery job → mart build) so any mart row can be traced to its source run. Partition: DATE(started_at). Cluster: dag_id, status. Load: append/merge.'
);
-- -------------------------------------------------------------------- audit
CREATE TABLE IF NOT EXISTS `${project}.audit.pii_access` (
  logged_at TIMESTAMP NOT NULL,
  caller_email STRING,
  caller_subject STRING,
  customer_id STRING,
  outcome STRING NOT NULL,
  -- SUCCESS | DENIED | NOT_FOUND | ERROR
  reason STRING,
  request_id STRING
) PARTITION BY DATE(logged_at) CLUSTER BY caller_email,
customer_id OPTIONS (
  description = 'Audit trail for pii-lookup: one row per call (who, when, which customer, outcome). Partition: DATE(logged_at). Cluster: caller_email, customer_id. Load: append (streaming insert from the service).'
);
CREATE TABLE IF NOT EXISTS `${project}.audit.deletion_requests` (
  request_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  customer_token STRING,
  requested_at TIMESTAMP NOT NULL,
  completed_at TIMESTAMP,
  status STRING NOT NULL,
  -- COMPLETED | PARTIAL | FAILED
  layers STRING,
  -- JSON: per-layer counts removed (raw, processed, curated, vault, quarantine, marts)
  evidence STRING,
  -- JSON evidence record incl. residual time-travel windows
  requested_by STRING
) PARTITION BY DATE(requested_at) CLUSTER BY customer_id OPTIONS (
  description = 'Deletion request evidence record: who requested, when, which layer rows were removed or unlinked, and what remains temporarily (BigQuery time travel 7 days, GCS object versions if enabled). Partition: DATE(requested_at). Load: append/MERGE on request_id.'
);

-- --------------------------------------------------------------- ops_audit
-- Combined dataset required by status-api and pii-lookup. The pipeline
-- writes to these tables directly, so no cross-dataset view or sync is needed.
CREATE TABLE IF NOT EXISTS `${project}.ops_audit.partition_status` (
  dataset STRING NOT NULL,
  partition_date DATE NOT NULL,
  status STRING NOT NULL,
  last_refresh_at TIMESTAMP NOT NULL,
  row_count INT64,
  dq_status STRING,
  run_id STRING,
  pipeline_run STRING,
  freshness_sla_seconds INT64,
  last_refreshed_by STRING
) PARTITION BY partition_date CLUSTER BY dataset OPTIONS (
  description = 'Combined operational metadata: one row per (dataset, partition_date), PROVISIONAL/FINAL status, row count, DQ result and run ID.'
);
CREATE TABLE IF NOT EXISTS `${project}.ops_audit.dq_results` (
  run_date DATE NOT NULL,
  run_id STRING,
  dag_id STRING,
  check_name STRING NOT NULL,
  dataset STRING NOT NULL,
  partition_date DATE,
  status STRING NOT NULL,
  metric_value NUMERIC(18, 4),
  threshold NUMERIC(18, 4),
  details STRING,
  checked_at TIMESTAMP
) PARTITION BY run_date CLUSTER BY check_name, dataset OPTIONS (
  description = 'Combined DQ results, one row per (run, check).'
);
CREATE TABLE IF NOT EXISTS `${project}.ops_audit.pipeline_runs` (
  run_id STRING NOT NULL,
  dag_id STRING,
  task_id STRING,
  dataset STRING,
  partition_date DATE,
  status STRING,
  started_at TIMESTAMP,
  finished_at TIMESTAMP,
  spark_run_id STRING,
  extractor_run_id STRING,
  bq_job_id STRING,
  log_url STRING,
  details STRING
) PARTITION BY DATE(started_at) CLUSTER BY dag_id, status OPTIONS (
  description = 'Combined pipeline lineage records for extractor, Spark, BigQuery and marts.'
);
CREATE TABLE IF NOT EXISTS `${project}.ops_audit.pii_access` (
  logged_at TIMESTAMP NOT NULL,
  caller_email STRING,
  caller_subject STRING,
  customer_id STRING,
  outcome STRING NOT NULL,
  reason STRING,
  request_id STRING
) PARTITION BY DATE(logged_at) CLUSTER BY caller_email, customer_id OPTIONS (
  description = 'PII lookup audit trail: who, when, customer ID, outcome and request ID.'
);
CREATE TABLE IF NOT EXISTS `${project}.ops_audit.deletion_requests` (
  request_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  customer_token STRING,
  requested_at TIMESTAMP NOT NULL,
  completed_at TIMESTAMP,
  status STRING NOT NULL,
  layers STRING,
  evidence STRING,
  requested_by STRING
) PARTITION BY DATE(requested_at) CLUSTER BY customer_id OPTIONS (
  description = 'Customer deletion evidence, including per-layer cleanup and residual retention.'
);