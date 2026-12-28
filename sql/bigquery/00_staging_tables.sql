-- =============================================================================
-- Staging tables beyond staging.orders (see 01_datasets_and_tables.sql for
-- the catalogue description of each).  Staging is per-run scratch space for
-- validation + MERGE source reads; each pipeline run truncates/appends only
-- the rows tagged with its run_id.
-- =============================================================================
CREATE TABLE IF NOT EXISTS `${project}.staging.order_items` (
  order_id STRING NOT NULL,
  item_id STRING NOT NULL,
  product_id STRING NOT NULL,
  quantity NUMERIC(18, 0) NOT NULL,
  unit_price NUMERIC(18, 2) NOT NULL,
  line_total NUMERIC(18, 2) NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  order_date DATE,
  ingest_date DATE,
  run_id STRING
) PARTITION BY order_date CLUSTER BY order_id,
item_id OPTIONS (
  description = 'Staging: validated + deduped order items from the landing CSVs (latest updated_at per order_id,item_id). Grain: 1 row per (order_id,item_id). Partition: order_date. Cluster: order_id, item_id. Load: WRITE_APPEND per run then MERGE into curated.order_items.'
);
CREATE TABLE IF NOT EXISTS `${project}.staging.customers` (
  customer_id STRING NOT NULL,
  customer_token STRING NOT NULL,
  region STRING,
  segment STRING,
  marketing_consent STRING,
  loyalty_tier STRING,
  updated_at TIMESTAMP,
  ingest_date DATE,
  run_id STRING
) PARTITION BY ingest_date CLUSTER BY customer_token OPTIONS (
  description = 'Staging: latest customer snapshot rows (PII columns intentionally excluded — raw PII goes to staging.customer_pii only). Grain: 1 row per customer_id per snapshot. Partition: ingest_date. Cluster: customer_token. Load: WRITE_APPEND per run then MERGE into curated.dim_customer (SCD2).'
);
CREATE TABLE IF NOT EXISTS `${project}.staging.customer_pii` (
  customer_id STRING NOT NULL,
  customer_token STRING NOT NULL,
  name STRING,
  email STRING,
  phone STRING,
  address STRING,
  region STRING,
  updated_at TIMESTAMP,
  run_id STRING
) CLUSTER BY customer_id OPTIONS (
  description = 'Staging for the PII vault only: raw contact details for the current snapshot, keyed by customer_id. Load: WRITE_TRUNCATE per run then MERGE into pii_vault.customer_pii. Never joined into curated or marts.'
);
CREATE TABLE IF NOT EXISTS `${project}.staging.products` (
  product_id STRING NOT NULL,
  product_name STRING,
  category STRING,
  list_price NUMERIC(18, 2),
  updated_at TIMESTAMP,
  ingest_date DATE,
  run_id STRING
) PARTITION BY ingest_date CLUSTER BY product_id OPTIONS (
  description = 'Staging: weekly product catalog snapshot. Grain: 1 row per product_id per snapshot. Partition: ingest_date. Cluster: product_id. Load: WRITE_APPEND per run then MERGE into curated.dim_product (SCD2).'
);
CREATE TABLE IF NOT EXISTS `${project}.staging.fx_rates` (
  rate_date DATE NOT NULL,
  currency STRING NOT NULL,
  rate_to_usd NUMERIC(18, 8) NOT NULL,
  run_id STRING
) PARTITION BY rate_date CLUSTER BY currency OPTIONS (
  description = 'Staging: FX rates from the daily JSON file (one row per currency). Grain: 1 row per (rate_date, currency). Partition: rate_date. Cluster: currency. Load: WRITE_APPEND then MERGE into curated.fx_rates.'
);
CREATE TABLE IF NOT EXISTS `${project}.staging.order_reconciliation` (
  order_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  order_status STRING,
  order_total NUMERIC(18, 2),
  currency STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  order_date DATE,
  item_count INT64,
  items_total NUMERIC(18, 2),
  reconciliation_status STRING,
  fx_rate NUMERIC(18, 8),
  usd_items_total NUMERIC(18, 2),
  usd_order_total NUMERIC(18, 2),
  run_id STRING
) PARTITION BY order_date CLUSTER BY order_id OPTIONS (
  description = 'Staging: Spark reconciliation output (matched / mismatch / items_pending / items_missing / fx_missing). Grain: 1 row per order_id. Partition: order_date. Load: WRITE_APPEND then MERGE into curated.order_reconciliation.'
);