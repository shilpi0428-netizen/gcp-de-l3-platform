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
  customer_id STRING,
  region STRING,
  segment STRING,
  marketing_consent STRING,
  loyalty_tier STRING,
  customer_token STRING,
  valid_from DATE,
  valid_to DATE,
  is_current BOOL,
  run_id STRING
) PARTITION BY valid_from CLUSTER BY customer_token OPTIONS (
  description = 'Staging: customer SCD2 versions from the transform run (processed/dim_customer). Grain: 1 row per (customer_id, valid_from). Partition: valid_from. Cluster: customer_token. Load: per-run append (rows tagged run_id) then MERGE into curated.dim_customer. PII columns are intentionally excluded — raw PII goes to staging.customer_pii only.'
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
  product_id STRING,
  product_name STRING,
  category STRING,
  list_price NUMERIC(18, 2),
  valid_from DATE,
  valid_to DATE,
  is_current BOOL,
  run_id STRING
) PARTITION BY valid_from CLUSTER BY product_id OPTIONS (
  description = 'Staging: product SCD2 versions from the transform run (processed/dim_product). Grain: 1 row per (product_id, valid_from). Partition: valid_from. Cluster: product_id. Load: per-run append then MERGE into curated.dim_product.'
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
  customer_token STRING,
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
-- --------------------------------------------------- inferred product members
-- Products sold before the weekly catalog arrives get an inferred member.
-- Fixed up (removed here, added to dim_product) when the catalog arrives.
CREATE TABLE IF NOT EXISTS `${project}.curated.dim_product_inferred` (
  product_id STRING NOT NULL,
  source     STRING,
  valid_from DATE NOT NULL,
  is_current BOOL NOT NULL,
  run_id     STRING
)
PARTITION BY RANGE_BUCKET(valid_from, GENERATE_ARRAY(2024, 2040, 1))
CLUSTER BY product_id
OPTIONS (
  description = 'Inferred product members — product_ids seen in order items before the weekly catalog snapshot arrived. Grain: 1 row per (product_id, valid_from). Removed when the catalog snapshot resolves them into curated.dim_product.'
);
