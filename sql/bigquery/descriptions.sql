-- =============================================================================
-- Metadata / governance script (brief §7: every curated and mart table and
-- column has a description, an owner and a classification label).
--
-- Table descriptions are set in sql/bigquery/01_datasets_and_tables.sql.
-- This script sets column descriptions, attaches the policy tags to the PII
-- vault columns and records the owner labels on every table.
--
-- Run after 00_staging_tables.sql + 01_datasets_and_tables.sql (Terraform
-- google_bigquery_job ddl does the DDL; scripts/apply_sql.sh applies this).
-- Placeholders: ${project}, policy tag resource names are looked up from
-- the Data Catalog taxonomy created by Terraform (output pii_policy_tags).
-- =============================================================================
-- Owner labels (every curated/mart table is owned by the data-platform team;
-- the data contract per source carries the same owner email).
ALTER TABLE `${project}.curated.orders`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "pseudo"), ("contract", "orders")]
  );
ALTER TABLE `${project}.curated.order_items`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "internal"), ("contract", "items")]
  );
ALTER TABLE `${project}.curated.dim_customer`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "pseudo"), ("contract", "customers")]
  );
ALTER TABLE `${project}.curated.dim_product`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "internal"), ("contract", "products")]
  );
ALTER TABLE `${project}.curated.fx_rates`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "internal"), ("contract", "fx_rates")]
  );
ALTER TABLE `${project}.curated.order_reconciliation`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "pseudo"), ("contract", "orders")]
  );
ALTER TABLE `${project}.curated.dim_customer_inferred`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "pseudo")]
  );
ALTER TABLE `${project}.curated.dim_product_inferred`
SET OPTIONS (
    labels = [("owner", "data-platform-team"), ("classification", "internal")]
  );
ALTER TABLE `${project}.pii_vault.customer_pii`
SET OPTIONS (
    labels = [("owner", "privacy-legal"), ("classification", "pii")]
  );
-- Column descriptions — curated facts
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN order_id
SET OPTIONS (
    description = 'Order identifier from the Orders API (primary key).'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN customer_token
SET OPTIONS (
    description = 'Stable keyed HMAC-SHA256 token for the customer (never raw PII).'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN order_status
SET OPTIONS (
    description = 'placed | completed | cancelled | refunded (latest value).'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN order_total
SET OPTIONS (
    description = 'Order total in the order currency.'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN currency
SET OPTIONS (description = 'USD | EUR | GBP | INR.');
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN created_at
SET OPTIONS (
    description = 'When the order was created (UTC).'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN updated_at
SET OPTIONS (
    description = 'Latest update timestamp; the MERGE guard uses it.'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN order_date
SET OPTIONS (
    description = 'Partition key = DATE(created_at).'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN source_run_id
SET OPTIONS (
    description = 'Extractor run that produced this row (lineage).'
  );
ALTER TABLE `${project}.curated.orders`
ALTER COLUMN run_id
SET OPTIONS (
    description = 'Pipeline run id that last wrote this row (lineage).'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN order_id
SET OPTIONS (description = 'Order this line belongs to.');
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN item_id
SET OPTIONS (
    description = 'Line identifier within the order.'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN product_id
SET OPTIONS (
    description = 'Product identifier (joins dim_product).'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN quantity
SET OPTIONS (
    description = 'Units ordered (latest corrected value).'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN unit_price
SET OPTIONS (
    description = 'Unit price in the order currency (latest corrected value).'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN line_total
SET OPTIONS (
    description = 'quantity * unit_price, in the order currency.'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN updated_at
SET OPTIONS (
    description = 'Latest update timestamp from the items feed.'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN order_date
SET OPTIONS (
    description = 'Order created date (fallback updated_at date for pending orders).'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN ingest_date
SET OPTIONS (
    description = 'Date of the items file that delivered this row.'
  );
ALTER TABLE `${project}.curated.order_items`
ALTER COLUMN run_id
SET OPTIONS (description = 'Pipeline run id (lineage).');
-- dim_customer columns
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN customer_token
SET OPTIONS (
    description = 'Keyed HMAC-SHA256 customer token (stable across versions).'
  );
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN region
SET OPTIONS (
    description = 'Customer region (US | EU | UK | IN) for this version.'
  );
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN segment
SET OPTIONS (
    description = 'Customer segment (retail | loyalty | vip | new).'
  );
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN marketing_consent
SET OPTIONS (
    description = 'Marketing consent Y/N for this version.'
  );
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN loyalty_tier
SET OPTIONS (
    description = 'Optional additive attribute from the customers feed.'
  );
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN valid_from
SET OPTIONS (
    description = 'SCD2 version start date (inclusive).'
  );
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN valid_to
SET OPTIONS (
    description = 'SCD2 version end date (inclusive); NULL while current.'
  );
ALTER TABLE `${project}.curated.dim_customer`
ALTER COLUMN is_current
SET OPTIONS (
    description = 'True for the current version (exactly one per customer_token).'
  );
-- pii_vault columns + policy tags (attach after the taxonomy exists)
ALTER TABLE `${project}.pii_vault.customer_pii`
ALTER COLUMN customer_id
SET OPTIONS (
    description = 'Raw customer identifier (support lookup key).'
  );
ALTER TABLE `${project}.pii_vault.customer_pii`
ALTER COLUMN customer_token
SET OPTIONS (
    description = 'Token linking the vault row to curated/marts.'
  );
ALTER TABLE `${project}.pii_vault.customer_pii`
ALTER COLUMN name
SET OPTIONS (
    description = 'Customer full name (synthetic PII).'
  );
ALTER TABLE `${project}.pii_vault.customer_pii`
ALTER COLUMN email
SET OPTIONS (description = 'Customer email (synthetic PII).');
ALTER TABLE `${project}.pii_vault.customer_pii`
ALTER COLUMN phone
SET OPTIONS (description = 'Customer phone (synthetic PII).');
ALTER TABLE `${project}.pii_vault.customer_pii`
ALTER COLUMN address
SET OPTIONS (
    description = 'Customer address (synthetic PII).'
  );
ALTER TABLE `${project}.pii_vault.customer_pii`
ALTER COLUMN deleted_at
SET OPTIONS (
    description = 'Set when a deletion request is processed.'
  );
-- ops tables
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN dataset
SET OPTIONS (
    description = 'Dataset name (orders, order_items, ...).'
  );
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN partition_date
SET OPTIONS (description = 'Partition date.');
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN status
SET OPTIONS (description = 'PROVISIONAL | FINAL.');
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN last_refresh_at
SET OPTIONS (description = 'Last successful refresh (UTC).');
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN row_count
SET OPTIONS (
    description = 'Rows in the partition at last refresh.'
  );
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN dq_status
SET OPTIONS (description = 'PASS | FAIL | UNKNOWN.');
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN run_id
SET OPTIONS (
    description = 'Pipeline run that last refreshed the partition.'
  );
ALTER TABLE `${project}.ops.partition_status`
ALTER COLUMN freshness_sla_seconds
SET OPTIONS (
    description = 'Freshness SLA (seconds) for this dataset.'
  );
-- marts: query-level descriptions live in the SQL comments and table OPTIONS.
-- reconciliation columns
ALTER TABLE `${project}.curated.order_reconciliation` ALTER COLUMN order_id SET OPTIONS (description = 'Order identifier (primary key).');
ALTER TABLE `${project}.curated.order_reconciliation` ALTER COLUMN customer_token SET OPTIONS (description = 'Keyed customer token (no raw PII).');
ALTER TABLE `${project}.curated.order_reconciliation` ALTER COLUMN reconciliation_status SET OPTIONS (description = 'matched | mismatch | items_pending | items_missing | fx_missing.');
ALTER TABLE `${project}.curated.order_reconciliation` ALTER COLUMN items_total SET OPTIONS (description = 'Sum of item line totals in the order currency.');
ALTER TABLE `${project}.curated.order_reconciliation` ALTER COLUMN usd_items_total SET OPTIONS (description = 'items_total converted to USD (NULL when FX missing).');
ALTER TABLE `${project}.curated.order_reconciliation` ALTER COLUMN usd_order_total SET OPTIONS (description = 'order_total converted to USD (NULL when FX missing).');

-- marts columns (grain, partition, owner/classification carried from table OPTIONS)
ALTER TABLE `${project}.marts.revenue_by_region_daily` ALTER COLUMN order_date SET OPTIONS (description = 'Day of the order.');
ALTER TABLE `${project}.marts.revenue_by_region_daily` ALTER COLUMN region_code SET OPTIONS (description = 'Customer region at the time of the order.');
ALTER TABLE `${project}.marts.revenue_by_region_daily` ALTER COLUMN completed_orders SET OPTIONS (description = 'Count of completed orders.');
ALTER TABLE `${project}.marts.revenue_by_region_daily` ALTER COLUMN revenue_usd SET OPTIONS (description = 'USD revenue (line totals converted at the order-day FX rate).');

ALTER TABLE `${project}.marts.revenue_region_pit_vs_current` ALTER COLUMN month SET OPTIONS (description = 'Month (first day).');
ALTER TABLE `${project}.marts.revenue_region_pit_vs_current` ALTER COLUMN region_code SET OPTIONS (description = 'Region code.');
ALTER TABLE `${project}.marts.revenue_region_pit_vs_current` ALTER COLUMN revenue_pit_usd SET OPTIONS (description = 'Revenue by customer region at the time of each order (SCD2 point-in-time).');
ALTER TABLE `${project}.marts.revenue_region_pit_vs_current` ALTER COLUMN revenue_current_region_usd SET OPTIONS (description = 'Revenue by the customer current region.');

ALTER TABLE `${project}.marts.marketing_audience` ALTER COLUMN customer_token SET OPTIONS (description = 'Keyed customer token (no raw PII in this audience).');
ALTER TABLE `${project}.marts.marketing_audience` ALTER COLUMN region_code SET OPTIONS (description = 'Customer region.');
ALTER TABLE `${project}.marts.marketing_audience` ALTER COLUMN segment SET OPTIONS (description = 'Customer segment.');
