-- =============================================================================
-- Data-quality gates (brief §5.3) — run in BigQuery *before* publishing a
-- partition.  Each query returns rows that FAIL the check (zero rows == PASS).
-- The pipeline writes one ops.dq_results row per check. A FAIL blocks
-- publication of the PROVISIONAL→FINAL promotion (the partition stays
-- PROVISIONAL and an alert fires).
--
-- Checks: uniqueness, not-null, ranges, referential integrity, reconciliation,
-- freshness, volume anomaly.
-- Each gate is wrapped in a subquery so the metric/threshold filter happens in
-- an outer WHERE (BigQuery does not allow SELECT-alias references in HAVING
-- for aggregate queries with joins/expressions).
-- =============================================================================
-- 1. Uniqueness: curated.orders — one row per order_id on the partition date
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'uniqueness' AS check_name,
    'curated.orders' AS dataset,
    @partition_date AS partition_date,
    COUNT(*) - COUNT(DISTINCT order_id) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.orders`
  WHERE order_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 2. Uniqueness: curated.order_items — one row per (order_id, item_id)
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'uniqueness' AS check_name,
    'curated.order_items' AS dataset,
    @partition_date AS partition_date,
    COUNT(*) - COUNT(DISTINCT CONCAT(order_id, '|', item_id)) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.order_items`
  WHERE order_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 3. Not-null: required columns on curated.orders
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'not_null' AS check_name,
    'curated.orders' AS dataset,
    @partition_date AS partition_date,
    COUNTIF(
      order_id IS NULL
      OR customer_token IS NULL
      OR order_status IS NULL
      OR currency IS NULL
      OR created_at IS NULL
      OR updated_at IS NULL
    ) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.orders`
  WHERE order_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 4. Ranges: order_total >= 0, known status enum, known currency enum
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'ranges' AS check_name,
    'curated.orders' AS dataset,
    @partition_date AS partition_date,
    COUNTIF(
      order_total < 0
      OR order_status NOT IN ('placed', 'completed', 'cancelled', 'refunded')
      OR currency NOT IN ('USD', 'EUR', 'GBP', 'INR')
    ) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.orders`
  WHERE order_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 5. Ranges: quantity > 0, unit_price >= 0, line_total = quantity * unit_price
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'ranges' AS check_name,
    'curated.order_items' AS dataset,
    @partition_date AS partition_date,
    COUNTIF(
      quantity <= 0
      OR unit_price < 0
      OR ABS(line_total - quantity * unit_price) > 0.01
    ) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.order_items`
  WHERE order_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 6. Referential integrity: every order's customer_token exists in dim_customer
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'referential_integrity' AS check_name,
    'curated.orders' AS dataset,
    @partition_date AS partition_date,
    COUNT(*) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.orders` o
    LEFT JOIN (
      SELECT DISTINCT customer_token
      FROM `${project}.curated.dim_customer`
      UNION DISTINCT
      SELECT DISTINCT customer_token
      FROM `${project}.curated.dim_customer_inferred`
    ) d ON d.customer_token = o.customer_token
  WHERE o.order_date = DATE(@partition_date)
    AND d.customer_token IS NULL
)
WHERE metric_value > threshold;
-- 7. Referential integrity: every item's product_id exists in dim_product
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'referential_integrity' AS check_name,
    'curated.order_items' AS dataset,
    @partition_date AS partition_date,
    COUNT(*) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.order_items` i
    LEFT JOIN (
      SELECT DISTINCT product_id
      FROM `${project}.curated.dim_product`
    ) p ON p.product_id = i.product_id
  WHERE i.order_date = DATE(@partition_date)
    AND p.product_id IS NULL
)
WHERE metric_value > threshold;
-- 8. Reconciliation: mismatched orders should not exceed a share of the day
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'reconciliation' AS check_name,
    'curated.order_reconciliation' AS dataset,
    @partition_date AS partition_date,
    SAFE_DIVIDE(
      COUNTIF(reconciliation_status = 'mismatch'),
      GREATEST(COUNT(*), 1)
    ) AS metric_value,
    0.10 AS threshold
  FROM `${project}.curated.order_reconciliation`
  WHERE order_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 9. FX guard: no completed order may have a USD total when its FX rate was
--    missing (a missing FX day must never silently produce wrong revenue)
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'fx_guard' AS check_name,
    'curated.order_reconciliation' AS dataset,
    @partition_date AS partition_date,
    COUNTIF(
      reconciliation_status = 'fx_missing'
      AND usd_order_total IS NOT NULL
    ) AS metric_value,
    0 AS threshold
  FROM `${project}.curated.order_reconciliation`
  WHERE order_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 10. Freshness: the partition must have been refreshed within its SLA
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  SELECT 'freshness' AS check_name,
    'ops_audit.partition_status' AS dataset,
    @partition_date AS partition_date,
    TIMESTAMP_DIFF(
      CURRENT_TIMESTAMP(),
      MAX(last_refresh_at),
      SECOND
    ) AS metric_value,
    CAST(@freshness_sla_seconds AS INT64) AS threshold
  FROM `${project}.ops_audit.partition_status`
  WHERE dataset = 'orders'
    AND partition_date = DATE(@partition_date)
)
WHERE metric_value > threshold;
-- 11. Volume anomaly: today's row count must be within 50% of the trailing
--     7-day average (ignores days with no history yet)
SELECT check_name, dataset, partition_date, metric_value, threshold
FROM (
  WITH history AS (
    SELECT AVG(row_count) AS avg_rows
    FROM `${project}.ops_audit.partition_status`
    WHERE dataset = 'orders'
      AND partition_date BETWEEN DATE_SUB(DATE(@partition_date), INTERVAL 7 DAY)
      AND DATE_SUB(DATE(@partition_date), INTERVAL 1 DAY)
  ),
  today AS (
    SELECT row_count
    FROM `${project}.ops_audit.partition_status`
    WHERE dataset = 'orders'
      AND partition_date = DATE(@partition_date)
  )
  SELECT 'volume_anomaly' AS check_name,
    'curated.orders' AS dataset,
    @partition_date AS partition_date,
    ABS(COALESCE(t.row_count, 0) - h.avg_rows) / GREATEST(h.avg_rows, 1) AS metric_value,
    0.5 AS threshold
  FROM today t
    CROSS JOIN history h
  WHERE h.avg_rows IS NOT NULL
)
WHERE metric_value > threshold;