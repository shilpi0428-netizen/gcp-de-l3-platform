-- =============================================================================
-- Data-quality gates (brief §5.3) — run in BigQuery *before* publishing a
-- partition.  Each query returns rows that FAIL the check (zero rows == PASS)
-- or a single metric row; the pipeline writes one ops.dq_results row per
-- check.  A FAIL blocks publication of the PROVISIONAL→FINAL promotion (the
-- partition stays PROVISIONAL and an alert fires).
--
-- Checks: uniqueness, not-null, ranges, referential integrity, reconciliation,
-- freshness, volume anomaly.
-- =============================================================================
-- 1. Uniqueness: curated.orders — one row per order_id on the partition date
SELECT 'uniqueness' AS check_name,
  'curated.orders' AS dataset,
  @partition_date AS partition_date,
  COUNT(*) - COUNT(DISTINCT order_id) AS metric_value,
  0 AS threshold
FROM `${project}.curated.orders`
WHERE order_date = @partition_date
HAVING metric_value > 0;
-- 2. Uniqueness: curated.order_items — one row per (order_id, item_id)
SELECT 'uniqueness',
  'curated.order_items',
  @partition_date,
  COUNT(*) - COUNT(DISTINCT CONCAT(order_id, '|', item_id)),
  0
FROM `${project}.curated.order_items`
WHERE order_date = @partition_date
HAVING COUNT(*) - COUNT(DISTINCT CONCAT(order_id, '|', item_id)) > 0;
-- 3. Not-null: required columns on curated.orders
SELECT 'not_null',
  'curated.orders',
  @partition_date,
  COUNTIF(
    order_id IS NULL
    OR customer_token IS NULL
    OR order_status IS NULL
    OR currency IS NULL
    OR created_at IS NULL
    OR updated_at IS NULL
  ),
  0
FROM `${project}.curated.orders`
WHERE order_date = @partition_date
HAVING metric_value > 0;
-- 4. Ranges: order_total >= 0, known status enum, known currency enum
SELECT 'ranges',
  'curated.orders',
  @partition_date,
  COUNTIF(
    order_total < 0
    OR order_status NOT IN ('placed', 'completed', 'cancelled', 'refunded')
    OR currency NOT IN ('USD', 'EUR', 'GBP', 'INR')
  ),
  0
FROM `${project}.curated.orders`
WHERE order_date = @partition_date
HAVING metric_value > 0;
-- 5. Ranges: quantity > 0, unit_price >= 0, line_total = quantity * unit_price
SELECT 'ranges',
  'curated.order_items',
  @partition_date,
  COUNTIF(
    quantity <= 0
    OR unit_price < 0
    OR ABS(line_total - quantity * unit_price) > 0.01
  ),
  0
FROM `${project}.curated.order_items`
WHERE order_date = @partition_date
HAVING metric_value > 0;
-- 6. Referential integrity: every order's customer_token exists in dim_customer
SELECT 'referential_integrity',
  'curated.orders',
  @partition_date,
  COUNT(*) AS orphan_orders,
  0 AS threshold
FROM `${project}.curated.orders` o
  LEFT JOIN (
    SELECT DISTINCT customer_token
    FROM `${project}.curated.dim_customer`
  ) d ON d.customer_token = o.customer_token
WHERE o.order_date = @partition_date
  AND d.customer_token IS NULL
HAVING orphan_orders > 0;
-- 7. Referential integrity: every item's product_id exists in dim_product
SELECT 'referential_integrity',
  'curated.order_items',
  @partition_date,
  COUNT(*) AS orphan_items,
  0 AS threshold
FROM `${project}.curated.order_items` i
  LEFT JOIN (
    SELECT DISTINCT product_id
    FROM `${project}.curated.dim_product`
  ) p ON p.product_id = i.product_id
WHERE i.order_date = @partition_date
  AND p.product_id IS NULL
HAVING orphan_items > 0;
-- 8. Reconciliation: USD totals must be NULL (not 0) when FX is missing, and
--    mismatched orders should not exceed a configurable share of the day
SELECT 'reconciliation',
  'curated.order_reconciliation',
  @partition_date,
  SAFE_DIVIDE(
    COUNTIF(reconciliation_status = 'mismatch'),
    GREATEST(COUNT(*), 1)
  ) AS mismatch_rate,
  0.10 AS threshold
FROM `${project}.curated.order_reconciliation`
WHERE order_date = @partition_date
HAVING mismatch_rate > threshold;
-- 9. FX guard: no completed order may have a USD total when its FX rate was
--    missing (a missing FX day must never silently produce wrong revenue)
SELECT 'fx_guard',
  'curated.order_reconciliation',
  @partition_date,
  COUNTIF(
    reconciliation_status = 'fx_missing'
    AND usd_order_total IS NOT NULL
  ),
  0
FROM `${project}.curated.order_reconciliation`
WHERE order_date = @partition_date
HAVING metric_value > 0;
-- 10. Freshness: the partition must have been refreshed within its SLA
SELECT 'freshness',
  'ops_audit.partition_status',
  @partition_date,
  TIMESTAMP_DIFF(
    CURRENT_TIMESTAMP(),
    MAX(last_refresh_at),
    SECOND
  ),
  @freshness_sla_seconds
FROM `${project}.ops_audit.partition_status`
WHERE dataset = 'orders'
  AND partition_date = @partition_date
HAVING metric_value > threshold;
-- 11. Volume anomaly: today's row count must be within 50% of the trailing
--     7-day average (ignores days with no history yet)
WITH history AS (
  SELECT AVG(row_count) AS avg_rows
  FROM `${project}.ops_audit.partition_status`
  WHERE dataset = 'orders'
    AND partition_date BETWEEN DATE_SUB(@partition_date, INTERVAL 7 DAY)
    AND DATE_SUB(@partition_date, INTERVAL 1 DAY)
),
today AS (
  SELECT row_count
  FROM `${project}.ops.partition_status`
  WHERE dataset = 'orders'
    AND partition_date = @partition_date
)
SELECT 'volume_anomaly',
  'curated.orders',
  @partition_date,
  ABS(COALESCE(t.row_count, 0) - h.avg_rows) / GREATEST(h.avg_rows, 1) AS deviation,
  0.5 AS threshold
FROM today t
  CROSS JOIN history h
WHERE h.avg_rows IS NOT NULL
HAVING deviation > threshold;