-- Mart 5: Orders where item totals do not match order_total, including orders
-- with no items and items with no order, excluding records still inside their
-- arrival grace window (brief §5.2 #5).
-- Grace window: arrivals are considered complete GRACE_WINDOW_DAYS after the
-- partition date (default 3; overridden by the pipeline parameter
-- @grace_days). Items files can be up to 6 hours late and a corrected file can
-- revise D-1..D-7 — anything inside the window is not an exception yet.
-- Grain: 1 row per exception (exception_type + key).
CREATE OR REPLACE TABLE `${project}.marts.reconciliation_exceptions` PARTITION BY detected_date CLUSTER BY exception_type AS WITH mismatch AS (
    SELECT r.order_date AS event_date,
      'mismatch' AS exception_type,
      r.order_id,
      CAST(NULL AS STRING) AS item_id,
      r.order_total,
      r.items_total,
      r.items_total - r.order_total AS difference,
      r.reconciliation_status AS status,
      FALSE AS in_grace
    FROM `${project}.curated.order_reconciliation` r
    WHERE r.reconciliation_status = 'mismatch'
      AND r.order_date BETWEEN DATE(@start_date) AND DATE(@end_date)
      AND r.order_date <= DATE_SUB(DATE(@run_date), INTERVAL @grace_days DAY)
  ),
  order_without_items AS (
    SELECT r.order_date AS event_date,
      'items_missing' AS exception_type,
      r.order_id,
      CAST(NULL AS STRING) AS item_id,
      r.order_total,
      r.items_total,
      r.order_total AS difference,
      r.reconciliation_status AS status,
      r.order_date > DATE_SUB(DATE(@run_date), INTERVAL @grace_days DAY) AS in_grace
    FROM `${project}.curated.order_reconciliation` r
    WHERE r.reconciliation_status IN ('items_missing', 'items_pending')
      AND r.order_date BETWEEN DATE(@start_date) AND DATE(@end_date) -- exclude records still inside their arrival grace window
      AND r.order_date <= DATE_SUB(DATE(@run_date), INTERVAL @grace_days DAY)
  ),
  items_without_order AS (
    SELECT oi.order_date AS event_date,
      'order_pending' AS exception_type,
      oi.order_id,
      oi.item_id,
      CAST(NULL AS NUMERIC) AS order_total,
      oi.line_total AS items_total,
      oi.line_total AS difference,
      'order_pending' AS status,
      FALSE AS in_grace
    FROM `${project}.curated.order_items` oi
      LEFT JOIN `${project}.curated.orders` o ON o.order_id = oi.order_id
    WHERE o.order_id IS NULL
      AND oi.order_date BETWEEN DATE(@start_date) AND DATE(@end_date) -- outside the grace window (an items file can beat the API by hours)
      AND oi.order_date <= DATE_SUB(DATE(@run_date), INTERVAL @grace_days DAY)
  )
SELECT DATE(@run_date) AS detected_date,
  exception_type,
  order_id,
  item_id,
  order_total,
  items_total,
  difference,
  status,
  in_grace
FROM mismatch
UNION ALL
SELECT DATE(@run_date),
  exception_type,
  order_id,
  item_id,
  order_total,
  items_total,
  difference,
  status,
  in_grace
FROM order_without_items
UNION ALL
SELECT DATE(@run_date),
  exception_type,
  order_id,
  item_id,
  order_total,
  items_total,
  difference,
  status,
  in_grace
FROM items_without_order;