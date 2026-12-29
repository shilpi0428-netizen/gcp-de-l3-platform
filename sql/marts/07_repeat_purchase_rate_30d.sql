-- Mart 7: 30-day rolling repeat-purchase rate by customer segment
-- (brief §5.2 #7).
-- Grain: 1 row per (as_of_date, segment).
-- Definition: in the 30-day window ending at as_of_date (inclusive), a
-- customer is a "repeat" customer if they have >= 2 orders; rate =
-- repeat_customers / customers_total for each customer segment (segment taken
-- from the customer's current SCD2 version).
-- The pipeline rebuilds the last N as_of_dates by calling this SQL once per
-- as_of_date with @run_date; the output table is partitioned on as_of_date.
CREATE OR REPLACE TABLE `${project}.marts.repeat_purchase_rate_30d` PARTITION BY as_of_date CLUSTER BY segment AS WITH window_orders AS (
    SELECT o.customer_token,
      COUNT(*) AS order_count_30d
    FROM `${project}.curated.orders` o
    WHERE o.order_date BETWEEN DATE_SUB(DATE(@run_date), INTERVAL 29 DAY)
      AND DATE(@run_date)
    GROUP BY o.customer_token
  ),
  with_segment AS (
    SELECT w.customer_token,
      w.order_count_30d,
      COALESCE(d.segment, 'unknown') AS segment
    FROM window_orders w
      LEFT JOIN (
        SELECT customer_token,
          segment
        FROM `${project}.curated.dim_customer`
        WHERE is_current
      ) d ON d.customer_token = w.customer_token
  )
SELECT DATE(@run_date) AS as_of_date,
  segment,
  COUNT(*) AS customers_total,
  COUNTIF(order_count_30d >= 2) AS repeat_customers,
  ROUND(
    SAFE_DIVIDE(COUNTIF(order_count_30d >= 2), COUNT(*)),
    4
  ) AS repeat_rate
FROM with_segment
GROUP BY segment;