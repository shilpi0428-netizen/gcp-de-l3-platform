-- Mart 6: Monthly revenue by customer region at the time of each order
-- (point-in-time SCD2 join) alongside revenue by the customer's current region
-- (brief §5.2 #6).
-- Grain: 1 row per (month, region_code).
CREATE OR REPLACE TABLE `${project}.marts.revenue_region_pit_vs_current` PARTITION BY month CLUSTER BY region_code AS WITH completed AS (
    SELECT o.order_id,
      o.order_date,
      o.customer_token,
      DATE_TRUNC(o.order_date, MONTH) AS month,
      oi.line_total,
      fx.rate_to_usd
    FROM `${project}.curated.orders` o
      JOIN `${project}.curated.order_items` oi ON oi.order_id = o.order_id
      JOIN `${project}.curated.fx_rates` fx ON fx.rate_date = o.order_date
      AND fx.currency = o.currency
    WHERE o.order_status = 'completed'
      AND o.order_date BETWEEN @start_date AND @end_date
      AND fx.rate_to_usd IS NOT NULL
  ),
  point_in_time AS (
    SELECT c.month,
      c.line_total * c.rate_to_usd AS revenue_usd,
      COALESCE(d.region, 'UNKNOWN') AS pit_region
    FROM completed c
      LEFT JOIN `${project}.curated.dim_customer` d ON d.customer_token = c.customer_token
      AND c.order_date BETWEEN d.valid_from AND COALESCE(d.valid_to, DATE '9999-12-31') QUALIFY ROW_NUMBER() OVER (
        PARTITION BY c.order_id,
        c.customer_token
        ORDER BY d.valid_from DESC
      ) = 1
  ),
  current_region AS (
    SELECT c.month,
      c.line_total * c.rate_to_usd AS revenue_usd,
      COALESCE(d.region, 'UNKNOWN') AS current_region
    FROM completed c
      LEFT JOIN `${project}.curated.dim_customer` d ON d.customer_token = c.customer_token
      AND d.is_current
  )
SELECT pit.month,
  pit.pit_region AS region_code,
  CAST(SUM(pit.revenue_usd) AS NUMERIC) AS revenue_pit_usd,
  CAST(SUM(cur.revenue_usd) AS NUMERIC) AS revenue_current_region_usd
FROM point_in_time pit
  JOIN current_region cur ON cur.month = pit.month
  AND cur.current_region = pit.pit_region
GROUP BY pit.month,
  pit.pit_region
ORDER BY pit.month,
  region_code;