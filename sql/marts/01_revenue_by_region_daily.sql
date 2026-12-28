-- Mart 1: Daily completed-order count and USD revenue by region (brief §5.2 #1)
-- Grain: 1 row per (order_date, region_code)
-- Region is the customer's region at the time of the order (point-in-time
-- SCD2 join on curated.dim_customer). Revenue uses the order-day FX rate.
-- Rebuilt for @start_date .. @end_date by the pipeline.
CREATE OR REPLACE TABLE `${project}.marts.revenue_by_region_daily` PARTITION BY order_date CLUSTER BY region_code AS WITH completed AS (
    SELECT o.order_id,
      o.order_date,
      o.customer_token,
      fx.rate_to_usd
    FROM `${project}.curated.orders` o
      LEFT JOIN `${project}.curated.fx_rates` fx ON fx.rate_date = o.order_date
      AND fx.currency = o.currency
    WHERE o.order_status = 'completed'
      AND o.order_date BETWEEN @start_date AND @end_date
  ),
  point_in_time AS (
    SELECT c.order_id,
      c.order_date,
      c.rate_to_usd,
      COALESCE(d.region, 'UNKNOWN') AS region_code
    FROM completed c
      LEFT JOIN `${project}.curated.dim_customer` d ON d.customer_token = c.customer_token
      AND c.order_date BETWEEN d.valid_from AND COALESCE(d.valid_to, DATE '9999-12-31') QUALIFY ROW_NUMBER() OVER (
        PARTITION BY c.order_id
        ORDER BY d.valid_from DESC
      ) = 1
  )
SELECT order_date,
  region_code,
  COUNT(*) AS completed_orders,
  CAST(SUM(oi.line_total) AS NUMERIC) AS revenue_usd,
  @run_id AS run_id
FROM point_in_time p
  JOIN `${project}.curated.order_items` oi ON oi.order_id = p.order_id
WHERE p.rate_to_usd IS NOT NULL
GROUP BY order_date,
  region_code
ORDER BY order_date,
  region_code;