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
  enriched AS (
    SELECT c.month,
      c.customer_token,
      c.line_total * c.rate_to_usd AS revenue_usd,
      COALESCE(pit.region, 'UNKNOWN') AS pit_region,
      COALESCE(cur.region, 'UNKNOWN') AS current_region
    FROM completed c
      LEFT JOIN `${project}.curated.dim_customer` pit
        ON pit.customer_token = c.customer_token
       AND c.order_date BETWEEN pit.valid_from
                           AND COALESCE(pit.valid_to, DATE '9999-12-31')
      LEFT JOIN `${project}.curated.dim_customer` cur
        ON cur.customer_token = c.customer_token
       AND cur.is_current
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY c.order_id,
        c.customer_token
        ORDER BY pit.valid_from DESC
      ) = 1
  ),
  pit AS (
    SELECT month,
      pit_region AS region_code,
      SUM(revenue_usd) AS revenue_pit_usd
    FROM enriched
    GROUP BY month, pit_region
  ),
  current_agg AS (
    SELECT month,
      current_region AS region_code,
      SUM(revenue_usd) AS revenue_current_region_usd
    FROM enriched
    GROUP BY month, current_region
  )
SELECT COALESCE(pit.month, current_agg.month) AS month,
  COALESCE(pit.region_code, current_agg.region_code) AS region_code,
  CAST(COALESCE(pit.revenue_pit_usd, 0) AS NUMERIC) AS revenue_pit_usd,
  CAST(COALESCE(current_agg.revenue_current_region_usd, 0) AS NUMERIC)
    AS revenue_current_region_usd
FROM pit
FULL OUTER JOIN current_agg
  ON pit.month = current_agg.month
 AND pit.region_code = current_agg.region_code;