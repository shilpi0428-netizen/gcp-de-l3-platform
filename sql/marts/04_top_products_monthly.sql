-- Mart 4: Top 10 products by revenue per month, with ties handled
-- (brief §5.2 #4).
-- Grain: 1 row per (month, product_id) for every product in the top 10
-- DENSE_RANK positions — a tie at the 10th place includes all tied products.
-- Revenue = SUM(line_total * fx rate on the order date) over completed orders.
CREATE OR REPLACE TABLE `${project}.marts.top_products_monthly` PARTITION BY month CLUSTER BY product_id AS WITH monthly AS (
    SELECT DATE_TRUNC(o.order_date, MONTH) AS month,
      oi.product_id,
      SUM(oi.line_total * fx.rate_to_usd) AS revenue_usd
    FROM `${project}.curated.orders` o
      JOIN `${project}.curated.order_items` oi ON oi.order_id = o.order_id
      JOIN `${project}.curated.fx_rates` fx ON fx.rate_date = o.order_date
      AND fx.currency = o.currency
    WHERE o.order_status = 'completed'
      AND o.order_date BETWEEN @start_date AND @end_date
      AND fx.rate_to_usd IS NOT NULL
    GROUP BY 1,
      2
  ),
  ranked AS (
    SELECT month,
      product_id,
      revenue_usd,
      DENSE_RANK() OVER (
        PARTITION BY month
        ORDER BY revenue_usd DESC
      ) AS rank
    FROM monthly
  )
SELECT month,
  rank,
  product_id,
  revenue_usd
FROM ranked
WHERE rank <= 10
ORDER BY month,
  rank,
  product_id;