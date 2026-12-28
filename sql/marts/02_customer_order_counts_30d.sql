-- Mart 2: Customers with more than five orders in the last 30 days, relative
-- to the run date (brief §5.2 #2).
-- Grain: 1 row per (as_of_date, customer_token) for qualifying customers only.
-- Window: [as_of_date - 29, as_of_date] inclusive = 30 calendar days.
CREATE OR REPLACE TABLE `${project}.marts.customer_order_counts_30d` PARTITION BY as_of_date CLUSTER BY customer_token AS
SELECT @run_date AS as_of_date,
  customer_token,
  COUNT(*) AS order_count_30d
FROM `${project}.curated.orders`
WHERE order_date BETWEEN DATE_SUB(@run_date, INTERVAL 29 DAY)
  AND @run_date
GROUP BY customer_token
HAVING COUNT(*) > 5
ORDER BY order_count_30d DESC,
  customer_token;