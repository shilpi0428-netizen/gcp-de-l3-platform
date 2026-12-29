-- Pre-publish DQ gates against staging rows. A failure stops the loader
-- before curated MERGE and mart rebuild.
SELECT 'uniqueness' AS check_name,
       'staging.orders' AS dataset,
       @partition_date AS partition_date,
       COUNT(*) - COUNT(DISTINCT order_id) AS metric_value,
       0 AS threshold
FROM `${project}.staging.orders`
WHERE run_id = @run_id
HAVING metric_value > 0;

SELECT 'not_null' AS check_name,
       'staging.orders' AS dataset,
       @partition_date AS partition_date,
       COUNTIF(order_id IS NULL OR customer_token IS NULL OR order_status IS NULL
               OR currency IS NULL OR created_at IS NULL OR updated_at IS NULL)
         AS metric_value,
       0 AS threshold
FROM `${project}.staging.orders`
WHERE run_id = @run_id
HAVING metric_value > 0;

SELECT 'ranges' AS check_name,
       'staging.orders' AS dataset,
       @partition_date AS partition_date,
       COUNTIF(order_total < 0
               OR order_status NOT IN ('placed','completed','cancelled','refunded')
               OR currency NOT IN ('USD','EUR','GBP','INR')) AS metric_value,
       0 AS threshold
FROM `${project}.staging.orders`
WHERE run_id = @run_id
HAVING metric_value > 0;

SELECT 'referential_integrity' AS check_name,
       'staging.orders' AS dataset,
       @partition_date AS partition_date,
       COUNT(*) AS metric_value,
       0 AS threshold
FROM `${project}.staging.orders` o
LEFT JOIN `${project}.staging.customers` c
  ON c.customer_token = o.customer_token
LEFT JOIN (
  SELECT DISTINCT customer_token
  FROM `${project}.curated.dim_customer`
  WHERE is_current
) d ON d.customer_token = o.customer_token
WHERE o.run_id = @run_id
  AND c.customer_token IS NULL
  AND d.customer_token IS NULL
HAVING metric_value > 0;

SELECT 'reconciliation' AS check_name,
       'staging.order_reconciliation' AS dataset,
       @partition_date AS partition_date,
       SAFE_DIVIDE(COUNTIF(reconciliation_status = 'mismatch'), GREATEST(COUNT(*), 1))
         AS metric_value,
       0.10 AS threshold
FROM `${project}.staging.order_reconciliation`
WHERE run_id = @run_id
HAVING metric_value > threshold;
