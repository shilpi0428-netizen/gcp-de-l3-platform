-- Mart 8: A marketing audience view containing only currently consented
-- customers, with no raw PII (brief §5.2 #8).
-- Grain: 1 row per (run_date, customer_token).
-- Consent is read from the customer's current SCD2 version — a withdrawn
-- consent (marketing_consent = 'N') removes the customer at the next run.
-- No raw PII columns: only the token, region and segment.
CREATE OR REPLACE TABLE `${project}.marts.marketing_audience` PARTITION BY run_date CLUSTER BY region_code,
  segment AS
SELECT @run_date AS run_date,
  customer_token,
  COALESCE(region, 'UNKNOWN') AS region_code,
  COALESCE(segment, 'unknown') AS segment
FROM `${project}.curated.dim_customer`
WHERE is_current
  AND marketing_consent = 'Y'
  AND customer_token IS NOT NULL
ORDER BY customer_token;