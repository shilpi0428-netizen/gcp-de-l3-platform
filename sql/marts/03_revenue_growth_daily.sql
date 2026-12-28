-- Mart 3: Daily revenue growth vs the previous calendar day, correct when a
-- day has no orders (brief §5.2 #3).
-- Grain: 1 row per order_date in the calendar range.
-- Uses a calendar spine so missing days are explicit (revenue 0, growth NULL
-- when there is no prior-day revenue — never a division by zero or a skipped
-- day that silently compares to an older day).
CREATE OR REPLACE TABLE `${project}.marts.revenue_growth_daily` PARTITION BY order_date AS WITH calendar AS (
    SELECT day AS order_date
    FROM UNNEST(
        GENERATE_DATE_ARRAY(@start_date, @end_date, INTERVAL 1 DAY)
      ) AS day
  ),
  daily AS (
    SELECT order_date,
      SUM(COALESCE(usd_items_total, 0)) AS revenue_usd
    FROM `${project}.curated.order_reconciliation`
    WHERE order_status = 'completed'
      AND order_date BETWEEN @start_date AND @end_date
    GROUP BY order_date
  ),
  spine AS (
    SELECT c.order_date,
      COALESCE(d.revenue_usd, NUMERIC '0') AS revenue_usd
    FROM calendar c
      LEFT JOIN daily d USING (order_date)
  )
SELECT order_date,
  revenue_usd,
  LAG(revenue_usd) OVER (
    ORDER BY order_date
  ) AS prev_day_revenue,
  CASE
    WHEN LAG(revenue_usd) OVER (
      ORDER BY order_date
    ) IS NULL
    OR LAG(revenue_usd) OVER (
      ORDER BY order_date
    ) = 0 THEN NULL
    ELSE ROUND(
      SAFE_DIVIDE(
        revenue_usd - LAG(revenue_usd) OVER (
          ORDER BY order_date
        ),
        LAG(revenue_usd) OVER (
          ORDER BY order_date
        )
      ) * 100,
      4
    )
  END AS growth_pct
FROM spine
ORDER BY order_date;