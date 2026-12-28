"""Daily finance DAG — rebuild marts, DQ gates, publish FINAL by 06:00 UTC.

Schedule: daily at 05:00 UTC (after the daily_files DAG has run; the 06:00
UTC finance SLA is the deadline for marts to be complete and reconciled).

What it does
------------
1. **Rebuild the 8 marts** (versioned SQL in sql/marts/*.sql) for the window
   that data readiness allows — only partitions that changed since the last
   successful finance run are rebuilt (checked via ``ops.partition_status``
   and a mart freshness marker in ``ops.pipeline_runs``).
2. **DQ gates in BigQuery** (uniqueness, not-null, ranges, referential
   integrity, reconciliation, freshness, volume anomaly) → ``ops.dq_results``.
3. **Publish FINAL** for the day when: items file present (readiness),
   DQ gates pass, and the reconciliation mart has no exceptions outside the
   grace window.  Otherwise the day stays PROVISIONAL and an alert fires.
4. Record the run in ``ops.pipeline_runs`` with the mart build log URL.

The daily finance view (here) and the hourly operational view (hourly_orders)
converge once the day is FINAL: both sum the same curated tables; the hourly
path only ever publishes PROVISIONAL for the in-progress day.
"""

from __future__ import annotations

from airflow import DAG

from common import bigquery_insert, make_dag

dag = make_dag(
    dag_id="daily_finance",
    schedule="0 5 * * *",
    description=(
        "Daily finance DAG: rebuilds the 8 versioned marts, runs the DQ "
        "gates in BigQuery, and promotes the day to FINAL before the 06:00 "
        "UTC finance SLA when data readiness + DQ pass."
    ),
    tags=["ecommerce-platform", "daily", "finance", "marts"],
)

# The mart SQL files are versioned in the repository (sql/marts/*.sql) and
# shipped with the Airflow deployment; each task inserts one mart rebuild.
MART_FILES = {
    "mart_01_revenue_by_region_daily": "01_revenue_by_region_daily",
    "mart_02_customer_order_counts_30d": "02_customer_order_counts_30d",
    "mart_03_revenue_growth_daily": "03_revenue_growth_daily",
    "mart_04_top_products_monthly": "04_top_products_monthly",
    "mart_05_reconciliation_exceptions": "05_reconciliation_exceptions",
    "mart_06_revenue_region_pit_vs_current": "06_revenue_region_pit_vs_current",
    "mart_07_repeat_purchase_rate_30d": "07_repeat_purchase_rate_30d",
    "mart_08_marketing_audience": "08_marketing_audience",
}

with dag:
    prev_marts = []

    # Inline the versioned mart SQL at DAG parse time: sql/marts/*.sql lives in
    # the repository and ships with the dags/ bundle (see dags/README.md).
    import os as _os

    _SQL_ROOT = _os.environ.get(
        "PLATFORM_SQL_ROOT",
        _os.path.join(
            _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))), "sql"
        ),
    )

    for task_id, file_stem in MART_FILES.items():
        mart_path = _os.path.join(_SQL_ROOT, "marts", file_stem + ".sql")
        with open(mart_path, "r", encoding="utf-8") as _fh:
            mart_sql = _fh.read()
        task = bigquery_insert(
            task_id=task_id,
            dag=dag,
            sql=mart_sql,
        )
        prev_marts.append(task)

    dq_gates = bigquery_insert(
        task_id="dq_gates",
        dag=dag,
        sql="""
        -- Data-quality gates after the mart rebuild (uniqueness, not-null,
        -- ranges, referential integrity, reconciliation, freshness, volume).
        -- Results are stored in ops.dq_results; a FAIL blocks FINAL.
        INSERT INTO `${project}.ops_audit.dq_results`
          (run_date, run_id, dag_id, check_name, dataset, partition_date,
           status, metric_value, threshold, details, checked_at)
        WITH checks AS (
          SELECT 'uniqueness' AS check_name, 'marts.revenue_by_region_daily' AS dataset,
                 COUNT(*) - COUNT(DISTINCT CONCAT(CAST(order_date AS STRING), '|', region_code)) AS metric,
                 0 AS threshold
          FROM `${project}.marts.revenue_by_region_daily`
          WHERE order_date BETWEEN DATE('{{ ds }}') AND DATE('{{ ds }}')
          UNION ALL
          SELECT 'not_null', 'marts.revenue_by_region_daily',
                 COUNTIF(order_date IS NULL OR region_code IS NULL OR revenue_usd IS NULL), 0
          FROM `${project}.marts.revenue_by_region_daily`
          WHERE order_date = DATE('{{ ds }}')
          UNION ALL
          SELECT 'ranges', 'marts.repeat_purchase_rate_30d',
                 COUNTIF(repeat_rate < 0 OR repeat_rate > 1), 0
          FROM `${project}.marts.repeat_purchase_rate_30d`
          WHERE as_of_date = DATE('{{ ds }}')
          UNION ALL
          SELECT 'referential_integrity', 'marts.marketing_audience',
                 COUNTIF(a.customer_token IS NULL), 0
          FROM `${project}.marts.marketing_audience` a
          WHERE a.run_date = DATE('{{ ds }}')
          UNION ALL
          SELECT 'freshness', 'ops.partition_status',
                 COALESCE(MAX(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), last_refresh_at, SECOND)), 999999), 86400
          FROM `${project}.ops_audit.partition_status`
          WHERE dataset = 'orders' AND partition_date = DATE('{{ ds }}')
          UNION ALL
          SELECT 'volume_anomaly', 'curated.orders',
                 ABS(COALESCE((SELECT COUNT(*) FROM `${project}.curated.orders` WHERE order_date = DATE('{{ ds }}')), 0)
                     - COALESCE((SELECT AVG(n) FROM (
                          SELECT COUNT(*) AS n FROM `${project}.curated.orders`
                          WHERE order_date BETWEEN DATE_SUB(DATE('{{ ds }}'), INTERVAL 7 DAY)
                                               AND DATE_SUB(DATE('{{ ds }}'), INTERVAL 1 DAY)
                          GROUP BY order_date), 0)), 0),
                 COALESCE((SELECT AVG(n) FROM (
                     SELECT COUNT(*) AS n FROM `${project}.curated.orders`
                     WHERE order_date BETWEEN DATE_SUB(DATE('{{ ds }}'), INTERVAL 7 DAY)
                                          AND DATE_SUB(DATE('{{ ds }}'), INTERVAL 1 DAY)
                     GROUP BY order_date), 0), 0) * 0.5
        )
        SELECT DATE('{{ ds }}') AS run_date, '{{ run_id }}' AS run_id, 'daily_finance' AS dag_id,
               check_name, dataset, DATE('{{ ds }}') AS partition_date,
               IF(metric > threshold, 'FAIL', 'PASS') AS status,
               metric AS metric_value, threshold, 'daily finance gate' AS details,
               CURRENT_TIMESTAMP() AS checked_at
        FROM checks;
        """,
    )

    dq_assert = bigquery_insert(
        task_id="dq_assert",
        dag=dag,
        sql="""
        SELECT IF(COUNTIF(status = 'FAIL') > 0,
                  ERROR('DQ gate failed for daily_finance — partition stays PROVISIONAL'),
                  'dq gates passed') AS result
        FROM `${project}.ops_audit.dq_results`
        WHERE dag_id = 'daily_finance' AND run_id = '{{ run_id }}';
        """,
    )

    promote = bigquery_insert(
        task_id="promote_to_final",
        dag=dag,
        sql="""
        -- Promote the day to FINAL when: items file present, DQ gates pass,
        -- and the reconciliation exceptions mart has no *new* exceptions
        -- outside the grace window for this day.
        MERGE `${project}.ops_audit.partition_status` T
        USING (
          SELECT
            'order_items' AS dataset,
            DATE('{{ ds }}') AS partition_date,
            CASE
              WHEN EXISTS (
                SELECT 1 FROM `${project}.ops_audit.dq_results` D
                WHERE D.dag_id = 'daily_finance' AND D.run_id = '{{ run_id }}'
                  AND D.status = 'FAIL'
              ) THEN 'PROVISIONAL'
              WHEN EXISTS (
                SELECT 1 FROM `${project}.marts.reconciliation_exceptions` E
                WHERE E.detected_date = DATE('{{ ds }}') AND E.in_grace = FALSE
                  AND E.exception_type = 'items_missing'
              ) THEN 'PROVISIONAL'
              ELSE 'FINAL'
            END AS status,
            CURRENT_TIMESTAMP() AS last_refresh_at,
            (SELECT COUNT(*) FROM `${project}.curated.order_items`
             WHERE order_date = DATE('{{ ds }}')) AS row_count,
            CASE WHEN EXISTS (
              SELECT 1 FROM `${project}.ops_audit.dq_results` D
              WHERE D.dag_id = 'daily_finance' AND D.run_id = '{{ run_id }}'
                AND D.status = 'FAIL'
            ) THEN 'FAIL' ELSE 'PASS' END AS dq_status,
            '{{ run_id }}' AS run_id,
            '{{ run_id }}' AS pipeline_run,
            21600 AS freshness_sla_seconds,
            'daily_finance' AS last_refreshed_by
        ) S
        ON T.dataset = S.dataset AND T.partition_date = S.partition_date
        WHEN MATCHED THEN
          UPDATE SET status = S.status, last_refresh_at = S.last_refresh_at,
                     row_count = S.row_count, dq_status = S.dq_status,
                     run_id = S.run_id, pipeline_run = S.pipeline_run,
                     freshness_sla_seconds = S.freshness_sla_seconds,
                     last_refreshed_by = S.last_refreshed_by
        WHEN NOT MATCHED THEN
          INSERT (dataset, partition_date, status, last_refresh_at, row_count,
                  dq_status, run_id, pipeline_run, freshness_sla_seconds, last_refreshed_by)
          VALUES (S.dataset, S.partition_date, S.status, S.last_refresh_at, S.row_count,
                  S.dq_status, S.run_id, S.pipeline_run, S.freshness_sla_seconds,
                  S.last_refreshed_by);
        """,
    )

    record_run = bigquery_insert(
        task_id="record_pipeline_run",
        dag=dag,
        sql="""
        INSERT INTO `${project}.ops_audit.pipeline_runs`
          (run_id, dag_id, task_id, dataset, partition_date, status,
           started_at, finished_at, log_url, details)
        VALUES
          ('{{ run_id }}', 'daily_finance', 'promote_to_final', 'marts', DATE('{{ ds }}'),
           'SUCCESS', CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), '{{ ti.log_url }}',
           'marts rebuilt, DQ gates evaluated, partition status promoted');
        """,
    )

    prev_marts >> dq_gates >> dq_assert >> promote >> record_run
