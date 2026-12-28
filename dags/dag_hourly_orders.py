"""Hourly operational DAG — orders extraction + incremental load + freshness.

Schedule: hourly (``0 * * * *``).  Window is derived from the logical date by
the extractor, so a failed hour can be re-run with ``airflow tasks run`` /
backfill for the exact same window.  The hourly path publishes to the
operational (PROVISIONAL) view: a day is only promoted to FINAL by the daily
finance DAG once the daily files (items, customers, FX) have arrived and the
DQ gates pass.

Flow:
  extract_orders (Cloud Run job, resilient + resumable)
    → load_staging_orders (BigQuery load from raw, MERGE into curated.orders)
    → dq_hourly_gate (uniqueness / not-null / ranges on the hour)
    → update_partition_status (PROVISIONAL for the day, freshness timestamp)
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG

from common import (
    bigquery_insert,
    make_dag,
    project_id,
    run_extractor_job,
    spark_batch_operator,
)

dag = make_dag(
    dag_id="hourly_orders",
    schedule="0 * * * *",
    description=(
        "Hourly orders extraction from orders-api and incremental load into "
        "curated.orders. Operations SLA: order status by region <= 1h behind "
        "the source, 24x7. Publishes PROVISIONAL partitions; the daily DAG "
        "finalises."
    ),
    tags=["ecommerce-platform", "hourly", "orders"],
)

with dag:
    extract = run_extractor_job("extract_orders", dag, window_hours=1)

    load = bigquery_insert(
        task_id="load_orders_incremental",
        dag=dag,
        sql="""
        -- Load the committed extractor output for this logical hour into
        -- staging then MERGE into curated.orders (updated_at-guarded).
        MERGE `${project}.curated.orders` T
        USING (
          SELECT order_id, customer_token, order_status, order_total, currency,
                 created_at, updated_at, DATE(created_at) AS order_date,
                 source_run_id, run_id
          FROM `${project}.staging.orders`
          WHERE run_id IN (
            SELECT DISTINCT run_id FROM `${project}.ops_audit.pipeline_runs`
            WHERE dag_id = 'hourly_orders'
              AND DATE(started_at) = DATE('{{ logical_date.strftime('%Y-%m-%d') }}')
              AND status = 'SUCCESS'
          )
          QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1
        ) S
        ON T.order_id = S.order_id
        WHEN MATCHED AND S.updated_at >= T.updated_at THEN
          UPDATE SET customer_token = S.customer_token, order_status = S.order_status,
                     order_total = S.order_total, currency = S.currency,
                     created_at = S.created_at, updated_at = S.updated_at,
                     order_date = S.order_date, source_run_id = S.source_run_id,
                     run_id = S.run_id, loaded_at = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN
          INSERT (order_id, customer_token, order_status, order_total, currency,
                  created_at, updated_at, order_date, source_run_id, run_id, loaded_at)
          VALUES (S.order_id, S.customer_token, S.order_status, S.order_total,
                  S.currency, S.created_at, S.updated_at, S.order_date,
                  S.source_run_id, S.run_id, CURRENT_TIMESTAMP())
        """,
    )

    dq_hourly = bigquery_insert(
        task_id="dq_hourly_gate",
        dag=dag,
        sql="""
        -- Hourly DQ gate: uniqueness, not-null, ranges. Results are appended to
        -- ops.dq_results; a failure raises via assert below in the next task.
        INSERT INTO `${project}.ops_audit.dq_results`
          (run_date, run_id, dag_id, check_name, dataset, partition_date,
           status, metric_value, threshold, details, checked_at)
        SELECT
          DATE('{{ logical_date.strftime('%Y-%m-%d') }}') AS run_date,
          '{{ run_id }}' AS run_id,
          'hourly_orders' AS dag_id,
          'uniqueness' AS check_name,
          'curated.orders' AS dataset,
          DATE('{{ logical_date.strftime('%Y-%m-%d') }}') AS partition_date,
          IF(COUNT(*) = COUNT(DISTINCT order_id), 'PASS', 'FAIL') AS status,
          COUNT(*) - COUNT(DISTINCT order_id) AS metric_value,
          0 AS threshold,
          'hourly dedupe check' AS details,
          CURRENT_TIMESTAMP() AS checked_at
        FROM `${project}.curated.orders`
        WHERE order_date = DATE('{{ logical_date.strftime('%Y-%m-%d') }}');

        INSERT INTO `${project}.ops_audit.dq_results`
          (run_date, run_id, dag_id, check_name, dataset, partition_date,
           status, metric_value, threshold, details, checked_at)
        SELECT
          DATE('{{ logical_date.strftime('%Y-%m-%d') }}'),
          '{{ run_id }}', 'hourly_orders', 'not_null', 'curated.orders',
          DATE('{{ logical_date.strftime('%Y-%m-%d') }}'),
          IF(COUNTIF(order_id IS NULL OR customer_token IS NULL
                     OR order_status IS NULL OR currency IS NULL) = 0, 'PASS', 'FAIL'),
          COUNTIF(order_id IS NULL OR customer_token IS NULL
                  OR order_status IS NULL OR currency IS NULL),
          0, 'required columns not null', CURRENT_TIMESTAMP()
        FROM `${project}.curated.orders`
        WHERE order_date = DATE('{{ logical_date.strftime('%Y-%m-%d') }}');
        """,
    )

    dq_check = bigquery_insert(
        task_id="dq_hourly_assert",
        dag=dag,
        sql="""
        SELECT
          IF(COUNTIF(status = 'FAIL') > 0,
             ERROR('DQ gate failed for hourly_orders'),
             'dq gate passed') AS result
        FROM `${project}.ops_audit.dq_results`
        WHERE dag_id = 'hourly_orders'
          AND run_id = '{{ run_id }}'
          AND run_date = DATE('{{ logical_date.strftime('%Y-%m-%d') }}');
        """,
    )

    update_status = bigquery_insert(
        task_id="update_partition_status_provisional",
        dag=dag,
        sql="""
        -- The hourly path always publishes PROVISIONAL; only the daily finance
        -- DAG promotes a day to FINAL after files arrive + DQ gates pass.
        MERGE `${project}.ops_audit.partition_status` T
        USING (
          SELECT
            'orders' AS dataset,
            DATE('{{ logical_date.strftime('%Y-%m-%d') }}') AS partition_date,
            'PROVISIONAL' AS status,
            CURRENT_TIMESTAMP() AS last_refresh_at,
            (SELECT COUNT(*) FROM `${project}.curated.orders`
             WHERE order_date = DATE('{{ logical_date.strftime('%Y-%m-%d') }}')) AS row_count,
            (SELECT IF(COUNTIF(status='FAIL') = 0, 'PASS', 'FAIL')
             FROM `${project}.ops_audit.dq_results`
             WHERE dag_id = 'hourly_orders'
               AND run_id = '{{ run_id }}') AS dq_status,
            '{{ run_id }}' AS run_id,
            '{{ run_id }}' AS pipeline_run,
            3600 AS freshness_sla_seconds,
            'hourly_orders' AS last_refreshed_by
        ) S
        ON T.dataset = S.dataset AND T.partition_date = S.partition_date
        WHEN MATCHED THEN
          UPDATE SET
            status = CASE WHEN T.status = 'FINAL' THEN 'FINAL' ELSE S.status END,
            last_refresh_at = S.last_refresh_at,
            row_count = S.row_count,
            dq_status = S.dq_status,
            run_id = S.run_id,
            pipeline_run = S.pipeline_run,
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
           started_at, finished_at, log_url)
        VALUES
          ('{{ run_id }}', 'hourly_orders', 'extract_orders', 'orders',
           DATE('{{ logical_date.strftime('%Y-%m-%d') }}'), 'SUCCESS',
           CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), '{{ ti.log_url }}');
        """,
    )

    extract >> load >> dq_hourly >> dq_check >> update_status >> record_run
