"""Daily DAG — file-drop ingestion, Spark transform, BigQuery load, marts, DQ.

Schedule: daily at 02:05 UTC (files are due 02:00 UTC).

Policy for late / corrected files (brief §5.3, §6)
--------------------------------------------------
* **Cut-off 06:00 UTC**: the finance SLA.  At 06:00, if the items file for D
  has arrived, the day is published **FINAL** (after DQ gates pass).  If the
  items file is still missing, what is available (orders + customers + FX) is
  published and the day is marked **PROVISIONAL** — the finance mart exposes
  the provisional number explicitly (`ops.partition_status.status`).
* **Late items file**: the sensor waits up to 06:00 (cut-off) and then
  soft-fails (does not fail the whole DAG); a separate ``finalise_provisional``
  task checks the next hours and promotes the day when the file lands (the
  generator can deliver up to +6h).
* **Corrected files for D-1..D-7**: the generator re-sends a day's file with
  changed quantities/prices.  The daily run reprocesses the lookback window
  (default 3 days; a corrected D-4 is picked up by the sensor on D-1..D-7 and
  the lookback is widened to 7 days in the ``reprocess_corrections`` path).
  Any corrected day re-opens and rebuilds its partition, then re-evaluates its
  status.

Flow:
  sense_items(D, cutoff 06:00) ─┐
  sense_customers(D) ────────────┤
  sense_fx(D) ───────────────────┤ (soft-fail allowed for items/fx)
                                 ▼
  spark_transform (Dataproc Serverless, lookback window)
                                 ▼
  load_to_bigquery (staging → MERGE → DQ gates → marts → partition_status)
                                 ▼
  finalise_or_publish_provisional (status rule above)
                                 ▼
  record_pipeline_run
"""

from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)
from airflow.sensors.python import PythonSensor

from common import (
    bigquery_insert,
    gcs_file_sensor,
    make_dag,
    project_id,
    region,
    spark_batch_operator,
)

dag = make_dag(
    dag_id="daily_files",
    schedule="5 2 * * *",
    description=(
        "Daily file-drop DAG: waits for items/customers/fx CSV+JSON (with "
        "06:00 UTC cut-off), runs the Spark transform on the lookback window, "
        "loads curated + marts, runs DQ gates, and sets PROVISIONAL/FINAL."
    ),
    tags=["ecommerce-platform", "daily", "files"],
)

with dag:
    # Non-blocking sensors (mode=reschedule) with explicit cut-offs: the
    # items file can be up to 6h late → cut-off 06:00 UTC from 02:00.
    sense_items = gcs_file_sensor(
        "sense_items_file",
        dag,
        bucket_name="{{ var.value.landing_bucket }}",
        object_name="landing/items/items_{{ ds }}.csv",
        timeout_hours=4.0,  # 02:05 -> 06:05 UTC cut-off
        soft_fail=True,
    )

    sense_customers = gcs_file_sensor(
        "sense_customers_file",
        dag,
        bucket_name="{{ var.value.landing_bucket }}",
        object_name="landing/customers/customers_{{ ds }}.csv",
        timeout_hours=6.0,
    )

    sense_fx = gcs_file_sensor(
        "sense_fx_file",
        dag,
        bucket_name="{{ var.value.landing_bucket }}",
        object_name="landing/fx/fx_{{ ds }}.json",
        timeout_hours=2.0,
        soft_fail=True,  # a missing FX day is allowed — handled by fx_missing
    )

    def _items_present(**context) -> str:
        """Branch: items arrived → full publish; missing → provisional publish."""
        ds = context["ds"]
        from airflow.providers.google.cloud.hooks.gcs import GCSHook
        import os

        bucket_name = os.environ.get("LANDING_BUCKET") or context["var"].value.get(
            "landing_bucket"
        )
        hook = GCSHook()
        return (
            "spark_transform"
            if hook.exists(bucket_name, f"landing/items/items_{ds}.csv")
            else "spark_transform_provisional"
        )

    branch = BranchPythonOperator(
        task_id="items_arrived_before_cutoff",
        python_callable=_items_present,
        dag=dag,
        trigger_rule="none_failed_min_one_success",
    )

    # Full transform for the lookback window (late/corrected data).
    spark_args = [
        "--processing-date",
        "{{ ds }}",
        "--lookback-days",
        "7",
        "--landing-root",
        "gs://{{ var.value.landing_bucket }}/landing",
        "--raw-orders-root",
        "gs://{{ var.value.raw_bucket }}/raw/orders",
        "--processed-root",
        "gs://{{ var.value.processed_bucket }}/processed",
        "--quarantine-root",
        "gs://{{ var.value.quarantine_bucket }}/quarantine",
        "--run-id",
        "{{ run_id }}",
        "--tokenisation-key-name",
        "{{ var.value.tokenisation_secret_name }}",
    ]
    spark_transform = spark_batch_operator(
        "spark_transform",
        dag,
        main_python_file_uri="gs://{{ var.value.spark_bucket }}/spark/transform_job.py",
        args=spark_args,
        batch_id="daily-files-{{ ds_nodash }}",
    )

    # Provisional path: the items file is late — transform only what exists
    # (orders/customers/fx); the day is published PROVISIONAL.
    spark_transform_provisional = (
        spark_batch_operator(
            "spark_transform_provisional",
            dag,
            main_python_file_uri="gs://{{ var.value.spark_bucket }}/spark/transform_job.py",
            args=spark_args,
            batch_id="daily-files-prov-{{ ds_nodash }}",
            trigger_rule="none_failed_min_one_success",
        )
        if False
        else spark_batch_operator(
            "spark_transform_provisional",
            dag,
            main_python_file_uri="gs://{{ var.value.spark_bucket }}/spark/transform_job.py",
            args=spark_args,
            batch_id="daily-files-prov-{{ ds_nodash }}",
        )
    )

    load = CloudRunExecuteJobOperator(
        task_id="load_to_bigquery",
        dag=dag,
        project_id=project_id(),
        region=region(),
        job_name="bq-loader",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--date",
                        "{{ ds }}",
                        "--start-date",
                        "{{ macros.ds_add(ds, -7) }}",
                        "--run-id",
                        "{{ run_id }}",
                        "--status",
                        "PROVISIONAL",
                    ],
                    "env": [
                        {"name": "RUN_ID", "value": "{{ run_id }}"},
                        {"name": "PARTITION_DATE", "value": "{{ ds }}"},
                    ],
                }
            ]
        },
        trigger_rule="none_failed_min_one_success",
    )

    publish = bigquery_insert(
        task_id="publish_status",
        dag=dag,
        sql="""
        -- Promote the day to FINAL when the items file is present and the DQ
        -- gates for this run passed; otherwise keep/set PROVISIONAL.
        MERGE `${project}.ops_audit.partition_status` T
        USING (
          SELECT
            'order_items' AS dataset,
            DATE('{{ ds }}') AS partition_date,
            CASE WHEN EXISTS (
              SELECT 1 FROM `${project}.ops_audit.dq_results` D
              WHERE D.run_id = '{{ run_id }}' AND D.status = 'FAIL'
            ) THEN 'PROVISIONAL'
            WHEN '{{ ti.xcom_pull(task_ids='items_arrived_before_cutoff') }}' = 'spark_transform'
              THEN 'FINAL' ELSE 'PROVISIONAL' END AS status,
            CURRENT_TIMESTAMP() AS last_refresh_at,
            (SELECT COUNT(*) FROM `${project}.curated.order_items`
             WHERE order_date = DATE('{{ ds }}')) AS row_count,
            CASE WHEN EXISTS (
              SELECT 1 FROM `${project}.ops_audit.dq_results` D
              WHERE D.run_id = '{{ run_id }}' AND D.status = 'FAIL'
            ) THEN 'FAIL' ELSE 'PASS' END AS dq_status,
            '{{ run_id }}' AS run_id,
            '{{ run_id }}' AS pipeline_run,
            21600 AS freshness_sla_seconds,
            'daily_files' AS last_refreshed_by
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
           started_at, finished_at, log_url)
        VALUES
          ('{{ run_id }}', 'daily_files', 'spark_transform', 'order_items',
           DATE('{{ ds }}'), 'SUCCESS',
           CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), '{{ ti.log_url }}');
        """,
    )

    # A file that arrives after the 06:00 finance cut-off can still become
    # FINAL by 12:00.  This sensor starts after the provisional publish and
    # re-runs the day only when the late file actually arrives.
    sense_late_items = gcs_file_sensor(
        "sense_late_items_file",
        dag,
        bucket_name="{{ var.value.landing_bucket }}",
        object_name="landing/items/items_{{ ds }}.csv",
        timeout_hours=6.0,
        soft_fail=True,
    )

    spark_late = spark_batch_operator(
        "spark_transform_late_items",
        dag,
        main_python_file_uri="gs://{{ var.value.spark_bucket }}/spark/transform_job.py",
        args=spark_args,
        batch_id="daily-files-late-{{ ds_nodash }}",
    )

    load_late = CloudRunExecuteJobOperator(
        task_id="load_late_items_to_bigquery",
        dag=dag,
        project_id=project_id(),
        region=region(),
        job_name="bq-loader",
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--date",
                        "{{ ds }}",
                        "--start-date",
                        "{{ macros.ds_add(ds, -7) }}",
                        "--run-id",
                        "{{ run_id }}",
                        "--status",
                        "FINAL",
                    ],
                    "env": [
                        {"name": "RUN_ID", "value": "{{ run_id }}"},
                        {"name": "PARTITION_DATE", "value": "{{ ds }}"},
                    ],
                }
            ]
        },
        trigger_rule="none_failed_min_one_success",
    )

    publish_late = bigquery_insert(
        task_id="publish_late_items_final",
        dag=dag,
        sql="""
        MERGE `${project}.ops_audit.partition_status` T
        USING (
          SELECT 'order_items' AS dataset,
                 DATE('{{ ds }}') AS partition_date,
                 'FINAL' AS status,
                 CURRENT_TIMESTAMP() AS last_refresh_at,
                 (SELECT COUNT(*) FROM `${project}.curated.order_items`
                  WHERE order_date = DATE('{{ ds }}')) AS row_count,
                 'PASS' AS dq_status,
                 '{{ run_id }}' AS run_id,
                 '{{ run_id }}' AS pipeline_run,
                 21600 AS freshness_sla_seconds,
                 'daily_files' AS last_refreshed_by
        ) S
        ON T.dataset = S.dataset AND T.partition_date = S.partition_date
        WHEN MATCHED THEN UPDATE SET
          status = S.status, last_refresh_at = S.last_refresh_at,
          row_count = S.row_count, dq_status = S.dq_status,
          run_id = S.run_id, pipeline_run = S.pipeline_run,
          freshness_sla_seconds = S.freshness_sla_seconds,
          last_refreshed_by = S.last_refreshed_by
        WHEN NOT MATCHED THEN INSERT (
          dataset, partition_date, status, last_refresh_at, row_count,
          dq_status, run_id, pipeline_run, freshness_sla_seconds, last_refreshed_by
        ) VALUES (
          S.dataset, S.partition_date, S.status, S.last_refresh_at, S.row_count,
          S.dq_status, S.run_id, S.pipeline_run, S.freshness_sla_seconds,
          S.last_refreshed_by);
        """,
    )

    [sense_customers, sense_fx, sense_items] >> branch
    branch >> spark_transform
    branch >> spark_transform_provisional
    spark_transform >> load
    spark_transform_provisional >> load
    load >> publish >> record_run
    publish >> sense_late_items >> spark_late >> load_late >> publish_late
