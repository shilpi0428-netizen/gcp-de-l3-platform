"""Weekly DAG — product catalog snapshot (Sunday), SCD2 dim_product, marts.

Schedule: weekly on Sunday at 04:05 UTC (the file-generator writes the
products snapshot on Sundays).

Products may be sold before the catalog arrives (orders/items carry a
product_id not yet in the snapshot).  The Spark transform creates an inferred
placeholder member for those, and the weekly catalog run resolves them: the
real catalog row is inserted as the current SCD2 version and the inferred
marker is removed.
"""

from __future__ import annotations

from airflow import DAG

from common import (
    bigquery_insert,
    gcs_file_sensor,
    make_dag,
    project_id,
    region,
    spark_batch_operator,
)
from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)

dag = make_dag(
    dag_id="weekly_products",
    schedule="5 4 * * 0",
    description=(
        "Weekly product catalog DAG (Sunday): waits for the products CSV, "
        "runs the Spark transform for the catalogue snapshot, loads the "
        "dim_product SCD2 and resolves inferred members."
    ),
    tags=["ecommerce-platform", "weekly", "products"],
    max_active_runs=1,
)

with dag:
    sense_products = gcs_file_sensor(
        "sense_products_file",
        dag,
        bucket_name="{{ var.value.landing_bucket }}",
        object_name="landing/products/products_{{ ds }}.csv",
        timeout_hours=12.0,
    )

    spark_products = spark_batch_operator(
        "spark_transform_products",
        dag,
        main_python_file_uri="gs://{{ var.value.spark_bucket }}/spark/transform_job.py",
        args=[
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
        ],
        batch_id="weekly-products-{{ ds_nodash }}",
    )

    load_products = CloudRunExecuteJobOperator(
        task_id="load_products_to_bigquery",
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
                        "--no-marts",  # the daily finance DAG rebuilds marts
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
        deferrable=False,
    )

    resolve_inferred = bigquery_insert(
        task_id="resolve_inferred_products",
        dag=dag,
        sql="""
        -- Inferred members = product_ids sold in orders before appearing in
        -- the catalog.  When the catalog arrives, the real dim_product row is
        -- inserted and any inferred marker is removed (the SCD2 MERGE in the
        -- loader handles the real row; this cleans the inferred table).
        DELETE FROM `${project}.curated.dim_product_inferred` I
        WHERE I.product_id IN (
          SELECT product_id FROM `${project}.staging.products`
          WHERE run_id = '{{ run_id }}'
        );
        """,
    )

    record_run = bigquery_insert(
        task_id="record_pipeline_run",
        dag=dag,
        sql="""
        INSERT INTO `${project}.ops.pipeline_runs`
          (run_id, dag_id, task_id, dataset, partition_date, status,
           started_at, finished_at, log_url)
        VALUES
          ('{{ run_id }}', 'weekly_products', 'spark_transform_products', 'products',
           DATE('{{ ds }}'), 'SUCCESS',
           CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), '{{ ti.log_url }}');
        """,
    )

    sense_products >> spark_products >> load_products >> resolve_inferred >> record_run
