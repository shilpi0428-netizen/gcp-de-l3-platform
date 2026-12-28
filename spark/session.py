"""Spark session builder with GCS/emulator-friendly configuration.

Local tests and Dataproc Serverless both use this builder; Dataproc adds its
own jars/config, we only add the IO settings we need (bigQuery connector for
the conditional MERGE, GCS connector on Dataproc is pre-installed).
"""

from __future__ import annotations

from pyspark.sql import SparkSession


def build_session(app_name: str = "ecommerce-platform") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )
    return builder.getOrCreate()
