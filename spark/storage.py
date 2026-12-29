"""Raw-layer readers and writers for the Spark transformation jobs.

Paths are plain strings so the same code works against a local directory
(tests, ``--local``) and ``gs://`` (Dataproc Serverless).  Readers are explicit
about schema (never infer) and follow the conventions produced by the source
services:

* ``file-generator`` → landing bucket, prefix ``landing/``:
  - ``items/items_YYYY-MM-DD.csv`` + ``...csv._SUCCESS``
  - ``customers/customers_YYYY-MM-DD.csv`` + ``._SUCCESS``
  - ``products/products_YYYY-MM-DD.csv`` + ``._SUCCESS``
  - ``fx/fx_YYYY-MM-DD.json`` (no marker)
* ``orders-extractor`` → raw bucket, prefix ``raw/orders/``:
  - ``{run_id}/page-<hash>.json`` (``{"data": [...]}``), ``_MANIFEST.json``
  - ``{run_id}/_SUCCESS`` written only when every page has succeeded
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common import (
    CUSTOMER_SCHEMA,
    FX_SCHEMA,
    ORDER_ITEM_SCHEMA,
    ORDER_SCHEMA,
    PRODUCT_SCHEMA,
    normalise_ts,
)


# ------------------------------------------------------------------- paths ---
def _join(*parts: str) -> str:
    first, rest = parts[0].rstrip("/"), parts[1:]
    out = first
    for p in rest:
        p = p.strip("/")
        if p:
            out = f"{out}/{p}"
    return out


def landing_root(root: str, prefix: str = "") -> str:
    return _join(root, prefix) if prefix else root.rstrip("/")


def items_csv(root: str, day: date, prefix: str = "") -> str:
    return _join(landing_root(root, prefix), "items", f"items_{day.isoformat()}.csv")


def customers_csv(root: str, day: date, prefix: str = "") -> str:
    return _join(
        landing_root(root, prefix), "customers", f"customers_{day.isoformat()}.csv"
    )


def products_csv(root: str, day: date, prefix: str = "") -> str:
    return _join(
        landing_root(root, prefix), "products", f"products_{day.isoformat()}.csv"
    )


def fx_json(root: str, day: date, prefix: str = "") -> str:
    return _join(landing_root(root, prefix), "fx", f"fx_{day.isoformat()}.json")


def marker_of(path: str) -> str:
    return path + "._SUCCESS"


def orders_run_root(raw_orders_root: str, run_id: str) -> str:
    """``{raw_orders_root}/{run_id}`` (raw prefix is ``raw/orders`` by default)."""
    return _join(raw_orders_root, run_id)


def orders_pages_glob(raw_orders_root: str, run_id: str) -> str:
    return f"{orders_run_root(raw_orders_root, run_id)}/page-*.json"


def quarantine_path(root: str, source: str) -> str:
    """Quarantine location; one dataset per source."""
    return _join(root, source)


def processed_path(root: str, dataset: str) -> str:
    return _join(root, dataset)


# --------------------------------------------------------------- existence ---
def _hadoop_fs(spark: SparkSession, path: str):
    jvm = spark._jvm  # pragma: no cover - GCP only
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath, hpath.getFileSystem(spark._jsc.hadoopConfiguration())


def path_exists(spark: SparkSession, path: str) -> bool:
    try:
        if path.startswith("gs://"):
            hpath, fs = _hadoop_fs(spark, path)
            return bool(fs.exists(hpath))
        import os

        return os.path.exists(path)
    except Exception:  # noqa: BLE001
        return False


def read_text(spark: SparkSession, path: str) -> str | None:
    try:
        import os

        if path.startswith("gs://"):
            hpath, fs = _hadoop_fs(spark, path)
            if not fs.exists(hpath):
                return None
            stream = fs.open(hpath)
            try:
                return jvm_text(spark, stream)
            finally:
                stream.close()
        if not os.path.exists(path):
            return None
        with open(path, "r", encoding="utf-8") as fh:
            return fh.read()
    except Exception:  # noqa: BLE001
        return None


def jvm_text(spark: SparkSession, stream) -> str:  # pragma: no cover - GCP only
    jvm = spark._jvm
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
    out = jvm.java.lang.StringBuilder()
    line = reader.readLine()
    while line is not None:
        if out.length() > 0:
            out.append("\n")
        out.append(line)
        line = reader.readLine()
    return out.toString()


def read_csv_header(spark: SparkSession, path: str) -> list[str]:
    """Read only the header line of a CSV (works locally and on gs://)."""
    import os

    if path.startswith("gs://"):
        hpath, fs = _hadoop_fs(spark, path)
        if not fs.exists(hpath):
            return []
        stream = fs.open(hpath)
        try:
            jvm = spark._jvm
            reader = jvm.java.io.BufferedReader(
                jvm.java.io.InputStreamReader(stream, "UTF-8")
            )
            line = reader.readLine()
        finally:
            stream.close()
        if line is None:
            return []
        return [c.strip().strip('"') for c in str(line).split(",")]
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8") as fh:
        header = fh.readline().rstrip("\n").rstrip("\r")
    return [c.strip().strip('"') for c in header.split(",")]


def check_header(
    header: list[str],
    required: set[str],
    breaking: set[str],
) -> list[str]:
    """Return contract problems for a source header (empty list == ok).

    * a breaking column present  → blocked (breaking schema drift)
    * a required column missing  → blocked (contract violation)
    * any other new column       → additive change, allowed through
    """
    problems: list[str] = []
    for col in sorted(breaking):
        if col in header:
            problems.append(
                f"breaking schema change: column '{col}' is not allowed in this contract"
            )
    for col in sorted(required):
        if col not in header:
            problems.append(f"missing required column '{col}'")
    return problems


def list_complete_orders_runs(spark: SparkSession, raw_orders_root: str) -> list[str]:
    """Run ids that have a ``_SUCCESS`` marker under ``raw_orders_root``."""
    import os

    runs: list[str] = []
    if raw_orders_root.startswith("gs://"):
        hpath, fs = _hadoop_fs(spark, raw_orders_root)
        if not fs.exists(hpath):
            return runs
        it = fs.listStatus(hpath)
        for status in it:
            if status.isDirectory():
                name = status.getPath().getName()
                if fs.exists(
                    spark._jvm.org.apache.hadoop.fs.Path(
                        f"{raw_orders_root}/{name}/_SUCCESS"
                    )
                ):
                    runs.append(name)
    else:
        if not os.path.isdir(raw_orders_root):
            return runs
        for name in os.listdir(raw_orders_root):
            if os.path.exists(os.path.join(raw_orders_root, name, "_SUCCESS")):
                runs.append(name)
    return sorted(runs)


def list_deletion_tombstones(
    spark: SparkSession, processed_root: str
) -> list[str]:
    """Read customer IDs from processed/_deletions/<customer_id>.json."""
    import os

    deletion_root = processed_path(processed_root, "_deletions")
    ids: list[str] = []
    if deletion_root.startswith("gs://"):
        hpath, fs = _hadoop_fs(spark, deletion_root)
        if not fs.exists(hpath):
            return ids
        for status in fs.listStatus(hpath):
            name = status.getPath().getName()
            if name.endswith(".json"):
                ids.append(name[:-5])
    elif os.path.isdir(deletion_root):
        ids = [
            name[:-5]
            for name in os.listdir(deletion_root)
            if name.endswith(".json")
        ]
    return sorted(ids)


# ------------------------------------------------------------------ readers --
def read_orders_pages(
    spark: SparkSession, raw_orders_root: str, run_id: str
) -> DataFrame:
    """Explode one committed extractor run into order rows + lineage cols."""
    from pyspark.sql.types import ArrayType

    element_schema = StructType(
        [
            StructField("run_id", StringType(), True),
            StructField("data", ArrayType(ORDER_SCHEMA), True),
        ]
    )
    glob = orders_pages_glob(raw_orders_root, run_id)
    root = spark.read.schema(element_schema).json(glob)
    return (
        root.where(F.col("data").isNotNull())
        .select("run_id", F.explode("data").alias("o"))
        .select(
            "run_id",
            "o.order_id",
            "o.customer_id",
            "o.order_status",
            "o.order_total",
            "o.currency",
            F.to_timestamp("o.created_at").alias("created_at"),
            F.to_timestamp("o.updated_at").alias("updated_at"),
        )
    )


def read_landing_csv(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read a generated CSV with explicit schema (PERMISSIVE, header).

    Broken rows are kept with ``_corrupt_record`` populated so they can be
    quarantined with a reason code rather than silently dropped.
    """
    return (
        spark.read.option("header", "true")
        .option("multiLine", "false")
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(path)
    )


def read_landing_items(spark: SparkSession, path: str) -> DataFrame:
    return read_landing_csv(spark, path, ORDER_ITEM_SCHEMA)


def read_landing_customers(spark: SparkSession, path: str) -> DataFrame:
    """Customers CSV; additive ``loyalty_tier`` is read when present."""
    header = read_csv_header(spark, path)
    if "loyalty_tier" in header:
        # additive drift: put loyalty_tier before the trailing _corrupt_record
        fields = [f for f in CUSTOMER_SCHEMA.fields if f.name != "_corrupt_record"]
        fields.append(StructField("loyalty_tier", StringType(), True))
        fields.append(StructField("_corrupt_record", StringType(), True))
        return read_landing_csv(spark, path, StructType(fields))
    return read_landing_csv(spark, path, CUSTOMER_SCHEMA)


def read_landing_products(spark: SparkSession, path: str) -> DataFrame:
    return read_landing_csv(spark, path, PRODUCT_SCHEMA)


def read_landing_fx(spark: SparkSession, path: str) -> DataFrame:
    """FX JSON → one row per currency: (rate_date, currency, rate_to_usd)."""
    raw = spark.read.option("multiLine", "true").schema(FX_SCHEMA).json(path)
    return raw.select(
        F.to_date(F.col("date")).alias("rate_date"),
        F.explode(F.from_json(F.col("rates"), "map<string,double>")).alias(
            "currency", "rate_to_usd"
        ),
    ).withColumn("rate_to_usd", F.col("rate_to_usd").cast("decimal(18,8)"))


# ------------------------------------------------------------------ writers --
def write_partitioned_overwrite(df: DataFrame, path: str, partition_col: str) -> str:
    """Rerun-safe write of a full dataset (date column kept inside Parquet).

    We write the whole dataset with the date column present in every file so
    that BigQuery load jobs (schema-explicit, MERGE by grain + updated_at)
    receive it.  Rerun safety comes from the MERGE guards in
    ``sql/bigquery/02_merges.sql`` and the lookback window in
    ``transform_job._replace_window``.
    """
    df.write.mode("overwrite").parquet(path)
    return path


def write_overwrite(df: DataFrame, path: str) -> str:
    df.write.mode("overwrite").parquet(path)
    return path


def write_append(df: DataFrame, path: str) -> str:
    df.write.mode("append").parquet(path)
    return path
