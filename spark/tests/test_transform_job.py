"""Integration tests for the Spark transform job (local filesystem).

Exercises the whole job: file-generator landing files → schema contract gate →
validation/quarantine → tokenisation → SCD2 → reconciliation → change manifest.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from datetime import date

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SPARK_DIR = os.path.join(ROOT, "spark")
FILE_GEN_APP = os.path.join(ROOT, "services", "file_generator", "app")
if SPARK_DIR not in sys.path:
    sys.path.insert(0, SPARK_DIR)

from pyspark.sql import SparkSession  # noqa: E402

import transform_job as tj  # noqa: E402
from storage import path_exists  # noqa: E402


def _load_file_generator():
    """Import the file-generator package without package-name collisions."""
    pkg_name = "_fg_app"
    if pkg_name not in sys.modules:
        spec = importlib.util.spec_from_file_location(
            pkg_name,
            os.path.join(FILE_GEN_APP, "__init__.py"),
            submodule_search_locations=[FILE_GEN_APP],
        )
        module = importlib.util.module_from_spec(spec)
        sys.modules[pkg_name] = module
        spec.loader.exec_module(module)
    return importlib.import_module(f"{pkg_name}.generator"), importlib.import_module(
        f"{pkg_name}.config"
    )


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("transform-job-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def _cfg_for(tmp_path, day: date, **overrides) -> tj.TransformConfig:
    cfg = tj.TransformConfig(
        processing_date=day.isoformat(),
        lookback_days=3,
        bad_record_threshold=0.05,
        landing_root=str(tmp_path / "landing"),
        raw_orders_root=str(tmp_path / "raw_orders"),
        processed_root=str(tmp_path / "processed"),
        quarantine_root=str(tmp_path / "quarantine"),
        tokenisation_key="test-key",
        run_id="test-run",
    )
    for k, v in overrides.items():
        setattr(cfg, k, v)
    return cfg


def _drop_orders(
    raw_root: str, day: date, n: int = 6, customer_id: str | None = None
) -> None:
    """Write a committed extractor run: page JSON + _MANIFEST + _SUCCESS."""
    run_id = "run-" + day.isoformat()
    prefix = os.path.join(raw_root, run_id)
    os.makedirs(prefix, exist_ok=True)
    orders = [
        {
            "order_id": f"ORD-{day.toordinal()}-{i}",
            "customer_id": customer_id
            or f"CUST-{day.toordinal()}-{i % 2}",
            "order_status": "completed",
            "order_total": 20.0,
            "currency": "USD",
            "created_at": f"{day.isoformat()}T10:00:0{i}Z",
            "updated_at": f"{day.isoformat()}T10:30:00Z",
        }
        for i in range(n)
    ]
    page = {"run_id": run_id, "record_count": n, "data": orders}
    with open(os.path.join(prefix, "page-000000.json"), "w") as fh:
        json.dump(page, fh)
    with open(os.path.join(prefix, "_MANIFEST.json"), "w") as fh:
        json.dump({"run_id": run_id, "records": n, "pages": 1}, fh)
    with open(os.path.join(prefix, "_SUCCESS"), "w") as fh:
        json.dump({"run_id": run_id, "records": n}, fh)


def _generate_landing(tmp_path, day: date, **cfg_overrides) -> None:
    generator, config = _load_file_generator()
    base = dict(
        landing_bucket="b",
        landing_prefix="landing",
        local_output_dir=str(tmp_path),
        customer_count=8,
        product_count=6,
        seed=7,
        late_file_probability=0.0,
        corrected_file_probability=0.0,
        fx_missing_probability=0.0,
        malformed_rate=0.0,
        as_of=day.isoformat(),
    )
    base.update(cfg_overrides)
    cfg = config.FileGeneratorConfig(**base)
    generator.run_file_generator(cfg, day, quiet=True)


def test_transform_publishes_tokenised_partitioned_outputs(tmp_path, spark):
    day = date(2026, 12, 6)  # a Sunday → products snapshot is produced too
    _generate_landing(tmp_path, day)
    _drop_orders(str(tmp_path / "raw_orders"), day)
    cfg = _cfg_for(tmp_path, day)

    result = tj.run_transform(cfg, spark, key=b"test-key")
    assert result["status"] == "SUCCESS"
    manifest = result["manifest"]
    assert "orders" in manifest["changed_partitions"]

    processed = tmp_path / "processed"
    orders = spark.read.parquet(str(processed / "orders"))
    # the raw customer_id is never in processed facts — only the token
    assert "customer_id" not in orders.columns
    assert "customer_token" in orders.columns
    assert all(
        r["customer_token"].startswith("ct_")
        for r in orders.select("customer_token").collect()
    )

    items = spark.read.parquet(str(processed / "order_items"))
    assert "line_total" in items.columns
    item_row = items.collect()[0]
    assert float(item_row["line_total"]) == float(item_row["quantity"]) * float(
        item_row["unit_price"]
    )

    dim = spark.read.parquet(str(processed / "dim_customer"))
    assert {"customer_id", "customer_token", "region", "is_current"} <= set(dim.columns)
    # the generator hides ~2% (min 1) of customers from the snapshot (late arrival)
    assert 1 <= dim.count() <= 8

    assert path_exists(spark, str(processed / "dim_product"))
    assert path_exists(spark, str(processed / "fx_rates"))
    assert (processed / "_CHANGES" / f"{day.isoformat()}.json").exists()


def test_killed_partial_extractor_run_is_never_read(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day)
    # a partial run: pages written, but no _SUCCESS marker
    prefix = tmp_path / "raw_orders" / "partial-run"
    prefix.mkdir(parents=True)
    (prefix / "page-000000.json").write_text(
        json.dumps({"data": [{"order_id": "ORD-X", "customer_id": "C1"}]})
    )
    cfg = _cfg_for(tmp_path, day)
    result = tj.run_transform(cfg, spark, key=b"test-key")
    assert result["manifest"]["orders_runs"] == []
    assert not (tmp_path / "processed" / "orders").exists()


def test_malformed_rows_are_quarantined_with_reasons_and_run_continues(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day, malformed_rate=0.05)
    cfg = _cfg_for(tmp_path, day, bad_record_threshold=0.5)

    result = tj.run_transform(cfg, spark, key=b"test-key")
    assert result["status"] == "SUCCESS"
    assert result["manifest"]["quarantine_counts"]["items"] >= 1

    q = spark.read.parquet(str(tmp_path / "quarantine" / "items"))
    reasons = {r["reason"] for r in q.select("reason").collect()}
    assert "bad_quantity" in reasons  # "TWO" quantity row

    # the good rows still reached the processed layer
    items = spark.read.parquet(str(tmp_path / "processed" / "order_items"))
    assert items.count() > 0


def test_bad_record_threshold_exceeded_publishes_nothing(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day, malformed_rate=0.30)
    cfg = _cfg_for(tmp_path, day, bad_record_threshold=0.05)

    with pytest.raises(tj.QualityThresholdError):
        tj.run_transform(cfg, spark, key=b"test-key")
    assert not (tmp_path / "processed" / "orders").exists()
    assert not (tmp_path / "processed" / "order_items").exists()


def test_breaking_schema_change_is_blocked_before_processing(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day, breaking_drift=True)
    cfg = _cfg_for(tmp_path, day)

    with pytest.raises(tj.SchemaDriftError) as exc:
        tj.run_transform(cfg, spark, key=b"test-key")
    assert exc.value.source == "items"
    assert exc.value.column == "price"
    assert not (tmp_path / "processed" / "orders").exists()


def test_additive_schema_change_flows_through(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day, additive_drift=True)
    cfg = _cfg_for(tmp_path, day)

    result = tj.run_transform(cfg, spark, key=b"test-key")
    assert result["status"] == "SUCCESS"
    vault = spark.read.parquet(str(tmp_path / "processed" / "customer_pii"))
    assert 1 <= vault.count() <= 8


def test_scd2_region_change_mid_month_adds_new_version(tmp_path, spark):
    """A customer whose region changes gets a new SCD2 version, previous closed."""
    import csv as _csv

    d1, d2 = date(2026, 12, 5), date(2026, 12, 6)
    _generate_landing(tmp_path, d1)
    cfg1 = _cfg_for(tmp_path, d1)
    tj.run_transform(cfg1, spark, key=b"test-key")

    _generate_landing(tmp_path, d2)
    # force one region change on a customer present in *both* snapshots
    p1 = tmp_path / "landing" / "customers" / f"customers_{d1.isoformat()}.csv"
    p2 = tmp_path / "landing" / "customers" / f"customers_{d2.isoformat()}.csv"
    with p1.open(newline="") as fh:
        ids1 = {row["customer_id"] for row in _csv.DictReader(fh)}
    with p2.open(newline="") as fh:
        reader = _csv.DictReader(fh)
        fieldnames = reader.fieldnames
        rows = list(reader)
    target_row = next(r for r in rows if r["customer_id"] in ids1)
    target_row["region"] = "US" if target_row["region"] != "US" else "UK"
    with p2.open("w", newline="") as fh:
        writer = _csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    target = target_row["customer_id"]

    cfg2 = _cfg_for(tmp_path, d2, run_id="test-run-2")
    tj.run_transform(cfg2, spark, key=b"test-key")

    from pyspark.sql import functions as F

    dim = spark.read.parquet(str(tmp_path / "processed" / "dim_customer"))
    versions = {
        r["customer_id"]: r["versions"]
        for r in dim.groupBy("customer_id").agg(F.count("*").alias("versions")).collect()
    }
    assert versions[target] == 2
    current_per_customer = {
        r["customer_id"]: r["n"]
        for r in dim.filter("is_current = true")
        .groupBy("customer_id")
        .agg(F.count("*").alias("n"))
        .collect()
    }
    assert all(n == 1 for n in current_per_customer.values())
    old_version = dim.filter(F.col("customer_id") == target).orderBy("valid_from").collect()[0]
    assert old_version["is_current"] is False
    assert old_version["valid_to"] == date(2026, 12, 5)


def test_transform_writes_point_in_time_customer_join(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day)
    _drop_orders(
        str(tmp_path / "raw_orders"), day, customer_id="CUST-000001"
    )
    cfg = _cfg_for(tmp_path, day)

    tj.run_transform(cfg, spark, key=b"test-key")

    pit = spark.read.parquet(
        str(tmp_path / "processed" / "order_customer_pit")
    )
    rows = pit.collect()
    assert rows
    assert all(r["customer_region"] is not None for r in rows)
    assert all(r["customer_valid_from"] <= r["order_date"] for r in rows)
    assert all(
        r["customer_valid_to"] is None or r["order_date"] <= r["customer_valid_to"]
        for r in rows
    )


def test_rerun_is_idempotent(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day)
    _drop_orders(str(tmp_path / "raw_orders"), day)
    cfg = _cfg_for(tmp_path, day)

    tj.run_transform(cfg, spark, key=b"test-key")
    first = spark.read.parquet(str(tmp_path / "processed" / "orders")).collect()
    first_rec = spark.read.parquet(
        str(tmp_path / "processed" / "order_reconciliation")
    ).collect()

    tj.run_transform(cfg, spark, key=b"test-key")
    second = spark.read.parquet(str(tmp_path / "processed" / "orders")).collect()
    second_rec = spark.read.parquet(
        str(tmp_path / "processed" / "order_reconciliation")
    ).collect()

    assert sorted(r["order_id"] for r in first) == sorted(r["order_id"] for r in second)
    assert sorted(r["order_id"] for r in first_rec) == sorted(
        r["order_id"] for r in second_rec
    )


def test_fx_missing_blocks_publish(tmp_path, spark):
    day = date(2026, 12, 6)
    _generate_landing(tmp_path, day, fx_missing_probability=1.0)
    _drop_orders(str(tmp_path / "raw_orders"), day)
    cfg = _cfg_for(tmp_path, day)

    with pytest.raises(tj.MissingFxError):
        tj.run_transform(cfg, spark, key=b"test-key")
    assert not (tmp_path / "processed").exists()
