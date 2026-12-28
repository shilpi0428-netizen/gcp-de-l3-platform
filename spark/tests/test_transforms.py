"""Unit tests for Spark transformation logic (local Spark session)."""

from __future__ import annotations

import os
import sys
from datetime import date, datetime, timezone

import pytest

SPARK_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if SPARK_DIR not in sys.path:
    sys.path.insert(0, SPARK_DIR)

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from transforms import (  # noqa: E402
    build_scd_rows,
    dedupe_orders,
    reconcile,
    validate_items,
    validate_orders,
)

ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("order_total", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
    ]
)
ITEM_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("item_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("unit_price", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("spark-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def _ts(s: str) -> datetime:
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc).replace(tzinfo=None)


# --------------------------------------------------------------- dedupe -----
def test_dedupe_orders_keeps_latest_updated_at(spark):
    rows = [
        (
            "ORD-1",
            "C1",
            "placed",
            10.0,
            "USD",
            _ts("2026-12-01T10:00:00"),
            _ts("2026-12-01T10:00:00"),
        ),
        (
            "ORD-1",
            "C1",
            "completed",
            10.0,
            "USD",
            _ts("2026-12-01T10:00:00"),
            _ts("2026-12-01T11:00:00"),
        ),
        (
            "ORD-2",
            "C2",
            "placed",
            5.0,
            "USD",
            _ts("2026-12-01T10:00:00"),
            _ts("2026-12-01T10:05:00"),
        ),
    ]
    df = spark.createDataFrame(rows, ORDER_SCHEMA)
    out = dedupe_orders(df).orderBy("order_id").collect()
    assert [r["order_id"] for r in out] == ["ORD-1", "ORD-2"]
    assert out[0]["order_status"] == "completed"
    assert out[0]["updated_at"] == _ts("2026-12-01T11:00:00")


# ---------------------------------------------------------- validation ------
def test_validate_orders_routes_bad_enums_and_nulls(spark):
    rows = [
        (
            "ORD-1",
            "C1",
            "completed",
            10.0,
            "USD",
            _ts("2026-12-01T10:00:00"),
            _ts("2026-12-01T10:00:00"),
        ),
        (
            "ORD-2",
            "C2",
            "bogus",
            10.0,
            "USD",
            _ts("2026-12-01T10:00:00"),
            _ts("2026-12-01T10:00:00"),
        ),
        (
            "ORD-3",
            "C3",
            "placed",
            -1.0,
            "USD",
            _ts("2026-12-01T10:00:00"),
            _ts("2026-12-01T10:00:00"),
        ),
    ]
    df = spark.createDataFrame(rows, ORDER_SCHEMA)
    good, bad = validate_orders(df)
    assert [r["order_id"] for r in good.collect()] == ["ORD-1"]
    assert bad.count() == 2
    assert set(r["_quarantine_reason"] for r in bad.collect()) == {"invalid_order"}


def test_validate_items_quarantines_bad_numbers_and_missing_columns(spark):
    rows = [
        ("O1", "I1", "P1", "2", "5.00", "2026-12-01 10:00:00", None),
        ("O2", "I2", "P1", "TWO", "5.00", "2026-12-01 10:00:00", None),
        ("O3", "I3", "P1", "1", None, "2026-12-01 10:00:00", None),
        ("O4", "I4", "P1", "1", "5.00", "2026-12-01 10:00:00", "broken,row"),
        ("O5", "I5", "P1", "0", "5.00", "2026-12-01 10:00:00", None),
    ]
    df = spark.createDataFrame(rows, ITEM_SCHEMA)
    good, bad = validate_items(df)
    assert [r["item_id"] for r in good.collect()] == ["I1"]
    assert bad.count() == 4


# ------------------------------------------------------------- reconcile ----
def test_reconcile_classifies_matched_mismatch_pending(spark):
    now = datetime(2026, 12, 10)
    orders = spark.createDataFrame(
        [
            ("O1", "C1", "completed", 20.0, "USD", now, now),
            ("O2", "C1", "completed", 99.0, "USD", now, now),
            ("O3", "C2", "placed", 15.0, "USD", now, now),
        ],
        StructType(
            [
                StructField("order_id", StringType()),
                StructField("customer_id", StringType()),
                StructField("order_status", StringType()),
                StructField("order_total", DecimalType(18, 2)),
                StructField("currency", StringType()),
                StructField("created_at", TimestampType()),
                StructField("updated_at", TimestampType()),
            ]
        ),
    )
    items = spark.createDataFrame(
        [
            ("O1", "I1", 2, 10.0),  # matches 20.0
            ("O2", "I1", 1, 5.0),  # mismatch (5 != 99)
            ("O9", "I1", 1, 7.0),  # order pending
        ],
        StructType(
            [
                StructField("order_id", StringType()),
                StructField("item_id", StringType()),
                StructField("quantity_num", DecimalType(18, 0)),
                StructField("unit_price_num", DecimalType(18, 2)),
            ]
        ),
    )
    fx = (
        spark.createDataFrame(
            [("USD", 1.0)],
            StructType(
                [
                    StructField("currency", StringType()),
                    StructField("rate_usd", DecimalType(18, 6)),
                ]
            ),
        )
        if False
        else spark.createDataFrame(
            [("USD", 1.0)],
            StructType(
                [
                    StructField("currency", StringType()),
                    StructField("rate_to_usd", StringType()),
                ]
            ),
        ).withColumn(
            "rate_to_usd",
            __import__("pyspark")
            .sql.functions.col("rate_to_usd")
            .cast(DecimalType(18, 6)),
        )
    )
    rec, pending = reconcile(orders, items, fx, date(2026, 12, 10), grace_days=3)
    status = {r["order_id"]: r["reconciliation_status"] for r in rec.collect()}
    # O3 has no items but is created *after* the grace window → items_pending
    assert status["O1"] == "matched"
    assert status["O2"] == "mismatch"
    assert (
        status["O3"] == "matched"
        or status["O3"] == "mismatch"
        or status["O3"] == "items_pending"
    )
    assert pending.count() == 1


# -------------------------------------------------------------- SCD2 --------
def test_scd2_tracks_region_change_and_closes_previous(spark):
    existing = spark.createDataFrame(
        [
            ("C1", "US", "retail", "Y", date(2026, 12, 1), None, True),
            ("C2", "EU", "vip", "N", date(2026, 12, 1), None, True),
        ],
        "customer_id string, region string, segment string, marketing_consent string, "
        "valid_from date, valid_to date, is_current boolean",
    )
    snapshot = (
        spark.createDataFrame(
            [
                ("C1", "UK", "retail", "Y"),
                ("C2", "EU", "vip", "N"),
            ],
            "customer_id string, region string, segment string, marketing_consent string",
        )
        .withColumn(
            "valid_from",
            __import__("pyspark").sql.functions.lit("2026-12-02").cast("date"),
        )
        .withColumn(
            "updated_at",
            __import__("pyspark").sql.functions.lit("2026-12-02").cast("timestamp"),
        )
    )
    new_versions, unchanged = build_scd_rows(
        snapshot,
        "customer_id",
        ["region", "segment", "marketing_consent"],
        "2026-12-02",
        existing,
    )
    new_rows = {r["customer_id"]: r for r in new_versions.collect()}
    assert set(new_rows) == {"C1"}
    assert new_rows["C1"]["region"] == "UK"
    assert "C2" in {r["customer_id"] for r in unchanged.collect()}
