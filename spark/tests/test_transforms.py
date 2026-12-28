"""Unit tests for Spark transformation logic (local Spark session)."""
from __future__ import annotations

import os
import sys
from datetime import date, datetime
from decimal import Decimal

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
    apply_scd2,
    build_scd_rows,
    dedupe_latest,
    point_in_time_customer_join,
    reconcile,
    validate_customers,
    validate_items,
    validate_orders,
    validate_products,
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
    return datetime.fromisoformat(s)


# ------------------------------------------------------------------ dedupe ---
def test_dedupe_keeps_latest_updated_at(spark):
    rows = [
        ("ORD-1", "C1", "placed", Decimal("10.00"), "USD", _ts("2026-12-01T10:00:00"), _ts("2026-12-01T10:00:00")),
        ("ORD-1", "C1", "completed", Decimal("10.00"), "USD", _ts("2026-12-01T10:00:00"), _ts("2026-12-01T11:00:00")),
        ("ORD-2", "C2", "placed", Decimal("5.00"), "USD", _ts("2026-12-01T10:00:00"), _ts("2026-12-01T10:05:00")),
    ]
    out = {r["order_id"]: r for r in dedupe_latest(spark.createDataFrame(rows, ORDER_SCHEMA), ["order_id"]).collect()}
    assert set(out) == {"ORD-1", "ORD-2"}
    assert out["ORD-1"]["order_status"] == "completed"
    assert out["ORD-1"]["updated_at"] == _ts("2026-12-01T11:00:00")


# -------------------------------------------------------------- validation ---
def test_validate_orders_routes_bad_enums_and_negative_total(spark):
    rows = [
        ("ORD-1", "C1", "completed", Decimal("10.00"), "USD", _ts("2026-12-01T10:00:00"), _ts("2026-12-01T10:00:00")),
        ("ORD-2", "C2", "bogus", Decimal("10.00"), "USD", _ts("2026-12-01T10:00:00"), _ts("2026-12-01T10:00:00")),
        ("ORD-3", "C3", "placed", Decimal("-1.00"), "USD", _ts("2026-12-01T10:00:00"), _ts("2026-12-01T10:00:00")),
    ]
    good, bad = validate_orders(spark.createDataFrame(rows, ORDER_SCHEMA))
    assert [r["order_id"] for r in good.collect()] == ["ORD-1"]
    assert bad.count() == 2


def test_validate_items_quarantines_bad_numbers_missing_columns_and_corrupt_rows(spark):
    rows = [
        ("O1", "I1", "P1", "2", "5.00", "2026-12-01 10:00:00", None),
        ("O2", "I2", "P1", "TWO", "5.00", "2026-12-01 10:00:00", None),
        ("O3", "I3", "P1", "1", None, "2026-12-01 10:00:00", None),
        ("O4", "I4", "P1", "1", "5.00", "2026-12-01 10:00:00", "O4,I4,P1,1,5.00,broken,extra"),
        ("O5", "I5", "P1", "0", "5.00", "2026-12-01 10:00:00", None),
    ]
    good, bad = validate_items(spark.createDataFrame(rows, ITEM_SCHEMA))
    assert [r["item_id"] for r in good.collect()] == ["I1"]
    assert bad.count() == 4
    reasons = {r["reason"] for r in bad.collect()}
    assert {"bad_quantity", "bad_unit_price", "corrupt_record"} <= reasons


def test_validate_customers_accepts_additive_column_and_checks_enums(spark):
    schema = StructType(
        [
            StructField("customer_id", StringType()),
            StructField("name", StringType()),
            StructField("email", StringType()),
            StructField("phone", StringType()),
            StructField("address", StringType()),
            StructField("region", StringType()),
            StructField("segment", StringType()),
            StructField("marketing_consent", StringType()),
            StructField("updated_at", StringType()),
            StructField("loyalty_tier", StringType()),
            StructField("_corrupt_record", StringType()),
        ]
    )
    rows = [
        ("C1", "A", "a@x.com", "1", "addr", "US", "retail", "Y", "2026-12-01 09:00:00", "gold", None),
        ("C2", "B", "b@x.com", "2", "addr", "ZZ", "retail", "Y", "2026-12-01 09:00:00", "gold", None),
        ("C3", "C", "c@x.com", "3", "addr", "US", "retail", "MAYBE", "2026-12-01 09:00:00", None, None),
    ]
    good, bad = validate_customers(spark.createDataFrame(rows, schema))
    assert [r["customer_id"] for r in good.collect()] == ["C1"]
    assert "loyalty_tier" in good.columns
    assert bad.count() == 2


def test_validate_products(spark):
    schema = "product_id string, product_name string, category string, list_price string, updated_at string, _corrupt_record string"
    rows = [
        ("P1", "Lamp", "Home", "500.00", "2026-11-29 00:00:00", None),
        ("P2", "Bad", "Home", "not-a-price", "2026-11-29 00:00:00", None),
    ]
    good, bad = validate_products(spark.createDataFrame(rows, schema))
    assert [r["product_id"] for r in good.collect()] == ["P1"]
    assert bad.count() == 1


# ------------------------------------------------------------- reconcile ----
def test_reconcile_matched_mismatch_pending_missing_and_fx(spark):
    from pyspark.sql import functions as F

    anchor = date(2026, 12, 10)
    created = datetime(2026, 12, 10, 8, 0, 0)
    orders = spark.createDataFrame(
        [
            ("O1", "C1", "completed", Decimal("20.00"), "USD", created, created),
            ("O2", "C1", "completed", Decimal("99.00"), "USD", created, created),
            ("O3", "C2", "placed", Decimal("15.00"), "USD", created, created),
            ("O4", "C2", "placed", Decimal("15.00"), "USD", datetime(2026, 12, 1, 8, 0, 0), datetime(2026, 12, 1, 8, 0, 0)),
            ("O5", "C2", "completed", Decimal("10.00"), "GBP", created, created),
        ],
        ORDER_SCHEMA,
    )
    items = spark.createDataFrame(
        [
            ("O1", "I1", Decimal("2"), Decimal("10.00")),
            ("O2", "I1", Decimal("1"), Decimal("5.00")),
            ("O5", "I1", Decimal("1"), Decimal("10.00")),
            ("O9", "I1", Decimal("1"), Decimal("7.00")),
        ],
        "order_id string, item_id string, quantity decimal(18,0), unit_price decimal(18,2)",
    )
    fx = spark.createDataFrame(
        [("USD", Decimal("1.0"))], "currency string, rate_to_usd decimal(18,6)"
    ).withColumn("rate_date", F.lit("2026-12-10").cast("date"))

    rec, orphan = reconcile(orders, items, fx, anchor, grace_days=3)
    by_id = {r["order_id"]: r["reconciliation_status"] for r in rec.collect()}
    assert by_id == {
        "O1": "matched",
        "O2": "mismatch",
        "O3": "items_pending",
        "O4": "items_missing",
        "O5": "fx_missing",
    }
    o5 = rec.filter("order_id = 'O5'").collect()[0]
    assert o5["usd_order_total"] is None
    o1 = rec.filter("order_id = 'O1'").collect()[0]
    assert float(o1["usd_order_total"]) == 20.0
    assert orphan.collect()[0]["order_id"] == "O9"


# ------------------------------------------------------------------ SCD2 ----
def test_scd2_tracks_region_change_and_closes_previous(spark):
    existing = spark.createDataFrame(
        [
            ("C1", "US", "retail", "Y", date(2026, 12, 1), None, True),
            ("C2", "EU", "vip", "N", date(2026, 12, 1), None, True),
        ],
        "customer_id string, region string, segment string, marketing_consent string, "
        "valid_from date, valid_to date, is_current boolean",
    )
    snapshot = spark.createDataFrame(
        [("C1", "UK", "retail", "Y"), ("C2", "EU", "vip", "N")],
        "customer_id string, region string, segment string, marketing_consent string",
    )
    new_versions, unchanged = build_scd_rows(
        snapshot, "customer_id", ["region", "segment", "marketing_consent"], "2026-12-02", existing
    )
    new_rows = {r["customer_id"]: r for r in new_versions.collect()}
    assert set(new_rows) == {"C1"}
    assert new_rows["C1"]["region"] == "UK"
    assert new_rows["C1"]["valid_from"] == date(2026, 12, 2)
    assert new_rows["C1"]["is_current"] is True
    assert "C2" in {r["customer_id"] for r in unchanged.collect()}

    full = apply_scd2(existing, new_versions, "customer_id", "2026-12-02")
    c1_versions = full.filter("customer_id = 'C1'").collect()
    assert len(c1_versions) == 2
    old = next(r for r in c1_versions if r["region"] == "US")
    new = next(r for r in c1_versions if r["region"] == "UK")
    assert old["is_current"] is False
    assert old["valid_to"] == date(2026, 12, 1)
    assert new["is_current"] is True
    c2_versions = full.filter("customer_id = 'C2'").collect()
    assert len(c2_versions) == 1 and c2_versions[0]["is_current"] is True


def test_point_in_time_customer_join_uses_valid_range(spark):
    orders = spark.createDataFrame(
        [
            ("O1", "CT1", date(2026, 12, 5)),
            ("O2", "CT1", date(2026, 12, 7)),
        ],
        "order_id string, customer_token string, order_date date",
    )
    dimensions = spark.createDataFrame(
        [
            ("CT1", "US", "retail", "Y", date(2026, 12, 1), date(2026, 12, 6)),
            ("CT1", "UK", "vip", "N", date(2026, 12, 7), None),
        ],
        "customer_token string, region string, segment string, "
        "marketing_consent string, valid_from date, valid_to date",
    )
    out = point_in_time_customer_join(orders, dimensions)
    by_id = {r["order_id"]: r for r in out.collect()}
    assert by_id["O1"]["customer_region"] == "US"
    assert by_id["O1"]["customer_segment"] == "retail"
    assert by_id["O2"]["customer_region"] == "UK"
    assert by_id["O2"]["customer_consent"] == "N"
