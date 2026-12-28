"""Pure transformation logic for the Spark jobs (no IO side effects).

Each function takes Spark DataFrames (explicit schemas) and returns DataFrames,
so the logic is unit-testable against a local Spark session.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from common import (
    CONSENT_VALUES,
    CURRENCIES,
    ORDER_STATUSES,
    REGIONS,
    SEGMENTS,
    normalise_ts,
)

SALT_BUCKETS = 16


# ---------------------------------------------------------------- validation
def _mark(df: DataFrame, checks: list[tuple[str, object]]) -> DataFrame:
    """Attach ``_quarantine_reason`` = first failed check code (NULL if valid)."""
    reason = None
    for code, cond in checks:
        when = F.when(~cond, F.lit(code))
        reason = when if reason is None else reason.when(~cond, F.lit(code))
    return df.withColumn("_quarantine_reason", reason.otherwise(F.lit(None).cast("string")))


def validate_orders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split orders into (good, bad) with ``_quarantine_reason``."""
    good = df.filter(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("order_status").isin(*ORDER_STATUSES)
        & F.col("currency").isin(*CURRENCIES)
        & F.col("order_total").isNotNull()
        & (F.col("order_total") >= 0)
        & F.col("created_at").isNotNull()
        & F.col("updated_at").isNotNull()
    )
    bad = df.filter(
        F.col("order_id").isNull()
        | F.col("customer_id").isNull()
        | ~F.col("order_status").isin(*ORDER_STATUSES)
        | ~F.col("currency").isin(*CURRENCIES)
        | F.col("order_total").isNull()
        | (F.col("order_total") < 0)
        | F.col("created_at").isNull()
        | F.col("updated_at").isNull()
    ).withColumn("_quarantine_reason", F.lit("invalid_order"))
    return good, bad


def validate_items(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Coerce raw item CSV columns; route malformed rows to quarantine."""
    typed = (
        raw.withColumn("quantity_num", F.expr("try_cast(quantity AS DECIMAL(18,0))"))
        .withColumn("unit_price_num", F.expr("try_cast(unit_price AS DECIMAL(18,2))"))
        .withColumn("updated_at_ts", normalise_ts("updated_at"))
    )
    corrupt = F.col("_corrupt_record").isNotNull() if "_corrupt_record" in typed.columns else F.lit(False)
    checks = [
        ("corrupt_record", ~corrupt),
        ("missing_order_id", F.col("order_id").isNotNull() & (F.length(F.trim("order_id")) > 0)),
        ("missing_item_id", F.col("item_id").isNotNull() & (F.length(F.trim("item_id")) > 0)),
        ("missing_product_id", F.col("product_id").isNotNull()),
        ("bad_quantity", F.col("quantity_num").isNotNull() & (F.col("quantity_num") > 0)),
        ("bad_unit_price", F.col("unit_price_num").isNotNull() & (F.col("unit_price_num") >= 0)),
        ("bad_timestamp", F.col("updated_at_ts").isNotNull()),
    ]
    checked = _mark(typed, checks)
    good = checked.filter(F.col("_quarantine_reason").isNull()).select(
        "order_id",
        "item_id",
        "product_id",
        F.col("quantity_num").cast(DecimalType(18, 0)).alias("quantity"),
        F.col("unit_price_num").cast(DecimalType(18, 2)).alias("unit_price"),
        F.col("updated_at_ts").alias("updated_at"),
    )
    bad = checked.filter(F.col("_quarantine_reason").isNotNull()).select(
        F.col("_quarantine_reason").alias("reason"),
        "order_id",
        "item_id",
        "product_id",
        "quantity",
        "unit_price",
        "updated_at",
    )
    return good, bad


def validate_customers(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = raw.withColumn("updated_at_ts", normalise_ts("updated_at"))
    corrupt = F.col("_corrupt_record").isNotNull() if "_corrupt_record" in typed.columns else F.lit(False)
    checks = [
        ("corrupt_record", ~corrupt),
        ("missing_customer_id", F.col("customer_id").isNotNull()),
        ("bad_updated_at", F.col("updated_at_ts").isNotNull()),
        ("bad_region", F.col("region").isin(*REGIONS)),
        ("bad_segment", F.col("segment").isin(*SEGMENTS)),
        ("bad_consent", F.col("marketing_consent").isin(*CONSENT_VALUES)),
    ]
    checked = _mark(typed, checks)
    keep = [c for c in checked.columns if c not in {"updated_at", "_corrupt_record", "_quarantine_reason"}]
    good = checked.filter(F.col("_quarantine_reason").isNull()).select(
        *[c for c in keep if c != "updated_at_ts"], F.col("updated_at_ts").alias("updated_at")
    )
    bad = checked.filter(F.col("_quarantine_reason").isNotNull()).select(
        F.col("_quarantine_reason").alias("reason"), "customer_id", "region", "marketing_consent"
    )
    return good, bad


def validate_products(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = raw.withColumn(
        "list_price_num", F.expr("try_cast(list_price AS DECIMAL(18,2))")
    ).withColumn("updated_at_ts", normalise_ts("updated_at"))
    corrupt = F.col("_corrupt_record").isNotNull() if "_corrupt_record" in typed.columns else F.lit(False)
    checks = [
        ("corrupt_record", ~corrupt),
        ("missing_product_id", F.col("product_id").isNotNull()),
        ("bad_list_price", F.col("list_price_num").isNotNull() & (F.col("list_price_num") >= 0)),
        ("bad_updated_at", F.col("updated_at_ts").isNotNull()),
    ]
    checked = _mark(typed, checks)
    good = checked.filter(F.col("_quarantine_reason").isNull()).select(
        "product_id",
        "product_name",
        "category",
        F.col("list_price_num").cast(DecimalType(18, 2)).alias("list_price"),
        F.col("updated_at_ts").alias("updated_at"),
    )
    bad = checked.filter(F.col("_quarantine_reason").isNotNull()).select(
        F.col("_quarantine_reason").alias("reason"), "product_id", "list_price"
    )
    return good, bad


# -------------------------------------------------------------- deduplicate
def dedupe_latest(df: DataFrame, keys: list[str], order_col: str = "updated_at") -> DataFrame:
    """Deterministic dedupe: keep latest per key (tie-break by content hash)."""
    cols = [c for c in df.columns if c != "_rn"]
    w = Window.partitionBy(*keys).orderBy(
        F.col(order_col).desc_nulls_last(), F.sha2(F.to_json(F.struct(*cols)), 256).asc()
    )
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def dedupe_orders(df: DataFrame) -> DataFrame:
    return dedupe_latest(df, ["order_id"])


def dedupe_items(df: DataFrame) -> DataFrame:
    return dedupe_latest(df, ["order_id", "item_id"])


# ------------------------------------------------------- point-in-time joins --
def point_in_time_customer_join(
    orders: DataFrame, customer_dim: DataFrame
) -> DataFrame:
    """Enrich orders with the customer SCD2 version valid on order_date."""
    dimensions = (
        F.broadcast(
            customer_dim.select(
                "customer_token",
                "region",
                "segment",
                "marketing_consent",
                "valid_from",
                "valid_to",
            )
        )
        .alias("d")
    )
    joined = orders.alias("o").join(
        dimensions,
        (
            F.col("o.customer_token") == F.col("d.customer_token")
        )
        & (F.col("o.order_date") >= F.col("d.valid_from"))
        & (
            F.col("d.valid_to").isNull()
            | (F.col("o.order_date") <= F.col("d.valid_to"))
        ),
        "left",
    )
    return joined.select(
        "o.*",
        F.col("d.region").alias("customer_region"),
        F.col("d.segment").alias("customer_segment"),
        F.col("d.marketing_consent").alias("customer_consent"),
        F.col("d.valid_from").alias("customer_valid_from"),
        F.col("d.valid_to").alias("customer_valid_to"),
    )


# ------------------------------------------------------------------- SCD2 --
def build_scd_rows(
    snapshot: DataFrame,
    key_col: str,
    tracked_cols: list[str],
    snapshot_date: str,
    existing: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Build SCD2 versions from a full snapshot.

    Returns ``(new_or_changed_versions, unchanged_rows)``.  ``existing`` must
    contain ``key_col``, ``tracked_cols``, ``valid_from``, ``valid_to`` and
    ``is_current``.  The caller closes the previous current version for keys
    returned as changed.
    """
    snapshot = snapshot.withColumn("valid_from", F.lit(snapshot_date).cast("date"))
    if existing is None or not existing.take(1):
        new = snapshot.select(*([key_col, *tracked_cols, "valid_from"]))
        return (
            new.withColumn("valid_to", F.lit(None).cast("date")).withColumn(
                "is_current", F.lit(True)
            ),
            new.limit(0),
        )
    current = existing.filter(F.col("is_current") == True)  # noqa: E712
    joined = snapshot.alias("s").join(
        current.alias("c"), F.col(f"s.{key_col}") == F.col(f"c.{key_col}"), "left"
    )
    changed = F.col(f"c.{key_col}").isNull()
    for col in tracked_cols:
        changed = changed | (
            (F.col(f"s.{col}") != F.col(f"c.{col}"))
            | F.col(f"s.{col}").isNull()
            | F.col(f"c.{col}").isNull()
        )
    new_versions = (
        joined.filter(changed)
        .select(f"s.{key_col}", *[f"s.{c}" for c in tracked_cols], F.col("s.valid_from"))
        .withColumn("valid_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
    )
    unchanged = joined.filter(~changed).select(f"s.{key_col}")
    return new_versions, unchanged


def apply_scd2(
    existing: DataFrame | None,
    new_versions: DataFrame,
    key_col: str,
    snapshot_date: str,
) -> DataFrame:
    """Close previous versions for changed keys and union the new versions.

    Changed keys are derived from ``new_versions`` itself (every key there is a
    new or changed member), so callers cannot accidentally pass the wrong set.
    """
    if existing is None or not existing.take(1):
        return new_versions

    changed_ids = [r[0] for r in new_versions.select(key_col).distinct().collect()]
    is_changed = F.col(key_col).isin(changed_ids) if changed_ids else F.lit(False)

    close_date = (date.fromisoformat(snapshot_date) - timedelta(days=1)).isoformat()
    current = existing.filter(F.col("is_current") == True)  # noqa: E712
    historical = existing.filter(F.col("is_current") == False)  # noqa: E712
    closing = (
        current.filter(is_changed)
        .withColumn("is_current", F.lit(False))
        .withColumn("valid_to", F.lit(close_date).cast("date"))
    )
    still_current = current.filter(~is_changed)
    return (
        historical.unionByName(closing, allowMissingColumns=True)
        .unionByName(still_current, allowMissingColumns=True)
        .unionByName(new_versions, allowMissingColumns=True)
    )


# --------------------------------------------------------- reconciliation --
def reconcile(
    orders: DataFrame,
    items: DataFrame,
    fx: DataFrame,
    anchor: date,
    grace_days: int = 3,
) -> tuple[DataFrame, DataFrame]:
    """Classify every order; returns (order_reconciliation, items_without_order).

    Reconciliation statuses:
      * ``matched``       items exist and item total == order_total
      * ``mismatch``      items exist and item total != order_total
      * ``items_pending`` no items yet and order inside the arrival grace window
      * ``items_missing`` no items and order is past the grace window
      * ``fx_missing``    no FX rate for the order currency on the anchor date

    The join is salted on ``order_id`` (16 buckets) so the shuffle is spread
    evenly even though one marketplace customer owns ~5% of orders.  The
    customer dimension is a broadcast join (small), the order↔items join is a
    salted sort-merge join.
    """
    item_totals = items.groupBy("order_id").agg(
        F.sum(F.col("quantity") * F.col("unit_price"))
        .cast(DecimalType(18, 2))
        .alias("items_total"),
        F.count("*").alias("item_count"),
    )
    salted_orders = orders.withColumn(
        "_salt", (F.xxhash64("order_id") % F.lit(SALT_BUCKETS)).cast("int")
    )
    salted_items = item_totals.withColumn(
        "_salt", (F.xxhash64("order_id") % F.lit(SALT_BUCKETS)).cast("int")
    )
    joined = salted_orders.join(salted_items, on=["order_id", "_salt"], how="left").drop("_salt")

    fx_for_day = F.broadcast(
        fx.filter(F.col("rate_date") == F.lit(anchor.isoformat())).select(
            F.col("currency").alias("fx_currency"), F.col("rate_to_usd")
        )
    )
    joined = joined.join(fx_for_day, joined.currency == F.col("fx_currency"), "left").drop(
        "fx_currency"
    )

    grace_cutoff = datetime.combine(
        anchor - timedelta(days=grace_days), datetime.min.time()
    ).replace(tzinfo=timezone.utc)
    has_items = F.col("item_count").isNotNull() & (F.col("item_count") > 0)
    status = (
        F.when(F.col("rate_to_usd").isNull(), F.lit("fx_missing"))
        .when(has_items & (F.col("items_total") == F.col("order_total")), F.lit("matched"))
        .when(has_items, F.lit("mismatch"))
        .when(F.col("created_at") >= F.lit(grace_cutoff), F.lit("items_pending"))
        .otherwise(F.lit("items_missing"))
    )
    out = (
        joined.withColumn("reconciliation_status", status)
        .withColumn(
            "usd_items_total",
            (F.col("items_total") * F.col("rate_to_usd")).cast(DecimalType(18, 2)),
        )
        .withColumn(
            "usd_order_total",
            (F.col("order_total") * F.col("rate_to_usd")).cast(DecimalType(18, 2)),
        )
        .withColumn("order_date", F.to_date("created_at"))
        .withColumn("fx_rate", F.col("rate_to_usd"))
        .select(
            "order_id",
            "customer_id",
            "order_status",
            "order_total",
            "currency",
            "created_at",
            "updated_at",
            "order_date",
            "item_count",
            "items_total",
            "reconciliation_status",
            "fx_rate",
            "usd_items_total",
            "usd_order_total",
        )
    )
    orphan_items = (
        items.join(orders.select("order_id").distinct(), "order_id", "left_anti")
        .select("*", F.lit("order_pending").alias("_orphan_reason"))
    )
    return out, orphan_items
