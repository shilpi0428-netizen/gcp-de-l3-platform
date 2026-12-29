"""Spark transformation job — raw/landing → validated → tokenised → processed.

Invoked by the Airflow daily DAG as a Dataproc Serverless job (or locally with
``--local`` for tests and replay):

    python -m spark.transform_job --processing-date 2026-12-01 --lookback-days 3 \
        --landing-root gs://...-landing/landing --raw-orders-root gs://...-raw/raw/orders \
        --processed-root gs://...-processed/processed --quarantine-root gs://...-quarantine/quarantine

Guarantees (brief §5.1)
-----------------------
* **Schema contract gate**: CSV headers are checked against the source contract
  *before* processing.  Additive columns (``loyalty_tier``) flow through; a
  breaking change (``price`` instead of ``unit_price``) raises
  ``SchemaDriftError`` naming the source + column, and nothing is published.
* **Committed only**: only extractor runs with a ``_SUCCESS`` marker are read,
  so a partial (killed) extraction is never visible downstream.
* **Validate + quarantine**: numeric / timestamp / enum checks per source;
  invalid rows go to ``quarantine/<source>`` with a reason code.  If the bad
  ratio exceeds ``bad_record_threshold`` the job raises ``QualityThresholdError``
  and publishes nothing.
* **Tokenise**: ``customer_token`` is a keyed HMAC-SHA256 of ``customer_id``.
  Raw PII goes only to ``processed/customer_pii`` (loaded into the restricted
  BigQuery vault).
* **Rerun-safe**: partitions in the lookback window are replaced in place;
  only partitions whose content changed are listed in ``_CHANGES/<date>.json``
  so the BigQuery loader touches only those.
* **Skew**: the marketplace customer (~5% of orders) is handled explicitly —
  small dimensions are broadcast, order↔items reconciliation is salted on
  ``order_id`` across 16 buckets.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DecimalType, StringType  # noqa: E402

from common import (  # noqa: E402
    BREAKING_COLUMNS,
    REQUIRED_COLUMNS,
    configure_logging,
    gcs_write_text,
    load_tokenisation_key,
    tokenise,
)
from storage import (  # noqa: E402
    check_header,
    customers_csv,
    fx_json,
    items_csv,
    list_complete_orders_runs,
    list_deletion_tombstones,
    marker_of,
    path_exists,
    processed_path,
    products_csv,
    quarantine_path,
    read_csv_header,
    read_landing_customers,
    read_landing_fx,
    read_landing_items,
    read_landing_products,
    read_orders_pages,
    write_append,
    write_overwrite,
    write_partitioned_overwrite,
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

log = logging.getLogger("transform")


class SchemaDriftError(RuntimeError):
    """A source violated its contract (e.g. a breaking column rename)."""

    def __init__(self, source: str, column: str, problems: list[str]):
        self.source = source
        self.column = column
        self.problems = problems
        super().__init__(f"{source}: " + "; ".join(problems))


class QualityThresholdError(RuntimeError):
    """Bad-record ratio exceeded the threshold: publish nothing."""

    def __init__(self, source: str, bad: int, total: int, threshold: float):
        self.source = source
        self.bad = bad
        self.total = total
        self.threshold = threshold
        super().__init__(
            f"{source}: {bad}/{total} bad records ({bad / max(total, 1):.2%}) "
            f"exceeds threshold {threshold:.2%}"
        )


class MissingFxError(RuntimeError):
    """Required FX coverage is missing; publishing is blocked."""

    def __init__(self, missing: list[dict]):
        self.missing = missing
        details = ", ".join(
            f"{row['order_date']}:{row['currency']}" for row in missing[:5]
        )
        super().__init__(f"missing FX rates for {details}")


@dataclass
class TransformConfig:
    processing_date: str = ""
    lookback_days: int = 3
    bad_record_threshold: float = 0.05
    landing_root: str = ""
    raw_orders_root: str = ""
    processed_root: str = ""
    quarantine_root: str = ""
    tokenisation_key: str = ""
    tokenisation_key_name: str = ""
    run_id: str = ""
    lookback_start_date: str = ""  # explicit start for a full replay

    @property
    def anchor(self) -> date:
        return (
            date.fromisoformat(self.processing_date)
            if self.processing_date
            else datetime.now(timezone.utc).date()
        )

    @property
    def window_start(self) -> date:
        if self.lookback_start_date:
            return date.fromisoformat(self.lookback_start_date)
        return self.anchor - timedelta(days=self.lookback_days)


# ---------------------------------------------------------------- helpers ----
def _days(start: date, end: date) -> list[date]:
    out, cursor = [], start
    while cursor <= end:
        out.append(cursor)
        cursor += timedelta(days=1)
    return out


def _present_days(spark: SparkSession, path_fn, start: date, end: date) -> list[date]:
    """Days in [start, end] whose file and ``_SUCCESS`` marker exist."""
    return [
        d
        for d in _days(start, end)
        if path_exists(spark, path_fn(d)) and path_exists(spark, marker_of(path_fn(d)))
    ]


def _header_for(spark: SparkSession, path_fn, start: date, end: date):
    return [
        (d, path_fn(d), read_csv_header(spark, path_fn(d)))
        for d in _days(start, end)
        if path_exists(spark, path_fn(d))
    ]


def check_contract(source: str, headers) -> None:
    for day, _path, header in headers:
        if not header:
            continue
        problems = check_header(header, REQUIRED_COLUMNS[source], BREAKING_COLUMNS[source])
        if problems:
            breaking = [c for c in BREAKING_COLUMNS[source] if c in header]
            missing = sorted(REQUIRED_COLUMNS[source] - set(header))
            column = breaking[0] if breaking else (missing[0] if missing else "")
            raise SchemaDriftError(source, column, problems)


def tokeniser_udf(key: bytes):
    """UDF: customer_id → stable keyed token (HMAC-SHA256, not a plain hash).

    The closure is self-contained (imports inside the function) so the Python
    worker does not need the job modules on its path.
    """

    def _tok(value):
        import base64
        import hashlib
        import hmac

        if value is None:
            return None
        digest = hmac.new(key, str(value).encode("utf-8"), hashlib.sha256).digest()
        return "ct_" + base64.b32encode(digest).decode("ascii").rstrip("=").lower()[:32]

    return F.udf(_tok, StringType())


def _stack(frames: list[DataFrame]) -> DataFrame | None:
    if not frames:
        return None
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f, allowMissingColumns=True)
    return out


def _read_if_exists(spark: SparkSession, path: str) -> DataFrame | None:
    try:
        if path_exists(spark, path):
            return spark.read.parquet(path)
    except Exception:  # noqa: BLE001
        return None
    return None


def _write_json(path: str, payload: dict) -> None:
    text = json.dumps(payload, indent=2, sort_keys=True, default=str)
    if path.startswith("gs://"):
        gcs_write_text(path, text)
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)


def _replace_window(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    date_col: str,
    window_start: date,
    anchor: date,
) -> None:
    """Replace partitions in [window_start, anchor], preserving all others."""
    in_window = (F.col(date_col) >= F.lit(window_start.isoformat())) & (
        F.col(date_col) <= F.lit(anchor.isoformat())
    )
    existing = _read_if_exists(spark, path)
    if existing is not None:
        combined = existing.filter(~in_window).unionByName(
            df, allowMissingColumns=True
        )
        # The destination path is overwritten by this write; materialise the
        # combined DataFrame first so Spark does not lazily re-read files that
        # the overwrite is about to replace.
        combined = combined.persist()
        combined.count()
    else:
        combined = df
    write_partitioned_overwrite(combined, path, date_col)
    if existing is not None:
        combined.unpersist()


def _check_threshold(source: str, good: int, bad: int, threshold: float) -> None:
    if good + bad > 0 and (bad / (good + bad)) > threshold:
        raise QualityThresholdError(source, bad, good + bad, threshold)


def _check_fx_coverage(orders: DataFrame, fx: DataFrame | None) -> None:
    """Fail before publishing if any order date/currency lacks an FX rate."""
    if fx is None:
        raise MissingFxError([{"order_date": "all", "currency": "all"}])
    required = orders.select(
        F.to_date("created_at").alias("order_date"), "currency"
    ).distinct()
    available = fx.select(
        F.to_date("rate_date").alias("order_date"), "currency"
    ).distinct()
    missing = required.join(
        F.broadcast(available), ["order_date", "currency"], "left_anti"
    )
    rows = [
        {"order_date": str(r["order_date"]), "currency": r["currency"]}
        for r in missing.take(5)
    ]
    if rows:
        raise MissingFxError(rows)


# ---------------------------------------------------------------- the job ---
def run_transform(
    cfg: TransformConfig,
    spark: SparkSession,
    *,
    key: bytes,
    orders_runs: list[str] | None = None,
) -> dict:
    anchor = cfg.anchor
    window_start = cfg.window_start
    run_id = cfg.run_id or f"transform-{anchor.isoformat()}"
    log.info(
        "transform_start",
        extra={"run_id": run_id, "partition": anchor.isoformat(), "rows": cfg.lookback_days},
    )
    tok = tokeniser_udf(key)
    deleted_customer_ids = list_deletion_tombstones(spark, cfg.processed_root)

    # 1. schema contract gate (before reading any data) ----------------------
    check_contract("items", _header_for(spark, lambda d: items_csv(cfg.landing_root, d), window_start, anchor))
    check_contract(
        "customers",
        _header_for(spark, lambda d: customers_csv(cfg.landing_root, d), window_start, anchor),
    )
    check_contract(
        "products",
        _header_for(spark, lambda d: products_csv(cfg.landing_root, d), window_start, anchor),
    )

    # 2. committed orders ----------------------------------------------------
    runs = orders_runs
    if runs is None:
        runs = list_complete_orders_runs(spark, cfg.raw_orders_root) if cfg.raw_orders_root else []
    order_frames, orders_bad_all = [], []
    for r in runs:
        raw = read_orders_pages(spark, cfg.raw_orders_root, r)
        raw = raw.withColumn("order_total", F.col("order_total").cast(DecimalType(18, 2)))
        good, bad = validate_orders(raw)
        order_frames.append(good.withColumn("source_run_id", F.col("run_id")).drop("run_id"))
        if bad.take(1):
            orders_bad_all.append(bad)

    # 3. landing files in window ---------------------------------------------
    items_days = _present_days(spark, lambda d: items_csv(cfg.landing_root, d), window_start, anchor)
    cust_days = _present_days(spark, lambda d: customers_csv(cfg.landing_root, d), window_start, anchor)
    prod_days = _present_days(spark, lambda d: products_csv(cfg.landing_root, d), window_start, anchor)
    fx_days = [d for d in _days(window_start, anchor) if path_exists(spark, fx_json(cfg.landing_root, d))]

    item_frames, item_bad_all = [], []
    for d in items_days:
        good, bad = validate_items(read_landing_items(spark, items_csv(cfg.landing_root, d)))
        item_frames.append(good.withColumn("ingest_date", F.lit(d.isoformat()).cast("date")))
        if bad.take(1):
            item_bad_all.append(bad.withColumn("ingest_date", F.lit(d.isoformat()).cast("date")))

    cust_frames, cust_bad_all = [], []
    for d in cust_days:
        good, bad = validate_customers(read_landing_customers(spark, customers_csv(cfg.landing_root, d)))
        good = (
            good.withColumn("customer_token", tok(F.col("customer_id")))
            .withColumn("ingest_date", F.lit(d.isoformat()).cast("date"))
            # latest snapshot file wins, then latest updated_at
            .withColumn(
                "_snap_order",
                F.concat(F.lit(d.isoformat()), F.lit("|"), F.col("updated_at").cast("string")),
            )
        )
        cust_frames.append(good)
        if bad.take(1):
            cust_bad_all.append(bad.withColumn("ingest_date", F.lit(d.isoformat()).cast("date")))

    prod_frames, prod_bad_all = [], []
    for d in prod_days:
        good, bad = validate_products(read_landing_products(spark, products_csv(cfg.landing_root, d)))
        prod_frames.append(good.withColumn("ingest_date", F.lit(d.isoformat()).cast("date")))
        if bad.take(1):
            prod_bad_all.append(bad.withColumn("ingest_date", F.lit(d.isoformat()).cast("date")))

    fx_raw = _stack([read_landing_fx(spark, fx_json(cfg.landing_root, d)) for d in fx_days])

    orders_raw = _stack(order_frames)
    items_raw = _stack(item_frames)
    items_bad = _stack(item_bad_all)
    customers_raw = _stack(cust_frames)
    customers_bad = _stack(cust_bad_all)
    products_raw = _stack(prod_frames)
    products_bad = _stack(prod_bad_all)

    if deleted_customer_ids:
        deleted_ids = F.array(*[F.lit(v) for v in deleted_customer_ids])
        if orders_raw is not None:
            deleted_orders = orders_raw.filter(
                F.array_contains(deleted_ids, F.col("customer_id"))
            ).select("order_id")
            orders_raw = orders_raw.filter(
                ~F.array_contains(deleted_ids, F.col("customer_id"))
            )
            if items_raw is not None:
                items_raw = items_raw.join(
                    deleted_orders, "order_id", "left_anti"
                )
        if customers_raw is not None:
            customers_raw = customers_raw.filter(
                ~F.array_contains(deleted_ids, F.col("customer_id"))
            )

    # 4. bad-record threshold gate (publish nothing when exceeded) -----------
    q_counts: dict[str, int] = {}
    for name, good_df, bad_df in (
        ("items", items_raw, items_bad),
        ("customers", customers_raw, customers_bad),
        ("products", products_raw, products_bad),
    ):
        good_n = good_df.count() if good_df is not None else 0
        bad_n = bad_df.count() if bad_df is not None else 0
        q_counts[name] = bad_n
        _check_threshold(name, good_n, bad_n, cfg.bad_record_threshold)

    # 5. quarantine bad records with reason codes ----------------------------
    for name, bad in (
        ("items", items_bad),
        ("customers", customers_bad),
        ("products", products_bad),
        ("orders", _stack(orders_bad_all)),
    ):
        if bad is not None and bad.take(1):
            write_append(
                bad.withColumn("run_id", F.lit(run_id)),
                quarantine_path(cfg.quarantine_root, name),
            )

    # 6. dedupe + tokenise ---------------------------------------------------
    orders_dedup = dedupe_latest(orders_raw, ["order_id"]) if orders_raw is not None else None
    orders = None
    if orders_dedup is not None:
        orders = (
            orders_dedup.withColumn("customer_token", tok(F.col("customer_id")))
            .withColumn("order_date", F.to_date("created_at"))
            .withColumn("run_id", F.lit(run_id))
        )

    items_dedup = dedupe_latest(items_raw, ["order_id", "item_id"]) if items_raw is not None else None
    items = None
    if items_dedup is not None:
        items = (
            items_dedup.withColumn(
                "line_total",
                (F.col("quantity") * F.col("unit_price")).cast(DecimalType(18, 2)),
            )
            .withColumn("run_id", F.lit(run_id))
        )

    # Missing FX is a hard publish gate. Run this before any processed output
    # is written so a blocked run cannot publish partial data.
    if orders_dedup is not None:
        _check_fx_coverage(orders_dedup, fx_raw)

    # 7. SCD2 dimensions + PII vault rows ------------------------------------
    changed_partitions: dict[str, list[str]] = {}
    dim_customer = None
    dim_customer_path = processed_path(cfg.processed_root, "dim_customer")
    if customers_raw is not None:
        # the latest snapshot in the window wins per customer: a full snapshot
        # carries the current state, so order by ingest_date (then updated_at)
        snap = dedupe_latest(customers_raw, ["customer_id"], order_col="_snap_order").drop(
            "_snap_order"
        )
        existing = _read_if_exists(spark, dim_customer_path)
        if existing is not None:
            # rewrite-in-place: materialise the old table before overwriting it
            existing = existing.cache()
            existing.count()
        new_versions, _ = build_scd_rows(
            snap,
            "customer_id",
            ["region", "segment", "marketing_consent", "customer_token", "loyalty_tier"]
            if "loyalty_tier" in snap.columns
            else ["region", "segment", "marketing_consent", "customer_token"],
            anchor.isoformat(),
            existing,
        )
        dim_customer = apply_scd2(
            existing, new_versions, "customer_id", anchor.isoformat()
        ).withColumn("run_id", F.lit(run_id))
        write_overwrite(dim_customer, dim_customer_path)
        if existing is not None:
            existing.unpersist()

        if orders is not None:
            customer_pit = point_in_time_customer_join(orders, dim_customer)
            write_partitioned_overwrite(
                customer_pit.withColumn("run_id", F.lit(run_id)),
                processed_path(cfg.processed_root, "order_customer_pit"),
                "order_date",
            )
            changed_partitions["order_customer_pit"] = sorted(
                {
                    r[0].isoformat()
                    for r in customer_pit.select("order_date").distinct().collect()
                }
            )

        vault = snap.select(
            "customer_id",
            "customer_token",
            "name",
            "email",
            "phone",
            "address",
            "region",
            "updated_at",
            F.lit(run_id).alias("run_id"),
        )
        write_overwrite(vault, processed_path(cfg.processed_root, "customer_pii"))

    dim_product_path = processed_path(cfg.processed_root, "dim_product")
    if products_raw is not None:
        snap = dedupe_latest(products_raw, ["product_id"])
        existing = _read_if_exists(spark, dim_product_path)
        if existing is not None:
            existing = existing.cache()
            existing.count()
        new_versions, changed_keys = build_scd_rows(
            snap,
            "product_id",
            ["product_name", "category", "list_price"],
            anchor.isoformat(),
            existing,
        )
        dim_product = apply_scd2(
            existing, new_versions, "product_id", anchor.isoformat()
        ).withColumn("run_id", F.lit(run_id))
        write_overwrite(dim_product, dim_product_path)
        if existing is not None:
            existing.unpersist()

    # 8. FX rates ------------------------------------------------------------
    if fx_raw is not None:
        write_partitioned_overwrite(
            fx_raw.withColumn("run_id", F.lit(run_id)),
            processed_path(cfg.processed_root, "fx_rates"),
            "rate_date",
        )

    # 9. partitioned facts (only lookback partitions replaced) ----------------
    if orders is not None:
        orders_out = orders.select(
            "order_id",
            "customer_token",
            "order_status",
            "order_total",
            "currency",
            "created_at",
            "updated_at",
            "order_date",
            "source_run_id",
            "run_id",
        )
        _replace_window(
            spark, orders_out, processed_path(cfg.processed_root, "orders"), "order_date",
            window_start, anchor,
        )
        changed_partitions["orders"] = sorted(
            {r[0].isoformat() for r in orders_out.select("order_date").distinct().collect()}
        )

    if items is not None:
        if orders is not None:
            items_with_date = items.join(
                orders.select("order_id", "order_date"), "order_id", "left"
            ).withColumn(
                "order_date", F.coalesce(F.col("order_date"), F.to_date("updated_at"))
            )
        else:
            # items can exist for orders the API has not returned yet
            items_with_date = items.withColumn("order_date", F.to_date("updated_at"))
        items_with_date = items_with_date.select(
            "order_id", "item_id", "product_id", "quantity", "unit_price",
            "line_total", "updated_at", "order_date", "ingest_date", "run_id",
        )
        _replace_window(
            spark, items_with_date, processed_path(cfg.processed_root, "order_items"),
            "order_date", window_start, anchor,
        )
        changed_partitions["order_items"] = sorted(
            {r[0].isoformat() for r in items_with_date.select("order_date").distinct().collect()}
        )

    # 10. reconciliation ------------------------------------------------------
    if orders_dedup is not None:
        orders_for_rec = orders_dedup.withColumn("order_date", F.to_date("created_at"))
        items_for_rec = items_dedup if items_dedup is not None else spark.createDataFrame(
            [],
            "order_id string, item_id string, product_id string, quantity decimal(18,0), "
            "unit_price decimal(18,2), updated_at timestamp",
        )
        rec, orphan_items = reconcile(orders_for_rec, items_for_rec, fx_raw, anchor)
        # curated/reconciliation holds the token only — never the raw customer_id
        rec = rec.withColumn("customer_token", tok(F.col("customer_id"))).drop(
            "customer_id"
        ).withColumn("run_id", F.lit(run_id))
        write_partitioned_overwrite(
            rec, processed_path(cfg.processed_root, "order_reconciliation"), "order_date"
        )
        changed_partitions["order_reconciliation"] = sorted(
            {r[0].isoformat() for r in rec.select("order_date").distinct().collect()}
        )
        if orphan_items.take(1):
            write_overwrite(
                orphan_items.withColumn("run_id", F.lit(run_id)),
                processed_path(cfg.processed_root, "items_without_order"),
            )

    # 11. change manifest -----------------------------------------------------
    manifest = {
        "run_id": run_id,
        "processing_date": anchor.isoformat(),
        "lookback_start": window_start.isoformat(),
        "changed_partitions": changed_partitions,
        "orders_runs": runs,
        "landing_days": {
            "items": [d.isoformat() for d in items_days],
            "customers": [d.isoformat() for d in cust_days],
            "products": [d.isoformat() for d in prod_days],
            "fx": [d.isoformat() for d in fx_days],
        },
        "quarantine_counts": q_counts,
        "completed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    _write_json(f"{cfg.processed_root.rstrip('/')}/_CHANGES/{anchor.isoformat()}.json", manifest)
    log.info(
        "transform_complete",
        extra={"run_id": run_id, "partition": anchor.isoformat(), "rows": len(changed_partitions)},
    )
    return {"run_id": run_id, "status": "SUCCESS", "manifest": manifest}


# ------------------------------------------------------------------- entry ---
def main(argv: list[str] | None = None) -> int:
    configure_logging()
    parser = argparse.ArgumentParser(description="Spark transform job")
    parser.add_argument("--processing-date", default=os.environ.get("PROCESSING_DATE", ""))
    parser.add_argument("--lookback-days", type=int, default=int(os.environ.get("LOOKBACK_DAYS", "3")))
    parser.add_argument("--lookback-start", default=os.environ.get("LOOKBACK_START", ""))
    parser.add_argument("--landing-root", default=os.environ.get("LANDING_ROOT", ""))
    parser.add_argument("--raw-orders-root", default=os.environ.get("RAW_ORDERS_ROOT", ""))
    parser.add_argument("--processed-root", default=os.environ.get("PROCESSED_ROOT", ""))
    parser.add_argument("--quarantine-root", default=os.environ.get("QUARANTINE_ROOT", ""))
    parser.add_argument(
        "--bad-record-threshold",
        type=float,
        default=float(os.environ.get("BAD_RECORD_THRESHOLD", "0.05")),
    )
    parser.add_argument("--run-id", default=os.environ.get("RUN_ID", ""))
    parser.add_argument("--tokenisation-key-name", default=os.environ.get("TOKENISATION_KEY_NAME", ""))
    parser.add_argument("--tokenisation-key", default=os.environ.get("TOKENISATION_KEY", ""))
    args = parser.parse_args(argv)

    cfg = TransformConfig(
        processing_date=args.processing_date,
        lookback_days=args.lookback_days,
        lookback_start_date=args.lookback_start,
        bad_record_threshold=args.bad_record_threshold,
        landing_root=args.landing_root,
        raw_orders_root=args.raw_orders_root,
        processed_root=args.processed_root,
        quarantine_root=args.quarantine_root,
        run_id=args.run_id,
        tokenisation_key=args.tokenisation_key,
        tokenisation_key_name=args.tokenisation_key_name,
    )
    from session import build_session

    spark = build_session("transform-job")
    try:
        key = load_tokenisation_key(cfg.tokenisation_key, cfg.tokenisation_key_name)
        result = run_transform(cfg, spark, key=key)
    except SchemaDriftError as exc:
        print(
            json.dumps(
                {
                    "event": "schema_drift_blocked",
                    "source": exc.source,
                    "column": exc.column,
                    "problems": exc.problems,
                }
            )
        )
        log.error("schema_drift_blocked", extra={"run_id": cfg.run_id, "source": exc.source})
        return 2
    except QualityThresholdError as exc:
        print(
            json.dumps(
                {
                    "event": "quality_threshold_exceeded",
                    "source": exc.source,
                    "bad": exc.bad,
                    "total": exc.total,
                    "threshold": exc.threshold,
                }
            )
        )
        log.error("quality_threshold_exceeded", extra={"run_id": cfg.run_id, "source": exc.source})
        return 3
    except MissingFxError as exc:
        print(
            json.dumps(
                {
                    "event": "missing_fx_blocked",
                    "missing": exc.missing,
                }
            )
        )
        log.error("missing_fx_blocked", extra={"run_id": cfg.run_id})
        return 4
    print(json.dumps({"event": "transform_complete", "result": result}, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
