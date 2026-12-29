"""Synthetic file-drop generator (brief §3.2).

Writes atomic CSV/JSON files to a landing bucket (or a local directory) with a
``_SUCCESS`` marker holding row count and SHA-256 checksum.  Chaos: late files,
corrected D-1..D-7 files, malformed rows, missing FX days and schema drift on
demand (additive ``loyalty_tier``; breaking ``unit_price`` -> ``price``).
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import random
from dataclasses import dataclass
from typing import Optional
from datetime import date, datetime, time, timedelta, timezone

from faker import Faker

from .config import FileGeneratorConfig, get_config

MARKETPLACE_CUSTOMERS = 5
MARKETPLACE_SHARE = 0.05
REGIONS = ("US", "EU", "UK", "IN")
SEGMENTS = ("retail", "loyalty", "vip", "new")
NEW_CUSTOMER_RATE = 0.02  # customers that appear in orders before a snapshot


def as_of_date(cfg: FileGeneratorConfig) -> date:
    return (
        date.fromisoformat(cfg.as_of)
        if cfg.as_of
        else datetime.now(timezone.utc).date()
    )


def sql_ts_at(day: date, seconds_after_midnight: int = 0) -> str:
    dt = datetime.combine(day, time.min, tzinfo=timezone.utc) + timedelta(
        seconds=seconds_after_midnight
    )
    return dt.strftime("%Y-%m-%d %H:%M:%S")


@dataclass
class FileRef:
    name: str
    path: str
    rows: int
    checksum: str


class LandingSink:
    """Writes files atomically to a landing bucket or a local directory."""

    def __init__(self, cfg: FileGeneratorConfig):
        self.cfg = cfg
        self._bucket = None
        self._client = None

    def _gcs(self):
        if self._bucket is None:
            from google.cloud import storage

            self._client = storage.Client(project=self.cfg.project_id)
            self._bucket = self._client.bucket(self.cfg.landing_bucket)
        return self._bucket

    def _full_name(self, object_name: str) -> str:
        prefix = self.cfg.landing_prefix.strip("/")
        return f"{prefix}/{object_name}" if prefix else object_name

    def write_bytes(self, object_name: str, data: bytes, content_type: Optional[str] = None) -> str:
        full = self._full_name(object_name)
        if self.cfg.local_output_dir:
            target = os.path.join(self.cfg.local_output_dir, full)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            tmp = target + ".tmp"
            with open(tmp, "wb") as fh:
                fh.write(data)
            os.replace(tmp, target)
            return full
        bucket = self._gcs()
        tmp_blob = bucket.blob(full + ".tmp")
        tmp_blob.upload_from_string(data, content_type=content_type or "application/octet-stream")
        # Copy to the final name only once the whole body is uploaded, so
        # readers never observe a partial object.
        bucket.copy_blob(tmp_blob, bucket, new_name=full)
        tmp_blob.delete()
        return full

    def write_csv(
        self,
        object_name: str,
        header: list[str],
        rows,
        marker_extra: dict | None = None,
    ):
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
        writer.writerow(header)
        count = 0
        for row in rows:
            writer.writerow(row)
            count += 1
        data = buf.getvalue().encode("utf-8")
        checksum = hashlib.sha256(data).hexdigest()
        path = self.write_bytes(object_name, data, content_type="text/csv; charset=utf-8")
        marker = {
            "path": path,
            "row_count": count,
            "checksum": f"sha256:{checksum}",
            "bytes": len(data),
            **(marker_extra or {}),
        }
        marker_path = self.write_bytes(
            f"{object_name}._SUCCESS",
            json.dumps(marker, sort_keys=True).encode("utf-8"),
            content_type="application/json; charset=utf-8",
        )
        return FileRef(object_name, path, count, checksum), marker_path

    def write_json(self, object_name: str, payload: dict) -> tuple[FileRef, str]:
        data = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
        checksum = hashlib.sha256(data).hexdigest()
        path = self.write_bytes(object_name, data, content_type="application/json; charset=utf-8")
        marker = {
            "path": path,
            "row_count": len(payload),
            "checksum": f"sha256:{checksum}",
            "bytes": len(data),
        }
        marker_path = self.write_bytes(
            f"{object_name}._SUCCESS",
            json.dumps(marker, sort_keys=True).encode("utf-8"),
            content_type="application/json; charset=utf-8",
        )
        return (
            FileRef(object_name, path, len(payload), checksum),
            marker_path,
        )


class Generators:
    def __init__(self, cfg: FileGeneratorConfig):
        self.cfg = cfg
        self._customers: list[dict] | None = None
        self._products: list[dict] | None = None

    # ---------------------------------------------------------------- customers
    def customers(self) -> list[dict]:
        if self._customers is not None:
            return self._customers
        rng = random.Random(self.cfg.seed)
        fake = Faker()
        fake.seed_instance(self.cfg.seed)
        out = []
        for i in range(1, self.cfg.customer_count + 1):
            out.append(
                {
                    "customer_id": f"CUST-{i:06d}",
                    "name": fake.name(),
                    "email": fake.email(),
                    "phone": fake.phone_number(),
                    "address": fake.address().replace("\n", ", "),
                    "region": rng.choice(REGIONS),
                    "segment": rng.choice(SEGMENTS),
                    "marketing_consent": "Y" if rng.random() < 0.7 else "N",
                }
            )
        self._customers = out
        return out

    def customers_snapshot_for(self, day: date) -> list[dict]:
        """Full snapshot for ``day``: 0.5% daily drift, 2% hidden (late arrival)."""
        rng = random.Random(self.cfg.seed + day.toordinal())
        rows = [dict(r) for r in self.customers()]
        changes = max(1, int(len(rows) * self.cfg.consent_change_rate))
        for row in rng.sample(rows, changes):
            if rng.random() < 0.5:
                row["marketing_consent"] = (
                    "N" if row["marketing_consent"] == "Y" else "Y"
                )
            else:
                row["region"] = rng.choice(REGIONS)
        hidden = {
            r["customer_id"]
            for r in rng.sample(rows, max(1, int(len(rows) * NEW_CUSTOMER_RATE)))
        }
        for row in rows:
            row["_hidden"] = row["customer_id"] in hidden
            row["updated_at"] = sql_ts_at(day, rng.randrange(0, 86400))
        return rows

    # ---------------------------------------------------------------- products
    def products(self, day: date | None = None) -> list[dict]:
        if self._products is None:
            rng = random.Random(self.cfg.seed + 7)
            self._products = [
                {
                    "product_id": f"P{i:05d}",
                    "product_name": f"Product {i}",
                    "category": rng.choice(
                        ("Home", "Electronics", "Books", "Apparel", "Sports")
                    ),
                    "list_price": round(rng.uniform(5, 750), 2),
                }
                for i in range(1, self.cfg.product_count + 1)
            ]
        rng = random.Random(self.cfg.seed + (day.toordinal() if day else 0))
        rows = [dict(r) for r in self._products]
        for row in rng.sample(rows, max(1, int(len(rows) * 0.01))):
            row["list_price"] = round(row["list_price"] * rng.uniform(0.9, 1.1), 2)
        for row in rows:
            row["updated_at"] = sql_ts_at(day or date.today(), 0)
        return rows

    # ------------------------------------------------------------------- items
    @staticmethod
    def items_header(breaking_drift: bool) -> list[str]:
        if breaking_drift:
            return [
                "order_id",
                "item_id",
                "product_id",
                "quantity",
                "price",
                "updated_at",
            ]
        return [
            "order_id",
            "item_id",
            "product_id",
            "quantity",
            "unit_price",
            "updated_at",
        ]

    @staticmethod
    def apply_drift(rows: list[list[str]], breaking_drift: bool) -> list[list[str]]:
        if not breaking_drift:
            return rows
        return [r[:4] + [r[4], r[5]] if len(r) == 6 else r for r in rows]

    def items_for_day(
        self, day: date, malformed_rate: float | None = None
    ) -> list[list[str]]:
        rate = self.cfg.malformed_rate if malformed_rate is None else malformed_rate
        rng = random.Random(self.cfg.seed + day.toordinal())
        base = day.toordinal() * 1000
        orders = [f"ORD-{base + i:07d}" for i in range(1, 201)]
        products = self.products(day)
        rows: list[list[str]] = []
        for order_id in orders:
            for j in range(self.cfg.items_per_order):
                product = rng.choice(products)
                qty = rng.randint(1, 5)
                unit_price = round(product["list_price"] * rng.uniform(0.95, 1.05), 2)
                rows.append(
                    [
                        order_id,
                        f"ITEM-{j + 1}",
                        product["product_id"],
                        str(qty),
                        f"{unit_price:.2f}",
                        sql_ts_at(day, 10 * 3600 + rng.randrange(0, 3600)),
                    ]
                )
        malformed = max(1, int(len(rows) * rate)) if rate > 0 else 0
        for k in range(malformed):
            kind = k % 3
            if kind == 0:
                rows.append(
                    [
                        orders[k % len(orders)],
                        "ITEM-X",
                        "P00001",
                        "TWO",
                        "9.99",
                        sql_ts_at(day, 3600),
                    ]
                )
            elif kind == 1:
                rows.append([orders[k % len(orders)], "ITEM-Y", "P00001", "1"])
            else:
                rows.append(
                    [
                        orders[k % len(orders)],
                        'ITEM-"Z',
                        "P00001",
                        "1",
                        "9.99",
                        sql_ts_at(day, 3600),
                    ]
                )
        rng.shuffle(rows)
        return rows

    # --------------------------------------------------------------------- fx
    def fx_rates(self, day: date) -> dict:
        return {
            "base": "USD",
            "date": day.isoformat(),
            "rates": {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "INR": 0.012},
        }


def run_file_generator(
    cfg: FileGeneratorConfig,
    target_date: date | None = None,
    sink: LandingSink | None = None,
    quiet: bool = False,
) -> list[str]:
    """Generate the daily file drops for ``target_date``; return landing paths."""
    sink = sink or LandingSink(cfg)
    day = target_date or as_of_date(cfg)
    gen = Generators(cfg)
    rng = random.Random(cfg.seed + day.toordinal())
    written: list[str] = []

    # items (CSV): daily, due 02:00 UTC; may be late and/or corrected.
    late = rng.random() < cfg.late_file_probability
    header = gen.items_header(cfg.breaking_drift)
    items_rows = gen.apply_drift(gen.items_for_day(day), cfg.breaking_drift)
    ref, marker = sink.write_csv(
        f"items/items_{day.isoformat()}.csv",
        header,
        items_rows,
        marker_extra={
            "source": "items",
            "late": late,
            "drift": "breaking" if cfg.breaking_drift else "none",
        },
    )
    written.extend([ref.path, marker])

    # corrected files for D-1 .. D-7 (changed quantities/prices).
    for lookback in range(1, cfg.corrected_lookback_days + 1):
        if rng.random() >= cfg.corrected_file_probability:
            continue
        corr_day = day - timedelta(days=lookback)
        rows = gen.items_for_day(corr_day)
        for row in rng.sample(rows, max(1, len(rows) // 100)):
            if len(row) == 6:
                try:
                    row[3] = str(int(row[3]) + 1)
                    row[4] = f"{float(row[4]) * 1.05:.2f}"
                except ValueError:
                    continue
                row[5] = sql_ts_at(day, 3 * 3600)
        rows = gen.apply_drift(rows, cfg.breaking_drift)
        ref, marker = sink.write_csv(
            f"items/items_{corr_day.isoformat()}.csv",
            header,
            rows,
            marker_extra={
                "source": "items",
                "corrected": True,
                "correction_date": day.isoformat(),
            },
        )
        written.extend([ref.path, marker])

    # customers (CSV full snapshot) daily; additive drift adds loyalty_tier.
    cust_header = [
        "customer_id",
        "name",
        "email",
        "phone",
        "address",
        "region",
        "segment",
        "marketing_consent",
        "updated_at",
    ]
    if cfg.additive_drift:
        cust_header = cust_header + ["loyalty_tier"]
    out_cust: list[list[str]] = []
    for row in gen.customers_snapshot_for(day):
        if row["_hidden"]:
            continue
        values = [
            row["customer_id"],
            row["name"],
            row["email"],
            row["phone"],
            row["address"],
            row["region"],
            row["segment"],
            row["marketing_consent"],
            row["updated_at"],
        ]
        if cfg.additive_drift:
            values.append(rng.choice(["gold", "silver", "bronze"]))
        out_cust.append(values)
    ref, marker = sink.write_csv(
        f"customers/customers_{day.isoformat()}.csv",
        cust_header,
        out_cust,
        marker_extra={
            "source": "customers",
            "drift": "additive" if cfg.additive_drift else "none",
        },
    )
    written.extend([ref.path, marker])

    # products (CSV full snapshot): weekly on Sunday.
    if day.weekday() == 6:
        ref, marker = sink.write_csv(
            f"products/products_{day.isoformat()}.csv",
            ["product_id", "product_name", "category", "list_price", "updated_at"],
            [
                [
                    p["product_id"],
                    p["product_name"],
                    p["category"],
                    f"{p['list_price']:.2f}",
                    p["updated_at"],
                ]
                for p in gen.products(day)
            ],
            marker_extra={"source": "products"},
        )
        written.extend([ref.path, marker])

    # fx rates (JSON) daily; occasionally missing for a day. Include the
    # ``_SUCCESS`` marker so consumers only read complete, checksummed files.
    if rng.random() >= cfg.fx_missing_probability:
        fx_ref, fx_marker = sink.write_json(
            f"fx/fx_{day.isoformat()}.json", gen.fx_rates(day)
        )
        written.extend([fx_ref.path, fx_marker])

    if not quiet:
        print(
            json.dumps(
                {
                    "event": "file_generator_done",
                    "date": day.isoformat(),
                    "files": written,
                }
            )
        )
    return written


def main() -> None:
    cfg = get_config()
    target = date.fromisoformat(
        os.environ.get("TARGET_DATE", cfg.as_of or as_of_date(cfg).isoformat())
    )
    run_file_generator(cfg, target)


if __name__ == "__main__":
    main()
