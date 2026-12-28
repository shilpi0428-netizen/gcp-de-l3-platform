"""Unit tests for file-generator: atomic writes, markers, chaos, drift."""

from __future__ import annotations

import csv
import hashlib
import json
from datetime import date

from app.config import FileGeneratorConfig
from app.generator import Generators, LandingSink, run_file_generator


def _cfg(tmp_path, **kwargs) -> FileGeneratorConfig:
    defaults = dict(
        customer_count=200,
        product_count=50,
        seed=42,
        late_file_probability=0.0,
        corrected_file_probability=0.0,
        malformed_rate=0.0005,
        fx_missing_probability=0.0,
        local_output_dir=str(tmp_path),
        landing_prefix="landing",
    )
    defaults.update(kwargs)
    return FileGeneratorConfig(**defaults)


def test_atomic_write_and_success_marker(tmp_path):
    cfg = _cfg(tmp_path)
    sink = LandingSink(cfg)
    ref, marker = sink.write_csv(
        "items/items.csv", ["a", "b"], [["1", "2"], ["3", "4"]]
    )
    csv_path = tmp_path / ref.path
    marker_path = tmp_path / marker
    assert csv_path.exists() and marker_path.exists()
    assert not (tmp_path / (ref.path + ".tmp")).exists()
    assert not (tmp_path / (marker + ".tmp")).exists()
    payload = json.loads(marker_path.read_text())
    assert payload["row_count"] == 2
    data = csv_path.read_bytes()
    assert payload["checksum"] == f"sha256:{hashlib.sha256(data).hexdigest()}"
    assert payload["bytes"] == len(data)


def test_run_generates_all_daily_files(tmp_path):
    sunday = date(2026, 12, 6)
    cfg = _cfg(tmp_path)
    files = run_file_generator(cfg, sunday, quiet=True)
    names = " ".join(files)
    assert "items/items_2026-12-06.csv" in names
    assert "customers/customers_2026-12-06.csv" in names
    assert "products/products_2026-12-06.csv" in names
    assert "fx/fx_2026-12-06.json" in names
    assert files[1].endswith("_SUCCESS")


def test_products_only_on_sunday(tmp_path):
    cfg = _cfg(tmp_path)
    files = run_file_generator(cfg, date(2026, 12, 1), quiet=True)
    assert not any("products/products_" in f for f in files)


def test_customers_snapshot_schema(tmp_path):
    cfg = _cfg(tmp_path, customer_count=50)
    run_file_generator(cfg, date(2026, 12, 1), quiet=True)
    path = tmp_path / "landing/customers/customers_2026-12-01.csv"
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        rows = list(reader)
    assert header == [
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
    assert len(rows) <= 50
    assert all(r[7] in ("Y", "N") for r in rows)
    assert any("@" in r[2] for r in rows)
    assert all(r[0].startswith("CUST-") for r in rows)


def test_additive_drift_adds_loyalty_tier(tmp_path):
    cfg = _cfg(tmp_path, additive_drift=True, customer_count=20)
    run_file_generator(cfg, date(2026, 12, 1), quiet=True)
    header = next(
        csv.reader(
            open(
                tmp_path / "landing/customers/customers_2026-12-01.csv",
                newline="",
                encoding="utf-8",
            )
        )
    )
    assert header[-1] == "loyalty_tier"


def test_breaking_drift_renames_unit_price(tmp_path):
    cfg = _cfg(tmp_path, breaking_drift=True)
    run_file_generator(cfg, date(2026, 12, 1), quiet=True)
    header = next(
        csv.reader(
            open(
                tmp_path / "landing/items/items_2026-12-01.csv",
                newline="",
                encoding="utf-8",
            )
        )
    )
    assert "price" in header and "unit_price" not in header


def test_late_and_corrected_files(tmp_path):
    cfg = _cfg(tmp_path, late_file_probability=1.0, corrected_file_probability=1.0)
    day = date(2026, 12, 10)
    files = run_file_generator(cfg, day, quiet=True)
    for lookback in range(1, 8):
        corr = date.fromordinal(day.toordinal() - lookback)
        assert any(f.endswith(f"items/items_{corr.isoformat()}.csv") for f in files)
    marker = json.loads(
        (tmp_path / "landing/items/items_2026-12-10.csv._SUCCESS").read_text()
    )
    assert marker["late"] is True and marker["drift"] == "none"
    corrected = json.loads(
        (tmp_path / "landing/items/items_2026-12-09.csv._SUCCESS").read_text()
    )
    assert corrected.get("corrected") is True


def test_malformed_rows_injected(tmp_path):
    cfg = _cfg(tmp_path, malformed_rate=0.05, product_count=20)
    run_file_generator(cfg, date(2026, 12, 1), quiet=True)
    rows = list(
        csv.reader(
            open(
                tmp_path / "landing/items/items_2026-12-01.csv",
                newline="",
                encoding="utf-8",
            )
        )
    )[1:]
    bad = [r for r in rows if len(r) != 6 or not r[3].isdigit() or '"' in r[1]]
    assert len(bad) >= len(rows) * 0.03


def test_missing_fx_day(tmp_path):
    cfg = _cfg(tmp_path, fx_missing_probability=1.0)
    files = run_file_generator(cfg, date(2026, 12, 3), quiet=True)
    assert not any("fx/fx_" in f for f in files)


def test_customer_marketplace_distribution():
    gen = Generators(_cfg("/tmp/unused", customer_count=1000, seed=1))
    customers = gen.customers()
    assert len(customers) == 1000
    assert all(c["customer_id"].startswith("CUST-") for c in customers)
