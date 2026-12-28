"""Shared constants, schemas, config and PII helpers for the Spark jobs.

Everything the transformation jobs need that is not GCP-specific lives here so
the jobs run against a local Spark session in tests and against Dataproc
Serverless in production (same code, different roots).
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import sys
from dataclasses import dataclass
from datetime import date, datetime, timezone

from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

# ----------------------------------------------------------------- schema ----
# Strings for CSV-borne columns (so malformed values surface as cast failures
# to the validator instead of being silently nulled by the reader); timestamps
# are parsed explicitly after validation.
ORDER_ITEM_SCHEMA = StructType(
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

CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address", StringType(), True),
        StructField("region", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("marketing_consent", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

PRODUCT_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("list_price", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

# Extract-only (a JSON catalog row) — never shared across a transform contract.
ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("order_total", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)

FX_SCHEMA = StructType(
    [
        StructField("base", StringType(), True),
        StructField("date", StringType(), True),
        StructField("rates", StringType(), True),
    ]
)

# -------------------------------------------------------------------- enums --
ORDER_STATUSES = ("placed", "completed", "cancelled", "refunded")
CURRENCIES = ("USD", "EUR", "GBP", "INR")
REGIONS = ("US", "EU", "UK", "IN")
SEGMENTS = ("retail", "loyalty", "vip", "new")
CONSENT_VALUES = ("Y", "N")

# Schema-drift contract (brief §3.2 / §5.1).
#   * a column in BREAKING_COLUMNS present in the header  → blocked
#   * a column in REQUIRED_COLUMNS absent from the header → blocked
#   * any other new column (e.g. loyalty_tier)            → additive, allowed
BREAKING_COLUMNS: dict[str, set[str]] = {
    "items": {"price"},  # unit_price -> price rename is a breaking change
    "customers": set(),
    "products": set(),
    "orders": set(),
}

REQUIRED_COLUMNS: dict[str, set[str]] = {
    "items": {"order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"},
    "customers": {
        "customer_id",
        "name",
        "email",
        "phone",
        "address",
        "region",
        "segment",
        "marketing_consent",
        "updated_at",
    },
    "products": {"product_id", "product_name", "category", "list_price", "updated_at"},
}

OPTIONAL_COLUMNS: dict[str, set[str]] = {
    "customers": {"loyalty_tier"},
}


# ---------------------------------------------------------------- logging ----
class _JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        for attr in ("run_id", "source", "partition", "rows"):
            value = getattr(record, attr, None)
            if value is not None:
                payload[attr] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: int = logging.INFO) -> logging.Logger:
    root = logging.getLogger()
    root.setLevel(level)
    if not root.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(_JsonLogFormatter())
        root.addHandler(handler)
    return logging.getLogger("spark")


# ------------------------------------------------------------- tokenisation --
def load_tokenisation_key(key: str = "", secret_name: str = "") -> bytes:
    """Return the HMAC key for PII tokenisation (key never logged/committed).

    Precedence: explicit key (tests/local) → Secret Manager (production) →
    well-known local dev key.
    """
    if key:
        return key.encode("utf-8")
    if secret_name:
        try:
            from google.cloud import secretmanager

            client = secretmanager.SecretManagerServiceClient()
            response = client.access_secret_version(name=f"{secret_name}/versions/latest")
            return response.payload.data
        except Exception:  # pragma: no cover - depends on live GCP
            raise RuntimeError(f"unable to read tokenisation key from {secret_name}")
    return b"local-dev-tokenisation-key"


def tokenise(value: str, key: bytes) -> str:
    """Stable, keyed customer token: HMAC-SHA256, never a plain hash."""
    if value is None:
        return None
    digest = hmac.new(key, str(value).encode("utf-8"), hashlib.sha256).digest()
    return "ct_" + base64.b32encode(digest).decode("ascii").rstrip("=").lower()[:32]


# ------------------------------------------------------------ misc helpers ---
def normalise_ts(column: str):
    """Parse ISO-8601 (``2026-12-01T10:00:00Z``) or ``YYYY-MM-DD HH:MM:SS``."""
    from pyspark.sql import functions as F

    text = F.col(column).cast("string")
    return F.coalesce(F.to_timestamp(text), F.to_timestamp(text, "yyyy-MM-dd HH:mm:ss"))


def iso(d: date) -> str:
    return d.isoformat()


def gcs_write_text(path: str, text: str) -> None:
    """Write a small text object to ``gs://bucket/key`` with the GCS client."""
    from google.cloud import storage

    assert path.startswith("gs://"), path
    bucket_name, _, key = path[5:].partition("/")
    storage.Client().bucket(bucket_name).blob(key).upload_from_string(text)
