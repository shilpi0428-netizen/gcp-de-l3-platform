"""Configuration for file-generator (all chaos knobs configurable via env)."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return default if raw is None or raw == "" else int(raw)


def _float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return default if raw is None or raw == "" else float(raw)


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    return (
        default
        if raw is None or raw == ""
        else raw.strip().lower() in {"1", "true", "yes", "on"}
    )


@dataclass(frozen=True)
class FileGeneratorConfig:
    project_id: str = "local-project"
    landing_bucket: str = "local-landing"
    landing_prefix: str = "landing"
    local_output_dir: str = ""
    customer_count: int = 200_000
    product_count: int = 5_000
    items_per_order: int = 2
    seed: int = 42
    late_file_probability: float = 0.30
    late_max_hours: float = 6.0
    corrected_file_probability: float = 0.30
    corrected_lookback_days: int = 7
    malformed_rate: float = 0.0005
    consent_change_rate: float = 0.005
    fx_missing_probability: float = 0.10
    additive_drift: bool = False
    breaking_drift: bool = False
    as_of: str = ""

    @classmethod
    def from_env(cls) -> "FileGeneratorConfig":
        return cls(
            project_id=os.environ.get("PROJECT_ID", "local-project"),
            landing_bucket=os.environ.get("LANDING_BUCKET", "local-landing"),
            landing_prefix=os.environ.get("LANDING_PREFIX", "landing"),
            local_output_dir=os.environ.get("LOCAL_OUTPUT_DIR", ""),
            customer_count=_int("CUSTOMER_COUNT", 200_000),
            product_count=_int("PRODUCT_COUNT", 5_000),
            items_per_order=_int("ITEMS_PER_ORDER", 2),
            seed=_int("SEED", 42),
            late_file_probability=_float("LATE_FILE_PROBABILITY", 0.30),
            late_max_hours=_float("LATE_MAX_HOURS", 6.0),
            corrected_file_probability=_float("CORRECTED_FILE_PROBABILITY", 0.30),
            corrected_lookback_days=_int("CORRECTED_LOOKBACK_DAYS", 7),
            malformed_rate=_float("MALFORMED_RATE", 0.0005),
            consent_change_rate=_float("CONSENT_CHANGE_RATE", 0.005),
            fx_missing_probability=_float("FX_MISSING_PROBABILITY", 0.10),
            additive_drift=_bool("ADDITIVE_DRIFT", False),
            breaking_drift=_bool("BREAKING_DRIFT", False),
            as_of=os.environ.get("AS_OF_DATE", ""),
        )


def get_config() -> FileGeneratorConfig:
    return FileGeneratorConfig.from_env()
