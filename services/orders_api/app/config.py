"""Runtime configuration for orders-api (env-driven; chaos knobs configurable)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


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
class ChaosConfig:
    """Configurable failure injection; every knob is a rate in [0, 1]."""

    enabled: bool = True
    rate_limit_rate: float = 0.10  # 429 on ~10% of calls
    hard_rate_limit_rps: float = 5.0  # hard limit of 5 rps per token
    server_error_rate: float = 0.03  # 500/503 on ~3% of calls
    slow_rate: float = 0.02  # occasional slow responses
    slow_seconds: float = 35.0  # "longer than 30 seconds"
    duplicate_page_rate: float = 0.10  # same record on consecutive pages
    seed: int = 20261201
    retry_after_seconds: int = 2


@dataclass(frozen=True)
class Settings:
    project_id: str = field(
        default_factory=lambda: os.environ.get("PROJECT_ID", "local-project")
    )
    port: int = field(default_factory=lambda: _int("PORT", 8080))
    auth_token: str = field(
        default_factory=lambda: os.environ.get("ORDERS_API_TOKEN", "local-token")
    )
    secret_resource: str = field(
        default_factory=lambda: os.environ.get("ORDERS_API_SECRET", "")
    )
    dataset_path: str = field(
        default_factory=lambda: os.environ.get("ORDERS_DATASET_PATH", "")
    )
    dataset_bucket: str = field(
        default_factory=lambda: os.environ.get("ORDERS_DATASET_BUCKET", "")
    )
    mutation_interval_seconds: float = field(
        default_factory=lambda: _float("MUTATION_INTERVAL_SECONDS", 5.0)
    )
    mutation_batch_size: int = field(
        default_factory=lambda: _int("MUTATION_BATCH_SIZE", 25)
    )
    create_batch_size: int = field(
        default_factory=lambda: _int("CREATE_BATCH_SIZE", 25)
    )
    chaos: ChaosConfig = field(
        default_factory=lambda: ChaosConfig(
            enabled=_bool("CHAOS_ENABLED", True),
            rate_limit_rate=_float("CHAOS_RATE_LIMIT_RATE", 0.10),
            hard_rate_limit_rps=_float("CHAOS_HARD_RATE_LIMIT_RPS", 5.0),
            server_error_rate=_float("CHAOS_SERVER_ERROR_RATE", 0.03),
            slow_rate=_float("CHAOS_SLOW_RATE", 0.02),
            slow_seconds=_float("CHAOS_SLOW_SECONDS", 35.0),
            duplicate_page_rate=_float("CHAOS_DUPLICATE_PAGE_RATE", 0.10),
            seed=_int("CHAOS_SEED", 20261201),
            retry_after_seconds=_int("CHAOS_RETRY_AFTER_SECONDS", 2),
        )
    )


def get_settings() -> Settings:
    """Re-read the environment so tests can monkeypatch it."""
    return Settings()
