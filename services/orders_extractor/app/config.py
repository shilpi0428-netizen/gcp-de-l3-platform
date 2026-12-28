"""Configuration for orders-extractor (env-driven, no secrets in code)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return default if raw is None or raw == "" else int(raw)


def _float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return default if raw is None or raw == "" else float(raw)


@dataclass(frozen=True)
class ExtractorConfig:
    api_base_url: str = "http://localhost:8081"
    api_token: str = "local-token"
    api_token_secret: str = ""
    project_id: str = "local-project"
    raw_bucket: str = "local-raw"
    raw_prefix: str = "raw/orders"
    state_bucket: str = "local-state"
    local_root: str = ""
    window_hours: int = 1
    page_size: int = 500
    max_attempts: int = 8
    base_backoff_seconds: float = 1.0
    max_backoff_seconds: float = 60.0
    max_retry_after_seconds: float = 300.0
    request_timeout_seconds: float = 90.0
    client_rate_limit_rps: float = 4.5
    resume: bool = True
    max_pages: int = 0
    simulate_kill_after_page: int = 0

    @classmethod
    def from_env(cls) -> "ExtractorConfig":
        return cls(
            api_base_url=os.environ.get("ORDERS_API_URL", "http://localhost:8081"),
            api_token=os.environ.get("ORDERS_API_TOKEN", "local-token"),
            api_token_secret=os.environ.get("ORDERS_API_TOKEN_SECRET", ""),
            project_id=os.environ.get("PROJECT_ID", "local-project"),
            raw_bucket=os.environ.get("ORDERS_RAW_BUCKET", "local-raw"),
            raw_prefix=os.environ.get("ORDERS_RAW_PREFIX", "raw/orders"),
            state_bucket=os.environ.get("EXTRACTOR_STATE_BUCKET", "local-state"),
            local_root=os.environ.get("LOCAL_ROOT", ""),
            window_hours=_int("EXTRACT_WINDOW_HOURS", 1),
            page_size=_int("PAGE_SIZE", 500),
            max_attempts=_int("MAX_ATTEMPTS", 8),
            base_backoff_seconds=_float("BASE_BACKOFF_SECONDS", 1.0),
            max_backoff_seconds=_float("MAX_BACKOFF_SECONDS", 60.0),
            max_retry_after_seconds=_float("MAX_RETRY_AFTER_SECONDS", 300.0),
            request_timeout_seconds=_float("REQUEST_TIMEOUT_SECONDS", 90.0),
            client_rate_limit_rps=_float("CLIENT_RATE_LIMIT_RPS", 4.5),
            resume=os.environ.get("RESUME", "true").lower() in {"1", "true", "yes"},
            max_pages=_int("MAX_PAGES", 0),
            simulate_kill_after_page=_int("SIMULATE_KILL_AFTER_PAGE", 0),
        )


def get_config() -> ExtractorConfig:
    return ExtractorConfig.from_env()


def logical_window(
    logical_date: datetime, window_hours: int
) -> tuple[datetime, datetime]:
    """Derive the extraction window from the Airflow logical date.

    Window is ``[logical_date, logical_date + window_hours)``.  Never derived
    from wall-clock time, so backfills and reruns are deterministic.
    """
    if logical_date.tzinfo is None:
        logical_date = logical_date.replace(tzinfo=timezone.utc)
    logical_date = logical_date.astimezone(timezone.utc)
    return logical_date, logical_date + timedelta(hours=window_hours)


def fmt_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
