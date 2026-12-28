"""Entrypoint for the orders-extractor Cloud Run job."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timedelta, timezone

from .config import get_config
from .extractor import OrdersExtractor


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "severity": record.levelname,
            "message": record.getMessage(),
            "logger": record.name,
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        for attr in ("run_id", "attempt", "delay_s", "error", "pages", "records"):
            value = getattr(record, attr, None)
            if value is not None:
                payload[attr] = value
        return json.dumps(payload)


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(logging.INFO)


def parse_logical_date(value: str | None) -> datetime:
    if not value:
        now = datetime.now(timezone.utc)
        return now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def main(argv: list[str] | None = None) -> int:
    _configure_logging()
    parser = argparse.ArgumentParser(description="Extract orders for a logical window")
    parser.add_argument(
        "--logical-date", default=None, help="ISO timestamp (UTC); window starts here"
    )
    parser.add_argument("--window-hours", type=int, default=None)
    parser.add_argument(
        "--backfill-days",
        type=int,
        default=0,
        help="Run hourly windows for the last N days",
    )
    args = parser.parse_args(argv)

    cfg = get_config()
    extractor = OrdersExtractor(cfg)
    logical = parse_logical_date(args.logical_date)

    if args.backfill_days:
        now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        cursor = now - timedelta(days=args.backfill_days)
        windows: list[datetime] = []
        while cursor < now:
            windows.append(cursor)
            cursor += timedelta(hours=cfg.window_hours)
    else:
        windows = [logical]

    failed = False
    for window_start in windows:
        result = extractor.run(window_start, args.window_hours)
        print(
            json.dumps(
                {
                    "event": "extraction_result",
                    "run_id": result.run_id,
                    "status": result.status,
                    "pages": result.pages,
                    "records": result.records,
                    "duplicates_removed": result.duplicates_removed,
                    "manifest": result.manifest_uri,
                    "checksum": result.manifest_checksum,
                    "resumed_from": result.resumed_from,
                    "retries": result.retries,
                    "error": result.error,
                }
            )
        )
        if result.status != "SUCCESS":
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
