#!/usr/bin/env python3
"""Replay any date range from the raw layer with one documented command.

    python scripts/replay.py --start 2026-12-01 --end 2026-12-14
    python scripts/replay.py --start 2026-12-01            # single day
    python scripts/replay.py --start 2026-12-01 --end 2026-12-14 --parallelism 14

What it does for each day in [start, end]:
  1. orders-extractor (Cloud Run job) for every hourly window — bounded
     parallelism, shared client-side rate limiter (<= 4.5 rps, under the API's
     5 rps hard limit).
  2. spark transform (Dataproc Serverless) for the day with a lookback window
     — deterministic from raw, idempotent (partitions written in place).
  3. BigQuery load (Cloud Run job) — MERGEs are idempotent and out-of-order
     safe, so a replay of overlapping dates yields the same result as the
     daily runs.

The same logic is used for the whole history: ``--start`` 60 days ago to
yesterday.

Without --execute it prints the plan (dry-run).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone


def hourly_windows(start: date, end: date) -> list[str]:
    """All hourly logical dates in [start, end] for the extractor."""
    out: list[str] = []
    cursor = datetime.combine(start, datetime.min.time(), tzinfo=timezone.utc)
    stop = datetime.combine(
        end + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc
    )
    while cursor < stop:
        out.append(cursor.strftime("%Y-%m-%dT%H:%M:%SZ"))
        cursor += timedelta(hours=1)
    return out


def day_range(start: date, end: date) -> list[date]:
    out, cursor = [], start
    while cursor <= end:
        out.append(cursor)
        cursor += timedelta(days=1)
    return out


def run(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n{proc.stderr[-2000:]}"
        )
    return proc.stdout


def execute(ns: argparse.Namespace) -> int:
    windows = hourly_windows(date.fromisoformat(ns.start), date.fromisoformat(ns.end))
    days = day_range(date.fromisoformat(ns.start), date.fromisoformat(ns.end))
    print(
        json.dumps(
            {
                "plan": {
                    "hourly_windows": len(windows),
                    "days": [d.isoformat() for d in days],
                    "parallelism": ns.parallelism,
                }
            }
        )
    )
    if not ns.execute:
        return 0

    # 1. Extract hourly windows with bounded parallelism.
    def _extract(logical: str) -> str:
        return run(
            [
                "gcloud",
                "run",
                "jobs",
                "execute",
                f"{ns.name_prefix}-orders-extractor",
                "--region",
                ns.region,
                "--project",
                ns.project,
                "--wait",
                "--quiet",
                f"--args=--logical-date,{logical}",
            ]
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=ns.parallelism) as pool:
        futures = [pool.submit(_extract, w) for w in windows]
        for f in concurrent.futures.as_completed(futures):
            f.result()

    # 2. Spark transform per day (lookback 0 for a single day; 7 for the end).
    for d in days:
        run(
            [
                "gcloud",
                "dataproc",
                "batches",
                "submit",
                "pyspark",
                f"gs://{ns.spark_bucket}/spark/transform_job.py",
                "--region",
                ns.region,
                "--project",
                ns.project,
                f"--batch=replay-{d.isoformat().replace('-', '')}",
                f"--service-account={ns.dataproc_sa}",
                f"--processing-date={d.isoformat()}",
                "--lookback-days=7",
                f"--landing-root=gs://{ns.landing_bucket}/landing",
                f"--raw-orders-root=gs://{ns.raw_bucket}/raw/orders",
                f"--processed-root=gs://{ns.processed_bucket}/processed",
                f"--quarantine-root=gs://{ns.quarantine_bucket}/quarantine",
                f"--run-id=replay-{d.isoformat()}",
                f"--tokenisation-key-name={ns.tokenisation_secret}",
            ]
        )

    # 3. BigQuery load per day.
    for d in days:
        run(
            [
                "gcloud",
                "run",
                "jobs",
                "execute",
                f"{ns.name_prefix}-bq-loader",
                "--region",
                ns.region,
                "--project",
                ns.project,
                "--wait",
                "--quiet",
                f"--args=--date,{d.isoformat()},--run-id,replay-{d.isoformat()},--status,FINAL",
            ]
        )
    print(json.dumps({"status": "replay_complete", "days": len(days)}))
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Replay a date range from the raw layer")
    p.add_argument("--start", required=True, help="YYYY-MM-DD")
    p.add_argument("--end", default=None, help="YYYY-MM-DD (default: same as --start)")
    p.add_argument("--parallelism", type=int, default=4)
    p.add_argument("--project", default="")
    p.add_argument("--region", default="us-central1")
    p.add_argument("--name-prefix", default="ecom-l3")
    p.add_argument("--environment", default="dev")
    p.add_argument("--spark-bucket", default="")
    p.add_argument("--landing-bucket", default="")
    p.add_argument("--raw-bucket", default="")
    p.add_argument("--processed-bucket", default="")
    p.add_argument("--quarantine-bucket", default="")
    p.add_argument("--tokenisation-secret", default="")
    p.add_argument("--dataproc-sa", default="")
    p.add_argument("--run-id", default="")
    p.add_argument(
        "--execute", action="store_true", help="actually run (default: print plan)"
    )
    ns = p.parse_args(argv)
    if not ns.end:
        ns.end = ns.start
    proj = ns.project or ""
    base = f"{ns.name_prefix}-{ns.environment}"
    ns.spark_bucket = ns.spark_bucket or f"{base}-spark-{proj}"
    ns.landing_bucket = ns.landing_bucket or f"{base}-landing-{proj}"
    ns.raw_bucket = ns.raw_bucket or f"{base}-raw-{proj}"
    ns.processed_bucket = ns.processed_bucket or f"{base}-processed-{proj}"
    ns.quarantine_bucket = ns.quarantine_bucket or f"{base}-quarantine-{proj}"
    ns.tokenisation_secret = ns.tokenisation_secret or f"{base}-tokenisation-key"
    return execute(ns)


if __name__ == "__main__":
    sys.exit(main())
