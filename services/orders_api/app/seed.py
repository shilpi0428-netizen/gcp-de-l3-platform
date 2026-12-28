"""Deterministic synthetic orders dataset (>= 1,000,000 orders over 60 days).

python -m app.seed --orders 1000000 --days 60 --output /tmp/orders.jsonl.gz
"""

from __future__ import annotations

import argparse
import gzip
import json
import random
from datetime import datetime, timedelta, timezone

from .store import fmt_ts

_STATUS_WEIGHTS = [
    ("placed", 0.40),
    ("completed", 0.35),
    ("refunded", 0.15),
    ("cancelled", 0.10),
]
_CURRENCY_WEIGHTS = [("USD", 0.60), ("EUR", 0.20), ("GBP", 0.12), ("INR", 0.08)]
MARKETPLACE_SHARE = 0.05
MARKETPLACE_CUSTOMERS = 5
CUSTOMER_COUNT = 200_000


def _weighted(rng: random.Random, pairs: list[tuple[str, float]]) -> str:
    r = rng.random()
    acc = 0.0
    for value, weight in pairs:
        acc += weight
        if r <= acc:
            return value
    return pairs[-1][0]


def generate_orders(
    num_orders: int, days: int = 60, seed: int = 42, now: datetime | None = None
) -> list[dict]:
    rng = random.Random(seed)
    now = now or datetime.now(timezone.utc)
    start = now - timedelta(days=days)
    span = max(1, int((now - start).total_seconds()))
    whales = [f"CUST-MKT-{i:04d}" for i in range(MARKETPLACE_CUSTOMERS)]
    rows: list[dict] = []
    for i in range(1, num_orders + 1):
        created = start + timedelta(seconds=rng.randrange(0, span))
        updated = min(now, created + timedelta(seconds=rng.randrange(0, 3 * 24 * 3600)))
        customer = (
            rng.choice(whales)
            if rng.random() < MARKETPLACE_SHARE
            else f"CUST-{rng.randrange(1, CUSTOMER_COUNT + 1):06d}"
        )
        rows.append(
            {
                "order_id": f"ORD-{i:07d}",
                "customer_id": customer,
                "order_status": _weighted(rng, _STATUS_WEIGHTS),
                "order_total": round(rng.uniform(4.99, 4999.99), 2),
                "currency": _weighted(rng, _CURRENCY_WEIGHTS),
                "created_at": fmt_ts(created),
                "updated_at": fmt_ts(updated),
            }
        )
    rng.shuffle(rows)
    return rows


def write_orders(path: str, rows: list[dict]) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, separators=(",", ":")) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a synthetic orders dataset")
    parser.add_argument("--orders", type=int, default=1_000_000)
    parser.add_argument("--days", type=int, default=60)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    rows = generate_orders(args.orders, args.days, args.seed)
    write_orders(args.output, rows)
    print(f"wrote {len(rows)} orders to {args.output}")


if __name__ == "__main__":
    main()
