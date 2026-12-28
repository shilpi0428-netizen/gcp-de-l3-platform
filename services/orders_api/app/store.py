"""In-memory order store seeded from the generated dataset.

Orders are indexed by ``(updated_at, order_id)`` so incremental extraction
(``updated_after``/``updated_before``) is a range scan and pagination is a
keyset cursor over the same index.
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import random
import tempfile
import threading
from bisect import bisect_left
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

log = logging.getLogger("orders-api.store")

STATUSES = ("placed", "completed", "cancelled", "refunded")
CURRENCIES = ("USD", "EUR", "GBP", "INR")
# Background transitions only touch orders no older than this.
MAX_MUTATION_AGE_DAYS = 30


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def parse_ts(value: str) -> datetime:
    text = value.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def fmt_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class Order:
    order_id: str
    customer_id: str
    order_status: str
    order_total: float
    currency: str
    created_at: str
    updated_at: str

    def as_row(self) -> dict:
        row = asdict(self)
        row["order_total"] = round(float(self.order_total), 2)
        return row


class OrderStore:
    def __init__(
        self, dataset_path: str | None = None, dataset_bucket: str | None = None
    ):
        self._lock = threading.RLock()
        self._orders: dict[str, Order] = {}
        self._index_keys: list[str] = []
        self._index_ids: list[str] = []
        self._rng = random.Random(42)
        self._loaded = False
        self._next_order_id = 1
        self._dataset_path = dataset_path
        self._dataset_bucket = dataset_bucket

    # ------------------------------------------------------------------ loading
    def load(self) -> None:
        with self._lock:
            if self._loaded:
                return
            for row in self._read_rows():
                self._put_locked(Order(**row))
            if self._orders:
                numeric_ids = [
                    int(order_id.split("-", 1)[1])
                    for order_id in self._orders
                    if order_id.startswith("ORD-")
                    and order_id.split("-", 1)[1].isdigit()
                ]
                self._next_order_id = max(numeric_ids, default=0) + 1
            self._loaded = True
            log.info("store_loaded", extra={"orders": len(self._orders)})

    def _read_rows(self):
        if self._dataset_path and os.path.exists(self._dataset_path):
            with gzip.open(self._dataset_path, "rt", encoding="utf-8") as fh:
                for line in fh:
                    if line.strip():
                        yield json.loads(line)
            return
        if self._dataset_bucket:
            from google.cloud import storage

            client = storage.Client()
            blob = client.bucket(self._dataset_bucket).blob(
                "orders-api/orders.jsonl.gz"
            )
            with tempfile.NamedTemporaryFile(suffix=".jsonl.gz") as tmp:
                blob.download_to_filename(tmp.name)
                with gzip.open(tmp.name, "rt", encoding="utf-8") as fh:
                    for line in fh:
                        if line.strip():
                            yield json.loads(line)
            return
        log.warning("no dataset configured; starting with an empty store")

    # ------------------------------------------------------------------ indexing
    def _put_locked(self, order: Order) -> None:
        existing = self._orders.get(order.order_id)
        if existing is not None:
            old_key = f"{existing.updated_at}|{existing.order_id}"
            pos = bisect_left(self._index_keys, old_key)
            if pos < len(self._index_keys) and self._index_ids[pos] == order.order_id:
                self._index_keys.pop(pos)
                self._index_ids.pop(pos)
        self._orders[order.order_id] = order
        key = f"{order.updated_at}|{order.order_id}"
        pos = bisect_left(self._index_keys, key)
        self._index_keys.insert(pos, key)
        self._index_ids.insert(pos, order.order_id)

    # ------------------------------------------------------------------ queries
    def previous_before(self, key: str) -> Order | None:
        """The order immediately before index ``key`` (for page overlap)."""
        with self._lock:
            pos = bisect_left(self._index_keys, key)
            if pos <= 0:
                return None
            return self._orders[self._index_ids[pos - 1]]

    def get(self, order_id: str) -> Order | None:
        with self._lock:
            return self._orders.get(order_id)

    def count(self) -> int:
        with self._lock:
            return len(self._orders)

    def query(
        self,
        updated_after: datetime,
        updated_before: datetime,
        order_id_after: str | None = None,
        limit: int = 500,
    ) -> tuple[list[Order], str | None]:
        """Return a page in ``(updated_at, order_id)`` order plus a cursor.

        The cursor is the index key ``<updated_at>|<order_id>`` of the first
        record not yet returned.
        """
        lo = fmt_ts(updated_after)
        hi = fmt_ts(updated_before)
        with self._lock:
            idx = (
                bisect_left(self._index_keys, order_id_after)
                if order_id_after
                else bisect_left(self._index_keys, lo)
            )
            page: list[Order] = []
            n = len(self._index_keys)
            while idx < n and len(page) < limit:
                key = self._index_keys[idx]
                ts = key.split("|", 1)[0]
                if ts > hi:
                    break
                page.append(self._orders[self._index_ids[idx]])
                idx += 1
            next_token = None
            if idx < n and self._index_keys[idx].split("|", 1)[0] <= hi:
                next_token = self._index_keys[idx]
        return page, next_token

    # ------------------------------------------------------------------ mutation
    def create_order(
        self, order_id: str, customer_id: str, now: datetime | None = None
    ) -> Order:
        now = now or utcnow()
        with self._lock:
            order = Order(
                order_id=order_id,
                customer_id=customer_id,
                order_status="placed",
                order_total=round(self._rng.uniform(5, 2500), 2),
                currency=self._rng.choice(CURRENCIES),
                created_at=fmt_ts(now),
                updated_at=fmt_ts(now),
            )
            self._put_locked(order)
            return order

    def create_batch(self, batch_size: int, now: datetime | None = None) -> int:
        """Create synthetic orders continuously, including marketplace skew."""
        now = now or utcnow()
        created = 0
        with self._lock:
            for _ in range(batch_size):
                order_id = f"ORD-{self._next_order_id:07d}"
                self._next_order_id += 1
                if self._rng.random() < 0.05:
                    customer_id = f"CUST-MKT-{self._rng.randrange(5):04d}"
                else:
                    customer_id = f"CUST-{self._rng.randrange(1, 200001):06d}"
                self.create_order(order_id, customer_id, now)
                created += 1
        return created

    def mutate_batch(self, batch_size: int, now: datetime | None = None) -> int:
        """Advance statuses on a sample of orders up to 30 days old."""
        now = now or utcnow()
        cutoff = now - timedelta(days=MAX_MUTATION_AGE_DAYS)
        with self._lock:
            if not self._orders:
                return 0
            candidates: list[str] = []
            for key in reversed(self._index_keys):
                ts = parse_ts(key.split("|", 1)[0])
                if ts < cutoff:
                    break
                oid = key.split("|", 1)[1]
                order = self._orders[oid]
                if order.order_status in ("placed", "completed") and now - parse_ts(
                    order.created_at
                ) <= timedelta(days=MAX_MUTATION_AGE_DAYS):
                    candidates.append(oid)
                if len(candidates) >= batch_size * 8:
                    break
            self._rng.shuffle(candidates)
            changed = 0
            for oid in candidates[:batch_size]:
                order = self._orders[oid]
                if order.order_status == "placed":
                    order.order_status = "completed"
                elif order.order_status == "completed":
                    order.order_status = self._rng.choice(["refunded", "cancelled"])
                else:
                    continue
                order.updated_at = fmt_ts(now)
                self._put_locked(order)
                changed += 1
            return changed

    # ------------------------------------------------------------------ helpers
    def all_orders(self) -> list[Order]:
        with self._lock:
            return list(self._orders.values())

    def flush(self, path: str) -> None:
        tmp_path = path + ".tmp"
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with gzip.open(tmp_path, "wt", encoding="utf-8") as fh:
            for order in self.all_orders():
                fh.write(json.dumps(order.as_row(), separators=(",", ":")) + "\n")
        os.replace(tmp_path, path)
