"""Chaos injection for orders-api (deterministic for a given seed)."""

from __future__ import annotations

import hashlib
import time
from collections import deque
from dataclasses import dataclass

from .config import ChaosConfig


def _unit_hash(seed: int, *parts: object) -> float:
    raw = "|".join([str(seed), *(str(p) for p in parts)]).encode("utf-8")
    digest = hashlib.sha256(raw).digest()
    value = int.from_bytes(digest[:8], "big") >> 11
    return value / float(1 << 53)


@dataclass
class RateBucket:
    """Token bucket: at most ``rps`` accepted calls per second."""

    rps: float
    capacity: float = 1.0

    def __post_init__(self) -> None:
        self._tokens: float = self.capacity
        self._last: float = time.monotonic()
        self._history: deque[float] = deque()

    def allow(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        elapsed = now - self._last
        self._last = now
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rps)
        while self._history and now - self._history[0] > 1.0:
            self._history.popleft()
        if len(self._history) >= max(1, int(self.rps)):
            return False
        if self._tokens < 1.0:
            return False
        self._tokens -= 1.0
        self._history.append(now)
        return True


@dataclass
class ChaosDecision:
    status: int | None = None
    retry_after: int | None = None
    delay_seconds: float = 0.0
    duplicate_overlap: bool = False


class ChaosEngine:
    def __init__(self, cfg: ChaosConfig):
        self.cfg = cfg
        self._buckets: dict[str, RateBucket] = {}

    def bucket_for(self, token: str) -> RateBucket:
        bucket = self._buckets.get(token)
        if bucket is None:
            bucket = RateBucket(rps=self.cfg.hard_rate_limit_rps)
            self._buckets[token] = bucket
        return bucket

    def decide(self, token: str, page_token: str | None) -> ChaosDecision:
        cfg = self.cfg
        if not cfg.enabled:
            return ChaosDecision()
        sequence = page_token or "first"
        # Hard per-token rate limit always applies when chaos is enabled.
        if not self.bucket_for(token).allow():
            return ChaosDecision(status=429, retry_after=cfg.retry_after_seconds)
        if _unit_hash(cfg.seed, "429", sequence) < cfg.rate_limit_rate:
            return ChaosDecision(status=429, retry_after=cfg.retry_after_seconds)
        if _unit_hash(cfg.seed, "5xx", sequence) < cfg.server_error_rate:
            status = 500 if _unit_hash(cfg.seed, "5xx-kind", sequence) < 0.5 else 503
            return ChaosDecision(status=status)
        delay = 0.0
        if _unit_hash(cfg.seed, "slow", sequence) < cfg.slow_rate:
            delay = cfg.slow_seconds
        duplicate = _unit_hash(cfg.seed, "dup", sequence) < cfg.duplicate_page_rate
        return ChaosDecision(delay_seconds=delay, duplicate_overlap=duplicate)
