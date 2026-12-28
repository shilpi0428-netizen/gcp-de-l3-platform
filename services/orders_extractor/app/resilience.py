"""Resilience primitives: bounded retries with exponential backoff + jitter.

Only safe errors are retried: HTTP 429 (honouring ``Retry-After``), 500/502/503/
504 and network-level timeouts/connection errors.  Other 4xx are returned to
the caller as non-retryable.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Callable, TypeVar

import httpx

T = TypeVar("T")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
RETRYABLE_EXCEPTIONS = (
    httpx.TimeoutException,
    httpx.TransportError,
    httpx.RemoteProtocolError,
)


class RetryableError(Exception):
    """Raised when an operation exhausted its retry budget."""


@dataclass
class RetryPolicy:
    max_attempts: int = 8
    base_seconds: float = 1.0
    max_seconds: float = 60.0
    max_retry_after: float = 300.0
    jitter: float = 0.25
    sleep: Callable[[float], None] = time.sleep
    rng: random.Random | None = None

    def _rng(self) -> random.Random:
        if self.rng is None:
            self.rng = random.Random()
        return self.rng

    def delay_for(self, attempt: int, retry_after: float | None = None) -> float:
        """Delay before retry ``attempt`` (1-based); honours Retry-After."""
        if retry_after is not None:
            return max(0.0, min(retry_after, self.max_retry_after))
        capped = min(self.base_seconds * (2 ** (attempt - 1)), self.max_seconds)
        return capped + capped * self._rng().uniform(0.0, self.jitter)


def call_with_retry(
    fn: Callable[[], httpx.Response],
    policy: RetryPolicy,
    on_retry: Callable[[int, float, str], None] | None = None,
) -> httpx.Response:
    last_error = ""
    for attempt in range(1, policy.max_attempts + 1):
        retry_after: float | None = None
        try:
            response = fn()
        except RETRYABLE_EXCEPTIONS as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        else:
            if response.status_code not in RETRYABLE_STATUS:
                return response
            last_error = f"HTTP {response.status_code}"
            if response.status_code == 429:
                header = response.headers.get("Retry-After")
                if header:
                    try:
                        retry_after = float(header)
                    except ValueError:
                        retry_after = None
        if attempt >= policy.max_attempts:
            break
        delay = policy.delay_for(attempt, retry_after)
        if on_retry is not None:
            on_retry(attempt, delay, last_error)
        policy.sleep(delay)
    raise RetryableError(
        f"exhausted {policy.max_attempts} attempts; last error: {last_error}"
    )


@dataclass
class TokenBucket:
    """Client-side rate limiter shared by all threads of a job."""

    rate: float
    capacity: float = 1.0
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        self._tokens = self.capacity
        self._last = self.clock()

    def acquire(self) -> None:
        while True:
            now = self.clock()
            elapsed = now - self._last
            self._last = now
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return
            self.sleep((1.0 - self._tokens) / self.rate)
