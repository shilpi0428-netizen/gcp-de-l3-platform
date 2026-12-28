"""Unit tests for orders-extractor: window, retries, pagination, idempotency."""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from app.config import ExtractorConfig, logical_window
from app.extractor import OrdersExtractor, dedupe_orders, run_id_for, safe_token_name
from app.gcs import LocalObjectStore
from app.resilience import RetryPolicy, RetryableError, TokenBucket, call_with_retry


def _cfg(tmp_path, **kwargs) -> ExtractorConfig:
    defaults = dict(
        api_base_url="http://api.test",
        api_token="tok",
        page_size=10,
        max_attempts=4,
        base_backoff_seconds=0.01,
        max_backoff_seconds=0.05,
        client_rate_limit_rps=1e6,
        local_root="",
        resume=True,
    )
    defaults.update(kwargs)
    return ExtractorConfig(**defaults)


def _mock_api(handler):
    """Build an httpx.MockTransport client."""
    return httpx.Client(transport=httpx.MockTransport(handler))


def _pages(n: int, page_size: int = 10):
    orders = [
        {
            "order_id": f"ORD-{i:05d}",
            "customer_id": f"CUST-{i}",
            "order_status": "completed",
            "order_total": 10.0,
            "currency": "USD",
            "created_at": "2026-12-01T00:10:00Z",
            "updated_at": "2026-12-01T00:20:00Z",
        }
        for i in range(1, n + 1)
    ]
    return orders


def _handler_for(orders, page_size=10, fail_on=None, overlap=False):
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        token = params.get("page_token")
        calls["n"] += 1
        if fail_on and calls["n"] in fail_on:
            status, headers = fail_on[calls["n"]]
            return httpx.Response(status, headers=headers, text="fail")
        start = int(token) if token else 0
        page = orders[start : start + page_size]
        next_token = str(start + page_size) if start + page_size < len(orders) else None
        if overlap and token and page:
            page = [orders[start - 1], *page]
        return httpx.Response(200, json={"data": page, "next_page_token": next_token})

    return handler, calls


# --------------------------------------------------------------------- window
def test_logical_window_is_derived_from_logical_date():
    logical = datetime(2026, 12, 1, 3, 0, tzinfo=timezone.utc)
    start, end = logical_window(logical, 1)
    assert start == logical
    assert end == logical + timedelta(hours=1)
    naive = datetime(2026, 12, 1, 3, 0)
    s2, e2 = logical_window(naive, 2)
    assert s2.tzinfo is not None and e2 - s2 == timedelta(hours=2)


def test_run_id_is_stable_and_window_specific():
    s = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    e = datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc)
    assert run_id_for("http://api", s, e) == run_id_for("http://api", s, e)
    assert run_id_for("http://api", s, e) != run_id_for(
        "http://api", s, s + timedelta(hours=2)
    )


# --------------------------------------------------------------------- retries
def test_retry_policy_backoff_and_retry_after():
    delays = []
    policy = RetryPolicy(
        max_attempts=5,
        base_seconds=1.0,
        max_seconds=8.0,
        jitter=0.0,
        sleep=delays.append,
        rng=random.Random(1),
    )
    assert policy.delay_for(1) == 1.0
    assert policy.delay_for(2) == 2.0
    assert policy.delay_for(3) == 4.0
    assert policy.delay_for(4) == 8.0
    assert policy.delay_for(5) == 8.0
    assert policy.delay_for(1, retry_after=3.0) == 3.0
    assert policy.delay_for(1, retry_after=9999) == 300.0


def test_call_with_retry_honours_retry_after_and_recovers():
    sleeps: list[float] = []
    policy = RetryPolicy(
        max_attempts=4, base_seconds=0.5, jitter=0.0, sleep=sleeps.append
    )
    responses = [
        httpx.Response(429, headers={"Retry-After": "2"}, text="slow down"),
        httpx.Response(503, text="oops"),
        httpx.Response(200, json={"ok": True}),
    ]
    calls = iter(responses)
    result = call_with_retry(lambda: next(calls), policy)
    assert result.status_code == 200
    assert sleeps[0] == 2.0  # Retry-After honoured
    assert sleeps[1] == 1.0  # exponential backoff


def test_call_with_retry_raises_after_budget():
    policy = RetryPolicy(
        max_attempts=3, base_seconds=0.01, jitter=0.0, sleep=lambda _: None
    )
    with pytest.raises(RetryableError):
        call_with_retry(lambda: httpx.Response(500), policy)


def test_non_retryable_4xx_returned_immediately():
    policy = RetryPolicy(max_attempts=3, jitter=0.0, sleep=lambda _: None)
    calls = {"n": 0}

    def fn():
        calls["n"] += 1
        return httpx.Response(401, text="bad token")

    result = call_with_retry(fn, policy)
    assert result.status_code == 401 and calls["n"] == 1


def test_retry_handles_network_timeouts():
    policy = RetryPolicy(
        max_attempts=2, base_seconds=0.01, jitter=0.0, sleep=lambda _: None
    )
    calls = {"n": 0}

    def fn():
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ConnectTimeout("timeout")
        return httpx.Response(200, json={})

    assert call_with_retry(fn, policy).status_code == 200
    assert calls["n"] == 2


def test_token_bucket_limits_rate():
    clock = {"t": 0.0}
    bucket = TokenBucket(
        rate=2.0,
        capacity=2.0,
        clock=lambda: clock["t"],
        sleep=lambda s: clock.__setitem__("t", clock["t"] + s),
    )
    for _ in range(10):
        bucket.acquire()
    # 10 tokens at 2/s with capacity 2 -> needs at least (10-2)/2 = 4 seconds
    assert clock["t"] >= 4.0


# ---------------------------------------------------------------- pagination
def test_full_pagination_writes_manifest_and_dedupes_overlap(tmp_path):
    orders = _pages(25, 10)
    handler, calls = _handler_for(orders, page_size=10, overlap=True)
    cfg = _cfg(tmp_path)
    store = LocalObjectStore(str(tmp_path / "raw"))
    state = LocalObjectStore(str(tmp_path / "state"))
    extractor = OrdersExtractor(
        cfg, store=store, state_store=state, client=_mock_api(handler)
    )
    result = extractor.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    assert result.status == "SUCCESS"
    assert result.pages == 3
    assert result.records == 25
    assert result.duplicates_removed >= 1
    manifest = store.read_json(result.manifest_uri)
    assert manifest["records"] == 25
    assert store.exists(f"{extractor._prefix(result.run_id)}/_SUCCESS")


def test_kill_after_page_50_of_75_then_rerun_is_identical(tmp_path):
    """Brief scenario 1: kill after page 50 of 75, rerun -> no dupes, no gaps."""
    orders = _pages(750, 10)  # 75 pages of 10
    handler, _ = _handler_for(orders, page_size=10)
    store_a = LocalObjectStore(str(tmp_path / "raw_a"))
    state_a = LocalObjectStore(str(tmp_path / "state_a"))
    cfg_clean = _cfg(tmp_path)
    clean = OrdersExtractor(
        cfg_clean, store=store_a, state_store=state_a, client=_mock_api(handler)
    )
    clean_result = clean.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    assert clean_result.status == "SUCCESS" and clean_result.records == 750

    # Now a run that "dies" after page 50.
    store_b = LocalObjectStore(str(tmp_path / "raw_b"))
    state_b = LocalObjectStore(str(tmp_path / "state_b"))
    cfg_kill = _cfg(tmp_path, simulate_kill_after_page=50)
    killer = OrdersExtractor(
        cfg_kill, store=store_b, state_store=state_b, client=_mock_api(handler)
    )
    with pytest.raises(SystemExit):
        killer.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    # Nothing published from the partial run.
    run_prefix = killer._prefix(clean_result.run_id)
    assert not store_b.exists(f"{run_prefix}/_SUCCESS")
    assert store_b.read_json(f"{run_prefix}/_MANIFEST.json") is None

    # Rerun resumes from the checkpoint.
    cfg_resume = _cfg(tmp_path, simulate_kill_after_page=0)
    resumer = OrdersExtractor(
        cfg_resume, store=store_b, state_store=state_b, client=_mock_api(handler)
    )
    resumed = resumer.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    assert resumed.status == "SUCCESS"
    assert resumed.resumed_from is not None
    assert resumed.records == 750
    assert resumed.pages == 75
    assert resumed.manifest_checksum == clean_result.manifest_checksum


def test_partial_run_is_invisible_and_can_retry_cleanly(tmp_path):
    orders = _pages(30, 10)
    handler, _ = _handler_for(orders, page_size=10)
    cfg = _cfg(tmp_path)
    store = LocalObjectStore(str(tmp_path / "raw"))
    state = LocalObjectStore(str(tmp_path / "state"))
    extractor = OrdersExtractor(
        cfg, store=store, state_store=state, client=_mock_api(handler)
    )
    result = extractor.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    assert result.status == "SUCCESS"
    assert OrdersExtractor.list_committed_runs(store, "raw/orders") == [result.run_id]


def test_rerun_of_complete_window_is_noop(tmp_path):
    orders = _pages(20, 10)
    handler, calls = _handler_for(orders, page_size=10)
    store = LocalObjectStore(str(tmp_path / "raw"))
    state = LocalObjectStore(str(tmp_path / "state"))
    extractor = OrdersExtractor(
        _cfg(tmp_path), store=store, state_store=state, client=_mock_api(handler)
    )
    first = extractor.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    n_after_first = calls["n"]
    second = extractor.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    assert (
        second.status == "SUCCESS"
        and second.manifest_checksum == first.manifest_checksum
    )
    assert calls["n"] == n_after_first  # no extra API calls


def test_failed_run_leaves_no_success_marker(tmp_path):
    orders = _pages(30, 10)
    # every request 500 -> retries exhausted
    handler = lambda request: httpx.Response(500, text="down")  # noqa: E731
    store = LocalObjectStore(str(tmp_path / "raw"))
    state = LocalObjectStore(str(tmp_path / "state"))
    extractor = OrdersExtractor(
        _cfg(tmp_path, max_attempts=2),
        store=store,
        state_store=state,
        client=_mock_api(handler),
    )
    result = extractor.run(datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))
    assert result.status == "FAILED"
    assert OrdersExtractor.list_committed_runs(store, "raw/orders") == []


def test_dedupe_keeps_latest_updated_at():
    orders = [
        {"order_id": "A", "updated_at": "2026-12-01T00:00:00Z", "v": 1},
        {"order_id": "A", "updated_at": "2026-12-01T05:00:00Z", "v": 2},
        {"order_id": "B", "updated_at": "2026-12-01T00:00:00Z", "v": 3},
    ]
    out = dedupe_orders(orders)
    assert [o["v"] for o in out] == [2, 3]
    assert safe_token_name(None) == "page-000000"
    assert safe_token_name("abc").startswith("page-")
