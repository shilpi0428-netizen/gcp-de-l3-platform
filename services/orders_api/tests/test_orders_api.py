"""Unit tests for orders-api: auth, pagination, chaos knobs."""
from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

from app.chaos import ChaosEngine, RateBucket
from app.config import ChaosConfig, Settings
from app.main import AppState, create_app
from app.store import Order, OrderStore


def _order(i: int, updated: str = "2026-12-01T10:30:00Z") -> Order:
    return Order(
        order_id=f"ORD-{i:07d}",
        customer_id=f"CUST-{i % 7:06d}",
        order_status="completed",
        order_total=10.0 + i,
        currency="USD",
        created_at="2026-12-01T10:15:00Z",
        updated_at=updated,
    )


def _make_client(chaos: ChaosConfig):
    store = OrderStore()
    for i in range(1, 101):
        store._put_locked(_order(i))
    state = AppState.__new__(AppState)
    state.settings = Settings(auth_token="test-token", chaos=chaos, mutation_interval_seconds=0)
    state.store = store
    state.chaos = ChaosEngine(chaos)
    state.token = "test-token"
    state._stop = threading.Event()
    state._mutator = None
    return TestClient(create_app(state))


@pytest.fixture()
def client():
    yield _make_client(ChaosConfig(enabled=False, hard_rate_limit_rps=1e9))


def _auth(token: str = "test-token") -> dict:
    return {"Authorization": f"Bearer {token}"}


def test_healthz(client):
    r = client.get("/healthz")
    assert r.status_code == 200
    assert r.json()["orders"] == 100


def test_missing_or_invalid_token_is_401(client):
    params = {"updated_after": "2026-12-01T00:00:00Z", "updated_before": "2026-12-02T00:00:00Z"}
    assert client.get("/v1/orders", params=params).status_code == 401
    assert client.get("/v1/orders", params=params, headers=_auth("wrong")).status_code == 401


def test_pagination_covers_exactly_once(client):
    params = {"updated_after": "2026-12-01T00:00:00Z", "updated_before": "2026-12-02T00:00:00Z", "page_size": 30}
    seen, token, pages = [], None, 0
    while True:
        q = dict(params)
        if token:
            q["page_token"] = token
        r = client.get("/v1/orders", params=q, headers=_auth())
        assert r.status_code == 200
        body = r.json()
        seen.extend(o["order_id"] for o in body["data"])
        pages += 1
        token = body["next_page_token"]
        if not token:
            break
    assert pages == 4
    assert len(seen) == 100 and len(set(seen)) == 100


def test_empty_window_and_bad_window(client):
    r = client.get(
        "/v1/orders",
        params={"updated_after": "2020-01-01T00:00:00Z", "updated_before": "2020-01-02T00:00:00Z"},
        headers=_auth(),
    )
    assert r.status_code == 200 and r.json() == {"data": [], "next_page_token": None}
    r = client.get(
        "/v1/orders",
        params={"updated_after": "2026-12-02T00:00:00Z", "updated_before": "2026-12-01T00:00:00Z"},
        headers=_auth(),
    )
    assert r.status_code == 400


def test_chaos_rates_and_retry_after():
    # Huge hard rate limit so this isolates the probabilistic 429/5xx rates.
    cfg = ChaosConfig(
        enabled=True, rate_limit_rate=0.10, server_error_rate=0.03, slow_rate=0.0, seed=7, hard_rate_limit_rps=1e9
    )
    engine = ChaosEngine(cfg)
    decisions = [engine.decide("token", f"page-{i}") for i in range(500)]
    n429 = sum(d.status == 429 for d in decisions)
    n5xx = sum(d.status in (500, 503) for d in decisions)
    assert 0 < n429 < 150
    assert 0 < n5xx < 60
    assert all(d.retry_after == 2 for d in decisions if d.status == 429)


def test_rate_bucket_hard_limit():
    bucket = RateBucket(rps=5, capacity=1)
    now = 1000.0
    allowed = [bucket.allow(now + i * 0.01) for i in range(10)]
    assert sum(allowed) <= 2


def test_duplicate_overlap_repeats_previous_record():
    client = _make_client(
        ChaosConfig(
            enabled=True, rate_limit_rate=0.0, server_error_rate=0.0, slow_rate=0.0,
            duplicate_page_rate=1.0, hard_rate_limit_rps=1e9,
        )
    )
    params = {"updated_after": "2026-12-01T00:00:00Z", "updated_before": "2026-12-02T00:00:00Z", "page_size": 5}
    first = client.get("/v1/orders", params=params, headers=_auth()).json()
    second = client.get("/v1/orders", params={**params, "page_token": first["next_page_token"]}, headers=_auth()).json()
    assert second["data"][0]["order_id"] == first["data"][-1]["order_id"]


def test_background_mutation_advances_status():
    store = OrderStore()
    order = store.create_order("ORD-X", "CUST-1")
    assert order.order_status == "placed"
    changed = store.mutate_batch(1)
    assert changed == 1
    assert store.get("ORD-X").order_status == "completed"


def test_background_creation_adds_new_orders():
    store = OrderStore()
    created = store.create_batch(3)
    assert created == 3
    assert store.count() == 3
    assert store.get("ORD-0000001") is not None


def test_background_mutation_log_uses_non_reserved_extra(monkeypatch):
    class OnePassEvent:
        def __init__(self):
            self.calls = 0

        def wait(self, _timeout):
            self.calls += 1
            return self.calls > 1

    state = AppState.__new__(AppState)
    state.settings = Settings(
        mutation_interval_seconds=0,
        mutation_batch_size=1,
        create_batch_size=1,
    )
    state.store = OrderStore()
    state.store.create_order("ORD-X", "CUST-1")
    state._stop = OnePassEvent()

    captured = {}

    def capture(message, extra=None):
        captured["message"] = message
        captured["extra"] = extra

    monkeypatch.setattr("app.main.log.info", capture)
    state._mutate_loop()

    assert captured["message"] == "background_mutation"
    assert captured["extra"]["created_count"] == 1
