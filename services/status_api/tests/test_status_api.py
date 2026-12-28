"""Unit tests for status-api: metadata-driven status, freshness, errors."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient

from app.main import create_app


class FakeRepo:
    def __init__(self, row=None, latest=None):
        self.row = row
        self.latest = latest

    def get_partition(self, dataset, partition_date):
        return self.row

    def latest_partition(self, dataset):
        return self.latest


def _client(repo):
    return TestClient(create_app(repository=lambda: repo))


def test_partition_status_is_driven_by_metadata():
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    repo = FakeRepo(
        row={
            "dataset": "orders",
            "partition_date": "2026-12-01",
            "status": "FINAL",
            "last_refresh_at": now,
            "row_count": 12345,
            "dq_status": "PASS",
            "run_id": "abc123",
        }
    )
    r = _client(repo).get("/v1/datasets/orders/partitions/2026-12-01")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "FINAL"
    assert body["row_count"] == 12345
    assert body["dq_status"] == "PASS"
    assert body["run_id"] == "abc123"
    assert body["freshness_ok"] is True
    assert body["freshness_sla_seconds"] == 3600


def test_provisional_partition_and_stale_freshness():
    old = (datetime.now(timezone.utc) - timedelta(hours=5)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    repo = FakeRepo(
        row={
            "dataset": "orders",
            "partition_date": "2026-12-01",
            "status": "PROVISIONAL",
            "last_refresh_at": old,
            "row_count": 10,
            "dq_status": "PASS",
            "run_id": "r1",
        }
    )
    body = _client(repo).get("/v1/datasets/orders/partitions/2026-12-01").json()
    assert body["status"] == "PROVISIONAL"
    assert body["freshness_ok"] is False


def test_unknown_partition_is_unknown_status():
    body = _client(FakeRepo()).get("/v1/datasets/orders/partitions/2026-12-01").json()
    assert body["status"] == "UNKNOWN"
    assert body["freshness_ok"] is None


def test_unknown_dataset_is_404_and_bad_date_is_400():
    client = _client(FakeRepo())
    assert client.get("/v1/datasets/nope/partitions/2026-12-01").status_code == 404
    assert client.get("/v1/datasets/orders/partitions/not-a-date").status_code == 400


def test_freshness_endpoint():
    recent = (datetime.now(timezone.utc) - timedelta(minutes=5)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    repo = FakeRepo(
        latest={
            "dataset": "orders",
            "partition_date": "2026-12-01",
            "status": "FINAL",
            "last_refresh_at": recent,
            "row_count": 10,
            "dq_status": "PASS",
            "run_id": "r1",
        }
    )
    body = _client(repo).get("/v1/datasets/orders/freshness").json()
    assert body["freshness_ok"] is True
    assert body["partition_date"] == "2026-12-01"
