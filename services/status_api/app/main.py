"""status-api — data product status and freshness (Cloud Run service).

Driven entirely by the pipeline's own metadata: ``ops.partition_status``
(PROVISIONAL/FINAL, last refresh, row count, DQ result, run id).  Nothing is
hard-coded; the BigQuery read is abstracted behind a repository so the API can
be unit-tested without GCP.
"""

from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

log = logging.getLogger("status-api")

DEFAULT_SLA_HOURS = {
    "orders": 1.0,  # operations: <= 1h behind source
    "order_items": 6.0,
    "customers": 26.0,
    "products": 24.0 * 8,  # weekly
    "fx_rates": 26.0,
    "revenue_by_region_daily": 24.0,
}


def _configure_logging() -> None:
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not root.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter())
        root.addHandler(handler)


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for attr in ("dataset", "date", "status", "event", "freshness_seconds"):
            value = getattr(record, attr, None)
            if value is not None:
                payload[attr] = value
        return json.dumps(payload)


class DatasetStatusResponse(BaseModel):
    name: str
    partition_date: str
    status: str
    last_refresh_at: str | None
    row_count: int | None
    dq_status: str | None
    run_id: str | None
    freshness_seconds: int | None
    freshness_sla_seconds: int
    freshness_ok: bool | None


class DatasetFreshnessResponse(BaseModel):
    name: str
    partition_date: str | None
    status: str | None
    last_refresh_at: str | None
    freshness_seconds: int | None
    freshness_sla_seconds: int
    freshness_ok: bool | None


def _load_sla() -> dict[str, float]:
    raw = os.environ.get("FRESHNESS_SLA_HOURS", "")
    if raw:
        try:
            return {k: float(v) for k, v in json.loads(raw).items()}
        except Exception:  # pragma: no cover
            log.exception("invalid FRESHNESS_SLA_HOURS; using defaults")
    return dict(DEFAULT_SLA_HOURS)


@dataclass
class StatusRepository:
    """Reads ``ops.partition_status`` from BigQuery."""

    project_id: str
    location: str = "US"
    table: str = "ops_audit.partition_status"

    def __post_init__(self) -> None:
        self._client = None

    def _bq(self):
        if self._client is None:
            from google.cloud import bigquery

            self._client = bigquery.Client(
                project=self.project_id, location=self.location
            )
        return self._client

    def get_partition(self, dataset: str, partition_date: str) -> dict | None:
        from google.cloud import bigquery

        # Allow the status-api to serve the canonical ``ops_audit`` table used
        # by the pipeline while keeping the documented ``ops`` alias testable.
        table = self.table
        value = self.project_id
        if not re.fullmatch(r"[A-Za-z0-9_-]+", value) or not re.fullmatch(
            r"[A-Za-z0-9_.]+", table
        ):
            raise ValueError("invalid BigQuery dataset/table identifier")
        query = f"""
            SELECT dataset, CAST(partition_date AS STRING) AS partition_date, status,
                   FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', last_refresh_at) AS last_refresh_at,
                   row_count, dq_status, run_id
            FROM `{value}.{table}`
            WHERE dataset = @dataset AND partition_date = DATE(@partition_date)
            LIMIT 1
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("dataset", "STRING", dataset),
                bigquery.ScalarQueryParameter(
                    "partition_date", "STRING", partition_date
                ),
            ]
        )
        rows = list(self._bq().query(query, job_config=job_config).result())
        return dict(rows[0]) if rows else None

    def latest_partition(self, dataset: str) -> dict | None:
        from google.cloud import bigquery

        table = self.table
        value = self.project_id
        if not re.fullmatch(r"[A-Za-z0-9_-]+", value) or not re.fullmatch(
            r"[A-Za-z0-9_.]+", table
        ):
            raise ValueError("invalid BigQuery dataset/table identifier")
        query = f"""
            SELECT dataset, CAST(partition_date AS STRING) AS partition_date, status,
                   FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', last_refresh_at) AS last_refresh_at,
                   row_count, dq_status, run_id
            FROM `{value}.{table}`
            WHERE dataset = @dataset
            ORDER BY partition_date DESC
            LIMIT 1
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("dataset", "STRING", dataset)
            ]
        )
        rows = list(self._bq().query(query, job_config=job_config).result())
        return dict(rows[0]) if rows else None


def _age_seconds(last_refresh_at: str | None) -> int | None:
    if not last_refresh_at:
        return None
    dt = datetime.fromisoformat(last_refresh_at.replace("Z", "+00:00"))
    return int((datetime.now(timezone.utc) - dt).total_seconds())


def build_status(
    row: dict | None, dataset: str, partition_date: str, sla_hours: float
) -> DatasetStatusResponse:
    sla_seconds = int(sla_hours * 3600)
    if row is None:
        return DatasetStatusResponse(
            name=dataset,
            partition_date=partition_date,
            status="UNKNOWN",
            last_refresh_at=None,
            row_count=None,
            dq_status=None,
            run_id=None,
            freshness_seconds=None,
            freshness_sla_seconds=sla_seconds,
            freshness_ok=None,
        )
    age = _age_seconds(row.get("last_refresh_at"))
    return DatasetStatusResponse(
        name=row.get("dataset", dataset),
        partition_date=str(row.get("partition_date", partition_date)),
        status=row.get("status", "UNKNOWN"),
        last_refresh_at=row.get("last_refresh_at"),
        row_count=row.get("row_count"),
        dq_status=row.get("dq_status"),
        run_id=row.get("run_id"),
        freshness_seconds=age,
        freshness_sla_seconds=sla_seconds,
        freshness_ok=(age is not None and age <= sla_seconds),
    )


def create_app(repository: Callable[[], StatusRepository] | None = None) -> FastAPI:
    _configure_logging()
    app = FastAPI(title="status-api", version="1.0.0")
    sla = _load_sla()
    repo_factory = repository or (
        lambda: StatusRepository(
            project_id=os.environ.get("PROJECT_ID", "local-project")
        )
    )

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get(
        "/v1/datasets/{name}/partitions/{date}", response_model=DatasetStatusResponse
    )
    def get_partition(name: str, date: str) -> DatasetStatusResponse:
        if name not in sla:
            raise HTTPException(status_code=404, detail=f"unknown dataset '{name}'")
        try:
            datetime.strptime(date, "%Y-%m-%d")
        except ValueError:
            raise HTTPException(status_code=400, detail="date must be YYYY-MM-DD")
        row = repo_factory().get_partition(name, date)
        response = build_status(row, name, date, sla[name])
        log.info(
            "status_lookup",
            extra={
                "dataset": name,
                "date": date,
                "status": response.status,
                "event": "dataset_freshness",
                "freshness_seconds": response.freshness_seconds,
            },
        )
        return response

    @app.get("/v1/datasets/{name}/freshness", response_model=DatasetFreshnessResponse)
    def get_freshness(name: str) -> DatasetFreshnessResponse:
        if name not in sla:
            raise HTTPException(status_code=404, detail=f"unknown dataset '{name}'")
        row = repo_factory().latest_partition(name)
        sla_seconds = int(sla[name] * 3600)
        if row is None:
            response = DatasetFreshnessResponse(
                name=name,
                partition_date=None,
                status=None,
                last_refresh_at=None,
                freshness_seconds=None,
                freshness_sla_seconds=sla_seconds,
                freshness_ok=None,
            )
        else:
            age = _age_seconds(row.get("last_refresh_at"))
            response = DatasetFreshnessResponse(
                name=name,
                partition_date=str(row.get("partition_date")),
                status=row.get("status"),
                last_refresh_at=row.get("last_refresh_at"),
                freshness_seconds=age,
                freshness_sla_seconds=sla_seconds,
                freshness_ok=(age is not None and age <= sla_seconds),
            )
        log.info(
            "freshness_lookup",
            extra={
                "dataset": name,
                "date": str(response.partition_date),
                "status": response.status,
                "event": "dataset_freshness",
                "freshness_seconds": response.freshness_seconds,
            },
        )
        return response

    return app


app = create_app()
