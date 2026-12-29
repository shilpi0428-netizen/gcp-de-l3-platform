#!/usr/bin/env python3
"""Load processed Parquet → BigQuery staging → curated (MERGE) → marts.

Called by the Airflow DAG after the Spark transform job succeeds:

    python scripts/bq_load.py --date 2026-12-01 --run-id transform-2026-12-01

Steps
-----
1. Load ``processed/<dataset>`` Parquet into ``staging.<dataset>`` for the
   touched partitions only (load jobs, WRITE_TRUNCATE per partition).
2. Execute the versioned MERGE SQL (``sql/bigquery/02_merges.sql``) with
   query parameters — incremental, idempotent, out-of-order safe.
3. Run the DQ gates (``sql/dq/dq_gates.sql``) and write ``ops.dq_results``.
4. Rebuild the marts (``sql/marts/*.sql``) for the affected window.
5. Update ``ops.partition_status`` (PROVISIONAL / FINAL).

The module exposes ``run_load(...)`` so it is unit-testable with a fake BQ
client (see tests/test_bq_load.py).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from decimal import Decimal
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

log = logging.getLogger("bq_load")

ROOT = Path(__file__).resolve().parent.parent


# ------------------------------------------------------------------ config ---
@dataclass
class LoadConfig:
    project_id: str = "local-project"
    run_id: str = ""
    partition_date: str = ""
    start_date: str = ""
    end_date: str = ""
    grace_days: int = 3
    status: str = "PROVISIONAL"
    dq_status: str = "UNKNOWN"
    row_count: int = 0
    freshness_sla_seconds: int = 3600
    processed_root: str = ""
    dataset: str = "orders"
    run_marts: bool = True
    run_dq: bool = True
    force_status: bool = False
    pipeline_run: str = ""
    refreshed_by: str = "pipeline"


# --------------------------------------------------------------- SQL files ---
def _read_sql(name: str) -> str:
    return (ROOT / "sql" / name).read_text(encoding="utf-8")


def split_statements(sql: str) -> list[str]:
    """Split a SQL file into statements on ``;`` at line ends (comment-aware)."""
    statements: list[str] = []
    buf: list[str] = []
    for line in sql.splitlines():
        stripped = line.strip()
        if stripped.startswith("--") and not buf:
            continue
        buf.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(buf).strip()
            stmt = re.sub(r"--[^\n]*", "", stmt)
            stmt = stmt.strip().rstrip(";").strip()
            if stmt:
                statements.append(stmt)
            buf = []
    tail = "\n".join(buf).strip()
    if tail:
        statements.append(re.sub(r"--[^\n]*", "", tail).strip())
    return statements


# ------------------------------------------------------------- fake-friendly --
class BigQueryGateway:
    """Thin wrapper around google-cloud-bigquery (injectable for tests)."""

    def __init__(self, client: Any):
        self.client = client

    def query(self, sql: str, params: dict[str, Any]) -> list[dict]:
        from google.cloud import bigquery

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(name, _bq_type(value), value)
                for name, value in params.items()
            ]
        )
        rows = self.client.query(sql, job_config=job_config).result()
        return [dict(r) for r in rows]

    def load_parquet(
        self, table: str, uri: str, partition_field: str | None = None
    ) -> None:
        from google.cloud import bigquery

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            # The DDL defines strict schemas (some REQUIRED columns); Parquet
            # files from Spark mark nullable. Use the existing table schema
            # instead of autodetect so the load matches the DDL exactly.
            autodetect=False,
        )
        try:
            existing = self.client.get_table(table)
            job_config.schema = existing.schema
            # Map columns by name (Parquet column order can differ).
            job_config.parquet_options = (
                bigquery.ParquetOptions(enable_list_inference=True)
            )
        except Exception:  # noqa: BLE001 - table may not exist yet
            job_config.autodetect = True
        if partition_field:
            job_config.time_partitioning = bigquery.TimePartitioning(
                field=partition_field
            )
        # BigQuery load jobs require a trailing slash or wildcard for directories;
        # a bare ``gs://bucket/prefix`` is treated as a single object and 404s.
        if uri.startswith("gs://") and not uri.endswith("*") and not uri.endswith("/"):
            uri = uri + "/*"
        self.client.load_table_from_uri(uri, table, job_config=job_config).result()


def _bq_type(value: Any) -> str:
    if isinstance(value, bool):
        return "BOOL"
    if isinstance(value, int):
        return "INT64"
    if isinstance(value, float):
        return "FLOAT64"
    if isinstance(value, Decimal):
        return "NUMERIC"
    if isinstance(value, date):
        return "DATE"
    return "STRING"


def _render(sql: str, project: str) -> str:
    """Replace `${project}` with the actual project id (not a query param —
    dataset identifiers cannot be parameters in BigQuery)."""
    return sql.replace("${project}", project)


def _record_dq_failure(
    gateway: Any, project: str, params: dict[str, Any], row: dict[str, Any]
) -> None:
    gateway.query(
        f"""
        INSERT INTO `{project}.ops_audit.dq_results`
          (run_date, run_id, dag_id, check_name, dataset, partition_date,
           status, metric_value, threshold, details, checked_at)
        VALUES (
          @partition_date, @run_id, @pipeline_run, @check_name, @dataset,
          @partition_date, 'FAIL', @metric_value, @threshold,
          'pre-publish staging gate', CURRENT_TIMESTAMP()
        )
        """,
        {
            **params,
            "check_name": row.get("check_name", "unknown"),
            "dataset": row.get("dataset", "unknown"),
            "metric_value": row.get("metric_value", 0),
            "threshold": row.get("threshold", 0),
        },
    )


# ------------------------------------------------------------------- loader --
@dataclass
class LoadResult:
    run_id: str
    partition_date: str
    merges: list[str] = field(default_factory=list)
    dq_failures: list[str] = field(default_factory=list)
    marts: list[str] = field(default_factory=list)
    status: str = "PROVISIONAL"
    row_count: int = 0


# (staging table, processed dataset dir, curated target)
MERGE_TARGETS = [
    ("staging.orders", "orders", "curated.orders"),
    ("staging.order_items", "order_items", "curated.order_items"),
    ("staging.customers", "dim_customer", "curated.dim_customer"),
    ("staging.customer_pii", "customer_pii", "pii_vault.customer_pii"),
    ("staging.products", "dim_product", "curated.dim_product"),
    ("staging.fx_rates", "fx_rates", "curated.fx_rates"),
    ("staging.order_reconciliation", "order_reconciliation", "curated.order_reconciliation"),
]


def run_load(
    cfg: LoadConfig,
    gateway: Any,
    *,
    merges_sql: str | None = None,
    dq_sql: str | None = None,
    staging_dq_sql: str | None = None,
    marts: dict[str, str] | None = None,
) -> LoadResult:
    """Execute the load sequence for one partition.

    ``gateway`` is anything with ``query(sql, params)`` and
    ``load_parquet(table, uri)`` — a ``BigQueryGateway`` in production or a
    fake in unit tests.
    """
    result = LoadResult(run_id=cfg.run_id, partition_date=cfg.partition_date)
    project = cfg.project_id
    params = {
        "run_id": cfg.run_id,
        "partition_date": cfg.partition_date,
        "start_date": cfg.start_date or cfg.partition_date,
        "end_date": cfg.end_date or cfg.partition_date,
        "run_date": cfg.partition_date,
        "grace_days": cfg.grace_days,
        "dataset": cfg.dataset,
        "status": cfg.status,
        "row_count": cfg.row_count,
        "dq_status": cfg.dq_status,
        "pipeline_run": cfg.pipeline_run or cfg.run_id,
        "freshness_sla_seconds": cfg.freshness_sla_seconds,
        "refreshed_by": cfg.refreshed_by,
        "force_status": "true" if cfg.force_status else "false",
    }

    # 1. load processed parquet into staging (only datasets present).  The
    # staging rows are scoped by run_id, so clear this run's prior rows first
    # (idempotent re-run of the loader for the same run_id cannot duplicate).
    if cfg.processed_root:
        for staged, processed_dataset, _target in MERGE_TARGETS:
            table = f"{project}.{staged}"
            path = os.path.join(cfg.processed_root, processed_dataset)
            if os.path.isdir(path) or str(path).startswith("gs://"):
                if "run_id" in _table_columns(staged):
                    gateway.query(
                        f"DELETE FROM `{table}` WHERE run_id = @run_id",
                        {"run_id": cfg.run_id},
                    )
                gateway.load_parquet(table, path)
                log.info("staged %s -> %s", path, staged)

    # 2. Pre-publish DQ gates: validate staging before any curated/mart MERGE.
    if cfg.processed_root:
        staging_statements = split_statements(
            staging_dq_sql
            if staging_dq_sql is not None
            else _read_sql("dq/dq_staging_gates.sql")
        )
        for stmt in staging_statements:
            rows = gateway.query(_render(stmt, project), params)
            for row in rows:
                result.dq_failures.append(row.get("check_name", "unknown"))
                if cfg.processed_root:
                    _record_dq_failure(gateway, project, params, row)
        if result.dq_failures:
            result.status = "PROVISIONAL"
            gateway.query(
                _partition_status_sql(project),
                {
                    **params,
                    "status": result.status,
                    "dq_status": "FAIL",
                },
            )
            return result

    # 3. MERGE statements (the statement index selects which ones apply)
    statements = split_statements(
        merges_sql if merges_sql is not None else _read_sql("bigquery/02_merges.sql")
    )
    if merges_sql is not None:
        statements = split_statements(merges_sql)
    for i, stmt in enumerate(statements):
        # only run the MERGE blocks relevant to the datasets loaded this run;
        # the full file is idempotent so we simply run them all in order
        gateway.query(_render(stmt, project), params)
        result.merges.append(f"merge-{i}")

    # 4. Post-MERGE DQ gates — collect failures
    if cfg.run_dq:
        dq_statements = split_statements(
            dq_sql if dq_sql is not None else _read_sql("dq/dq_gates.sql")
        )
        for stmt in dq_statements:
            rows = gateway.query(_render(stmt, project), params)
            if rows:
                result.dq_failures.append(rows[0].get("check_name", "unknown"))
                if cfg.processed_root:
                    _record_dq_failure(gateway, project, params, rows[0])

    # 5. rebuild marts for the window
    if cfg.run_marts:
        mart_sql = (
            marts
            if marts is not None
            else {
                p.name: p.read_text(encoding="utf-8")
                for p in sorted((ROOT / "sql" / "marts").glob("*.sql"))
            }
        )
        for name, sql in mart_sql.items():
            gateway.query(_render(sql, project), params)
            result.marts.append(name)

    # 6. partition status (PROVISIONAL / FINAL) — only promote to FINAL when
    #    the DQ gates all passed
    if result.dq_failures:
        result.status = "PROVISIONAL"
    else:
        result.status = cfg.status
    # Compute the actual row count for the partition from curated.orders (the
    # loader may be invoked without --row-count; status-api must not show 0).
    if not cfg.row_count:
        try:
            counted = gateway.query(
                _render(
                    "SELECT COUNT(*) AS n FROM `${project}.curated.orders` "
                    "WHERE order_date = DATE(@partition_date)",
                    project,
                ),
                params,
            )
            if counted:
                params["row_count"] = int(counted[0].get("n") or 0)
                result.row_count = params["row_count"]
        except Exception:  # noqa: BLE001
            pass
    status_stmt = _partition_status_sql(project)
    gateway.query(
        status_stmt,
        {
            **params,
            "status": result.status,
            "dq_status": "FAIL" if result.dq_failures else "PASS",
        },
    )
    return result


def _table_columns(staging_table: str) -> set[str]:
    """Columns that carry run_id in the staging layer (all but customer_pii
    also carry run_id; staging.customer_pii has run_id too — see DDL)."""
    return {"run_id"}


def _processed_dataset_for(staging_table: str) -> str:
    return {
        "orders": "orders",
        "order_items": "order_items",
        "customers": "dim_customer",
        "products": "dim_product",
        "fx_rates": "fx_rates",
        "order_reconciliation": "order_reconciliation",
    }.get(staging_table, staging_table)


def _partition_status_sql(project: str) -> str:
    return f"""
MERGE `{project}.ops_audit.partition_status` T
USING (
  SELECT @dataset AS dataset, DATE(@partition_date) AS partition_date,
         @status AS status, CURRENT_TIMESTAMP() AS last_refresh_at,
         @row_count AS row_count, @dq_status AS dq_status, @run_id AS run_id,
         @pipeline_run AS pipeline_run,
         @freshness_sla_seconds AS freshness_sla_seconds,
         @refreshed_by AS last_refreshed_by
) S
ON T.dataset = S.dataset AND T.partition_date = S.partition_date
WHEN MATCHED THEN UPDATE SET
  status = S.status, last_refresh_at = S.last_refresh_at,
  row_count = S.row_count, dq_status = S.dq_status, run_id = S.run_id,
  pipeline_run = S.pipeline_run,
  freshness_sla_seconds = S.freshness_sla_seconds,
  last_refreshed_by = S.last_refreshed_by
WHEN NOT MATCHED THEN
  INSERT (dataset, partition_date, status, last_refresh_at, row_count,
          dq_status, run_id, pipeline_run, freshness_sla_seconds, last_refreshed_by)
  VALUES (S.dataset, S.partition_date, S.status, S.last_refresh_at, S.row_count,
          S.dq_status, S.run_id, S.pipeline_run, S.freshness_sla_seconds,
          S.last_refreshed_by)
"""


# ------------------------------------------------------------------- entry ---
def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description="Load processed Parquet into BigQuery")
    parser.add_argument("--date", required=True, help="partition date YYYY-MM-DD")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--start-date", default="")
    parser.add_argument("--end-date", default="")
    parser.add_argument(
        "--status", default="PROVISIONAL", choices=["PROVISIONAL", "FINAL"]
    )
    parser.add_argument(
        "--processed-root", default=os.environ.get("PROCESSED_ROOT", "")
    )
    parser.add_argument(
        "--project", default=os.environ.get("PROJECT_ID", "local-project")
    )
    parser.add_argument(
        "--grace-days", type=int, default=int(os.environ.get("GRACE_DAYS", "3"))
    )
    parser.add_argument("--no-marts", action="store_true")
    parser.add_argument("--no-dq", action="store_true")
    parser.add_argument("--force-status", action="store_true")
    args = parser.parse_args(argv)

    from google.cloud import bigquery

    gateway = BigQueryGateway(bigquery.Client(project=args.project))
    cfg = LoadConfig(
        project_id=args.project,
        run_id=args.run_id,
        partition_date=args.date,
        start_date=args.start_date or args.date,
        end_date=args.end_date or args.date,
        grace_days=args.grace_days,
        status=args.status,
        processed_root=args.processed_root,
        run_marts=not args.no_marts,
        run_dq=not args.no_dq,
        force_status=args.force_status,
    )
    result = run_load(cfg, gateway)
    print(json.dumps(result.__dict__, default=str))
    return 1 if result.dq_failures else 0


if __name__ == "__main__":
    sys.exit(main())
