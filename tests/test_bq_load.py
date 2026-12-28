"""Unit tests for the BigQuery loader (fake gateway, no GCP)."""

from __future__ import annotations

import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location(
    "bq_load", os.path.join(ROOT, "scripts", "bq_load.py")
)
bq_load = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bq_load)


class FakeGateway:
    def __init__(self, dq_rows=None):
        self.calls = []
        self.loads = []
        self.dq_rows = dq_rows or {}

    def query(self, sql, params):
        self.calls.append((sql, params))
        for key, rows in self.dq_rows.items():
            if key in sql:
                return rows
        return []

    def load_parquet(self, table, uri):
        self.loads.append((table, uri))


def _cfg(**overrides):
    cfg = bq_load.LoadConfig(
        project_id="proj",
        run_id="run-1",
        partition_date="2026-12-01",
        status="FINAL",
    )
    for k, v in overrides.items():
        setattr(cfg, k, v)
    return cfg


def test_split_statements_handles_comments_and_semicolons():
    sql = "-- a comment\nSELECT 1;\n-- another\nSELECT 2\nFROM t;\n"
    stmts = bq_load.split_statements(sql)
    assert stmts == ["SELECT 1", "SELECT 2\nFROM t"]


def test_load_runs_merges_dq_marts_and_sets_final_status():
    gw = FakeGateway()
    result = bq_load.run_load(
        _cfg(),
        gw,
        merges_sql="MERGE a USING b ON x WHEN MATCHED THEN UPDATE SET y = 1;",
        dq_sql="SELECT 'uniqueness' AS check_name;",
        marts={"01.sql": "CREATE OR REPLACE TABLE x AS SELECT 1;"},
    )
    assert result.status == "FINAL"
    assert result.dq_failures == []
    assert result.merges == ["merge-0"]
    assert result.marts == ["01.sql"]
    # final merge is the partition status
    last_sql, last_params = gw.calls[-1]
    assert "ops_audit.partition_status" in last_sql
    assert last_params["status"] == "FINAL"
    assert last_params["dq_status"] == "PASS"


def test_dq_failure_blocks_final_and_forces_provisional():
    gw = FakeGateway(dq_rows={"uniqueness": [{"check_name": "uniqueness"}]})
    result = bq_load.run_load(
        _cfg(),
        gw,
        merges_sql="MERGE a USING b ON x WHEN MATCHED THEN UPDATE SET y = 1;",
        dq_sql="SELECT 'uniqueness' AS check_name;",
        marts={},
    )
    assert result.status == "PROVISIONAL"
    assert result.dq_failures == ["uniqueness"]
    last_sql, last_params = gw.calls[-1]
    assert last_params["status"] == "PROVISIONAL"
    assert last_params["dq_status"] == "FAIL"


def test_staging_dq_failure_blocks_merges_and_marts():
    gw = FakeGateway(dq_rows={"uniqueness": [{"check_name": "uniqueness"}]})
    result = bq_load.run_load(
        _cfg(processed_root="/tmp/no-processed-data"),
        gw,
        merges_sql="MERGE a USING b ON x WHEN MATCHED THEN UPDATE SET y = 1;",
        staging_dq_sql="SELECT 'uniqueness' AS check_name;",
        dq_sql="",
        marts={"01.sql": "CREATE OR REPLACE TABLE x AS SELECT 1;"},
    )
    assert result.status == "PROVISIONAL"
    assert result.dq_failures == ["uniqueness"]
    assert result.merges == []
    assert result.marts == []


def test_project_placeholder_is_rendered_not_parameterised():
    gw = FakeGateway()
    bq_load.run_load(
        _cfg(),
        gw,
        merges_sql="MERGE `${project}.curated.orders` T USING S;",
        dq_sql="",
        marts={},
    )
    merge_sql, _ = gw.calls[0]
    assert "`proj.curated.orders`" in merge_sql
    assert "${project}" not in merge_sql


def test_sql_files_parse_into_statements():
    merges = bq_load.split_statements(
        (bq_load.ROOT / "sql" / "bigquery" / "02_merges.sql").read_text()
    )
    assert len(merges) >= 9
    assert all("--" not in s for s in merges)
    dq = bq_load.split_statements(
        (bq_load.ROOT / "sql" / "dq" / "dq_gates.sql").read_text()
    )
    assert len(dq) >= 8
    marts = list((bq_load.ROOT / "sql" / "marts").glob("*.sql"))
    assert len(marts) == 8
