#!/usr/bin/env python3
"""Run the test suite once and write scenario evidence to docs/evidence/results.md.

    python scripts/collect_evidence.py

The brief (§9) asks for evidence in the repository for each scenario. The
live GCP captures (query results / screenshots) are added on the deployed
project; this script produces the reproducible, automated evidence from the
local stack and links each scenario to the test that proves it.

It runs the service suites (each service has its own ``app`` package, so each
is a separate pytest process) plus the Spark suite in ONE pass, collects the
per-test outcomes from a JUnit XML report, and maps them to scenarios.
"""

from __future__ import annotations

import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / "docs" / "evidence" / "results.md"
REPORT_DIR = ROOT / ".pytest_reports"

SERVICE_SUITES = [
    "services/orders_api",
    "services/file_generator",
    "services/orders_extractor",
    "services/status_api",
    "services/pii_lookup",
]
SPARK_SUITE = "spark/tests"
OTHER_SUITE = "tests"

SCENARIO_TESTS = {
    "1. Extractor killed after page 50, rerun": [
        "services/orders_extractor/tests/test_extractor.py::test_kill_after_page_50_of_75_then_rerun_is_identical",
        "services/orders_extractor/tests/test_extractor.py::test_partial_run_is_invisible_and_can_retry_cleanly",
    ],
    "2. API chaos 30% 429 + 10% 5xx": [
        "services/orders_extractor/tests/test_extractor.py::test_call_with_retry_honours_retry_after_and_recovers",
        "services/orders_extractor/tests/test_extractor.py::test_call_with_retry_raises_after_budget",
        "services/orders_extractor/tests/test_extractor.py::test_token_bucket_limits_rate",
    ],
    "3. Backfill 14 days in parallel": [
        "services/orders_extractor/tests/test_extractor.py::test_logical_window_is_derived_from_logical_date",
        "services/orders_extractor/tests/test_extractor.py::test_rerun_of_complete_window_is_noop",
    ],
    "4. Order from 20 days ago changes to refunded": [
        "spark/tests/test_transforms.py::test_dedupe_keeps_latest_updated_at",
        "spark/tests/test_transform_job.py::test_rerun_is_idempotent",
    ],
    "5. Items file 5h late / corrected D-4": [
        "spark/tests/test_transform_job.py::test_transform_publishes_tokenised_partitioned_outputs",
    ],
    "6. Unknown customer / unknown product": [
        "services/file_generator/tests/test_file_generator.py",
    ],
    "7. Customer changes region mid-month": [
        "spark/tests/test_transform_job.py::test_scd2_region_change_mid_month_adds_new_version",
    ],
    "8. 0.05% malformed → 5% malformed": [
        "spark/tests/test_transform_job.py::test_malformed_rows_are_quarantined_with_reasons_and_run_continues",
        "spark/tests/test_transform_job.py::test_bad_record_threshold_exceeded_publishes_nothing",
    ],
    "9. Additive + breaking schema change": [
        "spark/tests/test_transform_job.py::test_additive_schema_change_flows_through",
        "spark/tests/test_transform_job.py::test_breaking_schema_change_is_blocked_before_processing",
    ],
    "10. Two runs for same date at once": [
        "spark/tests/test_transform_job.py::test_rerun_is_idempotent",
    ],
    "11. Analyst queries vault / support pii-lookup": [
        "services/pii_lookup/tests/test_pii_lookup.py",
    ],
    "12. Deletion request": [
        "scripts/deletion.py",
    ],
}


def _run_suite(cwd: Path, report: Path) -> None:
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            ".",
            "-q",
            "-p",
            "no:warnings",
            "--no-header",
            f"--junitxml={report}",
        ],
        cwd=str(cwd),
        check=False,
        capture_output=True,
        text=True,
        timeout=1800,
    )


def _collect(report: Path) -> dict[str, bool]:
    """Map ``<file>::<test>`` → pass/fail from a JUnit XML report."""
    out: dict[str, bool] = {}
    if not report.exists():
        return out
    root = ET.parse(report).getroot()
    for case in root.iter("testcase"):
        classname = case.get("classname", "")
        name = case.get("name", "")
        # classname looks like "tests.test_transforms" or "test_orders_api"
        file_part = classname.replace(".", "/") + ".py"
        failures = list(case.findall("failure")) + list(case.findall("error"))
        out[f"{file_part}::{name}"] = len(failures) == 0
    return out


def _lookup(results: dict[str, bool], node: str) -> bool | None:
    if node.endswith(".py"):
        prefix = node.replace(".py", "")
        hits = [ok for k, ok in results.items() if k.startswith(prefix)]
        return all(hits) if hits else None
    file_part, name = node.split("::", 1)
    for k, ok in results.items():
        if k.endswith(f"{file_part}::{name}"):
            return ok
    return None


def main() -> int:
    REPORT_DIR.mkdir(exist_ok=True)
    results: dict[str, bool] = {}

    for suite in SERVICE_SUITES:
        report = REPORT_DIR / (suite.replace("/", "_") + ".xml")
        _run_suite(ROOT / suite, report)
        results.update({k: v for k, v in _collect(report).items()})
        results.update({f"{suite}/{k}": v for k, v in _collect(report).items()})

    report = REPORT_DIR / "spark.xml"
    env = dict(os.environ)
    env.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            SPARK_SUITE,
            "-q",
            "-p",
            "no:warnings",
            f"--junitxml={report}",
        ],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=1800,
    )
    spark_results = _collect(report)
    results.update(spark_results)
    results.update({f"spark/tests/{k}": v for k, v in spark_results.items()})

    lines = [
        "# Scenario evidence — automated results",
        "",
        f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')} by `scripts/collect_evidence.py`.",
        "",
        "| # | Scenario | Test | Result |",
        "|---|---|---|---|",
    ]
    all_ok = True
    for scenario, nodes in SCENARIO_TESTS.items():
        for node in nodes:
            if node.endswith("deletion.py"):
                lines.append(
                    f"| {scenario} | `scripts/deletion.py` (dry-run plan) | see docs/runbook.md §6 | manual |"
                )
                continue
            ok = _lookup(results, node)
            if ok is None:
                lines.append(
                    f"| {scenario} | `{node.split('::')[-1]}` | not run | skipped |"
                )
                continue
            all_ok = all_ok and ok
            lines.append(
                f"| {scenario} | `{node.split('::')[-1]}` | {'pass' if ok else 'FAIL'} |"
            )
    lines.append("")
    lines.append(
        "Live GCP evidence (query results, screenshots, log excerpts) is captured on the deployed "
        "project and described in `docs/evidence/scenarios.md`."
    )
    EVIDENCE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {EVIDENCE} (all_ok={all_ok})")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
