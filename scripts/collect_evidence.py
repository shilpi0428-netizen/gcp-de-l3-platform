#!/usr/bin/env python3
"""Run the local test suite and write scenario evidence to docs/evidence/results.md.

    python scripts/collect_evidence.py

The brief (§9) asks for evidence in the repository for each scenario. The
live GCP captures (query results / screenshots) are added on the deployed
project; this script produces the reproducible, automated evidence from the
local stack and links each scenario to the test that proves it.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / "docs" / "evidence" / "results.md"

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
        "services/file_generator/tests/test_file_generator.py",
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


def run_pytest(node: str) -> tuple[bool, str]:
    if node.endswith(".py") and "::" not in node:
        target = str(ROOT / node)
    else:
        target = str(ROOT / node.split("::")[0]) + (
            "::" + node.split("::")[1] if "::" in node else ""
        )
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", target, "-q", "-p", "no:warnings"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        timeout=600,
    )
    tail = (proc.stdout or "").strip().splitlines()[-1] if proc.stdout.strip() else ""
    return proc.returncode == 0, tail


def main() -> int:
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
                    f"| {scenario} | `scripts/deletion.py` (dry-run plan) | see docs/runbook.md §6 | ⚪ manual |"
                )
                continue
            ok, tail = run_pytest(node)
            all_ok = all_ok and ok
            lines.append(
                f"| {scenario} | `{node.split('::')[-1]}` | {'✅ pass' if ok else '❌ fail'} — {tail} |"
            )
    lines.append("")
    lines.append(
        "Live GCP evidence (query results, screenshots, log excerpts) is captured on the deployed project and described in `docs/evidence/scenarios.md`."
    )
    EVIDENCE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {EVIDENCE} (all_ok={all_ok})")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
