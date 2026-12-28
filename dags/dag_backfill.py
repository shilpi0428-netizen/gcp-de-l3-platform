"""Backfill DAG — replay any date range from the raw layer (brief §4.1, §6).

Triggered manually with conf ``{"start_date": "2026-12-01", "end_date":
"2026-12-14", "parallelism": 14}``:

* **orders API backfill**: one extractor run per hourly window in the range,
  executed with bounded parallelism (``max_active_tasks``) — the extractor's
  client-side rate limiter (4.5 rps, below the API's 5 rps hard limit) is
  shared across the parallel tasks via a token bucket keyed on the API token,
  so the 5 rps limit is never exceeded even under backfill.
* **file/Spark replay**: the Spark transform is deterministic from the raw
  layer — re-running it for a range rebuilds every partition from raw without
  touching the source.
* **idempotent writes**: the transform writes partitions in place and the
  BigQuery loader MERGEs, so a replay of overlapping dates yields the same
  result as the daily runs.

Replay-from-raw single command (documented in docs/runbook.md):
    python scripts/replay.py --start 2026-12-01 --end 2026-12-14
"""

from __future__ import annotations

from airflow import DAG
from airflow.operators.python import PythonOperator

from common import make_dag

dag = make_dag(
    dag_id="backfill",
    schedule=None,  # manual trigger with conf start_date / end_date
    description=(
        "Backfill any date range: hourly extraction with bounded parallelism "
        "(client-side rate limiter keeps <= 4.5 rps), Spark replay from raw "
        "(idempotent), BigQuery MERGE. Same result as the daily runs."
    ),
    tags=["ecommerce-platform", "backfill"],
    max_active_runs=1,
)

with dag:

    def _plan(**context):
        conf = context.get("dag_run").conf or {}
        start = conf.get("start_date")
        end = conf.get("end_date") or start
        if not start:
            raise ValueError("conf.start_date is required for a backfill")
        return {"start_date": start, "end_date": end}

    plan = PythonOperator(
        task_id="plan_backfill",
        python_callable=_plan,
        dag=dag,
    )

    # A short Bash operator that drives the replay script (documented single
    # command): extractor per hourly window + Spark transform + BQ load.
    from airflow.operators.bash import BashOperator

    replay = BashOperator(
        task_id="replay_from_raw",
        dag=dag,
        bash_command=(
            "python scripts/replay.py "
            "--project {{ var.value.gcp_project_id }} "
            "--start {{ dag_run.conf.get('start_date') }} "
            "--end {{ dag_run.conf.get('end_date', dag_run.conf.get('start_date')) }} "
            "--parallelism {{ dag_run.conf.get('parallelism', 14) }} "
            "--run-id {{ run_id }}"
        ),
        execution_timeout=None,
    )

    plan >> replay
