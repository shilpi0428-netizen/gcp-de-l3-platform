#!/usr/bin/env bash
# Apply the BigQuery DDL + MERGE/DQ/mart SQL for a project.
#   scripts/apply_sql.sh [PROJECT_ID]
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT_ID="${1:-${PROJECT_ID:-$(gcloud config get-value project)}}"
for f in "${ROOT}/sql/bigquery/00_staging_tables.sql" "${ROOT}/sql/bigquery/01_datasets_and_tables.sql"; do
  echo "==> applying $(basename "$f")"
  sed "s/\${project}/${PROJECT_ID}/g" "$f" | bq query --project_id "${PROJECT_ID}" --use_legacy_sql=false --quiet
done
echo "DDL applied."
