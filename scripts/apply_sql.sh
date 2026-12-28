#!/usr/bin/env bash
# Apply the BigQuery DDL + descriptions for a project.
#   scripts/apply_sql.sh [PROJECT_ID]
# DDL: staging (00), curated/marts/ops/audit/pii_vault (01), column
# descriptions + labels (descriptions.sql).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT_ID="${1:-${PROJECT_ID:-$(gcloud config get-value project)}}"
for f in \
  "${ROOT}/sql/bigquery/00_staging_tables.sql" \
  "${ROOT}/sql/bigquery/01_datasets_and_tables.sql" \
  "${ROOT}/sql/bigquery/descriptions.sql"; do
  echo "==> applying $(basename "$f")"
  sed "s/\${project}/${PROJECT_ID}/g" "$f" | bq query --project_id "${PROJECT_ID}" --use_legacy_sql=false --quiet
done
echo "DDL + descriptions applied."
