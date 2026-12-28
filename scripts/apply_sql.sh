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
  "${ROOT}/sql/bigquery/01_datasets_and_tables.sql"; do
  echo "==> applying $(basename "$f")"
  sed "s/\${project}/${PROJECT_ID}/g" "$f" | bq query --project_id "${PROJECT_ID}" --use_legacy_sql=false --quiet
done

# BigQuery limits table-update operations in a single script. Apply each
# metadata statement separately so descriptions and labels are not dropped
# by a rate-limit failure.
python3 - "${PROJECT_ID}" "${ROOT}/sql/bigquery/descriptions.sql" <<'PY'
import subprocess
import sys
import time
import re

project, path = sys.argv[1:]
sql = open(path, encoding="utf-8").read().replace("${project}", project)
sql = re.sub(r"--[^\n]*", "", sql)
statements = []
buf = []
in_quote = False
for char in sql:
    if char == "'" and (not buf or buf[-1] != "\\"):
        in_quote = not in_quote
    if char == ";" and not in_quote:
        statement = "".join(buf).strip()
        if statement:
            statements.append(statement)
        buf = []
    else:
        buf.append(char)
if "".join(buf).strip():
    statements.append("".join(buf).strip())

for statement in statements:
    if not statement:
        continue
    subprocess.run(
        [
            "bq",
            "query",
            "--project_id",
            project,
            "--use_legacy_sql=false",
            "--format=none",
            "--quiet",
            statement,
        ],
        check=True,
    )
    time.sleep(2)
PY
echo "DDL + descriptions applied."
