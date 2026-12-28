#!/usr/bin/env bash
# Rotate a Secret Manager secret (orders-api token or tokenisation key).
#   scripts/rotate_secret.sh <secret-id> [new-value]
# With no value, a fresh random value is generated (token: hex, key: base64).
set -euo pipefail
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project)}"
SECRET_ID="${1:?secret id required}"
NEW_VALUE="${2:-}"
if [[ -z "${NEW_VALUE}" ]]; then
  NEW_VALUE="$(openssl rand -base64 32)"
fi
printf '%s' "${NEW_VALUE}" | gcloud secrets versions add "${SECRET_ID}" --project "${PROJECT_ID}" --data-file=-
echo "Rotated ${SECRET_ID} (latest version now active; old version kept for rollback)."
