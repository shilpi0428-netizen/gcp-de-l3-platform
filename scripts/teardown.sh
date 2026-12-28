#!/usr/bin/env bash
# =============================================================================
# Teardown — removes everything created by this platform (brief §1, §8).
#
#   scripts/teardown.sh            # terraform destroy + delete buckets
#   scripts/teardown.sh --keep-state   # keep the Terraform state bucket
#
# Cost discipline: this is the command that stops all spend.
# =============================================================================
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-us-central1}"
NAME_PREFIX="${NAME_PREFIX:-ecom-l3}"
ENVIRONMENT="${ENVIRONMENT:-dev}"
TF_DIR="${ROOT}/infra/terraform"
STATE_BUCKET="${TF_STATE_BUCKET:-${PROJECT_ID}-tf-state}"
KEEP_STATE="${1:-}"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "(unset)" ]]; then
  echo "ERROR: set PROJECT_ID"; exit 1
fi

echo "==> Pausing / deleting Composer first (largest cost)"
gcloud composer environments delete "${NAME_PREFIX}-composer" \
  --location "${REGION}" --project "${PROJECT_ID}" --quiet 2>/dev/null || true

echo "==> terraform destroy"
terraform -chdir="${TF_DIR}" destroy -auto-approve \
  -var="project_id=${PROJECT_ID}" \
  -var="region=${REGION}" \
  -var="name_prefix=${NAME_PREFIX}" \
  -var="environment=${ENVIRONMENT}" \
  ${TERRAFORM_EXTRA_VARS:-}

echo "==> Delete any remaining generated buckets"
for suffix in landing raw processed quarantine spark functions; do
  b="${NAME_PREFIX}-${ENVIRONMENT}-${suffix}-${PROJECT_ID}"
  if gcloud storage buckets describe "gs://${b}" >/dev/null 2>&1; then
    gcloud storage rm -r "gs://${b}" --quiet || true
  fi
done

if [[ "${KEEP_STATE}" != "--keep-state" && -n "${STATE_BUCKET}" ]]; then
  echo "==> Delete Terraform state bucket gs://${STATE_BUCKET}"
  gcloud storage rm -r "gs://${STATE_BUCKET}" --quiet 2>/dev/null || true
fi

echo "==> Teardown complete — all billable resources removed."
