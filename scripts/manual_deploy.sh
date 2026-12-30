#!/usr/bin/env bash
# =============================================================================
# Manual deploy helper — safe, step-by-step, idempotent.
#
#   export PROJECT_ID=forbes-advisor-519018      # billing-enabled project
#   export REGION=us-central1
#   export BILLING_ACCOUNT_ID=...                # optional: $50 budget alert
#   export ALERT_EMAIL=you@example.com           # optional: monitoring alerts
#   scripts/manual_deploy.sh                     # full deploy
#   scripts/manual_deploy.sh --dry-run           # print commands only
#   scripts/manual_deploy.sh --from 4            # resume from step 4
#
# Steps:
#   1  preflight checks (gcloud, terraform, billing, APIs)
#   2  Terraform state bucket + backend.hcl
#   3  Terraform init + base apply (no Cloud Run yet)
#   4  Enable Cloud Build APIs + IAM for the Cloud Build SA
#   5  Build + push 6 images
#   6  Terraform apply with Cloud Run (services + jobs + alerts)
#   7  Apply BigQuery DDL + descriptions
#   8  Set real secrets (orders-api token, tokenisation key)
#   9  Upload Spark / DAG / SQL bundles + Composer variables
#  10  Seed orders-api dataset + first file-generator run
#
# Why this exists: `scripts/deploy.sh` is the one-liner, but it assumes a
# pristine project (no existing Terraform state, Cloud Build bucket present,
# IAM already set). This script checks each condition first and prints a
# clear "FIX:" message when something needs a manual gcloud step.
# =============================================================================
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-us-central1}"
NAME_PREFIX="${NAME_PREFIX:-ecom-l3}"
ENVIRONMENT="${ENVIRONMENT:-dev}"
BILLING_ACCOUNT_ID="${BILLING_ACCOUNT_ID:-}"
ALERT_EMAIL="${ALERT_EMAIL:-}"
TF_DIR="${ROOT}/infra/terraform"
STATE_BUCKET="${TF_STATE_BUCKET:-${PROJECT_ID}-tf-state}"
IMAGE_TAG="${IMAGE_TAG:-$(git -C "${ROOT}" rev-parse --short HEAD 2>/dev/null || echo latest)}"
DRY_RUN=false
START_STEP=1

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=true; shift ;;
    --from) START_STEP="${2:?step number}"; shift 2 ;;
    -h|--help) sed -n '2,30p' "$0"; exit 0 ;;
    *) echo "Unknown arg: $1"; exit 2 ;;
  esac
done

say() { printf '\n==> %s\n' "$*"; }
run() {
  if [[ "$DRY_RUN" == "true" ]]; then printf '  [dry-run] %s\n' "$*"; else "$@"; fi
}
die() { printf '\nERROR: %s\n' "$*" >&2; exit 1; }

# ---------------------------------------------------------------------------
say "Step 1/10 — preflight"
[[ -n "${PROJECT_ID}" && "${PROJECT_ID}" != "(unset)" ]] || die "PROJECT_ID is not set. Run: export PROJECT_ID=<your-project-id>"
command -v gcloud >/dev/null || die "gcloud CLI not found. Install: https://cloud.google.com/sdk/docs/install"
command -v terraform >/dev/null || die "terraform not found. Install: https://developer.hashicorp.com/terraform/downloads"
command -v python3 >/dev/null || die "python3 not found"
command -v openssl >/dev/null || die "openssl not found"

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)' 2>/dev/null || true)"
[[ -n "${PROJECT_NUMBER}" ]] || die "Cannot read project ${PROJECT_ID}. Check 'gcloud auth login' and the project id."
echo "  project=${PROJECT_ID} number=${PROJECT_NUMBER} region=${REGION} prefix=${NAME_PREFIX} tag=${IMAGE_TAG}"

# Billing check: BigQuery DML/MERGE + budget alerts need a billing-enabled project.
BILLING_ENABLED="$(gcloud billing projects describe "${PROJECT_ID}" --format='value(billingEnabled)' 2>/dev/null || echo unknown)"
echo "  billingEnabled=${BILLING_ENABLED}"
if [[ "${BILLING_ENABLED}" == "False" ]]; then
  die "Billing is NOT enabled on ${PROJECT_ID}. BigQuery MERGE/DML and the budget alert need billing. Link a billing account (Free Trial is fine) then rerun."
fi
if [[ -z "${BILLING_ACCOUNT_ID}" ]]; then
  echo "  NOTE: BILLING_ACCOUNT_ID not set — the \$50 budget alert will be skipped."
  echo "        List accounts: gcloud billing accounts list"
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 2 ]]; then
say "Step 2/10 — Terraform state bucket"
if gcloud storage buckets describe "gs://${STATE_BUCKET}" >/dev/null 2>&1; then
  echo "  state bucket gs://${STATE_BUCKET} already exists — reusing it"
else
  run gcloud storage buckets create "gs://${STATE_BUCKET}" \
    --project "${PROJECT_ID}" --location "${REGION}" --uniform-bucket-level-access
  run gcloud storage buckets update "gs://${STATE_BUCKET}" --versioning
fi
cat > "${TF_DIR}/backend.hcl" <<EOF
bucket = "${STATE_BUCKET}"
prefix = "ecommerce-platform"
EOF
echo "  wrote ${TF_DIR}/backend.hcl"
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 3 ]]; then
say "Step 3/10 — enable bootstrap APIs + Terraform init + base apply"
run gcloud services enable serviceusage.googleapis.com cloudresourcemanager.googleapis.com \
  storage.googleapis.com --project "${PROJECT_ID}"
run terraform -chdir="${TF_DIR}" init -reconfigure -backend-config=backend.hcl

# If Cloud Run already exists, images must already exist too — keep them.
CREATE_CLOUD_RUN=false
if gcloud run services describe "${NAME_PREFIX}-orders-api" --region "${REGION}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  CREATE_CLOUD_RUN=true
  echo "  orders-api already exists — Cloud Run resources will be kept"
fi
run terraform -chdir="${TF_DIR}" apply -auto-approve \
  -var="project_id=${PROJECT_ID}" \
  -var="project_number=${PROJECT_NUMBER}" \
  -var="region=${REGION}" \
  -var="name_prefix=${NAME_PREFIX}" \
  -var="environment=${ENVIRONMENT}" \
  -var="image_tag=${IMAGE_TAG}" \
  -var="billing_account=${BILLING_ACCOUNT_ID}" \
  -var="alert_email=${ALERT_EMAIL}" \
  -var="create_cloud_run_services=${CREATE_CLOUD_RUN}" \
  -var="enable_monitoring_alerts=false"
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 4 ]]; then
say "Step 4/10 — Cloud Build APIs + IAM"
run gcloud services enable cloudbuild.googleapis.com artifactregistry.googleapis.com --project "${PROJECT_ID}"
run gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

# First-run projects may not have the default Cloud Build bucket yet. Ensure it.
CLOUD_BUILD_BUCKET="${PROJECT_ID}_cloudbuild"
if ! gcloud storage buckets describe "gs://${CLOUD_BUILD_BUCKET}" >/dev/null 2>&1; then
  echo "  Cloud Build source bucket missing; creating gs://${CLOUD_BUILD_BUCKET}"
  run gcloud storage buckets create "gs://${CLOUD_BUILD_BUCKET}" --project "${PROJECT_ID}" --location "${REGION}"
fi
# Compute Engine default SA is the build runner here. Grant it what it needs.
CLOUD_BUILD_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"
run gcloud storage buckets add-iam-policy-binding "gs://${CLOUD_BUILD_BUCKET}" \
  --member="serviceAccount:${CLOUD_BUILD_SA}" --role="roles/storage.objectViewer" \
  --project "${PROJECT_ID}" >/dev/null
for role in roles/logging.logWriter roles/artifactregistry.writer roles/cloudbuild.builds.builder; do
  if [[ "$DRY_RUN" == "true" ]]; then echo "  [dry-run] grant ${role} to ${CLOUD_BUILD_SA}"; else
    gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
      --member="serviceAccount:${CLOUD_BUILD_SA}" --role="${role}" --quiet >/dev/null 2>&1 || echo "  (skip) ${role}"
  fi
done
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 5 ]]; then
say "Step 5/10 — build + push 6 images"
REGISTRY="${REGION}-docker.pkg.dev/${PROJECT_ID}/platform"
build_push() {
  local name="$1" context="$2" dockerfile="$3"
  echo "  building ${name}..."
  if [[ "$DRY_RUN" == "true" ]]; then
    echo "  [dry-run] gcloud builds submit ${context} -> ${REGISTRY}/${name}:${IMAGE_TAG}"
    return
  fi
  if [[ "${dockerfile}" == "scripts/Dockerfile.bq_loader" ]]; then
    gcloud builds submit "${context}" --project "${PROJECT_ID}" \
      --config "${ROOT}/scripts/cloudbuild-bq-loader.yaml" \
      --substitutions "_IMAGE=${REGISTRY}/${name}:${IMAGE_TAG}" \
      --timeout=1200s --quiet >/dev/null
  else
    gcloud builds submit "${context}" --project "${PROJECT_ID}" \
      --tag "${REGISTRY}/${name}:${IMAGE_TAG}" --timeout=1200s --quiet >/dev/null
  fi
}
build_push orders-api       "${ROOT}/services/orders_api"       "Dockerfile"
build_push file-generator   "${ROOT}/services/file_generator"   "Dockerfile"
build_push orders-extractor "${ROOT}/services/orders_extractor" "Dockerfile"
build_push status-api       "${ROOT}/services/status_api"       "Dockerfile"
build_push pii-lookup       "${ROOT}/services/pii_lookup"       "Dockerfile"
build_push bq-loader        "${ROOT}"                          "scripts/Dockerfile.bq_loader"
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 6 ]]; then
say "Step 6/10 — Terraform apply with Cloud Run + alerts"
run terraform -chdir="${TF_DIR}" apply -auto-approve \
  -var="project_id=${PROJECT_ID}" \
  -var="project_number=${PROJECT_NUMBER}" \
  -var="region=${REGION}" \
  -var="name_prefix=${NAME_PREFIX}" \
  -var="environment=${ENVIRONMENT}" \
  -var="image_tag=${IMAGE_TAG}" \
  -var="billing_account=${BILLING_ACCOUNT_ID}" \
  -var="alert_email=${ALERT_EMAIL}" \
  -var="create_cloud_run_services=true" \
  -var="enable_monitoring_alerts=true"
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 7 ]]; then
say "Step 7/10 — apply BigQuery DDL + descriptions"
run "${ROOT}/scripts/apply_sql.sh" "${PROJECT_ID}"
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 8 ]]; then
say "Step 8/10 — set real secrets if placeholders"
TOKEN_SECRET="${NAME_PREFIX}-orders-api-token"
KEY_SECRET="${NAME_PREFIX}-tokenisation-key"
if [[ "$DRY_RUN" == "true" ]]; then
  echo "  [dry-run] ensure secret ${TOKEN_SECRET} and ${KEY_SECRET} have real values"
else
  TOKEN_VALUE="$(gcloud secrets versions access latest --secret "${TOKEN_SECRET}" --project "${PROJECT_ID}" 2>/dev/null || true)"
  KEY_VALUE="$(gcloud secrets versions access latest --secret "${KEY_SECRET}" --project "${PROJECT_ID}" 2>/dev/null || true)"
  if [[ -z "${TOKEN_VALUE}" || "${TOKEN_VALUE}" == "replace-me-orders-api-token" ]]; then
    gcloud secrets versions add "${TOKEN_SECRET}" --project "${PROJECT_ID}" --data-file=<(openssl rand -hex 32)
    echo "  rotated ${TOKEN_SECRET}"
  fi
  if [[ -z "${KEY_VALUE}" || "${KEY_VALUE}" == "replace-me-tokenisation-key" ]]; then
    gcloud secrets versions add "${KEY_SECRET}" --project "${PROJECT_ID}" --data-file=<(openssl rand -base64 32)
    echo "  rotated ${KEY_SECRET}"
  fi
  gcloud run services update "${NAME_PREFIX}-orders-api" --region "${REGION}" --project "${PROJECT_ID}" \
    --update-env-vars "ORDERS_API_SECRET=projects/${PROJECT_ID}/secrets/${TOKEN_SECRET}" --quiet
fi
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 9 ]]; then
say "Step 9/10 — upload Spark/DAG/SQL bundles + Composer variables"
SPARK_BUCKET="${NAME_PREFIX}-${ENVIRONMENT}-spark-${PROJECT_ID}"
run gcloud storage cp "${ROOT}"/spark/common.py "${ROOT}"/spark/transforms.py \
  "${ROOT}"/spark/storage.py "${ROOT}"/spark/session.py \
  "${ROOT}"/spark/transform_job.py "gs://${SPARK_BUCKET}/spark/"
run gcloud storage cp -r "${ROOT}/dags" "gs://${SPARK_BUCKET}/dags/"
run gcloud storage cp -r "${ROOT}/sql" "gs://${SPARK_BUCKET}/sql/"
COMPOSER_ENV="${NAME_PREFIX}-composer"
if gcloud composer environments describe "${COMPOSER_ENV}" --location "${REGION}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  DAG_BUCKET="$(gcloud composer environments describe "${COMPOSER_ENV}" --location "${REGION}" --project "${PROJECT_ID}" --format='value(config.dagGcsPrefix)')"
  run gcloud storage cp -r "${ROOT}/dags/"*.py "${DAG_BUCKET}/"
  if [[ "$DRY_RUN" != "true" ]]; then
    for pair in \
      "gcp_project_id:${PROJECT_ID}" \
      "gcp_region:${REGION}" \
      "name_prefix:${NAME_PREFIX}" \
      "environment:${ENVIRONMENT}" \
      "landing_bucket:${NAME_PREFIX}-${ENVIRONMENT}-landing-${PROJECT_ID}" \
      "raw_bucket:${NAME_PREFIX}-${ENVIRONMENT}-raw-${PROJECT_ID}" \
      "processed_bucket:${NAME_PREFIX}-${ENVIRONMENT}-processed-${PROJECT_ID}" \
      "quarantine_bucket:${NAME_PREFIX}-${ENVIRONMENT}-quarantine-${PROJECT_ID}" \
      "spark_bucket:${SPARK_BUCKET}" \
      "tokenisation_secret_name:projects/${PROJECT_ID}/secrets/${NAME_PREFIX}-tokenisation-key" \
      "dataproc_sa:${NAME_PREFIX}-spark-transform@${PROJECT_ID}.iam.gserviceaccount.com" \
      "subnetwork_uri:default"; do
      gcloud composer environments run "${COMPOSER_ENV}" --location "${REGION}" --project "${PROJECT_ID}" \
        variables -- set "${pair%%:*}" "${pair#*:}" >/dev/null 2>&1 || echo "  (skip var ${pair%%:*})"
    done
  fi
else
  echo "  Composer env ${COMPOSER_ENV} not found yet — DAGs uploaded to ${SPARK_BUCKET}/dags only."
fi
fi

# ---------------------------------------------------------------------------
if [[ "${START_STEP}" -le 10 ]]; then
say "Step 10/10 — seed orders-api + first file-generator run"
if [[ "$DRY_RUN" == "true" ]]; then
  echo "  [dry-run] generate 1M orders seed -> gs://raw/orders-api/orders.jsonl.gz; execute file-generator"
else
  ORDERS_API_URL="$(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["orders_api"])')"
  PII_LOOKUP_URL="$(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["pii_lookup"])')"
  if [[ -n "${ORDERS_API_URL}" ]]; then
    RAW_BUCKET="$(terraform -chdir="${TF_DIR}" output -json bucket_names | python3 -c 'import json,sys; print(json.load(sys.stdin)["raw"])')"
    SEED_FILE="$(mktemp "/tmp/orders-api-seed.XXXXXX")"
    (cd "${ROOT}/services/orders_api" && python3 -m app.seed --orders 1000000 --days 60 --output "${SEED_FILE}")
    gcloud storage cp "${SEED_FILE}" "gs://${RAW_BUCKET}/orders-api/orders.jsonl.gz" --project "${PROJECT_ID}" --quiet
    rm -f "${SEED_FILE}"
    gcloud run services update "${NAME_PREFIX}-pii-lookup" --region "${REGION}" --project "${PROJECT_ID}" \
      --update-env-vars "PII_LOOKUP_AUDIENCE=${PII_LOOKUP_URL%/}" --quiet
    curl -fsS "${ORDERS_API_URL}/healthz" >/dev/null 2>&1 || true
  fi
  gcloud run jobs execute "${NAME_PREFIX}-file-generator" --region "${REGION}" --project "${PROJECT_ID}" --wait --quiet || true
fi
fi

say "Deploy complete"
echo "  status-api: $(terraform -chdir="${TF_DIR}" output -json cloud_run_urls 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["status_api"])' 2>/dev/null || echo n/a)"
echo "  pii-lookup: $(terraform -chdir="${TF_DIR}" output -json cloud_run_urls 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["pii_lookup"])' 2>/dev/null || echo n/a)"
echo "  Next: see docs/PROJECT_WALKTHROUGH_AND_DEMO.md to run the pipeline and demo."