#!/usr/bin/env bash
# =============================================================================
# One-command deploy from an empty GCP project (brief §10).
#
#   export PROJECT_ID=your-project-id
#   export REGION=us-central1
#   scripts/deploy.sh
#
# Idempotent: safe to run repeatedly. Steps:
#   1. bootstrap Terraform state bucket (once)
#   2. enable APIs
#   3. terraform apply — buckets, BigQuery, IAM, secrets, Cloud Run, Scheduler,
#      Composer, budget + alerts
#   4. build + push the 6 container images (Cloud Build)
#   5. set the secrets (orders-api token, tokenisation key) if missing
#   6. upload DAGs + Spark code + SQL bundle to GCS
#   7. seed orders-api and trigger the first file-generator run
# =============================================================================
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-us-central1}"
NAME_PREFIX="${NAME_PREFIX:-ecom-l3}"
ENVIRONMENT="${ENVIRONMENT:-dev}"
TF_DIR="${ROOT}/infra/terraform"
STATE_BUCKET="${TF_STATE_BUCKET:-${PROJECT_ID}-tf-state}"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "(unset)" ]]; then
  echo "ERROR: set PROJECT_ID"; exit 1
fi

echo "==> Project: ${PROJECT_ID}  Region: ${REGION}  Prefix: ${NAME_PREFIX}"

# 1. Terraform state bucket (bootstrap, outside Terraform)
echo "==> [1/7] Terraform state bucket"
gcloud storage buckets describe "gs://${STATE_BUCKET}" >/dev/null 2>&1 || {
  gcloud storage buckets create "gs://${STATE_BUCKET}" \
    --project "${PROJECT_ID}" --location "${REGION}" --uniform-bucket-level-access
  gcloud storage buckets update "gs://${STATE_BUCKET}" --versioning
}

# 2. APIs needed to run Terraform (Service Usage + Storage)
echo "==> [2/7] Enable bootstrap APIs"
gcloud services enable serviceusage.googleapis.com cloudresourcemanager.googleapis.com \
  storage.googleapis.com --project "${PROJECT_ID}"

# 3. Terraform apply
echo "==> [3/7] terraform init + apply"
cat > "${TF_DIR}/backend.hcl" <<EOF
bucket = "${STATE_BUCKET}"
prefix = "ecommerce-platform"
EOF
terraform -chdir="${TF_DIR}" init -reconfigure -backend-config=backend.hcl
terraform -chdir="${TF_DIR}" apply -auto-approve \
  -var="project_id=${PROJECT_ID}" \
  -var="region=${REGION}" \
  -var="name_prefix=${NAME_PREFIX}" \
  -var="environment=${ENVIRONMENT}" \
  ${TERRAFORM_EXTRA_VARS:-}

# 4. Build + push images (Cloud Build; no local Docker needed)
echo "==> [4/7] Build + push container images"
REGISTRY="${REGION}-docker.pkg.dev/${PROJECT_ID}/platform"
gcloud services enable cloudbuild.googleapis.com artifactregistry.googleapis.com --project "${PROJECT_ID}"
gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

build_push() {
  local name="$1" context="$2" dockerfile="$3"
  echo "    building ${name}..."
  gcloud builds submit "${context}" \
    --project "${PROJECT_ID}" \
    --tag "${REGISTRY}/${name}:latest" \
    --timeout=1200s --quiet >/dev/null
}

build_push orders-api        "${ROOT}/services/orders_api"        "${ROOT}/services/orders_api/Dockerfile"
build_push file-generator    "${ROOT}/services/file_generator"    "${ROOT}/services/file_generator/Dockerfile"
build_push orders-extractor  "${ROOT}/services/orders_extractor"  "${ROOT}/services/orders_extractor/Dockerfile"
build_push status-api        "${ROOT}/services/status_api"        "${ROOT}/services/status_api/Dockerfile"
build_push pii-lookup        "${ROOT}/services/pii_lookup"        "${ROOT}/services/pii_lookup/Dockerfile"
build_push bq-loader         "${ROOT}"                            "${ROOT}/scripts/Dockerfile.bq_loader"

# 4b. BigQuery column descriptions + labels (DDL itself is applied by Terraform)
echo "==> [4b/7] Apply BigQuery descriptions"
"${ROOT}/scripts/apply_sql.sh" "${PROJECT_ID}" || echo "    (descriptions step failed — apply later with scripts/apply_sql.sh)"

# 5. Secrets (only if not already set)
echo "==> [5/7] Secrets"
TOKEN_SECRET="${NAME_PREFIX}-orders-api-token"
KEY_SECRET="${NAME_PREFIX}-tokenisation-key"
if ! gcloud secrets versions describe latest --secret "${TOKEN_SECRET}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud secrets versions add "${TOKEN_SECRET}" --project "${PROJECT_ID}" \
    --data-file=<(openssl rand -hex 32)
fi
if ! gcloud secrets versions describe latest --secret "${KEY_SECRET}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud secrets versions add "${KEY_SECRET}" --project "${PROJECT_ID}" \
    --data-file=<(openssl rand -base64 32)
fi

# 6. Code bundles: DAGs + Spark + SQL to GCS
echo "==> [6/7] Upload code bundles"
SPARK_BUCKET="${NAME_PREFIX}-${ENVIRONMENT}-spark-${PROJECT_ID}"
DAGS_BUCKET="${NAME_PREFIX}-${ENVIRONMENT}-spark-${PROJECT_ID}"
gcloud storage cp "${ROOT}"/spark/common.py "${ROOT}"/spark/transforms.py \
  "${ROOT}"/spark/storage.py "${ROOT}"/spark/session.py \
  "${ROOT}"/spark/transform_job.py "gs://${SPARK_BUCKET}/spark/"
gcloud storage cp -r "${ROOT}/dags" "gs://${SPARK_BUCKET}/dags/"
gcloud storage cp -r "${ROOT}/sql" "gs://${SPARK_BUCKET}/sql/"

COMPOSER_ENV="${NAME_PREFIX}-composer"
if gcloud composer environments describe "${COMPOSER_ENV}" --location "${REGION}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  DAG_BUCKET="$(gcloud composer environments describe "${COMPOSER_ENV}" --location "${REGION}" --project "${PROJECT_ID}" --format='value(config.dagGcsPrefix)')"
  gcloud storage cp -r "${ROOT}/dags/"*.py "${DAG_BUCKET}/" || true
  gcloud storage cp -r "${ROOT}/sql" "${DAG_BUCKET}/../sql/" || true
fi

# 7. Seed orders-api + first file-generator run
echo "==> [7/7] Seed orders-api + first file drop"
ORDERS_API_URL="$(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["orders_api"])')"
if [[ -n "${ORDERS_API_URL}" ]]; then
  # The service seeds its dataset on first boot; warm it up so the first
  # extraction has data.
  curl -fsS "${ORDERS_API_URL}/healthz" >/dev/null || true
fi
gcloud run jobs execute "${NAME_PREFIX}-file-generator" \
  --region "${REGION}" --project "${PROJECT_ID}" --wait --quiet || true

echo "==> Deploy complete."
echo "    status-api: $(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["status_api"])')"
echo "    pii-lookup: $(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["pii_lookup"])')"
