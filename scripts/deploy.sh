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
#   3. terraform apply without Cloud Run — buckets, BigQuery, IAM, secrets,
#      Scheduler, Composer, budget + alerts
#   4. build + push the 6 container images (Cloud Build)
#   5. terraform apply with Cloud Run, now that images exist
#   6. set the secrets (orders-api token, tokenisation key) if missing
#   7. upload DAGs + Spark code + SQL bundle to GCS
#   8. seed orders-api and trigger the first file-generator run
# =============================================================================
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-us-central1}"
NAME_PREFIX="${NAME_PREFIX:-ecom-l3}"
ENVIRONMENT="${ENVIRONMENT:-dev}"
IMAGE_TAG="${IMAGE_TAG:-$(git -C "${ROOT}" rev-parse HEAD)}"
BILLING_ACCOUNT_ID="${BILLING_ACCOUNT_ID:-}"
ALERT_EMAIL="${ALERT_EMAIL:-}"
TF_DIR="${ROOT}/infra/terraform"
STATE_BUCKET="${TF_STATE_BUCKET:-${PROJECT_ID}-tf-state}"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "(unset)" ]]; then
  echo "ERROR: set PROJECT_ID"; exit 1
fi
PROJECT_NUMBER="${PROJECT_NUMBER:-$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)' 2>/dev/null)}"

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
echo "==> [3/8] terraform init + base apply"
cat > "${TF_DIR}/backend.hcl" <<EOF
bucket = "${STATE_BUCKET}"
prefix = "ecommerce-platform"
EOF
terraform -chdir="${TF_DIR}" init -reconfigure -backend-config=backend.hcl

CREATE_CLOUD_RUN=false
if gcloud run services describe "${NAME_PREFIX}-orders-api" \
  --region "${REGION}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  CREATE_CLOUD_RUN=true
fi
terraform -chdir="${TF_DIR}" apply -auto-approve \
  -var="project_id=${PROJECT_ID}" \
  -var="project_number=${PROJECT_NUMBER}" \
  -var="region=${REGION}" \
  -var="name_prefix=${NAME_PREFIX}" \
  -var="environment=${ENVIRONMENT}" \
  -var="image_tag=${IMAGE_TAG}" \
  -var="billing_account=${BILLING_ACCOUNT_ID}" \
  -var="alert_email=${ALERT_EMAIL}" \
  -var="create_cloud_run_services=${CREATE_CLOUD_RUN}" \
  -var="enable_monitoring_alerts=false" \
  ${TERRAFORM_EXTRA_VARS:-}

# 4. Build + push images (Cloud Build; no local Docker needed)
echo "==> [4/8] Build + push container images"
REGISTRY="${REGION}-docker.pkg.dev/${PROJECT_ID}/platform"
gcloud services enable cloudbuild.googleapis.com artifactregistry.googleapis.com --project "${PROJECT_ID}"
gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

# Cloud Build uses the project's Compute Engine default service account for
# source resolution in this project. Grant it read access to the Cloud Build
# source bucket before submitting archives.
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
CLOUD_BUILD_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"
gcloud storage buckets add-iam-policy-binding "gs://${PROJECT_ID}_cloudbuild" \
  --member="serviceAccount:${CLOUD_BUILD_SA}" \
  --role="roles/storage.objectViewer" \
  --project "${PROJECT_ID}" >/dev/null
for role in roles/logging.logWriter roles/artifactregistry.writer; do
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${CLOUD_BUILD_SA}" \
    --role="${role}" >/dev/null
done

build_push() {
  local name="$1" context="$2" dockerfile="$3"
  echo "    building ${name}..."
  if [[ "${dockerfile}" == "scripts/Dockerfile.bq_loader" ]]; then
    gcloud builds submit "${context}" \
      --project "${PROJECT_ID}" \
      --config "${ROOT}/scripts/cloudbuild-bq-loader.yaml" \
      --substitutions "_IMAGE=${REGISTRY}/${name}:${IMAGE_TAG}" \
      --timeout=1200s --quiet >/dev/null
  else
    gcloud builds submit "${context}" \
      --project "${PROJECT_ID}" \
      --tag "${REGISTRY}/${name}:${IMAGE_TAG}" \
      --timeout=1200s --quiet >/dev/null
  fi
}

build_push orders-api        "${ROOT}/services/orders_api"        "Dockerfile"
build_push file-generator    "${ROOT}/services/file_generator"    "Dockerfile"
build_push orders-extractor  "${ROOT}/services/orders_extractor"  "Dockerfile"
build_push status-api        "${ROOT}/services/status_api"        "Dockerfile"
build_push pii-lookup        "${ROOT}/services/pii_lookup"        "Dockerfile"
build_push bq-loader         "${ROOT}"                            "scripts/Dockerfile.bq_loader"

# 5. Create Cloud Run resources after the images exist.
echo "==> [5/8] terraform apply with Cloud Run"
terraform -chdir="${TF_DIR}" apply -auto-approve \
  -var="project_id=${PROJECT_ID}" \
  -var="project_number=${PROJECT_NUMBER}" \
  -var="region=${REGION}" \
  -var="name_prefix=${NAME_PREFIX}" \
  -var="environment=${ENVIRONMENT}" \
  -var="image_tag=${IMAGE_TAG}" \
  -var="billing_account=${BILLING_ACCOUNT_ID}" \
  -var="alert_email=${ALERT_EMAIL}" \
  -var="create_cloud_run_services=true" \
  -var="enable_monitoring_alerts=true" \
  ${TERRAFORM_EXTRA_VARS:-}

# Apply BigQuery DDL as a script. The google_bigquery_job provider cannot
# omit createDisposition/writeDisposition for multi-statement scripts.
echo "==> [5b/8] Apply BigQuery DDL"
"${ROOT}/scripts/apply_sql.sh" "${PROJECT_ID}"

# 6. Secrets (replace Terraform placeholders, but do not rotate real secrets)
echo "==> [6/8] Secrets"
TOKEN_SECRET="${NAME_PREFIX}-orders-api-token"
KEY_SECRET="${NAME_PREFIX}-tokenisation-key"
TOKEN_VALUE="$(gcloud secrets versions access latest --secret "${TOKEN_SECRET}" --project "${PROJECT_ID}" 2>/dev/null || true)"
KEY_VALUE="$(gcloud secrets versions access latest --secret "${KEY_SECRET}" --project "${PROJECT_ID}" 2>/dev/null || true)"
if [[ -z "${TOKEN_VALUE}" || "${TOKEN_VALUE}" == "replace-me-orders-api-token" ]]; then
  gcloud secrets versions add "${TOKEN_SECRET}" --project "${PROJECT_ID}" \
    --data-file=<(openssl rand -hex 32)
fi
if [[ -z "${KEY_VALUE}" || "${KEY_VALUE}" == "replace-me-tokenisation-key" ]]; then
  gcloud secrets versions add "${KEY_SECRET}" --project "${PROJECT_ID}" \
    --data-file=<(openssl rand -base64 32)
fi

# Force a new orders-api revision so it reads the real token version rather
# than the Terraform placeholder loaded by the first Cloud Run startup.
gcloud run services update "${NAME_PREFIX}-orders-api" \
  --region "${REGION}" --project "${PROJECT_ID}" \
  --update-env-vars "ORDERS_API_SECRET=projects/${PROJECT_ID}/secrets/${TOKEN_SECRET}" \
  --quiet

# 7. Code bundles: DAGs + Spark + SQL to GCS
echo "==> [7/8] Upload code bundles"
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
  for pair in \
    "gcp_project_id:${PROJECT_ID}" \
    "gcp_region:${REGION}" \
    "name_prefix:${NAME_PREFIX}" \
    "environment:${ENVIRONMENT}" \
    "landing_bucket:${NAME_PREFIX}-${ENVIRONMENT}-landing-${PROJECT_ID}" \
    "raw_bucket:${NAME_PREFIX}-${ENVIRONMENT}-raw-${PROJECT_ID}" \
    "processed_bucket:${NAME_PREFIX}-${ENVIRONMENT}-processed-${PROJECT_ID}" \
    "quarantine_bucket:${NAME_PREFIX}-${ENVIRONMENT}-quarantine-${PROJECT_ID}" \
    "spark_bucket:${NAME_PREFIX}-${ENVIRONMENT}-spark-${PROJECT_ID}" \
    "tokenisation_secret_name:projects/${PROJECT_ID}/secrets/${NAME_PREFIX}-tokenisation-key" \
    "dataproc_sa:${NAME_PREFIX}-spark-transform@${PROJECT_ID}.iam.gserviceaccount.com" \
    "subnetwork_uri:default"; do
    key="${pair%%:*}"
    value="${pair#*:}"
    gcloud composer environments run "${COMPOSER_ENV}" \
      --location "${REGION}" --project "${PROJECT_ID}" \
      variables -- set "${key}" "${value}" >/dev/null
  done
fi

# 8. Seed orders-api + first file-generator run
echo "==> [8/8] Seed orders-api + first file drop"
ORDERS_API_URL="$(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["orders_api"])')"
PII_LOOKUP_URL="$(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["pii_lookup"])')"
if [[ -n "${ORDERS_API_URL}" ]]; then
  RAW_BUCKET="$(terraform -chdir="${TF_DIR}" output -json bucket_names | python3 -c 'import json,sys; print(json.load(sys.stdin)["raw"])')"
  SEED_FILE="$(mktemp "/tmp/orders-api-seed.XXXXXX")"
  (
    cd "${ROOT}/services/orders_api"
    python3 -m app.seed --orders 1000000 --days 60 --output "${SEED_FILE}"
  )
  gcloud storage cp "${SEED_FILE}" "gs://${RAW_BUCKET}/orders-api/orders.jsonl.gz" --project "${PROJECT_ID}" --quiet
  rm -f "${SEED_FILE}"

  # Set the service URL as the audience for support ID tokens, then warm it.
  gcloud run services update "${NAME_PREFIX}-pii-lookup" \
    --region "${REGION}" --project "${PROJECT_ID}" \
    --update-env-vars "PII_LOOKUP_AUDIENCE=${PII_LOOKUP_URL%/}" --quiet
  curl -fsS "${ORDERS_API_URL}/healthz" >/dev/null || true
fi
gcloud run jobs execute "${NAME_PREFIX}-file-generator" \
  --region "${REGION}" --project "${PROJECT_ID}" --wait --quiet || true

echo "==> Deploy complete."
echo "    status-api: $(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["status_api"])')"
echo "    pii-lookup: $(terraform -chdir="${TF_DIR}" output -json cloud_run_urls | python3 -c 'import json,sys; print(json.load(sys.stdin)["pii_lookup"])')"
