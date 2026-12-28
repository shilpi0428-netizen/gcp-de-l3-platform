#!/usr/bin/env bash
# Resume Cloud Composer and unpause DAGs.
set -euo pipefail
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project)}"
REGION="${REGION:-us-central1}"
ENV_NAME="${COMPOSER_ENV:-ecom-l3-composer}"
gcloud composer environments update "${ENV_NAME}" --location "${REGION}" --project "${PROJECT_ID}" --update-airflow-configs=core-pause-dags=False
echo "Resumed ${ENV_NAME}"
