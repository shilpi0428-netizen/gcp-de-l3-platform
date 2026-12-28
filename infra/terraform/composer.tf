# =============================================================================
# Cloud Composer 2/3 — managed Airflow (brief §5.3)
#
# Cost: ENVIRONMENT_SIZE_SMALL (smallest managed scheduler + 1 small worker).
# Pause the environment when idle: scripts/pause_composer.sh / resume.
# Set enable_composer=false to skip creation (e.g. self-hosted Airflow on a
# Compute Engine VM via docker-compose — documented in docs/runbook.md).
# =============================================================================

resource "google_composer_environment" "airflow" {
  count   = var.enable_composer ? 1 : 0
  project = var.project_id
  region  = var.region
  name    = "${var.name_prefix}-composer"

  config {
    environment_size = var.composer_environment_size
    node_config {
      service_account = local.sa_airflow
      network         = "default"
      ip_allocation_policy {
        cluster_secondary_range_name  = ""
        services_secondary_range_name = ""
      }
    }
    software_config {
      image_version = "composer-3-airflow-2.10.5-build.1"
      pypi_packages = {}
      env_variables = {
        GCP_PROJECT_ID    = var.project_id
        GCP_REGION        = var.region
        LANDING_BUCKET    = local.landing_bucket
        RAW_BUCKET        = local.raw_bucket
        PROCESSED_BUCKET  = local.processed_bucket
        QUARANTINE_BUCKET = local.quarantine_bucket
        SPARK_BUCKET      = local.spark_bucket
        ALERT_EMAIL       = var.alert_email
        ALERT_WEBHOOK_URL = var.alert_webhook_url
      }
    }
    workloads_config {
      scheduler {
        cpu        = 0.5
        memory_gb  = 1.5
        storage_gb = 1
        count      = 1
      }
      web_server {
        cpu        = 0.5
        memory_gb  = 2
        storage_gb = 1
      }
      worker {
        cpu        = 0.5
        memory_gb  = 2
        storage_gb = 1
        min_count  = 0
        max_count  = 2
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# Upload DAGs + the versioned SQL bundle to the Composer bucket after creation
# (enabled once the environment exists; the deploy script also does this).
locals {
  composer_dags_bucket = var.enable_composer ? google_composer_environment.airflow[0].config[0].dag_gcs_prefix : ""
}
