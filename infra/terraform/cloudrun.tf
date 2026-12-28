# =============================================================================
# Cloud Run services + jobs (brief §3, §4) — all scale-to-zero, per-service
# service account, env-driven config, Secret Manager for credentials.
#
# Services: orders-api, status-api, pii-lookup
# Jobs    : file-generator, orders-extractor, bq-loader
# =============================================================================

locals {
  registry = "${var.region}-docker.pkg.dev/${var.project_id}/platform"
  images = {
    orders_api       = "${local.registry}/orders-api:${var.image_tag}"
    file_generator   = "${local.registry}/file-generator:${var.image_tag}"
    orders_extractor = "${local.registry}/orders-extractor:${var.image_tag}"
    status_api       = "${local.registry}/status-api:${var.image_tag}"
    pii_lookup       = "${local.registry}/pii-lookup:${var.image_tag}"
    bq_loader        = "${local.registry}/bq-loader:${var.image_tag}"
  }
}

# ------------------------------------------------------------------ registry --
resource "google_artifact_registry_repository" "platform" {
  project       = var.project_id
  location      = var.region
  repository_id = "platform"
  format        = "DOCKER"
  description   = "Container images for the e-commerce data platform services."
  labels        = { managed-by = "terraform" }

  depends_on = [google_project_service.apis]
}

# --------------------------------------------------------------- orders-api ---
resource "google_cloud_run_v2_service" "orders_api" {
  count               = var.create_cloud_run_services ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-orders-api"
  deletion_protection = false

  template {
    service_account = local.sa_orders_api
    containers {
      image = local.images.orders_api
      ports { container_port = 8080 }

      env {
        name  = "ORDERS_API_SECRET"
        value = google_secret_manager_secret.orders_api_token.secret_id
      }
      env {
        name  = "ORDERS_DATASET_BUCKET"
        value = local.raw_bucket
      }
      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "CHAOS_ENABLED"
        value = "true"
      }
      env {
        name  = "CHAOS_RATE_LIMIT_RATE"
        value = "0.10"
      }
      env {
        name  = "CHAOS_SERVER_ERROR_RATE"
        value = "0.03"
      }
      env {
        name  = "CHAOS_SEED"
        value = "42"
      }
      env {
        name  = "SEED_ORDERS"
        value = tostring(var.orders_api_dataset_orders)
      }
      env {
        name  = "SEED_DAYS"
        value = tostring(var.orders_api_dataset_days)
      }
      startup_probe {
        tcp_socket {
          port = 8080
        }
        initial_delay_seconds = 0
        timeout_seconds       = 10
        period_seconds        = 10
        failure_threshold     = 30
      }
      resources {
        limits = {
          cpu    = "2"
          memory = "4Gi"
        }
      }
    }
    scaling {
      min_instance_count = 0
      max_instance_count = 1
    }
  }

  depends_on = [google_project_service.apis]
}

# The extractor needs run.invoker to call orders-api: bound on the service
# (see iam.tf: extractor_invokes_orders_api).

# ---------------------------------------------------------------- status-api --
resource "google_cloud_run_v2_service" "status_api" {
  count               = var.create_cloud_run_services ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-status-api"
  deletion_protection = false

  template {
    service_account = local.sa_status_api
    containers {
      image = local.images.status_api
      ports { container_port = 8080 }
      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }
    }
    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }
  }

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------- pii-lookup --
resource "google_cloud_run_v2_service" "pii_lookup" {
  count               = var.create_cloud_run_services ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-pii-lookup"
  deletion_protection = false

  template {
    service_account = local.sa_pii_lookup
    containers {
      image = local.images.pii_lookup
      ports { container_port = 8080 }
      env {
        name  = "PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "PII_LOOKUP_AUDIENCE"
        value = "${var.name_prefix}-pii-lookup"
      }
      env {
        name  = "SUPPORT_GROUP_EMAILS"
        value = local.support_group_email
      }
    }
    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }
  }

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------- file-generator ---
resource "google_cloud_run_v2_job" "file_generator" {
  count               = var.create_cloud_run_services ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-file-generator"
  deletion_protection = false

  template {
    template {
      service_account = local.sa_file_generator
      max_retries     = 2
      timeout         = "1800s"
      containers {
        image = local.images.file_generator
        env {
          name  = "PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "LANDING_BUCKET"
          value = local.landing_bucket
        }
        env {
          name  = "LANDING_PREFIX"
          value = "landing"
        }
        env {
          name  = "CUSTOMER_COUNT"
          value = "200000"
        }
        env {
          name  = "PRODUCT_COUNT"
          value = "5000"
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# --------------------------------------------------------- orders-extractor --
resource "google_cloud_run_v2_job" "orders_extractor" {
  count               = var.create_cloud_run_services ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-orders-extractor"
  deletion_protection = false

  template {
    template {
      service_account = local.sa_orders_extractor
      max_retries     = 0 # the DAG / retry policy controls retries
      timeout         = "3600s"
      containers {
        image = local.images.orders_extractor
        env {
          name  = "PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "ORDERS_API_URL"
          value = var.project_number != "" ? "https://${var.name_prefix}-orders-api-${var.project_number}.${var.region}.run.app" : ""
        }
        env {
          name  = "ORDERS_API_TOKEN_SECRET"
          value = google_secret_manager_secret.orders_api_token.secret_id
        }
        env {
          name  = "ORDERS_RAW_BUCKET"
          value = local.raw_bucket
        }
        env {
          name  = "ORDERS_RAW_PREFIX"
          value = "raw/orders"
        }
        env {
          name  = "EXTRACTOR_STATE_BUCKET"
          value = local.raw_bucket
        }
        env {
          name  = "CLIENT_RATE_LIMIT_RPS"
          value = "4.5"
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# -------------------------------------------------------------- bq-loader ----
resource "google_cloud_run_v2_job" "bq_loader" {
  count               = var.create_cloud_run_services ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-bq-loader"
  deletion_protection = false

  template {
    template {
      service_account = local.sa_bq_loader
      max_retries     = 1
      timeout         = "3600s"
      containers {
        image = local.images.bq_loader
        env {
          name  = "PROJECT_ID"
          value = var.project_id
        }

        env {
          name  = "PROCESSED_ROOT"
          value = "gs://${local.processed_bucket}/processed"
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------- deletion-worker ---
resource "google_cloud_run_v2_job" "deletion_worker" {
  count               = var.create_cloud_run_services ? 1 : 0
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-deletion-worker"
  deletion_protection = false

  template {
    template {
      service_account = local.sa_deletion
      max_retries     = 1
      timeout         = "3600s"
      containers {
        image   = local.images.bq_loader
        command = ["python"]
        args    = ["scripts/deletion.py"]
        env {
          name  = "PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "NAME_PREFIX"
          value = var.name_prefix
        }
        env {
          name  = "ENVIRONMENT"
          value = var.environment
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}
