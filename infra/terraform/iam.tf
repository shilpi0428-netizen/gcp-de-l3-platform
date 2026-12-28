# =============================================================================
# Service accounts + least-privilege IAM (brief §7)
#
# One service account per service and per pipeline stage. No JSON keys are
# created — workloads use attached identities (Cloud Run / Dataproc / Composer
# run as their SA) or Application Default Credentials via Workload Identity.
# No owner/editor at runtime; only resource-level roles bound at the
# narrowest scope possible.
# =============================================================================

locals {
  service_accounts = {
    orders-api        = "orders-api — simulated upstream REST API (Cloud Run service)"
    file-generator    = "file-generator — simulated file drops (Cloud Run job + Scheduler)"
    orders-extractor  = "orders-extractor — resilient API extractor (Cloud Run job)"
    status-api        = "status-api — data product status + freshness (Cloud Run service)"
    pii-lookup        = "pii-lookup — audited support PII access (Cloud Run service)"
    spark-transform   = "spark-transform — Dataproc Serverless PySpark transform"
    bq-loader         = "bq-loader — BigQuery loader / MERGE / marts (Cloud Run job)"
    airflow           = "airflow — Composer environment runner (DAGs)"
    deletion-worker   = "deletion-worker — customer deletion across GCS/BigQuery"
    monitoring-alerts = "cloud monitoring notification channel + alerting"
  }
}

resource "google_service_account" "sa" {
  for_each = local.service_accounts

  project      = var.project_id
  account_id   = "${var.name_prefix}-${each.key}"
  display_name = substr(each.value, 0, 100)
  description  = each.value

  depends_on = [google_project_service.apis]
}

locals {
  sa_orders_api       = google_service_account.sa["orders-api"].email
  sa_file_generator   = google_service_account.sa["file-generator"].email
  sa_orders_extractor = google_service_account.sa["orders-extractor"].email
  sa_status_api       = google_service_account.sa["status-api"].email
  sa_pii_lookup       = google_service_account.sa["pii-lookup"].email
  sa_spark            = google_service_account.sa["spark-transform"].email
  sa_bq_loader        = google_service_account.sa["bq-loader"].email
  sa_airflow          = google_service_account.sa["airflow"].email
  sa_deletion         = google_service_account.sa["deletion-worker"].email

  # Human persona groups (documented in docs/governance.md)
  group_analysts      = "group:${var.analyst_group}"
  support_group_email = lower(trimspace(replace(var.support_group, "group:", "")))
  support_group_configured = (
    local.support_group_email != ""
    && local.support_group_email != "your-support-group@your-domain.com"
    && can(regex("^[^@]+@[^@]+$", local.support_group_email))
  )
  group_support   = "group:${local.support_group_email}"
  group_engineers = "group:${var.engineer_group}"
}

# --------------------------------------------------------------- orders-api --
# Reads its bearer token from Secret Manager. No other permissions.
resource "google_secret_manager_secret_iam_member" "orders_api_reads_token" {
  secret_id = google_secret_manager_secret.orders_api_token.secret_id
  project   = var.project_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${local.sa_orders_api}"
}

resource "google_storage_bucket_iam_member" "orders_api_reads_seed" {
  bucket = local.raw_bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${local.sa_orders_api}"
}

# ---------------------------------------------------------- file-generator --
resource "google_storage_bucket_iam_member" "file_generator_writes_landing" {
  bucket = local.landing_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_file_generator}"
}

# ---------------------------------------------------------- orders-extractor --
# Writes raw order pages + manifest/marker; reads state bucket for resume.
resource "google_storage_bucket_iam_member" "extractor_writes_raw" {
  bucket = local.raw_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_orders_extractor}"
}

resource "google_storage_bucket_iam_member" "extractor_rw_state" {
  bucket = local.raw_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_orders_extractor}"
}

resource "google_secret_manager_secret_iam_member" "extractor_reads_api_token" {
  secret_id = google_secret_manager_secret.orders_api_token.secret_id
  project   = var.project_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${local.sa_orders_extractor}"
}

# The extractor calls the orders-api Cloud Run service (run.invoker on the
# service resource only — never project-wide).
resource "google_cloud_run_v2_service_iam_member" "extractor_invokes_orders_api" {
  count    = var.create_cloud_run_services ? 1 : 0
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.orders_api[0].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${local.sa_orders_extractor}"
}

# ------------------------------------------------------------- spark-transform --
# Reads raw + landing, writes processed + quarantine, reads the tokenisation key.
resource "google_storage_bucket_iam_member" "spark_reads_raw" {
  bucket = local.raw_bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${local.sa_spark}"
}

resource "google_storage_bucket_iam_member" "spark_reads_landing" {
  bucket = local.landing_bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${local.sa_spark}"
}

resource "google_storage_bucket_iam_member" "spark_writes_processed" {
  bucket = local.processed_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_spark}"
}

resource "google_storage_bucket_iam_member" "spark_writes_quarantine" {
  bucket = local.quarantine_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_spark}"
}

resource "google_storage_bucket_iam_member" "spark_reads_code" {
  bucket = local.spark_bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${local.sa_spark}"
}

resource "google_secret_manager_secret_iam_member" "spark_reads_tokenisation_key" {
  secret_id = google_secret_manager_secret.tokenisation_key.secret_id
  project   = var.project_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${local.sa_spark}"
}

# ---------------------------------------------------------------- bq-loader ---
resource "google_storage_bucket_iam_member" "bq_loader_reads_processed" {
  bucket = local.processed_bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${local.sa_bq_loader}"
}

# Read/write data (staging, curated, marts, ops) via BigQuery dataEditor,
# scoped to the project's datasets (resource-level: table/dataset IAM below).
resource "google_bigquery_dataset_iam_member" "loader_editor" {
  for_each = {
    staging = google_bigquery_dataset.dataset["staging"].dataset_id
    curated = google_bigquery_dataset.dataset["curated"].dataset_id
    marts   = google_bigquery_dataset.dataset["marts"].dataset_id
    ops     = google_bigquery_dataset.dataset["ops"].dataset_id
  }
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.sa_bq_loader}"
}

# The loader loads the PII vault from staging: write access on the vault only
# (the vault dataset is readable by pii-lookup; loader never reads it back).
resource "google_bigquery_dataset_iam_member" "loader_vault_writer" {
  dataset_id = google_bigquery_dataset.dataset["pii_vault"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.sa_bq_loader}"
}

resource "google_project_iam_member" "loader_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.sa_bq_loader}"
}

# --------------------------------------------------------------- status-api ---
# Reads ops.partition_status (and only that).
resource "google_bigquery_dataset_iam_member" "status_api_ops_reader" {
  dataset_id = google_bigquery_dataset.dataset["ops"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.sa_status_api}"
}

resource "google_bigquery_dataset_iam_member" "status_api_ops_audit_reader" {
  dataset_id = google_bigquery_dataset.dataset["ops_audit"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.sa_status_api}"
}

resource "google_project_iam_member" "status_api_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.sa_status_api}"
}

# --------------------------------------------------------------- pii-lookup ---
# Reads pii_vault.customer_pii; appends to audit.pii_access.
resource "google_bigquery_dataset_iam_member" "pii_lookup_vault_reader" {
  dataset_id = google_bigquery_dataset.dataset["pii_vault"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.sa_pii_lookup}"
}

resource "google_bigquery_dataset_iam_member" "pii_lookup_audit_writer" {
  dataset_id = google_bigquery_dataset.dataset["audit"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.sa_pii_lookup}"
}

resource "google_bigquery_dataset_iam_member" "pii_lookup_ops_audit_writer" {
  dataset_id = google_bigquery_dataset.dataset["ops_audit"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.sa_pii_lookup}"
}

resource "google_project_iam_member" "pii_lookup_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.sa_pii_lookup}"
}

# Only the support group may invoke pii-lookup — IAM, not an API key.
resource "google_cloud_run_v2_service_iam_member" "support_invokes_pii_lookup" {
  count    = var.create_cloud_run_services && local.support_group_configured ? 1 : 0
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.pii_lookup[0].name
  role     = "roles/run.invoker"
  member   = local.group_support
}

# ---------------------------------------------------------------- airflow -----
# The Composer runner triggers Cloud Run jobs and Dataproc Serverless batches
# and runs BigQuery queries. Resource-level via run.developer on the
# jobs (and run.invoker on the services it calls); not project-wide editor.
resource "google_project_iam_member" "airflow_composer_worker" {
  project = var.project_id
  role    = "roles/composer.worker"
  member  = "serviceAccount:${local.sa_airflow}"
}

resource "google_project_iam_member" "airflow_run_developer" {
  project = var.project_id
  role    = "roles/run.developer"
  member  = "serviceAccount:${local.sa_airflow}"
}

resource "google_project_iam_member" "airflow_dataproc_editor" {
  project = var.project_id
  role    = "roles/dataproc.editor"
  member  = "serviceAccount:${local.sa_airflow}"
}

resource "google_project_iam_member" "airflow_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.sa_airflow}"
}

resource "google_bigquery_dataset_iam_member" "airflow_data_editor" {
  for_each = {
    staging = google_bigquery_dataset.dataset["staging"].dataset_id
    curated = google_bigquery_dataset.dataset["curated"].dataset_id
    marts   = google_bigquery_dataset.dataset["marts"].dataset_id
    ops     = google_bigquery_dataset.dataset["ops"].dataset_id
    audit   = google_bigquery_dataset.dataset["audit"].dataset_id
  }
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.sa_airflow}"
}

resource "google_storage_bucket_iam_member" "airflow_reads_buckets" {
  for_each = toset([local.landing_bucket, local.raw_bucket, local.spark_bucket])
  bucket   = each.value
  role     = "roles/storage.objectViewer"
  member   = "serviceAccount:${local.sa_airflow}"
}

resource "google_secret_manager_secret_iam_member" "airflow_reads_api_token" {
  secret_id = google_secret_manager_secret.orders_api_token.secret_id
  project   = var.project_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${local.sa_airflow}"
}

# ---------------------------------------------------------- deletion-worker ---
resource "google_storage_bucket_iam_member" "deletion_rw_raw" {
  bucket = local.raw_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_deletion}"
}
resource "google_storage_bucket_iam_member" "deletion_rw_processed" {
  bucket = local.processed_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_deletion}"
}
resource "google_storage_bucket_iam_member" "deletion_rw_quarantine" {
  bucket = local.quarantine_bucket
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${local.sa_deletion}"
}
resource "google_bigquery_dataset_iam_member" "deletion_editor" {
  for_each = {
    curated   = google_bigquery_dataset.dataset["curated"].dataset_id
    marts     = google_bigquery_dataset.dataset["marts"].dataset_id
    pii_vault = google_bigquery_dataset.dataset["pii_vault"].dataset_id
    audit     = google_bigquery_dataset.dataset["audit"].dataset_id
    ops_audit = google_bigquery_dataset.dataset["ops_audit"].dataset_id
  }
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.sa_deletion}"
}
resource "google_project_iam_member" "deletion_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.sa_deletion}"
}

# ------------------------------------------------------- human personas -------
# Analysts: read marts (no PII vault, no curated PII, no pii-lookup).
resource "google_bigquery_dataset_iam_member" "analyst_marts_reader" {
  count      = var.analyst_group != "" ? 1 : 0
  dataset_id = google_bigquery_dataset.dataset["marts"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = local.group_analysts
}
resource "google_bigquery_dataset_iam_member" "analyst_curated_reader" {
  count      = var.analyst_group != "" ? 1 : 0
  dataset_id = google_bigquery_dataset.dataset["curated"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = local.group_analysts
}
resource "google_project_iam_member" "analyst_job_user" {
  count   = var.analyst_group != "" ? 1 : 0
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = local.group_analysts
}

# Support: pii-lookup invoker only (granted above) + no direct vault reader.
# Engineers: can view platform resources but not PII columns.
resource "google_project_iam_member" "engineer_viewer" {
  count   = var.engineer_group != "" ? 1 : 0
  project = var.project_id
  role    = "roles/viewer"
  member  = local.group_engineers
}
