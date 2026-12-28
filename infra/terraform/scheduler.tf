# =============================================================================
# Cloud Scheduler → file-generator Job (brief §3.2)
#
# One daily trigger at 02:00 UTC generates all files due for the target date
# (items daily, customers daily, fx daily, products on Sundays) — each file is
# written atomically with its _SUCCESS marker by the job itself.
# =============================================================================

# Dedicated scheduler identity (so Cloud Scheduler's OAuth token has exactly
# run.developer on the file-generator job and nothing else).
resource "google_service_account" "scheduler" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-scheduler"
  display_name = "Cloud Scheduler → file-generator"
  description  = "Invokes the file-generator Cloud Run job on schedule."

  depends_on = [google_project_service.apis]
}

resource "google_cloud_run_v2_job_iam_member" "scheduler_invokes_file_generator" {
  count    = var.create_cloud_run_services ? 1 : 0
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_job.file_generator[0].name
  role     = "roles/run.developer"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}

resource "google_cloud_scheduler_job" "file_generator_daily" {
  count       = var.create_cloud_run_services ? 1 : 0
  project     = var.project_id
  region      = var.region
  name        = "${var.name_prefix}-file-generator-daily"
  schedule    = "0 2 * * *"
  time_zone   = "UTC"
  description = "Daily file drops: items (02:00 UTC due), customers, fx; products on Sundays."

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${google_cloud_run_v2_job.file_generator[0].name}:run"
    body        = base64encode(jsonencode({}))
    headers = {
      "Content-Type" = "application/json"
    }
    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }

  retry_config {
    retry_count          = 3
    min_backoff_duration = "60s"
    max_backoff_duration = "300s"
  }

  depends_on = [google_project_service.apis]
}
