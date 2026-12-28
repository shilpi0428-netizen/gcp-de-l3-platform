# =============================================================================
# Data Access audit logs on the PII vault (brief §7)
#
# Admin Activity logs are always on; Data Access logs (DATA_READ,
# DATA_WRITE) are disabled by default and must be enabled explicitly.  The
# project-level IAM audit config enables them for BigQuery, with an
# exempted_members list keeping Google-managed agents out.
# =============================================================================

resource "google_project_iam_audit_config" "pii_vault_audit" {
  project = var.project_id
  service = "bigquery.googleapis.com"

  audit_log_config {
    log_type = "DATA_READ"
  }
  audit_log_config {
    log_type = "DATA_WRITE"
  }
}

# Also enable Data Access logs for Secret Manager (credential access is
# security-relevant: token + tokenisation key reads).
resource "google_project_iam_audit_config" "secret_manager_audit" {
  project = var.project_id
  service = "secretmanager.googleapis.com"

  audit_log_config {
    log_type = "DATA_READ"
  }
  audit_log_config {
    log_type = "ADMIN_READ"
  }
}
