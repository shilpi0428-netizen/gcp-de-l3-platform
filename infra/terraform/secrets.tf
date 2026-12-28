# =============================================================================
# Secret Manager (brief §7: all credentials in Secret Manager, no secrets in
# the repository).  Secrets are created with a placeholder value only when
# no value is supplied; scripts/deploy.sh / the operator sets the real value
# with `gcloud secrets versions add`.  The values are NOT in Terraform state
# for the real credentials.
# =============================================================================

resource "google_secret_manager_secret" "orders_api_token" {
  secret_id = "${var.name_prefix}-orders-api-token"

  project = var.project_id

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret" "tokenisation_key" {
  secret_id = "${var.name_prefix}-tokenisation-key"

  project = var.project_id

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

# Placeholder versions: the first version is created only when the secret has
# no versions yet. The real value is rotated with `gcloud secrets versions add`
# (scripts/rotate_tokenisation_key.sh) and never committed.
resource "google_secret_manager_secret_version" "orders_api_token_bootstrap" {
  secret      = google_secret_manager_secret.orders_api_token.id
  secret_data = var.orders_api_token_value != "" ? var.orders_api_token_value : "replace-me-orders-api-token"

  lifecycle {
    ignore_changes = [secret_data]
  }
}

resource "google_secret_manager_secret_version" "tokenisation_key_bootstrap" {
  secret      = google_secret_manager_secret.tokenisation_key.id
  secret_data = var.tokenisation_key_value != "" ? var.tokenisation_key_value : "replace-me-tokenisation-key"

  lifecycle {
    ignore_changes = [secret_data]
  }
}

variable "orders_api_token_value" {
  description = "Initial orders-api bearer token. Leave empty to set it with gcloud after apply (recommended — never commit)."
  type        = string
  default     = ""
  sensitive   = true
}

variable "tokenisation_key_value" {
  description = "Initial HMAC tokenisation key. Leave empty to generate with `openssl rand -base64 32` after apply."
  type        = string
  default     = ""
  sensitive   = true
}
