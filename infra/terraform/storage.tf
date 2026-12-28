# =============================================================================
# Cloud Storage buckets (brief §1 cost discipline, §7 PII handling)
#
#   landing     : file-generator drops (CSV/JSON + _SUCCESS markers)
#   raw         : orders-extractor raw page JSON + manifests (short retention)
#   processed   : Spark output Parquet (tokenised) + PII vault staging
#   quarantine  : bad records with reason codes
#   spark-code  : the PySpark job bundle for Dataproc Serverless
#   functions   : Cloud Function source bundles
# =============================================================================

locals {
  buckets = {
    landing    = { retention = var.retention_days_lake, uniform = true, versioning = false }
    raw        = { retention = var.retention_days_raw, uniform = true, versioning = false }
    processed  = { retention = var.retention_days_lake, uniform = true, versioning = false }
    quarantine = { retention = var.retention_days_lake, uniform = true, versioning = false }
    spark      = { retention = null, uniform = true, versioning = false }
    functions  = { retention = null, uniform = true, versioning = false }
  }
}

resource "google_storage_bucket" "bucket" {
  for_each = local.buckets

  name                        = "${var.name_prefix}-${var.environment}-${each.key}-${var.project_id}"
  project                     = var.project_id
  location                    = upper(var.region)
  storage_class               = "STANDARD"
  uniform_bucket_level_access = each.value.uniform
  public_access_prevention    = "enforced"
  force_destroy               = true # teardown removes everything

  versioning {
    enabled = each.value.versioning
  }

  lifecycle_rule {
    condition {
      age = each.value.retention != null ? each.value.retention : 3650
    }
    action {
      type = "Delete"
    }
  }

  # Abort stale multipart uploads (cost hygiene).
  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "AbortIncompleteMultipartUpload"
    }
  }

  depends_on = [google_project_service.apis]
}

# The raw bucket holds PII-carrying JSON (customer_id appears in order rows)
# and is the shortest-retention bucket (brief §7).
locals {
  landing_bucket    = google_storage_bucket.bucket["landing"].name
  raw_bucket        = google_storage_bucket.bucket["raw"].name
  processed_bucket  = google_storage_bucket.bucket["processed"].name
  quarantine_bucket = google_storage_bucket.bucket["quarantine"].name
  spark_bucket      = google_storage_bucket.bucket["spark"].name
  functions_bucket  = google_storage_bucket.bucket["functions"].name
}
