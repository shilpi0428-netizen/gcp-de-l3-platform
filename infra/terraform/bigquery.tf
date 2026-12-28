# =============================================================================
# BigQuery: datasets, tables (DDL from sql/bigquery), taxonomy + policy tags,
# row/column security, Data Access audit logs on the PII vault (brief §5.2, §7)
# =============================================================================

locals {
  datasets = {
    staging   = { location = "US", description = "Staging: per-run landing for validated rows before MERGE." }
    curated   = { location = "US", description = "Curated conformed dimensions (SCD2) and facts; tokenised customer key only." }
    marts     = { location = "US", description = "Consumer-facing marts rebuilt by the pipeline (8 versioned SQL queries)." }
    pii_vault = { location = "US", description = "Restricted PII vault: raw contact details; policy tag + data access audit logs; pii-lookup only." }
    ops       = { location = "US", description = "Pipeline metadata: partition status, DQ results, pipeline runs (lineage)." }
    audit     = { location = "US", description = "Audit: PII access trail and deletion-request evidence records." }
  }
}

resource "google_bigquery_dataset" "dataset" {
  for_each = local.datasets

  dataset_id                  = each.key
  project                     = var.project_id
  location                    = each.value.location
  description                 = each.value.description
  default_table_expiration_ms = null
  delete_contents_on_destroy  = true # teardown removes everything

  depends_on = [google_project_service.apis]
}

# -----------------------------------------------------------------------------
# Policy tag taxonomy: column-level security for the PII vault (brief §7)
# -----------------------------------------------------------------------------
resource "google_data_catalog_taxonomy" "pii_taxonomy" {
  provider = google-beta

  project = var.project_id
  # BigQuery datasets are in the US multi-region, so policy tags must also
  # live in the US location.
  region                 = "us"
  display_name           = "${var.name_prefix}-data-classification"
  description            = "Data classification taxonomy for column-level security."
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]

  depends_on = [google_project_service.apis]
}

resource "google_data_catalog_policy_tag" "pii" {
  provider = google-beta

  taxonomy     = google_data_catalog_taxonomy.pii_taxonomy.id
  display_name = "PII"
  description  = "Personally identifiable information — restricted to the support / privacy roles."
}

resource "google_data_catalog_policy_tag" "pii_contact" {
  provider = google-beta

  taxonomy     = google_data_catalog_taxonomy.pii_taxonomy.id
  display_name = "PII_CONTACT"
  description  = "Contact details (name, email, phone, address) — pii_vault only, pii-lookup access."
}

resource "google_data_catalog_policy_tag_iam_member" "pii_support_reader" {
  provider = google-beta
  for_each = local.support_group_configured ? {
    for tag in [google_data_catalog_policy_tag.pii, google_data_catalog_policy_tag.pii_contact] :
    tag.display_name => tag.id
  } : {}
  policy_tag = each.value
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = local.group_support
}

resource "google_data_catalog_policy_tag_iam_member" "pii_privacy_legal" {
  provider = google-beta
  for_each = var.privacy_legal_user != "" ? {
    for tag in [google_data_catalog_policy_tag.pii, google_data_catalog_policy_tag.pii_contact] :
    tag.display_name => tag.id
  } : {}
  policy_tag = each.value
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = "user:${var.privacy_legal_user}"
}

resource "google_data_catalog_policy_tag_iam_member" "pii_lookup_service" {
  provider = google-beta
  for_each = {
    for tag in [google_data_catalog_policy_tag.pii, google_data_catalog_policy_tag.pii_contact] :
    tag.display_name => tag.id
  }
  policy_tag = each.value
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = "serviceAccount:${local.sa_pii_lookup}"
}

# Create the PII vault table with policy tags attached in the schema. The
# DDL job below applies descriptions and is ordered after this table.
resource "google_bigquery_table" "pii_vault" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.dataset["pii_vault"].dataset_id
  table_id            = "customer_pii"
  deletion_protection = false
  clustering          = ["customer_id"]

  schema = jsonencode([
    {
      name       = "customer_id"
      type       = "STRING"
      mode       = "REQUIRED"
      policyTags = { names = [google_data_catalog_policy_tag.pii.name] }
    },
    {
      name = "customer_token"
      type = "STRING"
      mode = "REQUIRED"
    },
    {
      name       = "name"
      type       = "STRING"
      mode       = "NULLABLE"
      policyTags = { names = [google_data_catalog_policy_tag.pii_contact.name] }
    },
    {
      name       = "email"
      type       = "STRING"
      mode       = "NULLABLE"
      policyTags = { names = [google_data_catalog_policy_tag.pii_contact.name] }
    },
    {
      name       = "phone"
      type       = "STRING"
      mode       = "NULLABLE"
      policyTags = { names = [google_data_catalog_policy_tag.pii_contact.name] }
    },
    {
      name       = "address"
      type       = "STRING"
      mode       = "NULLABLE"
      policyTags = { names = [google_data_catalog_policy_tag.pii_contact.name] }
    },
    { name = "region", type = "STRING", mode = "NULLABLE" },
    { name = "updated_at", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "loaded_at", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "run_id", type = "STRING", mode = "NULLABLE" },
    { name = "deleted_at", type = "TIMESTAMP", mode = "NULLABLE" }
  ])

  depends_on = [
    google_data_catalog_policy_tag.pii,
    google_data_catalog_policy_tag.pii_contact,
  ]
}

# -----------------------------------------------------------------------------
# Table-level column descriptions + policy tags via BigQuery (google_bigquery_job
# loads sql/bigquery/01_datasets_and_tables.sql). Descriptions live in a
# separate metadata script so every curated/mart column has a description,
# owner and classification label (brief §7 governance).
# -----------------------------------------------------------------------------
resource "google_bigquery_job" "ddl" {
  job_id   = "${var.name_prefix}-ddl-${substr(sha1("${file("${path.module}/../../sql/bigquery/01_datasets_and_tables.sql")}${file("${path.module}/../../sql/bigquery/00_staging_tables.sql")}"), 0, 10)}"
  project  = var.project_id
  location = "US"

  query {
    query = join("\n", [
      replace(file("${path.module}/../../sql/bigquery/00_staging_tables.sql"), "$${project}", "${var.project_id}"),
      replace(file("${path.module}/../../sql/bigquery/01_datasets_and_tables.sql"), "$${project}", "${var.project_id}"),
    ])
    use_legacy_sql     = false
    create_disposition = "CREATE_IF_NEEDED"
    write_disposition  = "WRITE_EMPTY"
  }

  depends_on = [
    google_bigquery_dataset.dataset,
    google_bigquery_table.pii_vault,
  ]
}
