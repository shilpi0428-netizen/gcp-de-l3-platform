output "bucket_names" {
  value = {
    landing    = local.landing_bucket
    raw        = local.raw_bucket
    processed  = local.processed_bucket
    quarantine = local.quarantine_bucket
    spark      = local.spark_bucket
    functions  = local.functions_bucket
  }
}

output "service_account_emails" {
  value = { for k, v in google_service_account.sa : k => v.email }
}

output "cloud_run_urls" {
  value = {
    orders_api = var.create_cloud_run_services ? google_cloud_run_v2_service.orders_api[0].uri : ""
    status_api = var.create_cloud_run_services ? google_cloud_run_v2_service.status_api[0].uri : ""
    pii_lookup = var.create_cloud_run_services ? google_cloud_run_v2_service.pii_lookup[0].uri : ""
  }
}

output "cloud_run_jobs" {
  value = var.create_cloud_run_services ? {
    file_generator   = google_cloud_run_v2_job.file_generator[0].name
    orders_extractor = google_cloud_run_v2_job.orders_extractor[0].name
    bq_loader        = google_cloud_run_v2_job.bq_loader[0].name
    deletion_worker  = google_cloud_run_v2_job.deletion_worker[0].name
  } : {}
}

output "composer_environment" {
  value = var.enable_composer ? google_composer_environment.airflow[0].name : ""
}

output "secret_ids" {
  value = {
    orders_api_token = google_secret_manager_secret.orders_api_token.secret_id
    tokenisation_key = google_secret_manager_secret.tokenisation_key.secret_id
  }
}

output "pii_policy_tags" {
  value = {
    pii         = google_data_catalog_policy_tag.pii.name
    pii_contact = google_data_catalog_policy_tag.pii_contact.name
  }
}

output "airflow_variables_to_set" {
  value = {
    gcp_project_id           = var.project_id
    gcp_region               = var.region
    name_prefix              = var.name_prefix
    environment              = var.environment
    landing_bucket           = local.landing_bucket
    raw_bucket               = local.raw_bucket
    processed_bucket         = local.processed_bucket
    quarantine_bucket        = local.quarantine_bucket
    spark_bucket             = local.spark_bucket
    tokenisation_secret_name = google_secret_manager_secret.tokenisation_key.secret_id
    dataproc_sa              = local.sa_spark
    subnetwork_uri           = "default"
    alert_email              = var.alert_email
  }
}
