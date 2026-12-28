# =============================================================================
# Cost discipline + observability (brief §1, §8)
#
#   * Budget with alerts ($50 default, 50/80/100% thresholds)
#   * Email notification channel (alert policies route to it)
#   * Dashboard: pipeline runs, freshness per dataset, rows processed,
#     quarantined rows, API error + 429 rates
#   * 3 alert policies: freshness SLO breach, failed run, DQ failure /
#     quarantine spike
# =============================================================================

resource "google_billing_budget" "monthly" {
  count           = var.billing_account != "" ? 1 : 0
  billing_account = var.billing_account
  display_name    = "${var.name_prefix}-monthly-budget-${var.budget_amount_usd}usd"

  budget_filter {
    projects = [
      "projects/${var.project_number != "" ? var.project_number : var.project_id}"
    ]
  }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.budget_amount_usd)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.8
  }
  threshold_rules {
    threshold_percent = 1.0
  }
}

# ------------------------------------------------------------- notification ---
resource "google_monitoring_notification_channel" "email" {
  count        = var.alert_email != "" ? 1 : 0
  project      = var.project_id
  display_name = "Data platform alerts (email)"
  type         = "email"
  labels = {
    email_address = var.alert_email
  }
}

resource "google_monitoring_notification_channel" "webhook" {
  count        = var.alert_webhook_url != "" ? 1 : 0
  project      = var.project_id
  display_name = "Data platform alerts (chat webhook)"
  type         = "webhook_tokenauth"
  labels = {
    url = var.alert_webhook_url
  }
}

locals {
  notification_channels = concat(
    var.alert_email != "" ? [google_monitoring_notification_channel.email[0].name] : [],
    var.alert_webhook_url != "" ? [google_monitoring_notification_channel.webhook[0].name] : [],
  )
}

# ----------------------------------------------------------------- dashboard --
resource "google_monitoring_dashboard" "platform" {
  project = var.project_id
  dashboard_json = jsonencode({
    displayName = "${var.name_prefix} data platform"
    mosaicLayout = {
      columns = 12
      tiles = [
        {
          width  = 6
          height = 4
          xPos   = 0
          yPos   = 0
          widget = {
            title = "Pipeline runs (ops.pipeline_runs)"
            xyChart = {
              dataSets = [{
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"logging.googleapis.com/user/pipeline_runs\" resource.type=\"cloud_run_revision\""
                  }
                }
              }]
            }
          }
        },
        {
          width  = 6
          height = 4
          xPos   = 6
          yPos   = 0
          widget = {
            title = "Freshness per dataset (seconds)"
            xyChart = {
              dataSets = [{
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"logging.googleapis.com/user/dataset_freshness_seconds\" resource.type=\"cloud_run_revision\""
                  }
                }
              }]
            }
          }
        },
        {
          width  = 6
          height = 4
          xPos   = 0
          yPos   = 4
          widget = {
            title = "Rows processed"
            xyChart = {
              dataSets = [{
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"logging.googleapis.com/user/rows_processed\" resource.type=\"cloud_run_revision\""
                  }
                }
              }]
            }
          }
        },
        {
          width  = 6
          height = 4
          xPos   = 6
          yPos   = 4
          widget = {
            title = "Quarantined rows"
            xyChart = {
              dataSets = [{
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"logging.googleapis.com/user/quarantined_rows\" resource.type=\"cloud_run_revision\""
                  }
                }
              }]
            }
          }
        },
        {
          width  = 6
          height = 4
          xPos   = 0
          yPos   = 8
          widget = {
            title = "orders-api error + 429 rate"
            xyChart = {
              dataSets = [{
                timeSeriesQuery = {
                  timeSeriesFilter = {
                    filter = "metric.type=\"run.googleapis.com/request_count\" resource.type=\"cloud_run_revision\" resource.label.service_name=\"${var.name_prefix}-orders-api\" metric.label.response_code_class!=\"2xx\""
                  }
                }
              }]
            }
          }
        }
      ]
    }
  })
}

# ------------------------------------------------------------ alert policies --
# 1. Freshness SLO breach (dataset partition older than its SLA)
resource "google_monitoring_alert_policy" "freshness_slo_breach" {
  count        = var.enable_monitoring_alerts ? 1 : 0
  project      = var.project_id
  display_name = "Freshness SLO breach"
  combiner     = "OR"
  conditions {
    display_name = "dataset_freshness_seconds > 3600"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/dataset_freshness_seconds\" resource.type=\"cloud_run_revision\""
      duration        = "600s"
      comparison      = "COMPARISON_GT"
      threshold_value = 3600
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_PERCENTILE_99"
      }
    }
  }
  notification_channels = local.notification_channels
  documentation {
    content = "A dataset partition is older than its freshness SLA. Check status-api /v1/datasets/{name}/freshness and the last hourly_orders / daily_files run."
  }
  depends_on = [time_sleep.metrics_propagation]
}

# 2. Failed pipeline run
resource "google_monitoring_alert_policy" "failed_run" {
  count        = var.enable_monitoring_alerts ? 1 : 0
  project      = var.project_id
  display_name = "Pipeline run failed"
  combiner     = "OR"
  conditions {
    display_name = "pipeline_run_failures > 0"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/pipeline_run_failures\" resource.type=\"cloud_run_revision\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = local.notification_channels
  documentation {
    content = "A pipeline run failed. Open the Airflow task log for DAG/task/date/error context."
  }
  depends_on = [time_sleep.metrics_propagation]
}

# 3. DQ failure or quarantine spike
resource "google_monitoring_alert_policy" "dq_or_quarantine_spike" {
  count        = var.enable_monitoring_alerts ? 1 : 0
  project      = var.project_id
  display_name = "DQ failure or quarantine spike"
  combiner     = "OR"
  conditions {
    display_name = "dq_failures > 0"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/dq_failures\" resource.type=\"cloud_run_revision\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  conditions {
    display_name = "quarantined_rows > 100"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/quarantined_rows\" resource.type=\"cloud_run_revision\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 100
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = local.notification_channels
  documentation {
    content = "A data-quality gate failed or the quarantine row count spiked. Inspect ops.dq_results and the quarantine bucket."
  }
  depends_on = [time_sleep.metrics_propagation]
}

# ---------------------------------------------------- log-based metrics ------
# The services/jobs emit structured JSON logs; these metrics turn the log
# events into the series the dashboard + alerts use.
resource "google_logging_metric" "pipeline_runs" {
  project = var.project_id
  name    = "pipeline_runs"
  filter  = "resource.type=\"cloud_run_revision\" jsonPayload.event=\"pipeline_run_complete\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_logging_metric" "pipeline_run_failures" {
  project = var.project_id
  name    = "pipeline_run_failures"
  filter  = "resource.type=\"cloud_run_revision\" severity=\"ERROR\" jsonPayload.event=\"pipeline_run_failed\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_logging_metric" "quarantined_rows" {
  project = var.project_id
  name    = "quarantined_rows"
  filter  = "resource.type=\"cloud_run_revision\" jsonPayload.event=\"quarantine_rows\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_logging_metric" "dq_failures" {
  project = var.project_id
  name    = "dq_failures"
  filter  = "resource.type=\"cloud_run_revision\" jsonPayload.event=\"dq_failure\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_logging_metric" "dataset_freshness_seconds" {
  project         = var.project_id
  name            = "dataset_freshness_seconds"
  filter          = "resource.type=\"cloud_run_revision\" jsonPayload.event=\"dataset_freshness\""
  value_extractor = "EXTRACT(jsonPayload.freshness_seconds)"
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "DISTRIBUTION"
  }
  bucket_options {
    linear_buckets {
      num_finite_buckets = 100
      width              = 60
      offset             = 0
    }
  }
}

resource "google_logging_metric" "rows_processed" {
  project = var.project_id
  name    = "rows_processed"
  filter  = "resource.type=\"cloud_run_revision\" jsonPayload.event=\"transform_complete\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "time_sleep" "metrics_propagation" {
  count           = var.enable_monitoring_alerts ? 1 : 0
  create_duration = "120s"

  depends_on = [
    google_logging_metric.pipeline_runs,
    google_logging_metric.pipeline_run_failures,
    google_logging_metric.quarantined_rows,
    google_logging_metric.dq_failures,
    google_logging_metric.dataset_freshness_seconds,
    google_logging_metric.rows_processed,
  ]
}
