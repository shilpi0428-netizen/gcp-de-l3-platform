# GCP spend — actual cost report

The brief (§1, §10) asks for the actual GCP spend and a budget with alerts.
The budget (`$50`) and 50/80/100% alert thresholds are created by Terraform
(`infra/terraform/monitoring.tf`, `google_billing_budget.monthly`).

## How to capture the actual spend

```bash
gcloud billing accounts list
export BILLING_ACCOUNT_ID=...
gcloud billing accounts describe "${BILLING_ACCOUNT_ID}"

# Cost per service for the current month (Cloud Billing export or console):
#   Billing → Reports → filter by project → group by Service
#   export CSV → save a screenshot / CSV under docs/evidence/spend-shots/
```

A quick CLI snapshot of the month-to-date cost (requires the Cloud Billing
API and a billing account with the `billing.viewer` role):

```bash
curl -s -H "Authorization: Bearer $(gcloud auth print-access-token)" \
  "https://cloudbilling.googleapis.com/v1/billingAccounts/${BILLING_ACCOUNT_ID}/costs?filter=projects/${PROJECT_ID}"
```

## What to expect (Free Trial project, small Composer env)

| Item | Approx. monthly | Notes |
|---|---|---|
| Cloud Composer (small) | $300–450 | largest line — pause with `scripts/pause_composer.sh` when idle; `enable_composer=false` to skip |
| Dataproc Serverless | < $5 | only during transform runs (per-DCU-second) |
| BigQuery | < $5 | small tables; first 1 TB query/month free; storage cents |
| Cloud Run (5 services + 3 jobs) | ~$0 | scale-to-zero, within free tier for demo traffic |
| GCS | < $1 | few GB landing/processed; raw has 30-day lifecycle |
| Cloud Scheduler | ~$0.03 | 1 job |
| Secret Manager | ~$0.06 | 2 secrets |
| Cloud Logging / Monitoring | ~$0 | within free tier |
| Artifact Registry | ~$0.10 | 6 small images |

**Total while Composer is running: ~$310–460/month** — that is why the
budget alert at $50 exists and why the runbook has a pause/teardown command.
**After `scripts/teardown.sh`: $0.**

## Spend log

| Date | Item | Amount | Notes |
|---|---|---|---|
| *(to be filled after the live deploy run — screenshot under docs/evidence/spend-shots/)* | | | |

> Fill this table from Billing → Reports after the deploy: one row per service
> that shows non-zero spend for the month.
