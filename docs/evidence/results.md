# Scenario evidence — automated results

Generated 2026-12-29T03:18:10Z by `scripts/collect_evidence.py`.

| # | Scenario | Test | Result |
|---|---|---|---|
| 1. Extractor killed after page 50, rerun | `test_kill_after_page_50_of_75_then_rerun_is_identical` | pass |
| 1. Extractor killed after page 50, rerun | `test_partial_run_is_invisible_and_can_retry_cleanly` | pass |
| 2. API chaos 30% 429 + 10% 5xx | `test_call_with_retry_honours_retry_after_and_recovers` | pass |
| 2. API chaos 30% 429 + 10% 5xx | `test_call_with_retry_raises_after_budget` | pass |
| 2. API chaos 30% 429 + 10% 5xx | `test_token_bucket_limits_rate` | pass |
| 3. Backfill 14 days in parallel | `test_logical_window_is_derived_from_logical_date` | pass |
| 3. Backfill 14 days in parallel | `test_rerun_of_complete_window_is_noop` | pass |
| 4. Order from 20 days ago changes to refunded | `test_dedupe_keeps_latest_updated_at` | pass |
| 4. Order from 20 days ago changes to refunded | `test_rerun_is_idempotent` | pass |
| 5. Items file 5h late / corrected D-4 | `test_transform_publishes_tokenised_partitioned_outputs` | pass |
| 6. Unknown customer / unknown product | `services/file_generator/tests/test_file_generator.py` | pass |
| 7. Customer changes region mid-month | `test_scd2_region_change_mid_month_adds_new_version` | pass |
| 8. 0.05% malformed → 5% malformed | `test_malformed_rows_are_quarantined_with_reasons_and_run_continues` | pass |
| 8. 0.05% malformed → 5% malformed | `test_bad_record_threshold_exceeded_publishes_nothing` | pass |
| 9. Additive + breaking schema change | `test_additive_schema_change_flows_through` | pass |
| 9. Additive + breaking schema change | `test_breaking_schema_change_is_blocked_before_processing` | pass |
| 10. Two runs for same date at once | `test_rerun_is_idempotent` | pass |
| 11. Analyst queries vault / support pii-lookup | `services/pii_lookup/tests/test_pii_lookup.py` | pass |
| 12. Deletion request | `scripts/deletion.py` (dry-run plan) | see docs/runbook.md §6 | manual |

Live GCP evidence (query results, screenshots, log excerpts) is pending. The automated
tests above are reproducible local evidence; run the 12 scenarios in
`docs/evidence/scenarios.md` and save live captures under `docs/evidence/`.
