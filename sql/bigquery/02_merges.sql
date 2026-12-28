-- =============================================================================
-- Incremental, idempotent MERGE statements (brief §5.2)
--
-- Placeholders (@project, @run_id, @partition_date) are bound by the loader
-- (spark/load_to_bq.py or the Airflow BigQueryInsertJobOperator) as query
-- parameters — never interpolated strings.
--
-- All statements are safe to re-run and safe against out-of-order updates:
--   * facts   : UPDATE only when incoming.updated_at >= existing.updated_at
--   * dims    : SCD2 — close previous and insert new version only on change
--   * status  : PROVISIONAL -> FINAL state machine (FINAL never downgrades
--               except when an explicit rebuild re-opens a day)
-- =============================================================================
-- --------------------------------------------------------------------------
-- 1. curated.orders  (grain: order_id)
-- --------------------------------------------------------------------------
MERGE `${project}.curated.orders` T USING (
  SELECT order_id,
    customer_token,
    order_status,
    order_total,
    currency,
    created_at,
    updated_at,
    DATE(created_at) AS order_date,
    source_run_id,
    run_id
  FROM `${project}.staging.orders`
  WHERE run_id = @run_id QUALIFY ROW_NUMBER() OVER (
      PARTITION BY order_id
      ORDER BY updated_at DESC
    ) = 1
) S ON T.order_id = S.order_id
WHEN MATCHED
AND S.updated_at >= T.updated_at THEN
UPDATE
SET customer_token = S.customer_token,
  order_status = S.order_status,
  order_total = S.order_total,
  currency = S.currency,
  created_at = S.created_at,
  updated_at = S.updated_at,
  order_date = S.order_date,
  source_run_id = S.source_run_id,
  run_id = S.run_id,
  loaded_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN
INSERT (
    order_id,
    customer_token,
    order_status,
    order_total,
    currency,
    created_at,
    updated_at,
    order_date,
    source_run_id,
    run_id,
    loaded_at
  )
VALUES (
    S.order_id,
    S.customer_token,
    S.order_status,
    S.order_total,
    S.currency,
    S.created_at,
    S.updated_at,
    S.order_date,
    S.source_run_id,
    S.run_id,
    CURRENT_TIMESTAMP()
  );
-- --------------------------------------------------------------------------
-- 2. curated.order_items  (grain: order_id, item_id)
-- --------------------------------------------------------------------------
MERGE `${project}.curated.order_items` T USING (
  SELECT order_id,
    item_id,
    product_id,
    quantity,
    unit_price,
    line_total,
    updated_at,
    order_date,
    ingest_date,
    run_id
  FROM `${project}.staging.order_items`
  WHERE run_id = @run_id QUALIFY ROW_NUMBER() OVER (
      PARTITION BY order_id,
      item_id
      ORDER BY updated_at DESC
    ) = 1
) S ON T.order_id = S.order_id
AND T.item_id = S.item_id
WHEN MATCHED
AND S.updated_at >= T.updated_at THEN
UPDATE
SET product_id = S.product_id,
  quantity = S.quantity,
  unit_price = S.unit_price,
  line_total = S.line_total,
  updated_at = S.updated_at,
  order_date = S.order_date,
  ingest_date = S.ingest_date,
  run_id = S.run_id
  WHEN NOT MATCHED THEN
INSERT (
    order_id,
    item_id,
    product_id,
    quantity,
    unit_price,
    line_total,
    updated_at,
    order_date,
    ingest_date,
    run_id
  )
VALUES (
    S.order_id,
    S.item_id,
    S.product_id,
    S.quantity,
    S.unit_price,
    S.line_total,
    S.updated_at,
    S.order_date,
    S.ingest_date,
    S.run_id
  );
-- --------------------------------------------------------------------------
-- 3. curated.dim_customer  (SCD2 on region / segment / marketing_consent)
--    Source: staging.customers (full snapshot for the run, deduped per key)
--    Step A: insert brand-new members as is_current
--    Step B: close the current version for changed members
--    Step C: insert the new version for changed members
--    Step D: fix up inferred members that now have a real snapshot row
-- --------------------------------------------------------------------------
MERGE `${project}.curated.dim_customer` T USING (
  SELECT customer_token,
    region,
    segment,
    marketing_consent,
    loyalty_tier,
    @partition_date AS valid_from,
    run_id,
    ROW_NUMBER() OVER (
      PARTITION BY customer_token
      ORDER BY updated_at DESC
    ) AS _rn
  FROM `${project}.staging.customers`
  WHERE run_id = @run_id QUALIFY _rn = 1
) S ON T.customer_token = S.customer_token
AND T.is_current
WHEN MATCHED
AND (
  T.region IS DISTINCT
  FROM S.region
    OR T.segment IS DISTINCT
  FROM S.segment
    OR T.marketing_consent IS DISTINCT
  FROM S.marketing_consent
) THEN
UPDATE
SET valid_to = DATE_SUB(@partition_date, INTERVAL 1 DAY),
  is_current = FALSE
  WHEN NOT MATCHED THEN
INSERT (
    customer_token,
    region,
    segment,
    marketing_consent,
    loyalty_tier,
    valid_from,
    valid_to,
    is_current,
    run_id
  )
VALUES (
    S.customer_token,
    S.region,
    S.segment,
    S.marketing_consent,
    S.loyalty_tier,
    S.valid_from,
    NULL,
    TRUE,
    S.run_id
  );
-- Step C: insert the new current version for the members we just closed
MERGE `${project}.curated.dim_customer` T USING (
  SELECT S.*
  FROM (
      SELECT customer_token,
        region,
        segment,
        marketing_consent,
        loyalty_tier,
        @partition_date AS valid_from,
        run_id,
        ROW_NUMBER() OVER (
          PARTITION BY customer_token
          ORDER BY updated_at DESC
        ) AS _rn
      FROM `${project}.staging.customers`
      WHERE run_id = @run_id
    ) S
  WHERE S._rn = 1
    AND NOT EXISTS (
      SELECT 1
      FROM `${project}.curated.dim_customer` C
      WHERE C.customer_token = S.customer_token
        AND C.is_current
        AND C.region IS NOT DISTINCT
      FROM S.region
        AND C.segment IS NOT DISTINCT
      FROM S.segment
        AND C.marketing_consent IS NOT DISTINCT
      FROM S.marketing_consent
    )
) S ON T.customer_token = S.customer_token
AND T.is_current
WHEN NOT MATCHED THEN
INSERT (
    customer_token,
    region,
    segment,
    marketing_consent,
    loyalty_tier,
    valid_from,
    valid_to,
    is_current,
    run_id
  )
VALUES (
    S.customer_token,
    S.region,
    S.segment,
    S.marketing_consent,
    S.loyalty_tier,
    S.valid_from,
    NULL,
    TRUE,
    S.run_id
  );
-- Step D: inferred members that now appear in a real snapshot are removed
-- (their real versions are now in dim_customer)
DELETE FROM `${project}.curated.dim_customer_inferred` I
WHERE I.customer_token IN (
    SELECT customer_token
    FROM `${project}.staging.customers`
    WHERE run_id = @run_id
  );
-- --------------------------------------------------------------------------
-- 4. curated.dim_product  (SCD2 on product_name / category / list_price)
-- --------------------------------------------------------------------------
MERGE `${project}.curated.dim_product` T USING (
  SELECT product_id,
    product_name,
    category,
    list_price,
    @partition_date AS valid_from,
    run_id,
    ROW_NUMBER() OVER (
      PARTITION BY product_id
      ORDER BY updated_at DESC
    ) AS _rn
  FROM `${project}.staging.products`
  WHERE run_id = @run_id QUALIFY _rn = 1
) S ON T.product_id = S.product_id
AND T.is_current
WHEN MATCHED
AND (
  T.product_name IS DISTINCT
  FROM S.product_name
    OR T.category IS DISTINCT
  FROM S.category
    OR T.list_price IS DISTINCT
  FROM S.list_price
) THEN
UPDATE
SET valid_to = DATE_SUB(@partition_date, INTERVAL 1 DAY),
  is_current = FALSE
  WHEN NOT MATCHED THEN
INSERT (
    product_id,
    product_name,
    category,
    list_price,
    valid_from,
    valid_to,
    is_current,
    run_id
  )
VALUES (
    S.product_id,
    S.product_name,
    S.category,
    S.list_price,
    S.valid_from,
    NULL,
    TRUE,
    S.run_id
  );
MERGE `${project}.curated.dim_product` T USING (
  SELECT S.*
  FROM (
      SELECT product_id,
        product_name,
        category,
        list_price,
        @partition_date AS valid_from,
        run_id,
        ROW_NUMBER() OVER (
          PARTITION BY product_id
          ORDER BY updated_at DESC
        ) AS _rn
      FROM `${project}.staging.products`
      WHERE run_id = @run_id
    ) S
  WHERE S._rn = 1
    AND NOT EXISTS (
      SELECT 1
      FROM `${project}.curated.dim_product` C
      WHERE C.product_id = S.product_id
        AND C.is_current
        AND C.product_name IS NOT DISTINCT
      FROM S.product_name
        AND C.category IS NOT DISTINCT
      FROM S.category
        AND C.list_price IS NOT DISTINCT
      FROM S.list_price
    )
) S ON T.product_id = S.product_id
AND T.is_current
WHEN NOT MATCHED THEN
INSERT (
    product_id,
    product_name,
    category,
    list_price,
    valid_from,
    valid_to,
    is_current,
    run_id
  )
VALUES (
    S.product_id,
    S.product_name,
    S.category,
    S.list_price,
    S.valid_from,
    NULL,
    TRUE,
    S.run_id
  );
-- --------------------------------------------------------------------------
-- 5. curated.fx_rates  (grain: rate_date, currency)
-- --------------------------------------------------------------------------
MERGE `${project}.curated.fx_rates` T USING (
  SELECT rate_date,
    currency,
    rate_to_usd,
    run_id
  FROM `${project}.staging.fx_rates`
  WHERE run_id = @run_id
) S ON T.rate_date = S.rate_date
AND T.currency = S.currency
WHEN MATCHED
AND T.rate_to_usd IS DISTINCT
FROM S.rate_to_usd THEN
UPDATE
SET rate_to_usd = S.rate_to_usd,
  run_id = S.run_id
  WHEN NOT MATCHED THEN
INSERT (rate_date, currency, rate_to_usd, run_id)
VALUES (S.rate_date, S.currency, S.rate_to_usd, S.run_id);
-- --------------------------------------------------------------------------
-- 6. curated.order_reconciliation  (grain: order_id)
-- --------------------------------------------------------------------------
MERGE `${project}.curated.order_reconciliation` T USING (
  SELECT order_id,
    customer_id,
    order_status,
    order_total,
    currency,
    created_at,
    updated_at,
    order_date,
    item_count,
    items_total,
    reconciliation_status,
    fx_rate,
    usd_items_total,
    usd_order_total,
    run_id
  FROM `${project}.staging.order_reconciliation`
  WHERE run_id = @run_id
) S ON T.order_id = S.order_id
WHEN MATCHED THEN
UPDATE
SET customer_id = S.customer_id,
  order_status = S.order_status,
  order_total = S.order_total,
  currency = S.currency,
  created_at = S.created_at,
  updated_at = S.updated_at,
  order_date = S.order_date,
  item_count = S.item_count,
  items_total = S.items_total,
  reconciliation_status = S.reconciliation_status,
  fx_rate = S.fx_rate,
  usd_items_total = S.usd_items_total,
  usd_order_total = S.usd_order_total,
  run_id = S.run_id
  WHEN NOT MATCHED THEN
INSERT (
    order_id,
    customer_id,
    order_status,
    order_total,
    currency,
    created_at,
    updated_at,
    order_date,
    item_count,
    items_total,
    reconciliation_status,
    fx_rate,
    usd_items_total,
    usd_order_total,
    run_id
  )
VALUES (
    S.order_id,
    S.customer_id,
    S.order_status,
    S.order_total,
    S.currency,
    S.created_at,
    S.updated_at,
    S.order_date,
    S.item_count,
    S.items_total,
    S.reconciliation_status,
    S.fx_rate,
    S.usd_items_total,
    S.usd_order_total,
    S.run_id
  );
-- --------------------------------------------------------------------------
-- 7. curated.dim_customer_inferred  (members seen in orders, not in snapshot)
-- --------------------------------------------------------------------------
MERGE `${project}.curated.dim_customer_inferred` T USING (
  SELECT DISTINCT customer_token,
    'orders' AS source,
    @partition_date AS valid_from,
    TRUE AS is_current,
    @run_id AS run_id
  FROM `${project}.curated.orders`
  WHERE order_date >= DATE_SUB(@partition_date, INTERVAL 1 DAY)
) S ON T.customer_token = S.customer_token
AND T.is_current
WHEN NOT MATCHED THEN
INSERT (
    customer_token,
    source,
    valid_from,
    is_current,
    run_id
  )
VALUES (
    S.customer_token,
    S.source,
    S.valid_from,
    S.is_current,
    S.run_id
  );
-- --------------------------------------------------------------------------
-- 8. ops.partition_status  (state machine PROVISIONAL -> FINAL)
--    Final is sticky: a FINAL partition is only re-opened when the caller
--    passes @force_status='PROVISIONAL' (e.g. a late or corrected file).
-- --------------------------------------------------------------------------
MERGE `${project}.ops.partition_status` T USING (
  SELECT @dataset AS dataset,
    @partition_date AS partition_date,
    @status AS status,
    CURRENT_TIMESTAMP() AS last_refresh_at,
    @row_count AS row_count,
    @dq_status AS dq_status,
    @run_id AS run_id,
    @pipeline_run AS pipeline_run,
    @freshness_sla_seconds AS freshness_sla_seconds,
    @refreshed_by AS last_refreshed_by
) S ON T.dataset = S.dataset
AND T.partition_date = S.partition_date
WHEN MATCHED THEN
UPDATE
SET status = CASE
    WHEN T.status = 'FINAL'
    AND S.status = 'PROVISIONAL'
    AND @force_status = 'false' THEN T.status
    ELSE S.status
  END,
  last_refresh_at = S.last_refresh_at,
  row_count = S.row_count,
  dq_status = S.dq_status,
  run_id = S.run_id,
  pipeline_run = S.pipeline_run,
  freshness_sla_seconds = S.freshness_sla_seconds,
  last_refreshed_by = S.last_refreshed_by
  WHEN NOT MATCHED THEN
INSERT (
    dataset,
    partition_date,
    status,
    last_refresh_at,
    row_count,
    dq_status,
    run_id,
    pipeline_run,
    freshness_sla_seconds,
    last_refreshed_by
  )
VALUES (
    S.dataset,
    S.partition_date,
    S.status,
    S.last_refresh_at,
    S.row_count,
    S.dq_status,
    S.run_id,
    S.pipeline_run,
    S.freshness_sla_seconds,
    S.last_refreshed_by
  );
-- --------------------------------------------------------------------------
-- 9. pii_vault.customer_pii  (grain: customer_id; do not resurrect deleted)
-- --------------------------------------------------------------------------
MERGE `${project}.pii_vault.customer_pii` T USING (
  SELECT customer_id,
    customer_token,
    name,
    email,
    phone,
    address,
    region,
    updated_at,
    CURRENT_TIMESTAMP() AS loaded_at,
    run_id
  FROM `${project}.staging.customer_pii`
  WHERE run_id = @run_id QUALIFY ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY updated_at DESC
    ) = 1
) S ON T.customer_id = S.customer_id
WHEN MATCHED
AND T.deleted_at IS NULL
AND S.updated_at >= T.updated_at THEN
UPDATE
SET customer_token = S.customer_token,
  name = S.name,
  email = S.email,
  phone = S.phone,
  address = S.address,
  region = S.region,
  updated_at = S.updated_at,
  loaded_at = S.loaded_at,
  run_id = S.run_id
  WHEN NOT MATCHED BY TARGET
  AND NOT EXISTS (
    -- a deletion marker lives in audit.deletion_requests; never resurrect a
    -- customer who has an open deletion request
    SELECT 1
    FROM `${project}.audit.deletion_requests` D
    WHERE D.customer_id = (
        SELECT customer_id
        FROM `${project}.staging.customer_pii` P
        WHERE P.customer_id = S.customer_id
        LIMIT 1
      )
      AND D.status = 'COMPLETED'
  ) THEN
INSERT (
    customer_id,
    customer_token,
    name,
    email,
    phone,
    address,
    region,
    updated_at,
    loaded_at,
    run_id,
    deleted_at
  )
VALUES (
    S.customer_id,
    S.customer_token,
    S.name,
    S.email,
    S.phone,
    S.address,
    S.region,
    S.updated_at,
    S.loaded_at,
    S.run_id,
    NULL
  );