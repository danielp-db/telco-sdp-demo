-- Silver: Active customer snapshot from Pipeline 1's silver_customers (SCD Type 2)
-- This materialized view reads cross-pipeline from the customer CDC table,
-- filters to current active customers only, and serves as the enrichment
-- dimension for all gold tables in this pipeline.
-- This table is the trigger source: when silver_customers updates in Pipeline 1,
-- the network pipeline job fires and this MV refreshes first.
CREATE OR REFRESH MATERIALIZED VIEW silver_active_customers
COMMENT "Current active customers from Pipeline 1 - refreshes when silver_customers updates"
AS
SELECT
  customer_id,
  first_name,
  last_name,
  email,
  phone,
  plan_tier,
  status,
  city,
  state,
  zip_code,
  account_open_date,
  __START_AT AS effective_from
FROM ${source_catalog}.${source_schema}.silver_customers
WHERE __END_AT IS NULL
  AND status = 'active';
