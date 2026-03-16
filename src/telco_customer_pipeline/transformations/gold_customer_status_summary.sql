-- Gold: Customer status summary (Materialized View)
-- Aggregates current customers by status and plan tier
-- Only considers current records from SCD Type 2 (__END_AT IS NULL)
CREATE OR REFRESH MATERIALIZED VIEW gold_customer_status_summary
COMMENT "Customer counts by status and plan tier - current state only"
AS
SELECT
  status,
  plan_tier,
  COUNT(*) AS customer_count,
  current_timestamp() AS _refreshed_at
FROM silver_customers
WHERE __END_AT IS NULL
GROUP BY status, plan_tier;
