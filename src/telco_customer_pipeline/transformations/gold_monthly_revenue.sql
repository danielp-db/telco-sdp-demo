-- Gold: Monthly revenue by service type (Materialized View)
-- Joins current customers with their active service orders
CREATE OR REFRESH MATERIALIZED VIEW gold_monthly_revenue
COMMENT "Monthly recurring revenue by service type and plan tier"
AS
SELECT
  c.plan_tier,
  so.service_type,
  COUNT(DISTINCT so.customer_id) AS active_subscribers,
  SUM(so.monthly_charge) AS total_monthly_revenue,
  AVG(so.monthly_charge) AS avg_monthly_charge,
  current_timestamp() AS _refreshed_at
FROM silver_service_orders so
INNER JOIN silver_customers c
  ON so.customer_id = c.customer_id
  AND c.__END_AT IS NULL
WHERE so.action != 'cancel'
GROUP BY c.plan_tier, so.service_type;
