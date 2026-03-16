-- Gold: Customer network usage enriched with customer details
-- Joins silver_active_customers (sourced from Pipeline 1) with network events
CREATE OR REFRESH MATERIALIZED VIEW gold_customer_network_usage
COMMENT "Customer network usage aggregated and enriched with customer demographics"
AS
SELECT
  c.customer_id,
  c.first_name,
  c.last_name,
  c.plan_tier,
  c.status,
  c.city,
  c.state,
  SUM(n.data_usage_mb) AS total_data_usage_mb,
  SUM(n.call_duration_sec) AS total_call_duration_sec,
  SUM(n.sms_count) AS total_sms_count,
  COUNT(*) AS total_events,
  MIN(n.event_timestamp) AS first_event,
  MAX(n.event_timestamp) AS last_event,
  current_timestamp() AS _refreshed_at
FROM silver_active_customers c
INNER JOIN bronze_network_events n
  ON c.customer_id = n.customer_id
GROUP BY
  c.customer_id, c.first_name, c.last_name,
  c.plan_tier, c.status, c.city, c.state;
