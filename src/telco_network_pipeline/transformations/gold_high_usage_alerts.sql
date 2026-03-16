-- Gold: High usage alerts - identifies customers exceeding plan thresholds
-- Joins silver_active_customers (sourced from Pipeline 1) with network usage
CREATE OR REFRESH MATERIALIZED VIEW gold_high_usage_alerts
COMMENT "Customers with unusually high network usage - potential upsell or throttle candidates"
AS
WITH customer_usage AS (
  SELECT
    n.customer_id,
    SUM(n.data_usage_mb) AS total_data_mb,
    SUM(n.call_duration_sec) / 60.0 AS total_call_minutes,
    SUM(n.sms_count) AS total_sms,
    COUNT(DISTINCT n.cell_tower_id) AS unique_towers
  FROM bronze_network_events n
  GROUP BY n.customer_id
),
plan_thresholds AS (
  SELECT 'basic' AS plan_tier, 5000 AS data_limit_mb, 500 AS call_limit_min, 500 AS sms_limit
  UNION ALL
  SELECT 'standard', 20000, 1500, 2000
  UNION ALL
  SELECT 'premium', 100000, 5000, 10000
)
SELECT
  c.customer_id,
  c.first_name,
  c.last_name,
  c.email,
  c.phone,
  c.plan_tier,
  c.city,
  c.state,
  cu.total_data_mb,
  cu.total_call_minutes,
  cu.total_sms,
  cu.unique_towers,
  pt.data_limit_mb,
  pt.call_limit_min,
  pt.sms_limit,
  ROUND(cu.total_data_mb / pt.data_limit_mb * 100, 1) AS data_usage_pct,
  ROUND(cu.total_call_minutes / pt.call_limit_min * 100, 1) AS call_usage_pct,
  CASE
    WHEN cu.total_data_mb > pt.data_limit_mb THEN 'DATA_OVERAGE'
    WHEN cu.total_call_minutes > pt.call_limit_min THEN 'CALL_OVERAGE'
    WHEN cu.total_data_mb > pt.data_limit_mb * 0.9 THEN 'DATA_NEAR_LIMIT'
    WHEN cu.total_call_minutes > pt.call_limit_min * 0.9 THEN 'CALL_NEAR_LIMIT'
    ELSE 'NORMAL'
  END AS alert_type,
  current_timestamp() AS _refreshed_at
FROM silver_active_customers c
INNER JOIN customer_usage cu ON c.customer_id = cu.customer_id
INNER JOIN plan_thresholds pt ON c.plan_tier = pt.plan_tier
WHERE cu.total_data_mb > pt.data_limit_mb * 0.9
   OR cu.total_call_minutes > pt.call_limit_min * 0.9;
