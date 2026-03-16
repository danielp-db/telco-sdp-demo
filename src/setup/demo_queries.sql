-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Telco SDP Demo - Exploration Queries
-- MAGIC Run these queries after each pipeline execution to explore CDC behavior.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. SCD Type 2: Customer History (silver_customers)
-- MAGIC After batch_002, customers with changes will have multiple version rows.

-- COMMAND ----------

-- All versions of all customers (shows history)
SELECT
  customer_id, first_name, last_name, address, city, plan_tier, status,
  __START_AT, __END_AT,
  CASE WHEN __END_AT IS NULL THEN 'CURRENT' ELSE 'HISTORICAL' END AS version_status
FROM att_log_anomaly_catalog.sdp_demo.silver_customers
ORDER BY customer_id, __START_AT;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Focus: CUST-002 (James Johnson) - Address + Plan Upgrade
-- MAGIC Should show 2 rows after batch_002: old version (standard, Oak Avenue) and current (premium, River Oaks)

-- COMMAND ----------

SELECT
  customer_id, first_name, address, city, plan_tier, status,
  __START_AT, __END_AT
FROM att_log_anomaly_catalog.sdp_demo.silver_customers
WHERE customer_id = 'CUST-002'
ORDER BY __START_AT;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Focus: CUST-008 (David Okafor) - Deleted Customer
-- MAGIC After batch_002, this customer should be logically deleted (no current row with __END_AT IS NULL)

-- COMMAND ----------

SELECT
  customer_id, first_name, status,
  __START_AT, __END_AT
FROM att_log_anomaly_catalog.sdp_demo.silver_customers
WHERE customer_id = 'CUST-008'
ORDER BY __START_AT;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Current customers only (active snapshot)

-- COMMAND ----------

SELECT customer_id, first_name, last_name, plan_tier, status, city
FROM att_log_anomaly_catalog.sdp_demo.silver_customers
WHERE __END_AT IS NULL
ORDER BY customer_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. SCD Type 1: Service Orders (silver_service_orders)
-- MAGIC Only current state - UPDATEs overwrite, DELETEs remove rows physically.

-- COMMAND ----------

SELECT *
FROM att_log_anomaly_catalog.sdp_demo.silver_service_orders
ORDER BY order_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ORD-003 should show upgraded charge (89.99), ORD-010 should be gone (deleted)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Change Data Feed (CDF) - Track what changed
-- MAGIC Query the CDF to see row-level changes between versions.

-- COMMAND ----------

-- CDF on silver_customers: see all changes
SELECT *
FROM table_changes('att_log_anomaly_catalog.sdp_demo.silver_customers', 1)
ORDER BY _commit_timestamp, customer_id;

-- COMMAND ----------

-- CDF on silver_service_orders: see all changes
SELECT *
FROM table_changes('att_log_anomaly_catalog.sdp_demo.silver_service_orders', 1)
ORDER BY _commit_timestamp, order_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Gold Tables - Pipeline 1

-- COMMAND ----------

-- Customer status summary
SELECT * FROM att_log_anomaly_catalog.sdp_demo.gold_customer_status_summary;

-- COMMAND ----------

-- Monthly revenue by service type and plan
SELECT * FROM att_log_anomaly_catalog.sdp_demo.gold_monthly_revenue;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Gold Tables - Pipeline 2 (Cross-Pipeline Joins)

-- COMMAND ----------

-- Customer network usage (enriched with customer demographics)
SELECT * FROM att_log_anomaly_catalog.sdp_demo.gold_customer_network_usage
ORDER BY total_data_usage_mb DESC;

-- COMMAND ----------

-- High usage alerts
SELECT
  customer_id, first_name, last_name, plan_tier,
  alert_type, data_usage_pct, call_usage_pct,
  total_data_mb, total_call_minutes
FROM att_log_anomaly_catalog.sdp_demo.gold_high_usage_alerts
ORDER BY data_usage_pct DESC;
