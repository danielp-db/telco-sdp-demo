# Databricks notebook source
# MAGIC %md
# MAGIC # Telco SDP Demo - Upload Batch 002 (Changes)
# MAGIC
# MAGIC Run this AFTER Pipeline 1 has processed batch_001 to demonstrate CDC.
# MAGIC
# MAGIC **What this batch contains:**
# MAGIC - **CUST-002**: UPDATE -- moved to new address, upgraded to premium
# MAGIC - **CUST-003**: UPDATE -- upgraded from basic to standard
# MAGIC - **CUST-008**: DELETE -- customer churned
# MAGIC - **CUST-011**: INSERT -- new premium customer
# MAGIC - **CUST-012**: INSERT -- new basic customer
# MAGIC - Service order updates/deletes/inserts to match
# MAGIC - New network events including for new customers

# COMMAND ----------

import json

catalog = "att_log_anomaly_catalog"
schema = "sdp_demo"
volume = "raw_data"

def write_jsonl_to_volume(records, volume_path):
    content = "\n".join(json.dumps(r) for r in records)
    dbutils.fs.put(volume_path, content, overwrite=True)
    print(f"  Wrote {len(records)} records to {volume_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customer Changes

# COMMAND ----------

batch_002_customers = [
    # UPDATE: James Johnson moved + upgraded to premium
    {"customer_id": "CUST-002", "first_name": "James", "last_name": "Johnson", "email": "james.johnson@email.com", "phone": "713-555-0102", "address": "900 River Oaks Blvd", "city": "Houston", "state": "TX", "zip_code": "77019", "plan_tier": "premium", "status": "active", "account_open_date": "2023-03-22", "operation": "UPDATE", "updated_at": "2025-03-01T14:00:00Z"},
    # UPDATE: Aisha Patel upgraded basic -> standard
    {"customer_id": "CUST-003", "first_name": "Aisha", "last_name": "Patel", "email": "aisha.patel@email.com", "phone": "512-555-0103", "address": "203 Pine Road", "city": "Austin", "state": "TX", "zip_code": "73301", "plan_tier": "standard", "status": "active", "account_open_date": "2023-06-10", "operation": "UPDATE", "updated_at": "2025-03-01T14:30:00Z"},
    # DELETE: David Okafor churned
    {"customer_id": "CUST-008", "first_name": "David", "last_name": "Okafor", "email": "david.okafor@email.com", "phone": "281-555-0108", "address": "159 Spruce Blvd", "city": "Sugar Land", "state": "TX", "zip_code": "77478", "plan_tier": "standard", "status": "churned", "account_open_date": "2023-07-04", "operation": "DELETE", "updated_at": "2025-03-01T15:00:00Z"},
    # INSERT: New customer Sofia
    {"customer_id": "CUST-011", "first_name": "Sofia", "last_name": "Hernandez", "email": "sofia.hernandez@email.com", "phone": "361-555-0111", "address": "112 Gulf Drive", "city": "Corpus Christi", "state": "TX", "zip_code": "78401", "plan_tier": "premium", "status": "active", "account_open_date": "2025-03-01", "operation": "INSERT", "updated_at": "2025-03-01T16:00:00Z"},
    # INSERT: New customer Tyler
    {"customer_id": "CUST-012", "first_name": "Tyler", "last_name": "Davis", "email": "tyler.davis@email.com", "phone": "806-555-0112", "address": "445 Canyon Road", "city": "Lubbock", "state": "TX", "zip_code": "79401", "plan_tier": "basic", "status": "active", "account_open_date": "2025-03-01", "operation": "INSERT", "updated_at": "2025-03-01T16:30:00Z"},
]

write_jsonl_to_volume(
    batch_002_customers,
    f"/Volumes/{catalog}/{schema}/{volume}/customers/batch_002.json"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Service Order Changes

# COMMAND ----------

batch_002_service_orders = [
    # UPDATE: James's internet upgraded
    {"order_id": "ORD-003", "customer_id": "CUST-002", "service_type": "internet", "action": "upgrade", "monthly_charge": 89.99, "start_date": "2025-03-01", "operation": "UPDATE", "updated_at": "2025-03-01T14:00:00Z"},
    # UPDATE: Aisha's mobile upgraded
    {"order_id": "ORD-005", "customer_id": "CUST-003", "service_type": "mobile", "action": "upgrade", "monthly_charge": 55.00, "start_date": "2025-03-01", "operation": "UPDATE", "updated_at": "2025-03-01T14:30:00Z"},
    # DELETE: David's internet cancelled
    {"order_id": "ORD-010", "customer_id": "CUST-008", "service_type": "internet", "action": "cancel", "monthly_charge": 0.00, "start_date": "2025-03-01", "operation": "DELETE", "updated_at": "2025-03-01T15:00:00Z"},
    # INSERT: Sofia's bundle
    {"order_id": "ORD-014", "customer_id": "CUST-011", "service_type": "bundle", "action": "activate", "monthly_charge": 149.99, "start_date": "2025-03-01", "operation": "INSERT", "updated_at": "2025-03-01T16:00:00Z"},
    # INSERT: Tyler's mobile
    {"order_id": "ORD-015", "customer_id": "CUST-012", "service_type": "mobile", "action": "activate", "monthly_charge": 25.00, "start_date": "2025-03-01", "operation": "INSERT", "updated_at": "2025-03-01T16:30:00Z"},
]

write_jsonl_to_volume(
    batch_002_service_orders,
    f"/Volumes/{catalog}/{schema}/{volume}/service_orders/batch_002.json"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Network Events (new activity)

# COMMAND ----------

batch_002_network = [
    {"event_id": "EVT-026", "customer_id": "CUST-002", "event_type": "data_usage", "data_usage_mb": 8500.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-HOU-003", "event_timestamp": "2025-03-01T08:00:00Z"},
    {"event_id": "EVT-027", "customer_id": "CUST-002", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 2400, "sms_count": 0, "cell_tower_id": "TWR-HOU-001", "event_timestamp": "2025-03-01T10:00:00Z"},
    {"event_id": "EVT-028", "customer_id": "CUST-003", "event_type": "data_usage", "data_usage_mb": 6200.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-AUS-001", "event_timestamp": "2025-03-01T09:00:00Z"},
    {"event_id": "EVT-029", "customer_id": "CUST-003", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 7200, "sms_count": 0, "cell_tower_id": "TWR-AUS-002", "event_timestamp": "2025-03-01T14:00:00Z"},
    {"event_id": "EVT-030", "customer_id": "CUST-003", "event_type": "sms", "data_usage_mb": 0.00, "call_duration_sec": 0, "sms_count": 180, "cell_tower_id": "TWR-AUS-001", "event_timestamp": "2025-03-01T18:00:00Z"},
    {"event_id": "EVT-031", "customer_id": "CUST-011", "event_type": "data_usage", "data_usage_mb": 3200.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-CRP-001", "event_timestamp": "2025-03-01T17:00:00Z"},
    {"event_id": "EVT-032", "customer_id": "CUST-011", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 900, "sms_count": 0, "cell_tower_id": "TWR-CRP-001", "event_timestamp": "2025-03-01T19:00:00Z"},
    {"event_id": "EVT-033", "customer_id": "CUST-012", "event_type": "data_usage", "data_usage_mb": 750.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-LBB-001", "event_timestamp": "2025-03-01T18:00:00Z"},
    {"event_id": "EVT-034", "customer_id": "CUST-007", "event_type": "data_usage", "data_usage_mb": 15000.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-PLN-001", "event_timestamp": "2025-03-01T07:00:00Z"},
    {"event_id": "EVT-035", "customer_id": "CUST-007", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 4800, "sms_count": 0, "cell_tower_id": "TWR-PLN-002", "event_timestamp": "2025-03-01T12:00:00Z"},
]

write_jsonl_to_volume(
    batch_002_network,
    f"/Volumes/{catalog}/{schema}/{volume}/network_events/batch_002.json"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batch 002 uploaded!
# MAGIC
# MAGIC Now re-run the orchestration job to process changes:
# MAGIC ```
# MAGIC databricks bundle run telco_sdp_orchestration
# MAGIC ```
# MAGIC
# MAGIC **Expected CDC results:**
# MAGIC
# MAGIC | Table | Change | Effect |
# MAGIC |-------|--------|--------|
# MAGIC | `silver_customers` (SCD2) | CUST-002 UPDATE | New version row, old row gets `__END_AT` |
# MAGIC | `silver_customers` (SCD2) | CUST-003 UPDATE | New version row (plan basic->standard) |
# MAGIC | `silver_customers` (SCD2) | CUST-008 DELETE | Row logically deleted |
# MAGIC | `silver_customers` (SCD2) | CUST-011 INSERT | New row added |
# MAGIC | `silver_customers` (SCD2) | CUST-012 INSERT | New row added |
# MAGIC | `silver_service_orders` (SCD1) | ORD-003 UPDATE | In-place update (charge 59.99->89.99) |
# MAGIC | `silver_service_orders` (SCD1) | ORD-010 DELETE | Row physically removed |
# MAGIC | `gold_*` MVs | Auto-refresh | Reflect new customer counts, revenue |
