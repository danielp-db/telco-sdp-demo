# Databricks notebook source
# MAGIC %md
# MAGIC # Telco SDP Demo - Setup
# MAGIC Creates the schema, volume, and uploads seed data for the demo.
# MAGIC Run this notebook BEFORE deploying the pipelines.

# COMMAND ----------

catalog = "att_log_anomaly_catalog"
schema = "sdp_demo"
volume = "raw_data"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create schema and volume

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.{volume}")
print(f"Schema: {catalog}.{schema}")
print(f"Volume: /Volumes/{catalog}/{schema}/{volume}/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Create subdirectories and upload batch_001 (initial load)

# COMMAND ----------

import json

def write_jsonl_to_volume(records, volume_path):
    """Write a list of dicts as JSONL to a volume path."""
    content = "\n".join(json.dumps(r) for r in records)
    dbutils.fs.put(volume_path, content, overwrite=True)
    print(f"  Wrote {len(records)} records to {volume_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Customers - Initial Load (10 customers, all INSERT)

# COMMAND ----------

batch_001_customers = [
    {"customer_id": "CUST-001", "first_name": "Maria", "last_name": "Garcia", "email": "maria.garcia@email.com", "phone": "214-555-0101", "address": "742 Elm Street", "city": "Dallas", "state": "TX", "zip_code": "75201", "plan_tier": "premium", "status": "active", "account_open_date": "2023-01-15", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-002", "first_name": "James", "last_name": "Johnson", "email": "james.johnson@email.com", "phone": "713-555-0102", "address": "1580 Oak Avenue", "city": "Houston", "state": "TX", "zip_code": "77001", "plan_tier": "standard", "status": "active", "account_open_date": "2023-03-22", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-003", "first_name": "Aisha", "last_name": "Patel", "email": "aisha.patel@email.com", "phone": "512-555-0103", "address": "203 Pine Road", "city": "Austin", "state": "TX", "zip_code": "73301", "plan_tier": "basic", "status": "active", "account_open_date": "2023-06-10", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-004", "first_name": "Robert", "last_name": "Williams", "email": "robert.williams@email.com", "phone": "210-555-0104", "address": "891 Cedar Lane", "city": "San Antonio", "state": "TX", "zip_code": "78201", "plan_tier": "premium", "status": "active", "account_open_date": "2022-11-01", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-005", "first_name": "Linda", "last_name": "Chen", "email": "linda.chen@email.com", "phone": "817-555-0105", "address": "456 Maple Drive", "city": "Fort Worth", "state": "TX", "zip_code": "76101", "plan_tier": "standard", "status": "active", "account_open_date": "2024-02-14", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-006", "first_name": "Carlos", "last_name": "Rodriguez", "email": "carlos.rodriguez@email.com", "phone": "915-555-0106", "address": "321 Birch Way", "city": "El Paso", "state": "TX", "zip_code": "79901", "plan_tier": "basic", "status": "active", "account_open_date": "2024-05-30", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-007", "first_name": "Sarah", "last_name": "Kim", "email": "sarah.kim@email.com", "phone": "972-555-0107", "address": "678 Walnut Court", "city": "Plano", "state": "TX", "zip_code": "75023", "plan_tier": "premium", "status": "active", "account_open_date": "2023-09-18", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-008", "first_name": "David", "last_name": "Okafor", "email": "david.okafor@email.com", "phone": "281-555-0108", "address": "159 Spruce Blvd", "city": "Sugar Land", "state": "TX", "zip_code": "77478", "plan_tier": "standard", "status": "suspended", "account_open_date": "2023-07-04", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-009", "first_name": "Emily", "last_name": "Thompson", "email": "emily.thompson@email.com", "phone": "469-555-0109", "address": "834 Aspen Trail", "city": "Frisco", "state": "TX", "zip_code": "75034", "plan_tier": "basic", "status": "active", "account_open_date": "2024-08-12", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"customer_id": "CUST-010", "first_name": "Michael", "last_name": "Brown", "email": "michael.brown@email.com", "phone": "254-555-0110", "address": "567 Hickory Place", "city": "Waco", "state": "TX", "zip_code": "76701", "plan_tier": "standard", "status": "active", "account_open_date": "2024-01-25", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
]

write_jsonl_to_volume(
    batch_001_customers,
    f"/Volumes/{catalog}/{schema}/{volume}/customers/batch_001.json"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Service Orders - Initial Load (13 orders, all INSERT)

# COMMAND ----------

batch_001_service_orders = [
    {"order_id": "ORD-001", "customer_id": "CUST-001", "service_type": "internet", "action": "activate", "monthly_charge": 89.99, "start_date": "2023-01-20", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-002", "customer_id": "CUST-001", "service_type": "mobile", "action": "activate", "monthly_charge": 65.00, "start_date": "2023-01-20", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-003", "customer_id": "CUST-002", "service_type": "internet", "action": "activate", "monthly_charge": 59.99, "start_date": "2023-03-25", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-004", "customer_id": "CUST-002", "service_type": "tv", "action": "activate", "monthly_charge": 45.00, "start_date": "2023-03-25", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-005", "customer_id": "CUST-003", "service_type": "mobile", "action": "activate", "monthly_charge": 35.00, "start_date": "2023-06-12", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-006", "customer_id": "CUST-004", "service_type": "bundle", "action": "activate", "monthly_charge": 149.99, "start_date": "2022-11-05", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-007", "customer_id": "CUST-005", "service_type": "internet", "action": "activate", "monthly_charge": 59.99, "start_date": "2024-02-18", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-008", "customer_id": "CUST-006", "service_type": "mobile", "action": "activate", "monthly_charge": 25.00, "start_date": "2024-06-01", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-009", "customer_id": "CUST-007", "service_type": "bundle", "action": "activate", "monthly_charge": 149.99, "start_date": "2023-09-20", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-010", "customer_id": "CUST-008", "service_type": "internet", "action": "activate", "monthly_charge": 59.99, "start_date": "2023-07-10", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-011", "customer_id": "CUST-009", "service_type": "mobile", "action": "activate", "monthly_charge": 25.00, "start_date": "2024-08-15", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-012", "customer_id": "CUST-010", "service_type": "internet", "action": "activate", "monthly_charge": 59.99, "start_date": "2024-01-28", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
    {"order_id": "ORD-013", "customer_id": "CUST-010", "service_type": "mobile", "action": "activate", "monthly_charge": 45.00, "start_date": "2024-01-28", "operation": "INSERT", "updated_at": "2025-01-15T10:00:00Z"},
]

write_jsonl_to_volume(
    batch_001_service_orders,
    f"/Volumes/{catalog}/{schema}/{volume}/service_orders/batch_001.json"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Network Events - Initial Load (25 events, append-only)

# COMMAND ----------

batch_001_network = [
    {"event_id": "EVT-001", "customer_id": "CUST-001", "event_type": "data_usage", "data_usage_mb": 1250.50, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-DAL-001", "event_timestamp": "2025-02-01T08:30:00Z"},
    {"event_id": "EVT-002", "customer_id": "CUST-001", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 1845, "sms_count": 0, "cell_tower_id": "TWR-DAL-002", "event_timestamp": "2025-02-01T09:15:00Z"},
    {"event_id": "EVT-003", "customer_id": "CUST-001", "event_type": "sms", "data_usage_mb": 0.00, "call_duration_sec": 0, "sms_count": 15, "cell_tower_id": "TWR-DAL-001", "event_timestamp": "2025-02-01T10:00:00Z"},
    {"event_id": "EVT-004", "customer_id": "CUST-002", "event_type": "data_usage", "data_usage_mb": 3200.75, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-HOU-001", "event_timestamp": "2025-02-01T07:45:00Z"},
    {"event_id": "EVT-005", "customer_id": "CUST-002", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 920, "sms_count": 0, "cell_tower_id": "TWR-HOU-002", "event_timestamp": "2025-02-01T11:30:00Z"},
    {"event_id": "EVT-006", "customer_id": "CUST-003", "event_type": "data_usage", "data_usage_mb": 4800.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-AUS-001", "event_timestamp": "2025-02-01T06:00:00Z"},
    {"event_id": "EVT-007", "customer_id": "CUST-003", "event_type": "sms", "data_usage_mb": 0.00, "call_duration_sec": 0, "sms_count": 42, "cell_tower_id": "TWR-AUS-001", "event_timestamp": "2025-02-01T12:00:00Z"},
    {"event_id": "EVT-008", "customer_id": "CUST-004", "event_type": "data_usage", "data_usage_mb": 8500.25, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-SAT-001", "event_timestamp": "2025-02-01T08:00:00Z"},
    {"event_id": "EVT-009", "customer_id": "CUST-004", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 3600, "sms_count": 0, "cell_tower_id": "TWR-SAT-002", "event_timestamp": "2025-02-01T14:00:00Z"},
    {"event_id": "EVT-010", "customer_id": "CUST-004", "event_type": "data_usage", "data_usage_mb": 6200.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-SAT-001", "event_timestamp": "2025-02-01T18:30:00Z"},
    {"event_id": "EVT-011", "customer_id": "CUST-005", "event_type": "data_usage", "data_usage_mb": 2100.30, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-FTW-001", "event_timestamp": "2025-02-01T09:00:00Z"},
    {"event_id": "EVT-012", "customer_id": "CUST-005", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 480, "sms_count": 0, "cell_tower_id": "TWR-FTW-001", "event_timestamp": "2025-02-01T13:00:00Z"},
    {"event_id": "EVT-013", "customer_id": "CUST-006", "event_type": "data_usage", "data_usage_mb": 980.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-ELP-001", "event_timestamp": "2025-02-01T10:30:00Z"},
    {"event_id": "EVT-014", "customer_id": "CUST-006", "event_type": "sms", "data_usage_mb": 0.00, "call_duration_sec": 0, "sms_count": 8, "cell_tower_id": "TWR-ELP-001", "event_timestamp": "2025-02-01T15:00:00Z"},
    {"event_id": "EVT-015", "customer_id": "CUST-007", "event_type": "data_usage", "data_usage_mb": 12500.80, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-PLN-001", "event_timestamp": "2025-02-01T07:00:00Z"},
    {"event_id": "EVT-016", "customer_id": "CUST-007", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 5400, "sms_count": 0, "cell_tower_id": "TWR-PLN-002", "event_timestamp": "2025-02-01T16:00:00Z"},
    {"event_id": "EVT-017", "customer_id": "CUST-007", "event_type": "data_usage", "data_usage_mb": 9800.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-PLN-001", "event_timestamp": "2025-02-01T20:00:00Z"},
    {"event_id": "EVT-018", "customer_id": "CUST-009", "event_type": "data_usage", "data_usage_mb": 3500.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-FRS-001", "event_timestamp": "2025-02-01T11:00:00Z"},
    {"event_id": "EVT-019", "customer_id": "CUST-009", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 300, "sms_count": 0, "cell_tower_id": "TWR-FRS-001", "event_timestamp": "2025-02-01T17:00:00Z"},
    {"event_id": "EVT-020", "customer_id": "CUST-010", "event_type": "data_usage", "data_usage_mb": 5600.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-WAC-001", "event_timestamp": "2025-02-01T08:00:00Z"},
    {"event_id": "EVT-021", "customer_id": "CUST-010", "event_type": "voice_call", "data_usage_mb": 0.00, "call_duration_sec": 1200, "sms_count": 0, "cell_tower_id": "TWR-WAC-001", "event_timestamp": "2025-02-01T12:30:00Z"},
    {"event_id": "EVT-022", "customer_id": "CUST-010", "event_type": "sms", "data_usage_mb": 0.00, "call_duration_sec": 0, "sms_count": 25, "cell_tower_id": "TWR-WAC-001", "event_timestamp": "2025-02-01T19:00:00Z"},
    {"event_id": "EVT-023", "customer_id": "CUST-001", "event_type": "data_usage", "data_usage_mb": 2800.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-DAL-003", "event_timestamp": "2025-02-02T08:00:00Z"},
    {"event_id": "EVT-024", "customer_id": "CUST-002", "event_type": "data_usage", "data_usage_mb": 4100.50, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-HOU-001", "event_timestamp": "2025-02-02T09:00:00Z"},
    {"event_id": "EVT-025", "customer_id": "CUST-003", "event_type": "data_usage", "data_usage_mb": 950.00, "call_duration_sec": 0, "sms_count": 0, "cell_tower_id": "TWR-AUS-002", "event_timestamp": "2025-02-02T10:00:00Z"},
]

write_jsonl_to_volume(
    batch_001_network,
    f"/Volumes/{catalog}/{schema}/{volume}/network_events/batch_001.json"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Verify uploaded data

# COMMAND ----------

for folder in ["customers", "service_orders", "network_events"]:
    files = dbutils.fs.ls(f"/Volumes/{catalog}/{schema}/{volume}/{folder}/")
    print(f"\n{folder}/:")
    for f in files:
        print(f"  {f.name} ({f.size} bytes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done!
# MAGIC
# MAGIC **Next steps:**
# MAGIC 1. Deploy the DAB: `databricks bundle deploy`
# MAGIC 2. Run Pipeline 1: `databricks bundle run telco_customer_pipeline`
# MAGIC 3. Run Pipeline 2: `databricks bundle run telco_network_pipeline`
# MAGIC 4. Or run the orchestration job: `databricks bundle run telco_sdp_orchestration`
# MAGIC
# MAGIC **To simulate changes (batch_002):**
# MAGIC Run the "Upload Batch 002" notebook to push UPDATE/DELETE/INSERT changes.
