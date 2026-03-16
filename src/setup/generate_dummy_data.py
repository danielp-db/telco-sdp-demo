# Databricks notebook source
# MAGIC %md
# MAGIC # Telco SDP Demo - Dummy Data Generator
# MAGIC Generates random CDC events (INSERT, UPDATE, DELETE) and network events,
# MAGIC then writes them to the raw data volume. Each run produces a new batch.

# COMMAND ----------

import json
import random
import string
from datetime import datetime, timedelta

catalog = "att_log_anomaly_catalog"
schema = "sdp_demo"
volume = "raw_data"
base_path = f"/Volumes/{catalog}/{schema}/{volume}"

batch_id = datetime.now().strftime("batch_%Y%m%d_%H%M%S")
print(f"Generating batch: {batch_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

CITIES = [
    ("Dallas", "TX", "75201"), ("Houston", "TX", "77001"), ("Austin", "TX", "73301"),
    ("San Antonio", "TX", "78201"), ("Fort Worth", "TX", "76101"), ("El Paso", "TX", "79901"),
    ("Plano", "TX", "75023"), ("Frisco", "TX", "75034"), ("Waco", "TX", "76701"),
    ("Corpus Christi", "TX", "78401"), ("Lubbock", "TX", "79401"), ("Amarillo", "TX", "79101"),
]
PLAN_TIERS = ["basic", "standard", "premium"]
SERVICE_TYPES = ["internet", "mobile", "tv", "bundle"]
EVENT_TYPES = ["data_usage", "voice_call", "sms"]
FIRST_NAMES = ["Maria", "James", "Aisha", "Robert", "Linda", "Carlos", "Sarah", "David",
               "Emily", "Michael", "Sofia", "Tyler", "Ana", "Kevin", "Rachel", "Omar"]
LAST_NAMES = ["Garcia", "Johnson", "Patel", "Williams", "Chen", "Rodriguez", "Kim",
              "Okafor", "Thompson", "Brown", "Hernandez", "Davis", "Lopez", "Lee", "Singh"]
CELL_TOWERS = [f"TWR-{c[0][:3].upper()}-{str(i).zfill(3)}" for c in CITIES for i in range(1, 4)]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get existing customers for UPDATE/DELETE operations

# COMMAND ----------

existing_customers_df = spark.sql(f"""
    SELECT customer_id, first_name, last_name, email, phone, address, city, state,
           zip_code, plan_tier, status, account_open_date
    FROM {catalog}.{schema}.silver_customers
    WHERE __END_AT IS NULL
""")
existing_customers = [row.asDict() for row in existing_customers_df.collect()]

existing_orders_df = spark.sql(f"""
    SELECT order_id, customer_id, service_type, action, monthly_charge, start_date
    FROM {catalog}.{schema}.silver_service_orders
""")
existing_orders = [row.asDict() for row in existing_orders_df.collect()]

# Get max IDs for new inserts
max_cust_id = max(int(c["customer_id"].split("-")[1]) for c in existing_customers) if existing_customers else 12
max_ord_id = max(int(o["order_id"].split("-")[1]) for o in existing_orders) if existing_orders else 15
max_evt_id_df = spark.sql(f"SELECT MAX(event_id) as max_id FROM {catalog}.{schema}.bronze_network_events")
max_evt_str = max_evt_id_df.collect()[0]["max_id"] or "EVT-035"
max_evt_id = int(max_evt_str.split("-")[1])

print(f"Existing customers: {len(existing_customers)}, max ID: CUST-{max_cust_id:03d}")
print(f"Existing orders: {len(existing_orders)}, max ID: ORD-{max_ord_id:03d}")
print(f"Max event ID: EVT-{max_evt_id:03d}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Customer CDC Records

# COMMAND ----------

now = datetime.utcnow()
customer_records = []

# 1-2 new customers (INSERT)
num_inserts = random.randint(1, 2)
for i in range(num_inserts):
    max_cust_id += 1
    city, state, zip_code = random.choice(CITIES)
    customer_records.append({
        "customer_id": f"CUST-{max_cust_id:03d}",
        "first_name": random.choice(FIRST_NAMES),
        "last_name": random.choice(LAST_NAMES),
        "email": f"{''.join(random.choices(string.ascii_lowercase, k=8))}@email.com",
        "phone": f"{random.randint(200,999)}-555-{random.randint(1000,9999)}",
        "address": f"{random.randint(100,9999)} {random.choice(['Oak','Pine','Elm','Maple','Cedar'])} {random.choice(['St','Ave','Blvd','Dr','Ln'])}",
        "city": city, "state": state, "zip_code": zip_code,
        "plan_tier": random.choice(PLAN_TIERS),
        "status": "active",
        "account_open_date": now.strftime("%Y-%m-%d"),
        "operation": "INSERT",
        "updated_at": now.isoformat() + "Z"
    })

# 1-2 updates on existing customers (UPDATE)
if existing_customers:
    update_candidates = random.sample(existing_customers, min(2, len(existing_customers)))
    for cust in update_candidates:
        updated = dict(cust)
        change_type = random.choice(["plan_upgrade", "address_change", "status_change"])
        if change_type == "plan_upgrade":
            tiers = [t for t in PLAN_TIERS if t != str(cust["plan_tier"])]
            updated["plan_tier"] = random.choice(tiers)
        elif change_type == "address_change":
            city, state, zip_code = random.choice(CITIES)
            updated["address"] = f"{random.randint(100,9999)} {random.choice(['Oak','Pine','Elm'])} {random.choice(['St','Ave','Blvd'])}"
            updated["city"] = city
            updated["state"] = state
            updated["zip_code"] = zip_code
        else:
            updated["status"] = random.choice(["active", "suspended"])
        updated["operation"] = "UPDATE"
        updated["updated_at"] = now.isoformat() + "Z"
        # Convert date fields to strings
        updated["account_open_date"] = str(updated["account_open_date"])
        customer_records.append(updated)

# 0-1 deletes (DELETE) - only if enough customers
if len(existing_customers) > 5 and random.random() < 0.3:
    delete_cust = random.choice(existing_customers)
    deleted = dict(delete_cust)
    deleted["status"] = "churned"
    deleted["operation"] = "DELETE"
    deleted["updated_at"] = now.isoformat() + "Z"
    deleted["account_open_date"] = str(deleted["account_open_date"])
    customer_records.append(deleted)

print(f"Generated {len(customer_records)} customer records:")
for r in customer_records:
    print(f"  {r['customer_id']} {r['operation']:8} - {r.get('first_name','')} {r.get('last_name','')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Service Order CDC Records

# COMMAND ----------

order_records = []
prices = {"internet": [49.99, 59.99, 89.99], "mobile": [25.00, 45.00, 65.00],
          "tv": [35.00, 45.00, 65.00], "bundle": [99.99, 129.99, 149.99]}

# New orders for new customers
for cust in customer_records:
    if cust["operation"] == "INSERT":
        max_ord_id += 1
        svc = random.choice(SERVICE_TYPES)
        order_records.append({
            "order_id": f"ORD-{max_ord_id:03d}",
            "customer_id": cust["customer_id"],
            "service_type": svc,
            "action": "activate",
            "monthly_charge": random.choice(prices[svc]),
            "start_date": now.strftime("%Y-%m-%d"),
            "operation": "INSERT",
            "updated_at": now.isoformat() + "Z"
        })

# Random upgrade/downgrade on existing orders
if existing_orders:
    update_orders = random.sample(existing_orders, min(2, len(existing_orders)))
    for order in update_orders:
        updated = dict(order)
        updated["action"] = random.choice(["upgrade", "downgrade"])
        svc = str(updated["service_type"])
        updated["monthly_charge"] = float(random.choice(prices.get(svc, [49.99])))
        updated["start_date"] = str(updated["start_date"])
        updated["operation"] = "UPDATE"
        updated["updated_at"] = now.isoformat() + "Z"
        order_records.append(updated)

print(f"Generated {len(order_records)} service order records:")
for r in order_records:
    print(f"  {r['order_id']} {r['operation']:8} - {r['customer_id']} {r['service_type']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Network Events

# COMMAND ----------

network_records = []
all_customer_ids = [c["customer_id"] for c in existing_customers]
all_customer_ids += [c["customer_id"] for c in customer_records if c["operation"] == "INSERT"]

# Generate 5-15 events across random customers
num_events = random.randint(5, 15)
for i in range(num_events):
    max_evt_id += 1
    evt_type = random.choice(EVENT_TYPES)
    network_records.append({
        "event_id": f"EVT-{max_evt_id:03d}",
        "customer_id": random.choice(all_customer_ids),
        "event_type": evt_type,
        "data_usage_mb": round(random.uniform(100, 15000), 2) if evt_type == "data_usage" else 0.0,
        "call_duration_sec": random.randint(60, 7200) if evt_type == "voice_call" else 0,
        "sms_count": random.randint(1, 200) if evt_type == "sms" else 0,
        "cell_tower_id": random.choice(CELL_TOWERS),
        "event_timestamp": (now - timedelta(minutes=random.randint(0, 120))).isoformat() + "Z"
    })

print(f"Generated {len(network_records)} network events")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Volume

# COMMAND ----------

def write_jsonl(records, path):
    content = "\n".join(json.dumps(r) for r in records)
    dbutils.fs.put(path, content, overwrite=True)
    print(f"  Wrote {len(records)} records to {path}")

write_jsonl(customer_records, f"{base_path}/customers/{batch_id}.json")
write_jsonl(order_records, f"{base_path}/service_orders/{batch_id}.json")
write_jsonl(network_records, f"{base_path}/network_events/{batch_id}.json")

print(f"\nBatch {batch_id} complete!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC The data is now in the volume. The **customer pipeline job** will process it,
# MAGIC and the **network pipeline job** will auto-trigger when `silver_customers` is updated.
