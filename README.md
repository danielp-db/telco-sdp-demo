# Telco SDP Demo -- Spark Declarative Pipelines with CDC, CDF & Cross-Pipeline Triggers

A comprehensive demo of **Spark Declarative Pipelines (SDP)** using a Telco domain, packaged as a single **Databricks Asset Bundle (DAB)**. It showcases Change Data Capture (CDC), Change Data Feed (CDF), SCD Type 1 & Type 2, Materialized Views, Streaming Tables, cross-pipeline joins, and event-driven orchestration via table triggers.

---

## What This Demo Shows

| SDP Feature | Where It's Used | What It Demonstrates |
|-------------|----------------|---------------------|
| **Streaming Tables** | `bronze_customers`, `bronze_service_orders`, `bronze_network_events` | Incremental ingestion from JSON files using `STREAM read_files()` with Auto Loader |
| **AUTO CDC -- SCD Type 2** | `silver_customers` | Full history tracking with `__START_AT` / `__END_AT` columns. UPDATEs create new version rows; old versions get an end timestamp |
| **AUTO CDC -- SCD Type 1** | `silver_service_orders` | In-place updates (current state only). UPDATEs overwrite; DELETEs physically remove rows |
| **APPLY AS DELETE WHEN** | Both silver tables | Handles DELETE operations from the CDC source -- removes (Type 1) or logically closes (Type 2) records |
| **Change Data Feed (CDF)** | `silver_customers`, `silver_service_orders` | `delta.enableChangeDataFeed` enabled. Query `table_changes()` to see row-level diffs (`insert`, `update_preimage`, `update_postimage`) |
| **Materialized Views** | All gold tables + `silver_active_customers` | Declarative SQL views that auto-refresh when upstream data changes |
| **Cross-Pipeline Reads** | `silver_active_customers` in Pipeline 2 | Reads from Pipeline 1's `silver_customers` using fully-qualified table names via pipeline configuration parameters |
| **Joins / Enrichment** | `gold_customer_network_usage`, `gold_high_usage_alerts`, `gold_monthly_revenue` | Stream-to-dimension joins combining customer CDC data with network telemetry and service orders |
| **Table-Triggered Jobs** | `telco_network_job` | Automatically fires when Pipeline 1 updates `silver_customers` -- no scheduling needed |
| **Liquid Clustering** | Bronze tables | `CLUSTER BY` on key columns for optimized reads (replaces legacy `PARTITION BY`) |
| **Pipeline Parameters** | `raw_data_path`, `source_catalog`, `source_schema` | Configured in pipeline YAML, accessed via `${param}` in SQL for portable, environment-agnostic code |
| **Serverless Compute** | All pipelines and jobs | Zero infrastructure management -- all resources run on serverless |

---

## Architecture

```
                          PIPELINE 1: telco_customer_pipeline
                    ┌─────────────────────────────────────────────┐
                    │                                             │
  Volume            │  ┌──────────────┐    ┌──────────────────┐   │   ┌─────────────────────────┐
  /customers/ ─────►│  │   bronze_    │───►│ silver_customers │───│──►│ gold_customer_status_    │
  (CDC JSON)        │  │  customers   │    │   (SCD TYPE 2)   │   │   │      summary (MV)       │
                    │  │ (Streaming)  │    │  __START_AT      │   │   └─────────────────────────┘
                    │  └──────────────┘    │  __END_AT        │   │
                    │                      │  CDF enabled     │   │   ┌─────────────────────────┐
                    │                      └────────┬─────────┘   │──►│  gold_monthly_revenue    │
                    │                               │             │   │        (MV)              │
  Volume            │  ┌──────────────┐    ┌────────┴─────────┐   │   └─────────────────────────┘
  /service_orders/─►│  │   bronze_    │───►│silver_service_   │───│
  (CDC JSON)        │  │service_orders│    │   orders         │   │
                    │  │ (Streaming)  │    │  (SCD TYPE 1)    │   │
                    │  └──────────────┘    │  CDF enabled     │   │
                    │                      └──────────────────┘   │
                    └──────────────────────────────┬──────────────┘
                                                   │
                                    TABLE TRIGGER: silver_customers updated
                                                   │
                                                   ▼
                          PIPELINE 2: telco_network_pipeline
                    ┌─────────────────────────────────────────────┐
                    │                                             │
                    │  ┌────────────────────────────────────┐     │
                    │  │  silver_active_customers (MV)      │     │   ┌─────────────────────────┐
  (reads from P1)──►│  │  Reads P1's silver_customers      │─────│──►│gold_customer_network_   │
                    │  │  Filters to current active only    │     │   │    usage (MV)            │
                    │  └────────────────────────────────────┘     │   └─────────────────────────┘
                    │                                             │
  Volume            │  ┌──────────────┐                           │   ┌─────────────────────────┐
  /network_events/─►│  │   bronze_    │───────────────────────────│──►│ gold_high_usage_alerts   │
  (append JSON)     │  │network_events│                           │   │        (MV)              │
                    │  │ (Streaming)  │                           │   └─────────────────────────┘
                    │  └──────────────┘                           │
                    └─────────────────────────────────────────────┘
```

---

## Jobs

| Job | Trigger | What It Does |
|-----|---------|-------------|
| **`[SDP Demo] telco_data_generator`** | Manual | Runs a notebook that generates random CDC data (INSERTs, UPDATEs, DELETEs) into the Volume, then runs the customer pipeline |
| **`[SDP Demo] telco_customer_job`** | Manual | Runs Pipeline 1 only |
| **`[SDP Demo] telco_network_job`** | **Table trigger** on `silver_customers` | Automatically fires when Pipeline 1 updates the `silver_customers` table. Runs Pipeline 2 |

---

## Data Model

### Customers (CDC source)
Source records include an `operation` column (`INSERT`, `UPDATE`, `DELETE`) and an `updated_at` timestamp used as the CDC sequence.

| Field | Type | Notes |
|-------|------|-------|
| `customer_id` | STRING | Business key (e.g., `CUST-001`) |
| `first_name`, `last_name` | STRING | |
| `email`, `phone` | STRING | |
| `address`, `city`, `state`, `zip_code` | STRING | Address changes tracked by SCD2 |
| `plan_tier` | STRING | `basic`, `standard`, `premium` -- tier changes tracked by SCD2 |
| `status` | STRING | `active`, `suspended`, `churned` |
| `operation` | STRING | `INSERT`, `UPDATE`, `DELETE` -- consumed by AUTO CDC |
| `updated_at` | TIMESTAMP | CDC sequence column |

### Service Orders (CDC source)
Same CDC pattern. SCD Type 1 keeps only current state.

| Field | Type | Notes |
|-------|------|-------|
| `order_id` | STRING | Business key |
| `customer_id` | STRING | FK to customers |
| `service_type` | STRING | `internet`, `mobile`, `tv`, `bundle` |
| `action` | STRING | `activate`, `upgrade`, `downgrade`, `cancel` |
| `monthly_charge` | DECIMAL(10,2) | Updated in-place on upgrades/downgrades |

### Network Events (append-only)
Raw telemetry -- no CDC operations, purely additive.

| Field | Type | Notes |
|-------|------|-------|
| `event_id` | STRING | Unique event identifier |
| `customer_id` | STRING | FK to customers |
| `event_type` | STRING | `data_usage`, `voice_call`, `sms` |
| `data_usage_mb` | DECIMAL(10,2) | MB consumed (data events) |
| `call_duration_sec` | INT | Call length (voice events) |
| `sms_count` | INT | Messages sent (SMS events) |
| `cell_tower_id` | STRING | Tower that served the event |

---

## SDP Features In Detail

### Streaming Tables with `STREAM read_files()`

Bronze tables use Auto Loader via `STREAM read_files()` for incremental file ingestion. Each new JSON file dropped into the Volume is automatically picked up on the next pipeline run -- no need to track which files have been processed.

```sql
CREATE OR REFRESH STREAMING TABLE bronze_customers
CLUSTER BY (customer_id)
AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM STREAM read_files('${raw_data_path}/customers/', format => 'json', schemaHints => '...');
```

**Key points:**
- `STREAM` keyword makes `read_files()` use Auto Loader (incremental) instead of batch
- `_metadata.file_path` captures source lineage
- `CLUSTER BY` uses Liquid Clustering (modern replacement for `PARTITION BY`)

### AUTO CDC with SCD Type 2 (History Tracking)

`silver_customers` preserves the full history of every customer change. When a customer's address or plan tier changes, the old row gets an `__END_AT` timestamp and a new row is created.

```sql
CREATE OR REFRESH STREAMING TABLE silver_customers
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

CREATE FLOW silver_customers_cdc
AS AUTO CDC INTO silver_customers
FROM STREAM(bronze_customers)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY updated_at
COLUMNS * EXCEPT (operation, _ingested_at, _source_file)
STORED AS SCD TYPE 2;
```

**Result after an UPDATE (e.g., CUST-002 moves + upgrades):**

| customer_id | address | plan_tier | __START_AT | __END_AT |
|-------------|---------|-----------|------------|----------|
| CUST-002 | 1580 Oak Avenue | standard | 2025-01-15 | **2025-03-01** |
| CUST-002 | 900 River Oaks Blvd | premium | 2025-03-01 | **NULL** |

- Current record: `WHERE __END_AT IS NULL`
- Historical record: `WHERE __END_AT IS NOT NULL`
- Point-in-time query: `WHERE __START_AT <= timestamp AND (__END_AT > timestamp OR __END_AT IS NULL)`

### AUTO CDC with SCD Type 1 (In-Place Updates)

`silver_service_orders` maintains only the current state. UPDATEs overwrite the existing row; DELETEs physically remove it.

```sql
STORED AS SCD TYPE 1;
```

**Behavior:**
- `INSERT` -- adds a new row
- `UPDATE` -- overwrites the matching row by `KEYS`
- `DELETE` (via `APPLY AS DELETE WHEN`) -- removes the row entirely

### Change Data Feed (CDF)

Both silver tables have `delta.enableChangeDataFeed = 'true'`, enabling `table_changes()` queries to see exactly what changed between versions:

```sql
SELECT customer_id, plan_tier, _change_type, _commit_version
FROM table_changes('att_log_anomaly_catalog.sdp_demo.silver_customers', 1)
ORDER BY _commit_version, customer_id;
```

| _change_type | Meaning |
|-------------|---------|
| `insert` | New row added |
| `update_preimage` | Row state **before** the change |
| `update_postimage` | Row state **after** the change |
| `delete` | Row removed |

### Materialized Views

Gold tables are declared as `CREATE OR REFRESH MATERIALIZED VIEW`. They are automatically refreshed by the pipeline when upstream tables change -- no manual scheduling needed.

```sql
CREATE OR REFRESH MATERIALIZED VIEW gold_customer_status_summary AS
SELECT status, plan_tier, COUNT(*) AS customer_count
FROM silver_customers
WHERE __END_AT IS NULL
GROUP BY status, plan_tier;
```

### Cross-Pipeline Reads

Pipeline 2 reads from Pipeline 1's output using fully-qualified table names parameterized through pipeline configuration:

```sql
-- In Pipeline 2, reads Pipeline 1's silver table
SELECT ... FROM ${source_catalog}.${source_schema}.silver_customers WHERE __END_AT IS NULL;
```

Configuration in `telco_network_pipeline.pipeline.yml`:
```yaml
configuration:
  source_catalog: ${var.catalog}
  source_schema: ${var.schema}
```

### Table-Triggered Jobs

The network job uses a **table update trigger** to automatically fire when Pipeline 1 modifies `silver_customers`:

```yaml
trigger:
  table_update:
    table_names:
      - ${var.catalog}.${var.schema}.silver_customers
    condition: ANY_UPDATED
    min_time_between_triggers_seconds: 60
```

> **Note:** In dev mode (`mode: development`), `databricks bundle deploy` pauses triggers by default. Unpause via the workspace UI or API after deploying.

---

## Seed Data

Two pre-built batches demonstrate the CDC lifecycle:

### Batch 001 -- Initial Load
- 10 customers (all `INSERT`)
- 13 service orders (all `INSERT`)
- 25 network events (append-only)

### Batch 002 -- CDC Changes
| Record | Operation | What Changes |
|--------|-----------|-------------|
| CUST-002 (James) | `UPDATE` | Moved to new address + upgraded standard -> premium |
| CUST-003 (Aisha) | `UPDATE` | Upgraded basic -> standard |
| CUST-008 (David) | `DELETE` | Customer churned |
| CUST-011 (Sofia) | `INSERT` | New premium customer |
| CUST-012 (Tyler) | `INSERT` | New basic customer |
| ORD-003 | `UPDATE` | Internet charge 59.99 -> 89.99 (upgrade) |
| ORD-005 | `UPDATE` | Mobile charge 35.00 -> 55.00 (upgrade) |
| ORD-010 | `DELETE` | Cancelled (customer churned) |
| ORD-014, ORD-015 | `INSERT` | New orders for new customers |

### Data Generator (Ongoing)
The `generate_dummy_data.py` notebook reads existing silver tables to determine current state, then generates random:
- 1-2 new customer INSERTs
- 1-2 customer UPDATEs (plan changes, address moves, status changes)
- 0-1 customer DELETEs (churn)
- Matching service order changes
- 5-15 network telemetry events

---

## Setup & Running

### Prerequisites
- Databricks CLI authenticated to the workspace
- Access to `att_log_anomaly_catalog`

### Deploy
```bash
cd telco-sdp-demo
databricks bundle validate
databricks bundle deploy
```

### Initial Data Setup
Run the setup notebook in the workspace, or upload seed data manually:
```bash
# The setup notebook creates schema, volume, and uploads batch_001
# Located at: src/setup/setup_volume_and_data.py
```

### Run the Demo

**Option 1: Data Generator (recommended)**
```bash
databricks bundle run telco_data_generator_job
```
Generates fresh CDC data, runs Pipeline 1, and Pipeline 2 auto-fires via table trigger.

**Option 2: Manual step-by-step**
```bash
# Run Pipeline 1
databricks bundle run telco_customer_job

# Pipeline 2 fires automatically via table trigger,
# or run manually:
databricks bundle run telco_network_job
```

**Option 3: Upload batch_002 for scripted CDC changes**
```bash
# Run the upload_batch_002.py notebook, then:
databricks bundle run telco_customer_job
```

### Explore Results
Use `src/setup/demo_queries.sql` in the workspace to run exploration queries covering:
1. SCD Type 2 history (`__START_AT` / `__END_AT`)
2. SCD Type 1 current state
3. CDF with `table_changes()`
4. Gold aggregations from both pipelines

---

## Project Structure

```
telco-sdp-demo/
├── databricks.yml                                  # DAB config (workspace, catalog, schema)
├── resources/
│   ├── telco_customer_pipeline.pipeline.yml        # Pipeline 1: CDC processing
│   ├── telco_network_pipeline.pipeline.yml         # Pipeline 2: cross-pipeline enrichment
│   ├── telco_customer_job.yml                      # Job: manual trigger for Pipeline 1
│   ├── telco_network_job.yml                       # Job: table trigger for Pipeline 2
│   └── telco_data_generator_job.yml                # Job: dummy data + Pipeline 1
├── src/
│   ├── telco_customer_pipeline/transformations/
│   │   ├── bronze_customers.sql                    # Streaming Table (raw CDC)
│   │   ├── bronze_service_orders.sql               # Streaming Table (raw CDC)
│   │   ├── silver_customers.sql                    # AUTO CDC SCD Type 2 + CDF
│   │   ├── silver_service_orders.sql               # AUTO CDC SCD Type 1 + CDF
│   │   ├── gold_customer_status_summary.sql        # MV: counts by status/tier
│   │   └── gold_monthly_revenue.sql                # MV: revenue by service/tier
│   ├── telco_network_pipeline/transformations/
│   │   ├── bronze_network_events.sql               # Streaming Table (append-only)
│   │   ├── silver_active_customers.sql             # MV: cross-pipeline read from P1
│   │   ├── gold_customer_network_usage.sql         # MV: usage enriched with demographics
│   │   └── gold_high_usage_alerts.sql              # MV: threshold-based alerts
│   └── setup/
│       ├── setup_volume_and_data.py                # Creates schema, volume, uploads batch_001
│       ├── upload_batch_002.py                     # Uploads CDC change batch
│       ├── generate_dummy_data.py                  # Random data generator notebook
│       └── demo_queries.sql                        # Exploration queries
└── data/
    ├── batch_001/                                  # Initial load JSONs
    │   ├── customers.json
    │   ├── service_orders.json
    │   └── network_events.json
    └── batch_002/                                  # CDC change JSONs
        ├── customers.json
        ├── service_orders.json
        └── network_events.json
```

---

## Target Environment

| Setting | Value |
|---------|-------|
| Workspace | `https://fevm-att-log-anomaly.cloud.databricks.com` |
| Catalog | `att_log_anomaly_catalog` |
| Schema | `sdp_demo` |
| Volume | `raw_data` |
| Compute | Serverless (all pipelines and jobs) |
| DAB Target | `dev` (development mode) |
