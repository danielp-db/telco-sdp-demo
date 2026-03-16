-- Silver: AUTO CDC with SCD Type 1 -- current state only (in-place updates)
-- Keeps only the latest version of each service order
-- Handles INSERT, UPDATE, DELETE operations from the CDC source
-- DELETEs physically remove the row (no history preserved)

CREATE OR REFRESH STREAMING TABLE silver_service_orders
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
COMMENT "Service orders with SCD Type 1 deduplication - current state only";

CREATE FLOW silver_service_orders_cdc
AS AUTO CDC INTO silver_service_orders
FROM STREAM(bronze_service_orders)
KEYS (order_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY updated_at
COLUMNS * EXCEPT (operation, _ingested_at, _source_file)
STORED AS SCD TYPE 1;
