-- Silver: AUTO CDC with SCD Type 2 -- full history of customer changes
-- Tracks address changes, plan tier upgrades/downgrades, status changes
-- Handles INSERT, UPDATE, DELETE operations from the CDC source
-- Produces __START_AT and __END_AT columns for temporal queries

CREATE OR REFRESH STREAMING TABLE silver_customers
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
COMMENT "Customer dimension with SCD Type 2 history tracking";

CREATE FLOW silver_customers_cdc
AS AUTO CDC INTO silver_customers
FROM STREAM(bronze_customers)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY updated_at
COLUMNS * EXCEPT (operation, _ingested_at, _source_file)
STORED AS SCD TYPE 2;
