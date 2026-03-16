-- Bronze: Raw service order CDC records from JSON files
-- Each record has an 'operation' column: INSERT, UPDATE, or DELETE
CREATE OR REFRESH STREAMING TABLE bronze_service_orders
CLUSTER BY (order_id)
COMMENT "Raw service order CDC records ingested from JSON files"
AS
SELECT
  order_id,
  customer_id,
  service_type,
  action,
  monthly_charge,
  start_date,
  operation,
  updated_at,
  current_timestamp() AS _ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '${raw_data_path}/service_orders/',
  format => 'json',
  schemaHints => 'order_id STRING, customer_id STRING, service_type STRING, action STRING, monthly_charge DECIMAL(10,2), start_date STRING, operation STRING, updated_at TIMESTAMP'
);
