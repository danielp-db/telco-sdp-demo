-- Bronze: Raw customer CDC records from JSON files
-- Each record has an 'operation' column: INSERT, UPDATE, or DELETE
CREATE OR REFRESH STREAMING TABLE bronze_customers
CLUSTER BY (customer_id)
COMMENT "Raw customer CDC records ingested from JSON files"
AS
SELECT
  customer_id,
  first_name,
  last_name,
  email,
  phone,
  address,
  city,
  state,
  zip_code,
  plan_tier,
  status,
  account_open_date,
  operation,
  updated_at,
  current_timestamp() AS _ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '${raw_data_path}/customers/',
  format => 'json',
  schemaHints => 'customer_id STRING, first_name STRING, last_name STRING, email STRING, phone STRING, address STRING, city STRING, state STRING, zip_code STRING, plan_tier STRING, status STRING, account_open_date STRING, operation STRING, updated_at TIMESTAMP'
);
