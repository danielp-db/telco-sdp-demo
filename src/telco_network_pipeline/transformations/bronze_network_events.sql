-- Bronze: Network usage events (append-only, no CDC operations)
-- These are raw telemetry events: data usage, voice calls, SMS
CREATE OR REFRESH STREAMING TABLE bronze_network_events
CLUSTER BY (customer_id)
COMMENT "Raw network usage events - data, voice, and SMS telemetry"
AS
SELECT
  event_id,
  customer_id,
  event_type,
  data_usage_mb,
  call_duration_sec,
  sms_count,
  cell_tower_id,
  event_timestamp,
  current_timestamp() AS _ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '${raw_data_path}/network_events/',
  format => 'json',
  schemaHints => 'event_id STRING, customer_id STRING, event_type STRING, data_usage_mb DECIMAL(10,2), call_duration_sec INT, sms_count INT, cell_tower_id STRING, event_timestamp TIMESTAMP'
);
