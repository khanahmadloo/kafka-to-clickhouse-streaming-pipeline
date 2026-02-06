
-- ==============================================
-- Raw stream: logical view over Kafka raw topic
-- ==============================================
CREATE STREAM energy_raw (
  device_id STRING,
  timestamp BIGINT,
  power_usage DOUBLE,
  status STRING
)
WITH (
  KAFKA_TOPIC = 'energy-raw-events',
  VALUE_FORMAT = 'JSON'
);

-- ==============================================
-- Clean stream: real-time filtering and validation
-- Output is written to a new Kafka topic
-- ==============================================
CREATE STREAM energy_clean
WITH (
  KAFKA_TOPIC = 'energy-clean',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  device_id,
  timestamp,
  power_usage,
  status
FROM energy_raw
WHERE status = 'OK'
  AND power_usage > 0
EMIT CHANGES;
