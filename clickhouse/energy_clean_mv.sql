

-- =====================================================
-- Materialized View
-- This view moves data from Kafka Engine into MergeTree
-- =====================================================
CREATE MATERIALIZED VIEW mv_energy_clean
TO energy_clean
AS
SELECT
    DEVICE_ID    AS device_id,
    TIMESTAMP    AS timestamp,
    POWER_USAGE  AS power_usage,
    STATUS       AS status,
    now()        AS ingest_time                  -- Record ingestion timestamp
FROM kafka_energy_clean;