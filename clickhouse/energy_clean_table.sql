

-- =====================================================
-- MergeTree table
-- This table stores the data permanently for analytics
-- =====================================================
CREATE TABLE energy_clean
(
    device_id    String,
    timestamp    UInt64,
    power_usage  Float64,
    status       String,
    ingest_time  DateTime                         -- Ingestion time in ClickHouse
)
ENGINE = MergeTree
ORDER BY (device_id, timestamp);

