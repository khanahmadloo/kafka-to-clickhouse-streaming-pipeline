-- =====================================================
-- Kafka Engine table
-- This table acts as a Kafka consumer and DOES NOT store data
-- =====================================================
CREATE TABLE kafka_energy_clean
(
    DEVICE_ID     String,
    TIMESTAMP     UInt64,
    POWER_USAGE   Float64,
    STATUS        String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',          -- Internal Kafka listener inside Docker network
    kafka_topic_list  = 'energy-clean',         -- Topic produced by ksqlDB
    kafka_group_name  = 'ch_energy_consumer_v1',-- Consumer group for ClickHouse
    kafka_format      = 'JSONEachRow',           -- Message format
    kafka_num_consumers = 1;                     -- Single consumer for single-partition topic

