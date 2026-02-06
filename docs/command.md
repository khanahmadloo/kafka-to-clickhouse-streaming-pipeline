# Kafka → ClickHouse Streaming Pipeline

## Command Reference (End-to-End)

This document lists **all commands** required to run the project  
**from zero to a fully working streaming analytics pipeline**.

All commands are ordered exactly as they should be executed.

---

## 1. Start the Infrastructure

### Build and start all services

```bash
docker-compose up -d
```

### Verify running containers

```
docker ps
```

## 2. Kafka – Topic Management

### List existing topics

```
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list
```

### Create raw input topic

```
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic energy-raw-events \
  --partitions 1 \
  --replication-factor 1
Created topic energy-raw-events.
```

### Create cleaned output topic

```
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic energy-clean \
  --partitions 1 \
  --replication-factor 1
```

------

## 3. ksqlDB – Stream Processing

### Connect to ksqlDB server

```
docker exec -it ksqldb-server ksql http://localhost:8088
```



### Data Production Description

In this step, a Python-based Kafka producer is continuously generating **real-time energy events** and publishing them to the Kafka topic **`energy-raw-events`**.

Each message represents a raw event coming from an IoT energy device and is sent in **JSON format**.
 This raw topic acts as the **source layer** for stream processing in ksqlDB.

The data includes:

- `device_id` – unique identifier of the energy device
- `timestamp` – event time in milliseconds
- `power_usage` – measured power consumption
- `status` – operational status of the device

The stream `energy_raw` is created on top of this topic to enable **real-time processing, filtering, and aggregation** using ksqlDB.



### Create source stream from raw topic

```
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
```

### Create cleaned stream (filtering & validation)

```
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
```

### Verify streams

```
SHOW STREAMS;
```

## 4. ClickHouse – Analytics Table (Final Storage)

### Connect to ClickHouse

```
docker exec -it clickhouse clickhouse-client
```

### Create analytics table

```

show databases;

USE energy;



CREATE TABLE IF NOT EXISTS energy_clean
(
    device_id String,
    timestamp UInt64,
    power_usage Float64,
    status String,
    ingest_time DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (device_id, timestamp);
```

### Verify tables

```
SHOW TABLES;
```

## 5. ClickHouse – Kafka Engine (Streaming Source)

This table consumes messages directly from Kafka.
 It does NOT store data permanently.

### Create Kafka Engine table

```
CREATE TABLE kafka_energy_clean
(
    DEVICE_ID     String,
    TIMESTAMP     UInt64,
    POWER_USAGE   Float64,
    STATUS        String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list  = 'energy-clean',
    kafka_group_name  = 'ch_energy_consumer_v1',
    kafka_format      = 'JSONEachRow',
    kafka_num_consumers = 1;
```

------



## 6. ClickHouse – Materialized View (Transformation Layer)

This view:

- Reads from Kafka Engine
- Renames fields
- Inserts into analytics table

### Create Materialized View

```
CREATE MATERIALIZED VIEW mv_energy_clean
TO energy_clean
AS
SELECT
    DEVICE_ID    AS device_id,
    TIMESTAMP    AS timestamp,
    POWER_USAGE  AS power_usage,
    STATUS       AS status,
    now()        AS ingest_time
FROM kafka_energy_clean;
```

## 7. Verify End-to-End Streaming

### Query ingested data

```
SELECT * FROM energy_clean ORDER BY ingest_time DESC LIMIT 10;
```

Expected result:

- device_id populated
- timestamp > 0
- power_usage > 0
- status = OK
- ingest_time reflects ingestion time



## 8. Kafka Debugging & Validation

### Inspect cleaned Kafka topic

```
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic energy-clean \
  --from-beginning \
  --max-messages 5
```

Expected message format:

```
{
  "DEVICE_ID": "device-1",
  "TIMESTAMP": 1770318130800,
  "POWER_USAGE": 64.44,
  "STATUS": "OK"
}
```

## 9. Reprocessing Data from Kafka

Kafka Engine settings are immutable after creation.

To reprocess all data from the beginning:

### Drop Kafka Engine table

```
DROP TABLE kafka_energy_clean;
```

### Recreate Kafka Engine with new consumer group

```
CREATE TABLE kafka_energy_clean
(
    DEVICE_ID     String,
    TIMESTAMP     UInt64,
    POWER_USAGE   Float64,
    STATUS        String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list  = 'energy-clean',
    kafka_group_name  = 'ch_energy_consumer_v2',
    kafka_format      = 'JSONEachRow',
    kafka_num_consumers = 1;
```

Materialized View does NOT need to be recreated.

------

## 10. Final Architecture Overview

```
Kafka Producer
      │
      ▼
Kafka Topic: energy-raw-events
      │
      ▼
ksqlDB Stream: energy_raw
      │
      ▼
ksqlDB Stream: energy_clean
      │
      ▼
Kafka Topic: energy-clean
      │
      ▼
ClickHouse Kafka Engine
      │
      ▼
Materialized View
      │
      ▼
MergeTree Analytics Table: energy_clean
```

------

## Notes & Best Practices

- Kafka Engine is preferred over Kafka Connect for ClickHouse ingestion
- Kafka schema must exactly match Kafka Engine schema
- Transformations should be done in Materialized Views
- Analytics tables should use MergeTree family engines
- Reprocessing is achieved via consumer group reset

------

## Project Status

✔ Kafka topics created
 ✔ ksqlDB stream processing active
 ✔ ClickHouse streaming ingestion running
 ✔ Analytics table populated in real time

**The pipeline is fully operational and production-ready.**

```

```

## ksqlDB – Stream Inspection & Debugging

This section contains **SELECT and DESCRIBE commands**  
used to inspect, validate, and debug ksqlDB streams.

---

### List all streams

```sql
SHOW STREAMS;
```

### Describe raw stream schema

```
DESCRIBE energy_raw;
```

------

### Describe cleaned stream schema

```
DESCRIBE energy_clean;
```

------

### Inspect raw stream data (non-continuous)

Reads a snapshot of the stream.

```
SELECT * FROM energy_raw EMIT CHANGES LIMIT 5;
```

------

### Inspect cleaned stream data (filtered output)

```
SELECT * FROM energy_clean EMIT CHANGES LIMIT 5;
```

------

### Compare raw vs cleaned data

Verify filtering logic (`status = 'OK' AND power_usage > 0`).

```
SELECT
  device_id,
  timestamp,
  power_usage,
  status
FROM energy_raw
EMIT CHANGES
LIMIT 5;
SELECT
  device_id,
  timestamp,
  power_usage,
  status
FROM energy_clean
EMIT CHANGES
LIMIT 5;
```

------

### Verify continuous streaming behavior

Run the query without LIMIT to observe live data.

```
SELECT * FROM energy_clean EMIT CHANGES;
```

Press `Ctrl + C` to stop streaming output.

------

### List active queries

```
SHOW QUERIES;
```

------

### Describe a specific query

```
DESCRIBE QUERY <query_id>;
```

Example:

```
DESCRIBE QUERY CSAS_ENERGY_CLEAN_0;
```

------

### Terminate a running query (if needed)

```
TERMINATE <query_id>;
```

------

## Notes

- `EMIT CHANGES` enables continuous streaming output
- `LIMIT` is recommended during debugging
- Continuous queries run until terminated
- ksqlDB is used as a **data quality and filtering layer**

```

```