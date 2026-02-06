import json
import time
import random
from kafka import KafkaProducer

# Kafka broker address (inside Docker / WSL2)
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "energy-raw-events"

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

devices = ["device-1", "device-2", "device-3"]

print("Starting energy event producer...")

try:
    while True:
        event = {
            "device_id": random.choice(devices),
            "timestamp": int(time.time() * 1000),
            "power_usage": round(random.uniform(10.0, 120.0), 2),
            "status": random.choice(["OK", "WARN"])
        }

        producer.send(TOPIC_NAME, event)
        print(f"Sent event: {event}")

        time.sleep(1)

except KeyboardInterrupt:
    print("Stopping producer...")

finally:
    producer.flush()
    producer.close()

