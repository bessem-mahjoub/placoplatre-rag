import json
import os
import time
import random
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

# ─── CONFIG ───────────────────────────────────────────────
KAFKA_BROKER = "localhost:29092"
DELAY = 0.5  # seconds between messages

TOPIC_MAP = {
    "production_reports.json" : "production-events",
    "quality_alerts.json"     : "quality-alerts",
    "maintenance_tickets.json": "maintenance-tickets",
    "iot_sensors.json"        : "iot-sensors",
}

DATA_DIR = "data/raw"
# ──────────────────────────────────────────────────────────


def create_producer():
    """Create and return a Kafka producer."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )


def send_file(producer, filename, topic):
    """Send all records from a JSON file to a Kafka topic."""
    path = os.path.join(DATA_DIR, filename)

    if not os.path.exists(path):
        print(f"    [!] File not found: {path}")
        return 0

    with open(path, "r", encoding="utf-8") as f:
        records = json.load(f)

    print(f"\n  Sending {len(records)} records → topic: {topic}")

    for i, record in enumerate(records):
        # Use first field value as key for partitioning
        key = list(record.values())[0]

        producer.send(topic, key=str(key), value=record)

        print(f"    [{i+1}/{len(records)}] Sent: {key}")
        time.sleep(DELAY)

    producer.flush()
    print(f"  Done → {len(records)} messages sent to [{topic}]")
    return len(records)


# ─── MAIN ─────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print("  Placoplatre RAG Platform — Kafka Producer")
    print(f"  Broker : {KAFKA_BROKER}")
    print("=" * 55)

    print("\nConnecting to Kafka...")
    producer = create_producer()
    print("Connected!")

    total = 0
    for filename, topic in TOPIC_MAP.items():
        total += send_file(producer, filename, topic)

    producer.close()

    print()
    print("=" * 55)
    print(f"  Total messages sent : {total}")
    print("  Check http://localhost:8080 to see messages")
    print("=" * 55)