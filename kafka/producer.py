import csv
import json
import time
import os
import sys
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "car-prices")
DATA_FILE = os.environ.get("DATA_FILE", "/data/CarPrice_Assignment.csv")

MAX_RETRIES = 30
RETRY_DELAY = 5


def create_producer():
    """Create a Kafka producer with retry logic for reliability."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3
            )
            print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            print(f"Attempt {attempt}/{MAX_RETRIES}: Kafka not available, retrying in {RETRY_DELAY}s...")
            time.sleep(RETRY_DELAY)

    print("Failed to connect to Kafka after maximum retries")
    sys.exit(1)


def ingest_data(producer, filepath):
    """Read CSV file and publish each row as a JSON message to Kafka."""
    if not os.path.exists(filepath):
        print(f"Data file not found: {filepath}")
        sys.exit(1)

    record_count = 0

    with open(filepath, "r", encoding="utf-8") as csvfile:
        reader = csv.DictReader(csvfile)

        for row in reader:
            ### Add synthetic timestamp for batch processing requirement
            row["ingestion_timestamp"] = datetime.utcnow().isoformat()
            row["batch_id"] = datetime.utcnow().strftime("%Y%m%d_%H%M%S")

            producer.send(KAFKA_TOPIC, value=row)
            record_count += 1

    producer.flush()
    print(f"Ingested {record_count} records to topic '{KAFKA_TOPIC}'")
    return record_count


def main():
    print("Starting Kafka Producer - Data Ingestion Service")
    print(f"Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic: {KAFKA_TOPIC}")
    print(f"Data File: {DATA_FILE}")

    producer = create_producer()
    count = ingest_data(producer, DATA_FILE)
    producer.close()

    print(f"Data ingestion complete. Total records: {count}")


if __name__ == "__main__":
    main()
