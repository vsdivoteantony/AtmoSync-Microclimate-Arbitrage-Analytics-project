import csv
import json
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "atmosync-telemetry"
CSV_FILE = "atmosync_telemetry_export.csv"
JSON_FILE = "atmosync_telemetry_export.json"

FIELDNAMES = [
    "CONTAINER_ID",
    "RECORDED_AT",
    "TEMPERATURE",
    "HUMIDITY",
    "VIBRATION",
    "TRANSPORT_STATUS",
    "ORIGIN",
    "DESTINATION",
]

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=KAFKA_BROKER,
    auto_offset_reset="earliest",
    consumer_timeout_ms=3000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

records = [msg.value for msg in consumer]
consumer.close()

if not records:
    print("No records found in topic. Make sure Kafka is running and simulator has produced data.")
else:
    with open(CSV_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)

    with open(JSON_FILE, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)

    print(f"Exported {len(records)} records to '{CSV_FILE}' and '{JSON_FILE}'.")