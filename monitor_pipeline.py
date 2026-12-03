import json
from kafka import KafkaConsumer, KafkaAdminClient

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "atmosync-telemetry"
CONSUMER_GROUP = "snowflake-sink-group"

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=KAFKA_BROKER,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)

def get_consumer_lag():
    total_lag = 0
    try:
        offsets = admin.list_consumer_group_offsets(CONSUMER_GROUP)
        end_offsets = consumer.end_offsets(list(offsets.keys()))
        for tp, meta in offsets.items():
            if tp.topic == TOPIC_NAME:
                total_lag += max(0, end_offsets.get(tp, 0) - meta.offset)
    except Exception:
        return "N/A (Group inactive)"
    return total_lag

print(f"Monitoring '{TOPIC_NAME}' for At-Risk containers & Consumer Lag...")

msg_count = 0
at_risk_count = 0

for msg in consumer:
    data = msg.value
    msg_count += 1

    if data.get("TRANSPORT_STATUS") == "At-Risk":
        at_risk_count += 1
        print(
            f"[ALERT STREAMED] Partition:{msg.partition} Offset:{msg.offset} | "
            f"{data['CONTAINER_ID']} | Temp:{data['TEMPERATURE']}°C | "
            f"Humidity:{data['HUMIDITY']}% | Status:{data['TRANSPORT_STATUS']}"
        )

    if msg_count % 25 == 0:
        print(
            f"--- Pipeline Health | Total: {msg_count} | "
            f"At-Risk: {at_risk_count} | Consumer Lag: {get_consumer_lag()} ---"
        )