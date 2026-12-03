import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "atmosync-telemetry"

CONTAINERS = [
    {"id": "CONT-A101", "origin": "Hyderabad", "dest": "Mumbai"},
    {"id": "CONT-A102", "origin": "Bengaluru", "dest": "Chennai"},
    {"id": "CONT-A103", "origin": "Vijayawada", "dest": "Hyderabad"},
    {"id": "CONT-A104", "origin": "Nashik", "dest": "Mumbai"},
    {"id": "CONT-A105", "origin": "Mysuru", "dest": "Bengaluru"},
]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

temp_state = {c["id"]: 5.0 for c in CONTAINERS}
tick = 0

print("Starting Week 3 Simulator (Aligned with Atmosync_Dashboard schema)...")

while True:
    tick += 1
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    for c in CONTAINERS:
        cid = c["id"]

        # FAILURE SCENARIO 1: CONT-A101 gradual temperature drift (> 7.0°C)
        if cid == "CONT-A101" and tick >= 5:
            temp_state[cid] = round(min(10.5, temp_state[cid] + 0.4), 2)
        else:
            temp_state[cid] = round(random.uniform(4.2, 6.2), 2)

        # FAILURE SCENARIO 2: CONT-A102 sudden humidity spike (> 90%)
        if cid == "CONT-A102" and tick % 10 in [0, 1, 2]:
            humidity = round(random.uniform(91.5, 95.5), 2)
        else:
            humidity = round(random.uniform(78.0, 86.0), 2)

        status = "At-Risk" if (temp_state[cid] > 7.0 or humidity > 90.0) else "Normal"

        payload = {
            "CONTAINER_ID": cid,
            "RECORDED_AT": now,
            "TEMPERATURE": temp_state[cid],
            "HUMIDITY": humidity,
            "VIBRATION": round(random.uniform(0.05, 0.40), 3),
            "TRANSPORT_STATUS": status,
            "ORIGIN": c["origin"],
            "DESTINATION": c["dest"],
        }

        producer.send(TOPIC_NAME, value=payload)

        if status == "At-Risk":
            print(f"[AT-RISK] {cid} | Temp: {temp_state[cid]}°C | Humidity: {humidity}% | Status: {status}")

    producer.flush()
    time.sleep(1)
