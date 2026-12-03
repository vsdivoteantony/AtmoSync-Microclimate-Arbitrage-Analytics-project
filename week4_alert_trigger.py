import json
import smtplib
import urllib.request
from email.mime.text import MIMEText
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "atmosync-telemetry"

# Add Slack Webhook URL or Gmail App Password (leave blank for console testing)
SLACK_WEBHOOK_URL = ""
SMTP_EMAIL = ""
SMTP_APP_PASSWORD = ""
ALERT_RECIPIENT = ""

def send_slack_alert(message: str):
    if not SLACK_WEBHOOK_URL:
        return
    payload = json.dumps({"text": message}).encode("utf-8")
    req = urllib.request.Request(
        SLACK_WEBHOOK_URL,
        data=payload,
        headers={"Content-Type": "application/json"},
    )
    urllib.request.urlopen(req, timeout=5)

def send_email_alert(subject: str, body: str):
    if not (SMTP_EMAIL and SMTP_APP_PASSWORD and ALERT_RECIPIENT):
        return
    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = SMTP_EMAIL
    msg["To"] = ALERT_RECIPIENT
    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
        server.login(SMTP_EMAIL, SMTP_APP_PASSWORD)
        server.send_message(msg)

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=KAFKA_BROKER,
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("AtmoSync Alert Trigger active — watching for At-Risk & Arbitrage events...")

for msg in consumer:
    data = msg.value
    temp = data.get("TEMPERATURE", 0)
    humidity = data.get("HUMIDITY", 0)
    status = data.get("TRANSPORT_STATUS", "Normal")

    if status == "At-Risk" or temp > 7.0 or humidity > 90.0:
        alert_text = (
            f"[ALERT] Container {data['CONTAINER_ID']} "
            f"({data['ORIGIN']} -> {data['DESTINATION']}) | "
            f"Temp: {temp}°C | Humidity: {humidity}% | Status: {status}"
        )
        print(alert_text)
        send_slack_alert(alert_text)
        send_email_alert(
            f"AtmoSync Alert: {data['CONTAINER_ID']} ({status})",
            alert_text,
        )