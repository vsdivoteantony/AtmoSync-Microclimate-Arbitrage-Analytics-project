# AtmoSync-Microclimate-Arbitrage-Analytics-project
## Week 4: Pipeline Automation, Scheduling & Alerting (Member 1 - Kafka)

- **`export_telemetry.py`**: Consumes messages from the `atmosync-telemetry` Kafka topic and exports structured snapshots (`atmosync_telemetry_export.csv` and `atmosync_telemetry_export.json`) for downstream Snowflake and dbt ingestion.
- **`week4_scheduler.py`**: Uses the `schedule` library to run automated 5-minute ELT batch exports and trigger `dbt run` and `dbt test` workflows.
- **`week4_alert_trigger.py`**: Real-time Kafka consumer monitoring `At-Risk` container status and threshold breaches (`TEMPERATURE > 7.0°C`, `HUMIDITY > 90.0%`), dispatching automated Slack webhook and SMTP email alerts aligned with Superset dashboard thresholds.

### Quick Start (Week 4 Scripts)
```bash
# Export current Kafka topic batch to CSV and JSON
python export_telemetry.py

# Start automated 5-minute pipeline & dbt scheduler
python week4_scheduler.py

# Start real-time Slack/Email alert listener
python week4_alert_trigger.py
```