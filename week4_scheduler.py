import subprocess
import time
from datetime import datetime, timezone
import schedule

def run_dbt_and_pipeline():
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{now}] Starting scheduled AtmoSync ELT & dbt run...")

    # 1. Export latest Kafka batch for downstream warehouse sync
    subprocess.run(["python", "export_telemetry.py"], check=False)

    # 2. Trigger dbt models & tests
    try:
        dbt_run = subprocess.run(["dbt", "run"], capture_output=True, text=True)
        if dbt_run.returncode == 0:
            print(f"[{now}] dbt run succeeded.")
            subprocess.run(["dbt", "test"], check=False)
        else:
            print(f"[{now}] dbt run returned non-zero status: {dbt_run.stderr[:120]}")
    except FileNotFoundError:
        print(f"[{now}] dbt CLI not installed locally; Kafka batch export completed.")

schedule.every(5).minutes.do(run_dbt_and_pipeline)

print("AtmoSync Week 4 Scheduler active (Ctrl+C to stop)...")
run_dbt_and_pipeline()

while True:
    schedule.run_pending()
    time.sleep(1)