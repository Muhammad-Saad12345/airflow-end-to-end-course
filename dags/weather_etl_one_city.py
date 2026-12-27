"""Stage 3: extract ONE city from the Open-Meteo API and save the raw JSON."""
import json
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.sdk import dag, task

DATA_DIR = Path("/opt/airflow/data")


@dag(dag_id="weather_etl_one_city", schedule="@daily", start_date=datetime(2026, 11, 1), catchup=False)
def weather_etl():

    @task
    def extract(**context) -> str:
        day = (context["logical_date"] or context["dag_run"].run_after).date() - timedelta(days=1)
        resp = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude": 31.5204, "longitude": 74.3587,  # Lahore
                "start_date": day.isoformat(), "end_date": day.isoformat(),
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max",
                "timezone": "Asia/Karachi",
            },
            timeout=20,
        )
        resp.raise_for_status()
        path = DATA_DIR / "raw" / day.isoformat() / "lahore.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(resp.json(), indent=2))
        print(f"Saved {path}")
        return str(path)

    extract()


weather_etl()
