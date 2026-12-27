"""Stage 4: all 5 cities with dynamic task mapping. XCom carries only file paths."""
import json
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.sdk import dag, get_current_context, task

DATA_DIR = Path("/opt/airflow/data")
CITIES = {
    "Karachi": (24.8607, 67.0011),
    "Lahore": (31.5204, 74.3587),
    "Islamabad": (33.6844, 73.0479),
    "Peshawar": (34.0151, 71.5249),
    "Quetta": (30.1798, 66.9750),
}


def target_day():
    ctx = get_current_context()
    return (ctx["logical_date"] or ctx["dag_run"].run_after).date() - timedelta(days=1)


@dag(dag_id="weather_etl_five_cities", schedule="@daily", start_date=datetime(2026, 11, 1), catchup=False)
def weather_etl():

    @task
    def list_cities() -> list[str]:
        return list(CITIES)

    @task
    def extract(city: str) -> str:
        day = target_day()
        lat, lon = CITIES[city]
        resp = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude": lat, "longitude": lon,
                "start_date": day.isoformat(), "end_date": day.isoformat(),
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max",
                "timezone": "Asia/Karachi",
            },
            timeout=20,
        )
        resp.raise_for_status()
        path = DATA_DIR / "raw" / day.isoformat() / f"{city.lower()}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(resp.json(), indent=2))
        return str(path)  # a short path, never the data

    extract.expand(city=list_cities())


weather_etl()
