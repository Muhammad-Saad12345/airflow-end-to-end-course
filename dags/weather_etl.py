"""Stage 5: + transform (5 JSON -> 1 CSV) + quality check."""
import csv
import json
from datetime import datetime, timedelta
from pathlib import Path

import requests
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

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


@dag(dag_id="weather_etl", schedule="@daily", start_date=datetime(2026, 11, 1), catchup=False)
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

    @task
    def transform(raw_paths: list[str]) -> str:
        rows = []
        for p in raw_paths:
            d = json.loads(Path(p).read_text())["daily"]
            rows.append({
                "city": Path(p).stem.capitalize(),
                "obs_date": d["time"][0],
                "temp_max_c": d["temperature_2m_max"][0],
                "temp_min_c": d["temperature_2m_min"][0],
                "precipitation_mm": d["precipitation_sum"][0],
                "wind_max_kmh": d["wind_speed_10m_max"][0],
            })
        out = DATA_DIR / "staging" / target_day().isoformat() / "weather_daily.csv"
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
        return str(out)

    @task
    def quality_check(csv_path: str) -> str:
        with open(csv_path, newline="") as f:
            rows = list(csv.DictReader(f))
        problems = []
        if len(rows) != len(CITIES):
            problems.append(f"expected {len(CITIES)} rows, got {len(rows)}")
        for r in rows:
            if "" in r.values():
                problems.append(f"{r['city']}: empty value")
            elif float(r["temp_max_c"]) < float(r["temp_min_c"]):
                problems.append(f"{r['city']}: max < min")
        if problems:
            raise AirflowFailException("; ".join(problems))  # bad data: fail, don't retry
        return csv_path

    quality_check(transform(extract.expand(city=list_cities())))


weather_etl()
