import csv
import datetime as dt
import json
import os
import time
from pathlib import Path
from typing import Any

import requests

DEFAULT_AQ_API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
AQ_API_URL = os.environ.get("AQ_API_URL") or DEFAULT_AQ_API_URL

HOURLY_VARIABLES = (
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "us_aqi",
)

DEFAULT_CITIES_PATH = Path(__file__).resolve().parents[2] / "dbt" / "seeds" / "cities.csv"


class SourceContractError(Exception):
    """Raised when the Open-Meteo response does not match the expected schema."""


class ExtractError(Exception):
    """Raised when extracting data from the Open-Meteo API fails."""


def _get_api_url() -> str:
    return os.environ.get("AQ_API_URL") or AQ_API_URL


def _to_date_str(day: dt.date | dt.datetime) -> str:
    if isinstance(day, dt.datetime):
        return day.date().isoformat()
    return day.isoformat()


def load_cities(path: str | Path) -> list[dict[str, Any]]:
    """Read dbt/seeds/cities.csv and return a list of city dictionaries."""
    cities: list[dict[str, Any]] = []
    with Path(path).open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            cities.append(
                {
                    "city_id": int(row["city_id"]),
                    "city_name": row["city_name"],
                    "state": row["state"],
                    "latitude": float(row["latitude"]),
                    "longitude": float(row["longitude"]),
                }
            )
    if not cities:
        raise ExtractError(f"No cities found in {path}")
    return cities


def build_params(city: dict[str, Any], day: dt.date | dt.datetime) -> dict[str, Any]:
    """Build Open-Meteo query parameters for one city and one UTC day."""
    day_str = _to_date_str(day)
    return {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": ",".join(HOURLY_VARIABLES),
        "start_date": day_str,
        "end_date": day_str,
    }


def fetch_city_day(
    city: dict[str, Any],
    day: dt.date | dt.datetime,
    session: requests.Session | None = None,
    timeout: int = 30,
) -> dict[str, Any]:
    """Fetch one UTC day of hourly air quality data for a single city."""
    client = session or requests
    params = build_params(city, day)
    url = _get_api_url()

    try:
        response = client.get(url, params=params, timeout=timeout)
    except requests.RequestException as exc:
        raise ExtractError(
            f"Request failed for city {city['city_id']} ({city.get('city_name', 'unknown')}): {exc}"
        ) from exc

    if response.status_code != 200:
        reason = ""
        try:
            payload = response.json()
            if isinstance(payload, dict) and payload.get("reason"):
                reason = f" - {payload['reason']}"
        except ValueError:
            reason = f" - {response.text[:200]}"
        raise ExtractError(
            f"HTTP {response.status_code} for city {city['city_id']} ({city.get('city_name', 'unknown')}){reason}"
        )

    try:
        payload = response.json()
    except ValueError as exc:
        raise ExtractError(
            f"Invalid JSON for city {city['city_id']} ({city.get('city_name', 'unknown')}): {exc}"
        ) from exc

    if not isinstance(payload, dict):
        raise ExtractError(
            f"Unexpected JSON payload type {type(payload).__name__} for city {city['city_id']}"
        )

    if payload.get("error") is True:
        reason = payload.get("reason", "unknown API error")
        raise ExtractError(
            f"API error for city {city['city_id']} ({city.get('city_name', 'unknown')}): {reason}"
        )

    return payload


def check_source(
    cities_path: str | Path = DEFAULT_CITIES_PATH,
    session: requests.Session | None = None,
    timeout: int = 30,
) -> dict[str, Any]:
    """Verify the Open-Meteo contract with a small request for the first city."""
    cities = load_cities(cities_path)
    first_city = cities[0]
    day = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=2)

    try:
        payload = fetch_city_day(first_city, day, session=session, timeout=timeout)
    except ExtractError as exc:
        raise SourceContractError(f"Source check request failed: {exc}") from exc

    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise SourceContractError("Missing 'hourly' object in API response")

    required_keys = ("time", *HOURLY_VARIABLES)
    missing = [key for key in required_keys if key not in hourly]
    if missing:
        raise SourceContractError(f"Missing expected keys under hourly: {', '.join(missing)}")

    return payload


def extract_day(
    cities: list[dict[str, Any]],
    day: dt.date | dt.datetime,
    out_dir: str | Path,
    session: requests.Session | None = None,
    timeout: int = 30,
    delay_seconds: float = 0.5,
) -> list[Path]:
    """Fetch one UTC day for all cities and save one JSON file per city."""
    day_str = _to_date_str(day)
    day_dir = Path(out_dir) / day_str
    day_dir.mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    failures: list[str] = []

    own_session = session is None
    client = session or requests.Session()
    try:
        for idx, city in enumerate(cities):
            if idx > 0 and delay_seconds > 0:
                time.sleep(delay_seconds)
            try:
                payload = fetch_city_day(city, day, session=client, timeout=timeout)
                target_path = day_dir / f"{city['city_id']}.json"
                tmp_path = day_dir / f"{city['city_id']}.json.tmp"
                tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
                os.replace(tmp_path, target_path)
                written.append(target_path)
            except Exception as exc:
                failures.append(f"city_id={city['city_id']} ({city.get('city_name', 'unknown')}): {exc}")
    finally:
        if own_session:
            client.close()

    if failures:
        raise ExtractError("Extract failed for one or more cities:\n" + "\n".join(failures))

    return written
