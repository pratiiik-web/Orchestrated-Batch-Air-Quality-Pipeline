import datetime as dt
import json
from pathlib import Path
from typing import Any

from aq.extract import HOURLY_VARIABLES


class DataValidationError(Exception):
    """Raised when one or more landing files fail quality validation."""


def _to_date(day: dt.date | dt.datetime) -> dt.date:
    if isinstance(day, dt.datetime):
        return day.date()
    return day


def _expected_timestamps(day: dt.date) -> list[str]:
    day_str = day.isoformat()
    return [f"{day_str}T{hour:02d}:00" for hour in range(24)]


def validate_day(
    landing_dir: str | Path,
    cities: list[dict[str, Any]],
    day: dt.date | dt.datetime,
) -> None:
    """Validate all city landing files for a UTC day; raise listing every failure."""
    target_day = _to_date(day)
    day_str = target_day.isoformat()
    day_dir = Path(landing_dir) / day_str
    expected_times = _expected_timestamps(target_day)
    errors: list[str] = []

    for city in cities:
        city_id = city["city_id"]
        city_label = f"city_id={city_id} ({city.get('city_name', 'unknown')})"
        file_path = day_dir / f"{city_id}.json"

        if not file_path.exists():
            errors.append(f"{city_label}: missing landing file {file_path}")
            continue

        try:
            payload = json.loads(file_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            errors.append(f"{city_label}: failed to parse JSON ({exc})")
            continue

        if not isinstance(payload, dict) or not isinstance(payload.get("hourly"), dict):
            errors.append(f"{city_label}: missing 'hourly' object in JSON")
            continue

        hourly = payload["hourly"]
        times = hourly.get("time")
        if not isinstance(times, list):
            errors.append(f"{city_label}: 'hourly.time' is missing or not a list")
            time_len = None
        else:
            time_len = len(times)
            if time_len != 24:
                errors.append(f"{city_label}: expected 24 hourly timestamps, got {time_len}")
            elif times != expected_times:
                errors.append(
                    f"{city_label}: hourly.time does not match the 24 UTC hours of {day_str}"
                )

        for var in HOURLY_VARIABLES:
            values = hourly.get(var)
            if not isinstance(values, list):
                errors.append(f"{city_label}: variable '{var}' is missing or not a list")
                continue

            if time_len is not None and len(values) != time_len:
                errors.append(
                    f"{city_label}: variable '{var}' length {len(values)} != hourly.time length {time_len}"
                )

            null_count = sum(1 for val in values if val is None)
            if null_count > 3:
                errors.append(
                    f"{city_label}: variable '{var}' has {null_count} null hours (limit is 3)"
                )

            for idx, val in enumerate(values):
                if val is None:
                    continue
                if isinstance(val, bool) or not isinstance(val, (int, float)):
                    errors.append(
                        f"{city_label}: variable '{var}' at index {idx} has non-numeric value {val!r}"
                    )
                    continue

                if var in ("pm10", "pm2_5") and not (0 <= val <= 1000):
                    errors.append(
                        f"{city_label}: variable '{var}' at index {idx} value {val} outside [0, 1000]"
                    )
                elif var == "us_aqi" and not (0 <= val <= 500):
                    errors.append(
                        f"{city_label}: variable 'us_aqi' at index {idx} value {val} outside [0, 500]"
                    )
                elif var not in ("pm10", "pm2_5", "us_aqi") and val < 0:
                    errors.append(
                        f"{city_label}: variable '{var}' at index {idx} value {val} is negative"
                    )

    if errors:
        raise DataValidationError(
            f"Validation failed for {day_str} with {len(errors)} problem(s):\n- "
            + "\n- ".join(errors)
        )
