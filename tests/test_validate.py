import copy
import datetime as dt
import json

import pytest

from aq.extract import HOURLY_VARIABLES
from aq.validate import DataValidationError, validate_day


CITIES = [
    {"city_id": 1, "city_name": "Pune", "state": "Maharashtra", "latitude": 18.5204, "longitude": 73.8567},
    {"city_id": 2, "city_name": "Mumbai", "state": "Maharashtra", "latitude": 19.0760, "longitude": 72.8777},
]
DAY = dt.date(2026, 11, 29)


def _valid_payload(day: dt.date = DAY) -> dict:
    times = [f"{day.isoformat()}T{hour:02d}:00" for hour in range(24)]
    hourly = {"time": times}
    for var in HOURLY_VARIABLES:
        hourly[var] = [25.0 for _ in range(24)]
    return {"hourly": hourly}


def _write_day_files(tmp_path, overrides=None):
    day_dir = tmp_path / DAY.isoformat()
    day_dir.mkdir(parents=True, exist_ok=True)
    overrides = overrides or {}
    for city in CITIES:
        cid = city["city_id"]
        content = overrides.get(cid, _valid_payload())
        target = day_dir / f"{cid}.json"
        if isinstance(content, str):
            target.write_text(content, encoding="utf-8")
        elif content is not None:
            target.write_text(json.dumps(content), encoding="utf-8")


def test_validate_day_passes_on_good_files(tmp_path):
    _write_day_files(tmp_path)
    validate_day(tmp_path, CITIES, DAY)


def test_validate_day_missing_and_invalid_json_fails(tmp_path):
    _write_day_files(tmp_path, overrides={1: None, 2: "{not json"})
    with pytest.raises(DataValidationError) as exc_info:
        validate_day(tmp_path, CITIES, DAY)
    msg = str(exc_info.value)
    assert "missing landing file" in msg
    assert "failed to parse JSON" in msg


def test_validate_day_wrong_timestamps_fails(tmp_path):
    bad = copy.deepcopy(_valid_payload())
    bad["hourly"]["time"].pop()
    _write_day_files(tmp_path, overrides={1: bad})
    with pytest.raises(DataValidationError, match="expected 24 hourly timestamps"):
        validate_day(tmp_path, CITIES, DAY)


def test_validate_day_mismatched_variable_length_fails(tmp_path):
    bad = copy.deepcopy(_valid_payload())
    bad["hourly"]["pm10"].pop()
    _write_day_files(tmp_path, overrides={1: bad})
    with pytest.raises(DataValidationError, match="length 23 != hourly.time length 24"):
        validate_day(tmp_path, CITIES, DAY)


def test_validate_day_too_many_nulls_fails(tmp_path):
    bad = copy.deepcopy(_valid_payload())
    for i in range(4):
        bad["hourly"]["pm2_5"][i] = None
    _write_day_files(tmp_path, overrides={1: bad})
    with pytest.raises(DataValidationError, match="4 null hours"):
        validate_day(tmp_path, CITIES, DAY)


def test_validate_day_implausible_values_fails_and_reports_all(tmp_path):
    bad1 = copy.deepcopy(_valid_payload())
    bad1["hourly"]["pm2_5"][0] = 1500
    bad1["hourly"]["us_aqi"][1] = 600
    bad2 = copy.deepcopy(_valid_payload())
    bad2["hourly"]["ozone"][2] = -5
    _write_day_files(tmp_path, overrides={1: bad1, 2: bad2})
    with pytest.raises(DataValidationError) as exc_info:
        validate_day(tmp_path, CITIES, DAY)
    msg = str(exc_info.value)
    assert "outside [0, 1000]" in msg
    assert "outside [0, 500]" in msg
    assert "is negative" in msg
