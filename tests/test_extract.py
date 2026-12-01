import datetime as dt
import json
from unittest.mock import MagicMock

import pytest

from aq.extract import (
    HOURLY_VARIABLES,
    ExtractError,
    SourceContractError,
    build_params,
    check_source,
    extract_day,
    fetch_city_day,
)


SAMPLE_CITY = {
    "city_id": 1,
    "city_name": "Pune",
    "state": "Maharashtra",
    "latitude": 18.5204,
    "longitude": 73.8567,
}


def _make_response(status_code=200, json_data=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    if json_data is not None:
        resp.json.return_value = json_data
    else:
        resp.json.side_effect = ValueError("No JSON")
    return resp


def test_build_params():
    params = build_params(SAMPLE_CITY, dt.date(2026, 10, 30))
    assert params == {
        "latitude": 18.5204,
        "longitude": 73.8567,
        "hourly": ",".join(HOURLY_VARIABLES),
        "start_date": "2026-10-30",
        "end_date": "2026-10-30",
    }


def test_fetch_city_day_non_200_raises():
    session = MagicMock()
    session.get.return_value = _make_response(
        status_code=400,
        json_data={"error": True, "reason": "Invalid date"},
    )
    with pytest.raises(ExtractError, match="HTTP 400.*Invalid date"):
        fetch_city_day(SAMPLE_CITY, dt.date(2026, 10, 30), session=session)


def test_fetch_city_day_api_error_flag_raises():
    session = MagicMock()
    session.get.return_value = _make_response(
        status_code=200,
        json_data={"error": True, "reason": "Data out of range"},
    )
    with pytest.raises(ExtractError, match="Data out of range"):
        fetch_city_day(SAMPLE_CITY, dt.date(2026, 10, 30), session=session)


def test_check_source_missing_variable_raises(tmp_path):
    cities_csv = tmp_path / "cities.csv"
    cities_csv.write_text(
        "city_id,city_name,state,latitude,longitude\n1,Pune,Maharashtra,18.5204,73.8567\n",
        encoding="utf-8",
    )
    session = MagicMock()
    session.get.return_value = _make_response(
        status_code=200,
        json_data={"hourly": {"time": [], "pm10": []}},
    )
    with pytest.raises(SourceContractError, match="Missing expected keys"):
        check_source(cities_path=cities_csv, session=session)


def test_extract_day_overwrites_existing_files(tmp_path):
    day = dt.date(2026, 10, 30)
    target = tmp_path / "2026-10-30" / "1.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text('{"stale": true}', encoding="utf-8")

    session = MagicMock()
    session.get.return_value = _make_response(
        status_code=200,
        json_data={"hourly": {"time": ["2026-10-30T00:00"]}},
    )

    paths = extract_day([SAMPLE_CITY], day, tmp_path, session=session, delay_seconds=0)
    assert paths == [target]
    assert json.loads(target.read_text(encoding="utf-8")) == {
        "hourly": {"time": ["2026-10-30T00:00"]}
    }


def test_extract_day_tries_all_cities_and_lists_failures(tmp_path):
    cities = [
        SAMPLE_CITY,
        {
            "city_id": 2,
            "city_name": "Mumbai",
            "state": "Maharashtra",
            "latitude": 19.0760,
            "longitude": 72.8777,
        },
    ]
    session = MagicMock()
    session.get.side_effect = [
        _make_response(status_code=500, text="Server down"),
        _make_response(status_code=200, json_data={"hourly": {"time": []}}),
    ]

    with pytest.raises(ExtractError, match="city_id=1"):
        extract_day(cities, dt.date(2026, 10, 30), tmp_path, session=session, delay_seconds=0)

    assert session.get.call_count == 2
    assert (tmp_path / "2026-10-30" / "2.json").exists()
