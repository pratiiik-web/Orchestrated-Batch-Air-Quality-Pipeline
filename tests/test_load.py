import datetime as dt
import json

from aq.extract import HOURLY_VARIABLES
from aq.load import build_day_rows, count_landing_rows, payload_to_rows


def _sample_payload():
    times = ["2026-11-29T00:00", "2026-11-29T01:00"]
    hourly = {"time": times}
    for idx, var in enumerate(HOURLY_VARIABLES, start=1):
        hourly[var] = [float(idx), float(idx + 10)]
    return {"hourly": hourly}


def test_payload_to_rows():
    rows = payload_to_rows(_sample_payload(), city_id=1, run_id="manual__1")
    assert len(rows) == 2
    assert rows[0] == (
        1,
        dt.datetime(2026, 11, 29, 0, 0, tzinfo=dt.timezone.utc),
        1.0,
        2.0,
        3.0,
        4.0,
        5.0,
        6.0,
        7.0,
        "manual__1",
    )
    assert rows[1][1] == dt.datetime(2026, 11, 29, 1, 0, tzinfo=dt.timezone.utc)


def test_build_day_rows_and_count(tmp_path):
    day = dt.date(2026, 11, 29)
    day_dir = tmp_path / day.isoformat()
    day_dir.mkdir(parents=True)
    (day_dir / "1.json").write_text(json.dumps(_sample_payload()), encoding="utf-8")

    cities = [{"city_id": 1, "city_name": "Pune"}]
    rows = build_day_rows(tmp_path, cities, day, run_id="run_a")
    assert len(rows) == 2
    assert count_landing_rows(tmp_path, cities, day) == 2
