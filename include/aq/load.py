import datetime as dt
import json
from pathlib import Path
from typing import Any

from aq.extract import HOURLY_VARIABLES


class ReconciliationError(Exception):
    """Raised when warehouse row counts do not match expected landing row counts."""


def _to_date(day: dt.date | dt.datetime) -> dt.date:
    if isinstance(day, dt.datetime):
        return day.date()
    return day


def _get_conn(conn_id: str):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=conn_id).get_conn()


def payload_to_rows(
    payload: dict[str, Any],
    city_id: int,
    run_id: str,
) -> list[tuple[Any, ...]]:
    """Transform a single city's Open-Meteo JSON payload into DB row tuples."""
    hourly = payload["hourly"]
    times = hourly["time"]
    rows: list[tuple[Any, ...]] = []

    for idx, ts in enumerate(times):
        observed_at = dt.datetime.fromisoformat(ts).replace(tzinfo=dt.timezone.utc)
        values = [hourly[var][idx] for var in HOURLY_VARIABLES]
        rows.append((city_id, observed_at, *values, run_id))

    return rows


def build_day_rows(
    landing_dir: str | Path,
    cities: list[dict[str, Any]],
    day: dt.date | dt.datetime,
    run_id: str,
) -> list[tuple[Any, ...]]:
    """Read all city landing JSON files for a UTC day into raw table row tuples."""
    target_day = _to_date(day)
    day_dir = Path(landing_dir) / target_day.isoformat()
    all_rows: list[tuple[Any, ...]] = []

    for city in cities:
        city_id = int(city["city_id"])
        file_path = day_dir / f"{city_id}.json"
        payload = json.loads(file_path.read_text(encoding="utf-8"))
        all_rows.extend(payload_to_rows(payload, city_id=city_id, run_id=run_id))

    return all_rows


def count_landing_rows(
    landing_dir: str | Path,
    cities: list[dict[str, Any]],
    day: dt.date | dt.datetime,
) -> int:
    """Count total hourly timestamps present across all city landing files for a day."""
    target_day = _to_date(day)
    day_dir = Path(landing_dir) / target_day.isoformat()
    total = 0

    for city in cities:
        file_path = day_dir / f"{int(city['city_id'])}.json"
        payload = json.loads(file_path.read_text(encoding="utf-8"))
        total += len(payload["hourly"]["time"])

    return total


def load_raw(
    conn_id: str,
    landing_dir: str | Path,
    cities: list[dict[str, Any]],
    day: dt.date | dt.datetime,
    run_id: str,
) -> int:
    """Upsert one UTC day of validated hourly rows into raw.air_quality_hourly and log it."""
    target_day = _to_date(day)
    interval_start = dt.datetime.combine(target_day, dt.time.min, tzinfo=dt.timezone.utc)
    interval_end = interval_start + dt.timedelta(days=1)
    rows = build_day_rows(landing_dir=landing_dir, cities=cities, day=target_day, run_id=run_id)

    upsert_columns = """
        INSERT INTO raw.air_quality_hourly (
            city_id,
            observed_at,
            pm10,
            pm2_5,
            carbon_monoxide,
            nitrogen_dioxide,
            sulphur_dioxide,
            ozone,
            us_aqi,
            run_id
        )
    """
    upsert_conflict = """
        ON CONFLICT (city_id, observed_at) DO UPDATE SET
            pm10 = EXCLUDED.pm10,
            pm2_5 = EXCLUDED.pm2_5,
            carbon_monoxide = EXCLUDED.carbon_monoxide,
            nitrogen_dioxide = EXCLUDED.nitrogen_dioxide,
            sulphur_dioxide = EXCLUDED.sulphur_dioxide,
            ozone = EXCLUDED.ozone,
            us_aqi = EXCLUDED.us_aqi,
            loaded_at = now(),
            run_id = EXCLUDED.run_id
    """

    log_sql = """
        INSERT INTO ops.load_log (
            run_id,
            interval_start,
            interval_end,
            rows_loaded,
            status
        ) VALUES (%s, %s, %s, %s, %s)
    """

    conn = _get_conn(conn_id)
    try:
        with conn.cursor() as cur:
            if hasattr(conn, "encoding"):
                from psycopg2.extras import execute_values

                execute_values(cur, f"{upsert_columns} VALUES %s {upsert_conflict}", rows)
            else:
                placeholders = ", ".join(["%s"] * 10)
                cur.executemany(f"{upsert_columns} VALUES ({placeholders}) {upsert_conflict}", rows)
            cur.execute(log_sql, (run_id, interval_start, interval_end, len(rows), "loaded"))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return len(rows)


def reconcile_raw(
    conn_id: str,
    landing_dir: str | Path,
    cities: list[dict[str, Any]],
    day: dt.date | dt.datetime,
) -> int:
    """Verify raw.air_quality_hourly row count matches expected and landing file counts."""
    target_day = _to_date(day)
    interval_start = dt.datetime.combine(target_day, dt.time.min, tzinfo=dt.timezone.utc)
    interval_end = interval_start + dt.timedelta(days=1)

    expected_rows = len(cities) * 24
    landing_rows = count_landing_rows(landing_dir=landing_dir, cities=cities, day=target_day)

    conn = _get_conn(conn_id)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM raw.air_quality_hourly
                WHERE observed_at >= %s AND observed_at < %s
                """,
                (interval_start, interval_end),
            )
            db_rows = int(cur.fetchone()[0])
    finally:
        conn.close()

    if db_rows != expected_rows or db_rows != landing_rows:
        raise ReconciliationError(
            f"Reconciliation failed for {target_day.isoformat()}: "
            f"db_rows={db_rows}, expected_rows={expected_rows}, landing_rows={landing_rows}"
        )

    return db_rows
