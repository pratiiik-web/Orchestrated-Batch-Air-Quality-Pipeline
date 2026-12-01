import datetime as dt
from typing import Any


class AnomalyCheckError(Exception):
    """Raised when candidate mart data is smaller or older than published data."""


def _get_conn(conn_id: str):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=conn_id).get_conn()


def evaluate_anomaly(
    candidate_count: int,
    candidate_max_ts: dt.datetime | None,
    published_count: int,
    published_max_ts: dt.datetime | None,
) -> None:
    """Compare candidate fact count and freshness against published; skip if empty."""
    if published_count == 0:
        return

    problems: list[str] = []
    if candidate_count < published_count:
        problems.append(
            f"candidate fct row count {candidate_count} is smaller than published {published_count}"
        )

    if published_max_ts is not None and (
        candidate_max_ts is None or candidate_max_ts < published_max_ts
    ):
        problems.append(
            f"candidate newest observed_at_utc {candidate_max_ts} is older than published {published_max_ts}"
        )

    if problems:
        raise AnomalyCheckError("Anomaly check failed: " + "; ".join(problems))


def anomaly_check(conn_id: str) -> dict[str, Any]:
    """Fail if analytics_candidate.fct_air_quality_hourly shrank or went backward in time."""
    conn = _get_conn(conn_id)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*), MAX(observed_at_utc) FROM analytics_candidate.fct_air_quality_hourly"
            )
            cand_count, cand_max = cur.fetchone()
            cand_count = int(cand_count)

            cur.execute("SELECT to_regclass('analytics.fct_air_quality_hourly')")
            published_exists = cur.fetchone()[0] is not None

            if published_exists:
                cur.execute(
                    "SELECT COUNT(*), MAX(observed_at_utc) FROM analytics.fct_air_quality_hourly"
                )
                pub_count, pub_max = cur.fetchone()
                pub_count = int(pub_count)
            else:
                pub_count, pub_max = 0, None
    finally:
        conn.close()

    evaluate_anomaly(cand_count, cand_max, pub_count, pub_max)
    return {
        "candidate_count": cand_count,
        "candidate_max_ts": cand_max.isoformat() if cand_max else None,
        "published_count": pub_count,
        "published_max_ts": pub_max.isoformat() if pub_max else None,
    }


def publish(conn_id: str, run_id: str) -> int:
    """Atomically swap analytics_candidate into analytics and record ops.publish_log."""
    conn = _get_conn(conn_id)
    try:
        with conn.cursor() as cur:
            cur.execute("ALTER SCHEMA analytics RENAME TO analytics_previous")
            cur.execute("ALTER SCHEMA analytics_candidate RENAME TO analytics")
            cur.execute("ALTER SCHEMA analytics_previous RENAME TO analytics_candidate")
            cur.execute("SELECT COUNT(*) FROM analytics.fct_air_quality_hourly")
            fct_rows = int(cur.fetchone()[0])
            cur.execute(
                "INSERT INTO ops.publish_log (run_id, fct_rows) VALUES (%s, %s)",
                (run_id, fct_rows),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return fct_rows
