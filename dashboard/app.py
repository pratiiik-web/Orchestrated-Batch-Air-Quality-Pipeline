import calendar
import datetime as dt
import html
import ipaddress
import logging
import os
import re
import socket
from urllib.parse import quote_plus

import altair as alt
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="India Air Quality Dashboard", layout="wide")

# Single source of truth for US AQI bands across cards, charts, meter, and calendar.
AQI_BANDS = (
    {"min": 0, "max": 50, "label": "Good", "color": "#16A34A", "text_color": "#FFFFFF", "bound_label": "0"},
    {"min": 51, "max": 100, "label": "Moderate", "color": "#EAB308", "text_color": "#111827", "bound_label": "50"},
    {"min": 101, "max": 150, "label": "Poor", "color": "#F97316", "text_color": "#FFFFFF", "bound_label": "100"},
    {"min": 151, "max": 200, "label": "Unhealthy", "color": "#EF4444", "text_color": "#FFFFFF", "bound_label": "150"},
    {"min": 201, "max": 300, "label": "Severe", "color": "#9333EA", "text_color": "#FFFFFF", "bound_label": "200"},
    {"min": 301, "max": None, "label": "Hazardous", "color": "#7F1D1D", "text_color": "#FFFFFF", "bound_label": "300"},
)


def classify_aqi(value) -> dict:
    """Return the matching AQI band dict for a numeric US AQI value."""
    if value is None or pd.isna(value):
        return {"min": None, "max": None, "label": "No Data", "color": "#475569", "text_color": "#FFFFFF"}
    rounded = int(round(float(value)))
    if rounded <= 50:
        return AQI_BANDS[0]
    if rounded <= 100:
        return AQI_BANDS[1]
    if rounded <= 150:
        return AQI_BANDS[2]
    if rounded <= 200:
        return AQI_BANDS[3]
    if rounded <= 300:
        return AQI_BANDS[4]
    return AQI_BANDS[5]


def aqi_meter_percent(value) -> float:
    """Map a US AQI value piecewise-linearly across the 6 equal-width meter bands."""
    if value is None or pd.isna(value):
        return 0.0
    v = max(0.0, float(value))
    seg = 100.0 / 6.0
    segments = [
        (0.0, 50.0, 0 * seg),
        (50.0, 100.0, 1 * seg),
        (100.0, 150.0, 2 * seg),
        (150.0, 200.0, 3 * seg),
        (200.0, 300.0, 4 * seg),
        (300.0, 500.0, 5 * seg),
    ]
    for low, high, offset in segments:
        if v <= high:
            return min(100.0, max(0.0, offset + ((v - low) / (high - low)) * seg))
    return 99.0


def fmt_metric(val, decimals: int = 1, suffix: str = "") -> str:
    if val is None or pd.isna(val):
        return "--"
    formatted = f"{float(val):.{decimals}f}"
    return f"{formatted} {suffix}".strip() if suffix else formatted


class DatabaseConfigError(RuntimeError):
    """Raised when required database connection settings are missing or invalid."""


def _read_db_config() -> dict[str, str]:
    """Read warehouse settings from Streamlit Secrets first, then environment variables."""
    secret_db: dict = {}
    try:
        if "database" in st.secrets:
            secret_db = dict(st.secrets["database"])
    except Exception:
        secret_db = {}

    def _get(key: str, default: str | None = None) -> str | None:
        val = secret_db.get(key)
        if val is not None and str(val).strip() != "":
            return str(val).strip()
        env_val = os.environ.get(key)
        if env_val is not None and env_val.strip() != "":
            return env_val.strip()
        return default

    host = _get("WAREHOUSE_HOST", "warehouse")
    port = _get("WAREHOUSE_PORT", "5432")
    dbname = _get("WAREHOUSE_DB", "aq")
    user = _get("WAREHOUSE_USER")
    password = _get("WAREHOUSE_PASSWORD")

    missing = [
        name
        for name, val in (
            ("WAREHOUSE_HOST", host),
            ("WAREHOUSE_DB", dbname),
            ("WAREHOUSE_USER", user),
            ("WAREHOUSE_PASSWORD", password),
        )
        if not val
    ]
    if missing:
        raise DatabaseConfigError(
            "Missing database configuration ("
            + ", ".join(missing)
            + "). Configure [database] in Streamlit Secrets or environment variables."
        )

    try:
        port_int = int(str(port))
        if not (1 <= port_int <= 65535):
            raise ValueError
    except ValueError as exc:
        raise DatabaseConfigError("WAREHOUSE_PORT must be a valid TCP port between 1 and 65535.") from exc

    default_ssl = "prefer" if host in ("warehouse", "localhost", "127.0.0.1") else "require"
    if secret_db:
        sslmode = str(secret_db.get("WAREHOUSE_SSLMODE") or default_ssl).strip()
    else:
        sslmode = _get("WAREHOUSE_SSLMODE", default_ssl)

    return {
        "host": host,
        "port": str(port_int),
        "dbname": dbname,
        "user": user,
        "password": password,
        "sslmode": sslmode or default_ssl,
    }


logger = logging.getLogger(__name__)


def _resolve_ipv4_hostaddr(host: str, port: int) -> str | None:
    """Resolve an IPv4 address for hostnames so libpq avoids unreachable IPv6 routes."""
    if not host or host.startswith("/"):
        return None
    try:
        ipaddress.ip_address(host)
        return None
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM)
    except OSError:
        return None
    return infos[0][4][0] if infos else None


def _safe_error_message(exc: Exception) -> str:
    """Return a user-facing error message without exposing credentials or connection URIs."""
    if isinstance(exc, DatabaseConfigError):
        return str(exc)
    detail = str(getattr(exc, "orig", "") or "").strip()
    if detail:
        sanitized = re.sub(r"://[^@\s]+@", "://***@", detail)
        logger.error("Dashboard database error (%s): %s", type(exc).__name__, sanitized)
    else:
        logger.error("Dashboard database error (%s)", type(exc).__name__)
    return (
        f"Database query failed ({type(exc).__name__}). "
        "Verify database availability, credentials, SSL mode, and published analytics tables."
    )


@st.cache_resource
def get_engine():
    cfg = _read_db_config()
    user = quote_plus(cfg["user"])
    password = quote_plus(cfg["password"])
    connect_args = {"connect_timeout": 15}
    if cfg["sslmode"]:
        connect_args["sslmode"] = cfg["sslmode"]
    hostaddr = _resolve_ipv4_hostaddr(cfg["host"], int(cfg["port"]))
    if hostaddr:
        # Keep host in URL for TLS SNI/certificate checks while forcing IPv4 TCP routing.
        connect_args["hostaddr"] = hostaddr
    return create_engine(
        f"postgresql+psycopg2://{user}:{password}@{cfg['host']}:{cfg['port']}/{cfg['dbname']}",
        pool_pre_ping=True,
        pool_size=3,
        max_overflow=2,
        pool_recycle=1800,
        connect_args=connect_args,
    )


@st.cache_data(ttl=300)
def load_metadata() -> dict:
    engine = get_engine()
    with engine.connect() as conn:
        pub_row = conn.execute(
            text("SELECT published_at AT TIME ZONE 'Asia/Kolkata' FROM ops.publish_log ORDER BY published_at DESC LIMIT 1")
        ).fetchone()
        obs_row = conn.execute(
            text(
                """
                SELECT
                    MAX(observed_at_utc) AT TIME ZONE 'Asia/Kolkata',
                    (now() AT TIME ZONE 'Asia/Kolkata')::date
                FROM analytics.fct_air_quality_hourly
                WHERE observed_at_utc <= now()
                """
            )
        ).fetchone()
        cities_df = pd.read_sql(
            text("SELECT city_id, city_name, state FROM analytics.dim_city ORDER BY city_id"),
            conn,
        )
        date_row = conn.execute(
            text(
                """
                SELECT MIN(observed_date_ist), MAX(observed_date_ist)
                FROM analytics.fct_air_quality_hourly
                WHERE observed_at_utc <= now()
                """
            )
        ).fetchone()

    return {
        "published_at_ist": pub_row[0] if pub_row else None,
        "latest_observed_ist": obs_row[0] if obs_row else None,
        "today_ist": obs_row[1] if obs_row and obs_row[1] is not None else dt.date.today(),
        "cities": cities_df,
        "min_date": date_row[0] if date_row else None,
        "max_date": date_row[1] if date_row else None,
    }


@st.cache_data(ttl=300)
def load_latest_city_snapshot(city_name: str) -> pd.DataFrame:
    engine = get_engine()
    query = text(
        """
        SELECT
            c.city_id,
            c.city_name,
            c.state,
            f.observed_at_utc,
            (f.observed_at_utc AT TIME ZONE 'Asia/Kolkata') AS observed_at_ist,
            f.us_aqi,
            f.pm2_5,
            f.pm10,
            f.carbon_monoxide,
            f.nitrogen_dioxide,
            f.sulphur_dioxide,
            f.ozone
        FROM analytics.fct_air_quality_hourly f
        JOIN analytics.dim_city c
            ON f.city_id = c.city_id
        WHERE c.city_name = :city_name
          AND f.observed_at_utc <= now()
        ORDER BY f.observed_at_utc DESC
        LIMIT 1
        """
    )
    with engine.connect() as conn:
        return pd.read_sql(query, conn, params={"city_name": city_name})


@st.cache_data(ttl=300)
def load_city_last_24h(city_name: str) -> pd.DataFrame:
    engine = get_engine()
    query = text(
        """
        SELECT
            f.observed_at_utc,
            (f.observed_at_utc AT TIME ZONE 'Asia/Kolkata') AS observed_at_ist,
            f.observed_date_ist,
            f.hour_of_day_ist,
            f.us_aqi,
            f.pm2_5,
            f.pm10
        FROM analytics.fct_air_quality_hourly f
        JOIN analytics.dim_city c
            ON f.city_id = c.city_id
        WHERE c.city_name = :city_name
          AND f.observed_at_utc <= now()
          AND f.observed_at_utc > now() - interval '24 hours'
        ORDER BY f.observed_at_utc ASC
        """
    )
    with engine.connect() as conn:
        return pd.read_sql(query, conn, params={"city_name": city_name})


@st.cache_data(ttl=300)
def load_multi_city_latest(city_names: tuple[str, ...]) -> pd.DataFrame:
    engine = get_engine()
    query = text(
        """
        WITH latest_per_city AS (
            SELECT DISTINCT ON (c.city_id)
                c.city_id,
                c.city_name,
                c.state,
                f.observed_at_utc,
                (f.observed_at_utc AT TIME ZONE 'Asia/Kolkata') AS observed_at_ist,
                f.us_aqi,
                f.pm2_5
            FROM analytics.dim_city c
            LEFT JOIN analytics.fct_air_quality_hourly f
                ON f.city_id = c.city_id
               AND f.observed_at_utc <= now()
            WHERE c.city_name = ANY(:city_names)
            ORDER BY c.city_id, f.observed_at_utc DESC
        )
        SELECT *
        FROM latest_per_city
        ORDER BY us_aqi DESC NULLS LAST, city_name ASC
        """
    )
    with engine.connect() as conn:
        return pd.read_sql(query, conn, params={"city_names": list(city_names)})


@st.cache_data(ttl=300)
def load_city_month_calendar(city_name: str, year: int, month: int) -> pd.DataFrame:
    month_start = dt.date(year, month, 1)
    last_day = calendar.monthrange(year, month)[1]
    month_end = dt.date(year, month, last_day)
    engine = get_engine()
    query = text(
        """
        SELECT
            f.observed_date_ist,
            AVG(f.us_aqi) AS avg_us_aqi
        FROM analytics.fct_air_quality_hourly f
        JOIN analytics.dim_city c
            ON f.city_id = c.city_id
        WHERE c.city_name = :city_name
          AND f.observed_at_utc <= now()
          AND f.observed_date_ist >= :month_start
          AND f.observed_date_ist <= :month_end
        GROUP BY f.observed_date_ist
        ORDER BY f.observed_date_ist
        """
    )
    with engine.connect() as conn:
        return pd.read_sql(
            query,
            conn,
            params={
                "city_name": city_name,
                "month_start": month_start,
                "month_end": month_end,
            },
        )


@st.cache_data(ttl=300)
def load_hourly(city_names: tuple[str, ...], start_date, end_date) -> pd.DataFrame:
    engine = get_engine()
    query = text(
        """
        SELECT
            c.city_id,
            c.city_name,
            f.observed_at_utc,
            f.observed_date_ist,
            f.hour_of_day_ist,
            f.is_weekend,
            f.pm2_5,
            f.pm10,
            f.us_aqi,
            f.aqi_category
        FROM analytics.fct_air_quality_hourly f
        JOIN analytics.dim_city c
            ON f.city_id = c.city_id
        WHERE c.city_name = ANY(:city_names)
          AND f.observed_at_utc <= now()
          AND f.observed_date_ist BETWEEN :start_date AND :end_date
        ORDER BY c.city_id, f.observed_at_utc
        """
    )
    with engine.connect() as conn:
        return pd.read_sql(
            query,
            conn,
            params={
                "city_names": list(city_names),
                "start_date": start_date,
                "end_date": end_date,
            },
        )


@st.cache_data(ttl=300)
def load_daily(city_names: tuple[str, ...], start_date, end_date) -> pd.DataFrame:
    engine = get_engine()
    query = text(
        """
        SELECT
            city_id,
            city_name,
            observed_date_ist,
            avg_pm2_5,
            max_pm2_5,
            avg_us_aqi,
            max_us_aqi,
            hours_above_100
        FROM analytics.mart_daily_city_aqi
        WHERE city_name = ANY(:city_names)
          AND observed_date_ist <= (now() AT TIME ZONE 'Asia/Kolkata')::date
          AND observed_date_ist BETWEEN :start_date AND :end_date
        ORDER BY observed_date_ist, city_id
        """
    )
    with engine.connect() as conn:
        return pd.read_sql(
            query,
            conn,
            params={
                "city_names": list(city_names),
                "start_date": start_date,
                "end_date": end_date,
            },
        )


def render_scale_meter(aqi_value) -> None:
    """Render the 6-band US AQI scale meter with current marker and boundary ticks."""
    marker_pct = aqi_meter_percent(aqi_value)
    marker_label = fmt_metric(aqi_value, decimals=0)
    band_divs = "".join(
        f'<div style="flex:1; background:{b["color"]}; color:{b["text_color"]}; '
        f'text-align:center; padding:6px 4px; font-size:0.75rem; font-weight:600; '
        f'white-space:nowrap; overflow:hidden; text-overflow:ellipsis;">{html.escape(b["label"])}</div>'
        for b in AQI_BANDS
    )
    bounds = ["0", "50", "100", "150", "200", "300", "301+"]
    tick_divs = "".join(
        f'<span style="font-size:0.75rem; color:#94A3B8; font-weight:600;">{b}</span>'
        for b in bounds
    )
    marker_html = (
        f'<div style="position:relative; height:24px; margin-bottom:2px;">'
        f'  <div style="position:absolute; left:{marker_pct:.2f}%; transform:translateX(-50%); '
        f'  text-align:center; line-height:1;">'
        f'    <span style="display:inline-block; background:#0F172A; color:#F8FAFC; '
        f'    border:1px solid #CBD5E1; border-radius:999px; padding:2px 8px; '
        f'    font-size:0.72rem; font-weight:700;">{marker_label}</span>'
        f'    <div style="font-size:0.7rem; color:#F8FAFC;">▼</div>'
        f'  </div>'
        f'</div>'
        if aqi_value is not None and not pd.isna(aqi_value)
        else ""
    )
    st.markdown(
        f"""
        <div style="margin: 12px 0 18px 0;">
            {marker_html}
            <div style="display:flex; border-radius:8px; overflow:hidden; border:1px solid rgba(148,163,184,0.35);">
                {band_divs}
            </div>
            <div style="display:flex; justify-content:space-between; margin-top:4px;">
                {tick_divs}
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_single_city_detail(city_name: str) -> None:
    """Render Hero card, 6-band scale meter, and last-24h AQI bar chart for one city."""
    st.caption("Current city detail always reflects the latest observed hours up to now (IST), independent of the sidebar date range.")
    try:
        snap_df = load_latest_city_snapshot(city_name)
    except Exception as exc:
        st.error(_safe_error_message(exc))
        return
    if snap_df.empty:
        st.warning(f"No observed data up to now is available for {city_name}.")
        return

    row = snap_df.iloc[0]
    band = classify_aqi(row["us_aqi"])
    updated_str = pd.to_datetime(row["observed_at_ist"]).strftime("%d %b %Y, %H:%M IST")
    aqi_str = fmt_metric(row["us_aqi"], decimals=0)
    pm25_str = fmt_metric(row["pm2_5"], decimals=1, suffix="ug/m3")
    pm10_str = fmt_metric(row["pm10"], decimals=1, suffix="ug/m3")

    gases = [
        ("CO", fmt_metric(row["carbon_monoxide"], decimals=1, suffix="ug/m3")),
        ("NO2", fmt_metric(row["nitrogen_dioxide"], decimals=1, suffix="ug/m3")),
        ("SO2", fmt_metric(row["sulphur_dioxide"], decimals=1, suffix="ug/m3")),
        ("O3", fmt_metric(row["ozone"], decimals=1, suffix="ug/m3")),
    ]
    gas_tiles = "".join(
        f'<div style="background:rgba(15,23,42,0.55); border:1px solid rgba(148,163,184,0.25); '
        f'border-radius:10px; padding:10px 12px; min-width:110px; flex:1;">'
        f'<div style="font-size:0.75rem; color:#94A3B8; font-weight:600;">{label}</div>'
        f'<div style="font-size:1.05rem; color:#F8FAFC; font-weight:700; margin-top:2px;">{val}</div>'
        f'</div>'
        for label, val in gases
    )

    st.markdown(
        f"""
        <div style="background:linear-gradient(135deg, rgba(15,23,42,0.92), rgba(30,41,59,0.88));
                    border:1px solid rgba(148,163,184,0.28); border-left:8px solid {band['color']};
                    border-radius:14px; padding:20px 24px; margin-bottom:10px;">
            <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:16px;">
                <div>
                    <div style="font-size:1.45rem; font-weight:700; color:#F8FAFC;">
                        {html.escape(str(row['city_name']))}, {html.escape(str(row['state']))}
                    </div>
                    <div style="font-size:0.85rem; color:#94A3B8; margin-top:2px;">
                        Last updated {html.escape(updated_str)}
                    </div>
                    <div style="display:flex; align-items:center; gap:14px; margin-top:12px;">
                        <span style="font-size:3.1rem; font-weight:800; line-height:1; color:{band['color']};">
                            {aqi_str}
                        </span>
                        <div>
                            <div style="font-size:0.75rem; text-transform:uppercase; letter-spacing:0.05em; color:#94A3B8;">
                                Current US AQI
                            </div>
                            <span style="display:inline-block; margin-top:4px; background:{band['color']};
                                         color:{band['text_color']}; padding:4px 12px; border-radius:999px;
                                         font-size:0.85rem; font-weight:700;">
                                {html.escape(band['label'])}
                            </span>
                        </div>
                    </div>
                </div>
                <div style="display:flex; gap:18px; flex-wrap:wrap;">
                    <div style="background:rgba(15,23,42,0.55); border:1px solid rgba(148,163,184,0.25);
                                border-radius:10px; padding:12px 18px; min-width:130px;">
                        <div style="font-size:0.75rem; color:#94A3B8; font-weight:600;">PM2.5</div>
                        <div style="font-size:1.35rem; color:#F8FAFC; font-weight:700; margin-top:2px;">{pm25_str}</div>
                    </div>
                    <div style="background:rgba(15,23,42,0.55); border:1px solid rgba(148,163,184,0.25);
                                border-radius:10px; padding:12px 18px; min-width:130px;">
                        <div style="font-size:0.75rem; color:#94A3B8; font-weight:600;">PM10</div>
                        <div style="font-size:1.35rem; color:#F8FAFC; font-weight:700; margin-top:2px;">{pm10_str}</div>
                    </div>
                </div>
            </div>
            <div style="display:flex; flex-wrap:wrap; gap:10px; margin-top:16px;">
                {gas_tiles}
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    render_scale_meter(row["us_aqi"])

    st.subheader(f"Last 24 Hours US AQI — {city_name} (IST)")
    try:
        h24 = load_city_last_24h(city_name)
    except Exception as exc:
        st.error(_safe_error_message(exc))
        return
    valid_h24 = h24.dropna(subset=["us_aqi"]).copy()
    if valid_h24.empty:
        st.info(f"No hourly US AQI readings available in the last 24 hours for {city_name}.")
        return

    valid_h24["observed_at_ist_dt"] = pd.to_datetime(valid_h24["observed_at_ist"])
    valid_h24["hour_label"] = valid_h24["observed_at_ist_dt"].dt.strftime("%d %b %H:%M")
    valid_h24["aqi_band"] = valid_h24["us_aqi"].apply(lambda x: classify_aqi(x)["label"])

    min_row = valid_h24.loc[valid_h24["us_aqi"].idxmin()]
    max_row = valid_h24.loc[valid_h24["us_aqi"].idxmax()]
    min_band = classify_aqi(min_row["us_aqi"])
    max_band = classify_aqi(max_row["us_aqi"])

    b1, b2 = st.columns(2)
    with b1:
        st.markdown(
            f'<div style="display:inline-block; background:rgba(15,23,42,0.75); '
            f'border:1px solid {min_band["color"]}; border-radius:999px; padding:6px 14px; font-size:0.85rem;">'
            f'<strong>24h Min AQI:</strong> <span style="color:{min_band["color"]}; font-weight:700;">'
            f'{fmt_metric(min_row["us_aqi"], 0)} ({min_band["label"]})</span> at {min_row["observed_at_ist_dt"].strftime("%d %b %H:%M IST")}</div>',
            unsafe_allow_html=True,
        )
    with b2:
        st.markdown(
            f'<div style="display:inline-block; background:rgba(15,23,42,0.75); '
            f'border:1px solid {max_band["color"]}; border-radius:999px; padding:6px 14px; font-size:0.85rem;">'
            f'<strong>24h Max AQI:</strong> <span style="color:{max_band["color"]}; font-weight:700;">'
            f'{fmt_metric(max_row["us_aqi"], 0)} ({max_band["label"]})</span> at {max_row["observed_at_ist_dt"].strftime("%d %b %H:%M IST")}</div>',
            unsafe_allow_html=True,
        )

    band_domain = [b["label"] for b in AQI_BANDS]
    band_colors = [b["color"] for b in AQI_BANDS]
    ordered_labels = valid_h24["hour_label"].tolist()

    hourly_chart = (
        alt.Chart(valid_h24)
        .mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
        .encode(
            x=alt.X("hour_label:N", sort=ordered_labels, title="Hour (IST)"),
            y=alt.Y("us_aqi:Q", title="US AQI"),
            color=alt.Color(
                "aqi_band:N",
                scale=alt.Scale(domain=band_domain, range=band_colors),
                legend=alt.Legend(title="AQI Band"),
            ),
            tooltip=[
                alt.Tooltip("hour_label:N", title="Time (IST)"),
                alt.Tooltip("us_aqi:Q", title="US AQI", format=".0f"),
                alt.Tooltip("aqi_band:N", title="Band"),
                alt.Tooltip("pm2_5:Q", title="PM2.5 (ug/m3)", format=".1f"),
            ],
        )
        .properties(height=280)
    )
    st.altair_chart(hourly_chart, width="stretch")


def render_band_legend() -> None:
    """Render the shared 6-band US AQI legend underneath the calendar."""
    items = []
    for b in AQI_BANDS:
        range_txt = f"{b['min']}+" if b["max"] is None else f"{b['min']}-{b['max']}"
        items.append(
            f'<div style="display:flex; align-items:center; gap:6px; font-size:0.78rem; color:#CBD5E1;">'
            f'  <span style="display:inline-block; width:14px; height:14px; border-radius:4px; '
            f'  background:{b["color"]}; border:1px solid rgba(255,255,255,0.2);"></span>'
            f'  <span><strong>{html.escape(b["label"])}</strong> ({range_txt})</span>'
            f'</div>'
        )
    st.markdown(
        f'<div style="display:flex; flex-wrap:wrap; gap:14px; margin-top:10px; padding:8px 4px;">{"".join(items)}</div>',
        unsafe_allow_html=True,
    )


def render_aqi_calendar(city_name: str, today_ist: dt.date) -> None:
    """Render a Sun-Sat monthly AQI calendar grid for a single city."""
    current_month = today_ist.replace(day=1)
    prev_month = (current_month - dt.timedelta(days=1)).replace(day=1)
    month_options = [current_month, prev_month]

    hdr_col, sel_col = st.columns([5, 2])
    with hdr_col:
        st.subheader(f"Monthly AQI Calendar — {city_name} (IST)")
    with sel_col:
        selected_month = st.selectbox(
            "Month",
            options=month_options,
            index=0,
            format_func=lambda d: d.strftime("%B %Y"),
            key="aqi_calendar_month",
        )

    try:
        cal_df = load_city_month_calendar(city_name, selected_month.year, selected_month.month)
    except Exception as exc:
        st.error(_safe_error_message(exc))
        return
    day_avg_map = {}
    if not cal_df.empty:
        for _, rec in cal_df.iterrows():
            day_avg_map[pd.to_datetime(rec["observed_date_ist"]).date()] = rec["avg_us_aqi"]

    cal = calendar.Calendar(firstweekday=6)  # Sunday first (Sun-Sat)
    weeks = cal.monthdatescalendar(selected_month.year, selected_month.month)

    weekdays = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
    header_cells = "".join(
        f'<div style="text-align:center; font-size:0.78rem; font-weight:700; color:#94A3B8; padding:4px 0;">{wd}</div>'
        for wd in weekdays
    )

    grid_cells = []
    for week in weeks:
        for cell_date in week:
            if cell_date.month != selected_month.month:
                grid_cells.append(
                    '<div style="background:rgba(15,23,42,0.22); border:1px solid rgba(148,163,184,0.1); '
                    'border-radius:8px; min-height:68px; padding:8px;"></div>'
                )
                continue

            avg_aqi = None if cell_date > today_ist else day_avg_map.get(cell_date)
            if avg_aqi is None or pd.isna(avg_aqi):
                bg = "rgba(15,23,42,0.6)"
                fg = "#64748B"
                val_txt = "--"
                sub_txt = "Future" if cell_date > today_ist else "No data"
            else:
                band = classify_aqi(avg_aqi)
                bg = band["color"]
                fg = band["text_color"]
                val_txt = fmt_metric(avg_aqi, decimals=0)
                sub_txt = band["label"]

            today_ring = "outline:2px solid #F8FAFC; outline-offset:-2px;" if cell_date == today_ist else ""
            grid_cells.append(
                f'<div style="background:{bg}; color:{fg}; border:1px solid rgba(148,163,184,0.25); '
                f'border-radius:8px; min-height:68px; padding:7px 9px; display:flex; '
                f'flex-direction:column; justify-content:space-between; {today_ring}">'
                f'  <div style="font-size:0.75rem; font-weight:700; opacity:0.9;">{cell_date.day}</div>'
                f'  <div style="font-size:1.15rem; font-weight:800; line-height:1.1;">{val_txt}</div>'
                f'  <div style="font-size:0.60rem; font-weight:600; opacity:0.92; line-height:1.1; white-space:nowrap;">{html.escape(sub_txt)}</div>'
                f'</div>'
            )

    st.markdown(
        f"""
        <div style="display:grid; grid-template-columns:repeat(7, minmax(0, 1fr)); gap:8px; margin-top:4px;">
            {header_cells}
            {"".join(grid_cells)}
        </div>
        """,
        unsafe_allow_html=True,
    )
    render_band_legend()


def render_multi_city_overview(city_names: tuple[str, ...]) -> None:
    """Render 'Cities at a glance' cards sorted worst current AQI first."""
    st.subheader("Cities at a glance")
    st.caption("Current city cards show the latest observed hour up to now (IST), sorted worst AQI first, independent of the sidebar date range.")
    try:
        snap_df = load_multi_city_latest(city_names)
    except Exception as exc:
        st.error(_safe_error_message(exc))
        return
    if snap_df.empty:
        st.info("No observed city data available up to now.")
        return

    cards = []
    for _, row in snap_df.iterrows():
        band = classify_aqi(row["us_aqi"])
        aqi_txt = fmt_metric(row["us_aqi"], decimals=0)
        pm25_txt = fmt_metric(row["pm2_5"], decimals=1, suffix="ug/m3")
        time_txt = (
            pd.to_datetime(row["observed_at_ist"]).strftime("%d %b %H:%M IST")
            if pd.notna(row["observed_at_ist"])
            else "--"
        )
        cards.append(
            f'<div style="background:linear-gradient(145deg, rgba(15,23,42,0.92), rgba(30,41,59,0.88)); '
            f'border:1px solid rgba(148,163,184,0.28); border-top:5px solid {band["color"]}; '
            f'border-radius:12px; padding:14px 16px;">'
            f'  <div style="display:flex; justify-content:space-between; align-items:center; gap:8px;">'
            f'    <span style="font-size:1.05rem; font-weight:700; color:#F8FAFC;">{html.escape(str(row["city_name"]))}</span>'
            f'    <span style="background:{band["color"]}; color:{band["text_color"]}; border-radius:999px; '
            f'    padding:2px 9px; font-size:0.72rem; font-weight:700; white-space:nowrap;">{html.escape(band["label"])}</span>'
            f'  </div>'
            f'  <div style="font-size:2.1rem; font-weight:800; color:{band["color"]}; line-height:1.15; margin:8px 0 4px 0;">{aqi_txt}</div>'
            f'  <div style="font-size:0.82rem; color:#CBD5E1;">PM2.5: <strong>{pm25_txt}</strong></div>'
            f'  <div style="font-size:0.72rem; color:#94A3B8; margin-top:4px;">{html.escape(time_txt)}</div>'
            f'</div>'
        )

    st.markdown(
        f'<div style="display:grid; grid-template-columns:repeat(auto-fit, minmax(190px, 1fr)); gap:12px; margin:8px 0 6px 0;">{"".join(cards)}</div>',
        unsafe_allow_html=True,
    )


st.title("India Air Quality Pipeline Dashboard")

try:
    meta = load_metadata()
except Exception as exc:
    st.error(_safe_error_message(exc))
    st.stop()

if meta["cities"].empty or meta["min_date"] is None:
    st.warning("No published data found in schema `analytics`. Run the Airflow pipeline first.")
    st.stop()

pub_str = (
    meta["published_at_ist"].strftime("%Y-%m-%d %H:%M IST")
    if meta["published_at_ist"] is not None
    else "Not recorded"
)
obs_str = (
    meta["latest_observed_ist"].strftime("%Y-%m-%d %H:%M IST")
    if meta["latest_observed_ist"] is not None
    else "Not available"
)
st.caption(f"Data as of — Last published: **{pub_str}** | Latest observation: **{obs_str}**")

all_cities = meta["cities"]["city_name"].tolist()
default_end = min(meta["today_ist"], meta["max_date"])
default_start = max(meta["min_date"], default_end - dt.timedelta(days=6))

with st.sidebar:
    st.header("Filters")
    selected_cities = st.multiselect("Cities", options=all_cities, default=all_cities)
    date_range = st.date_input(
        "Date range for 5 business questions (IST)",
        value=(default_start, default_end),
        min_value=meta["min_date"],
        max_value=min(meta["today_ist"], meta["max_date"]),
    )

if not selected_cities:
    st.info("Select at least one city in the sidebar.")
    st.stop()

if len(selected_cities) == 1:
    render_single_city_detail(selected_cities[0])
    render_aqi_calendar(selected_cities[0], meta["today_ist"])
    st.divider()
else:
    render_multi_city_overview(tuple(selected_cities))
    st.divider()

if isinstance(date_range, (tuple, list)) and len(date_range) == 2:
    start_date, end_date = date_range
elif isinstance(date_range, (tuple, list)) and len(date_range) == 1:
    start_date = end_date = date_range[0]
else:
    start_date = end_date = date_range

try:
    hourly_df = load_hourly(tuple(selected_cities), start_date, end_date)
    daily_df = load_daily(tuple(selected_cities), start_date, end_date)
except Exception as exc:
    st.error(_safe_error_message(exc))
    st.stop()

if hourly_df.empty or daily_df.empty:
    st.warning("No rows returned for the selected cities and date range.")
    st.stop()

# KPI cards
latest_date = daily_df["observed_date_ist"].max()
latest_daily_avg = daily_df.loc[daily_df["observed_date_ist"] == latest_date, "avg_pm2_5"].mean()
city_avg_pm25 = hourly_df.groupby("city_name", as_index=False)["pm2_5"].mean().sort_values(
    "pm2_5", ascending=False
)
worst_city_row = city_avg_pm25.iloc[0]
total_hours_above_100 = int(daily_df["hours_above_100"].sum())

k1, k2, k3, k4 = st.columns(4)
k1.metric("Cities selected", len(selected_cities))
k2.metric(f"Latest daily avg PM2.5 ({latest_date})", fmt_metric(latest_daily_avg, 1, "ug/m3"))
k3.metric("Worst city (avg PM2.5)", worst_city_row["city_name"], fmt_metric(worst_city_row["pm2_5"], 1, "ug/m3"))
k4.metric("Hours above AQI 100", f"{total_hours_above_100:,}")

st.divider()

col1, col2 = st.columns(2)

with col1:
    st.subheader("Q1. Which city has the worst average PM2.5?")
    q1_chart = (
        alt.Chart(city_avg_pm25)
        .mark_bar()
        .encode(
            x=alt.X("city_name:N", sort="-y", title="City"),
            y=alt.Y("pm2_5:Q", title="Average PM2.5 (ug/m3)"),
            tooltip=["city_name", alt.Tooltip("pm2_5:Q", format=".2f")],
        )
    )
    st.altair_chart(q1_chart, width="stretch")

with col2:
    st.subheader("Q2. How does PM2.5 change by hour of day (IST)?")
    hourly_pattern = (
        hourly_df.groupby(["hour_of_day_ist", "city_name"], as_index=False)["pm2_5"].mean()
    )
    q2_chart = (
        alt.Chart(hourly_pattern)
        .mark_line(point=True)
        .encode(
            x=alt.X("hour_of_day_ist:O", title="Hour of Day (IST)"),
            y=alt.Y("pm2_5:Q", title="Average PM2.5 (ug/m3)"),
            color=alt.Color("city_name:N", title="City"),
            tooltip=["city_name", "hour_of_day_ist", alt.Tooltip("pm2_5:Q", format=".2f")],
        )
    )
    st.altair_chart(q2_chart, width="stretch")

col3, col4 = st.columns(2)

with col3:
    st.subheader("Q3. How many hours per city were above AQI 100?")
    hours_by_city = (
        daily_df.groupby("city_name", as_index=False)["hours_above_100"]
        .sum()
        .sort_values("hours_above_100", ascending=False)
    )
    q3_chart = (
        alt.Chart(hours_by_city)
        .mark_bar()
        .encode(
            x=alt.X("city_name:N", sort="-y", title="City"),
            y=alt.Y("hours_above_100:Q", title="Hours with US AQI > 100"),
            tooltip=["city_name", "hours_above_100"],
        )
    )
    st.altair_chart(q3_chart, width="stretch")

with col4:
    st.subheader("Q4. What is the daily PM2.5 trend per city?")
    daily_df_plot = daily_df.copy()
    daily_df_plot["observed_date_ist"] = pd.to_datetime(daily_df_plot["observed_date_ist"])
    q4_chart = (
        alt.Chart(daily_df_plot)
        .mark_line(point=True)
        .encode(
            x=alt.X("observed_date_ist:T", title="Date (IST)"),
            y=alt.Y("avg_pm2_5:Q", title="Daily Avg PM2.5 (ug/m3)"),
            color=alt.Color("city_name:N", title="City"),
            tooltip=[
                "city_name",
                alt.Tooltip("observed_date_ist:T", title="Date"),
                alt.Tooltip("avg_pm2_5:Q", format=".2f"),
            ],
        )
    )
    st.altair_chart(q4_chart, width="stretch")

st.subheader("Q5. Is PM2.5 higher on weekdays or weekends?")
weekend_df = (
    hourly_df.assign(day_type=hourly_df["is_weekend"].map({True: "Weekend", False: "Weekday"}))
    .groupby(["city_name", "day_type"], as_index=False)["pm2_5"]
    .mean()
)
q5_chart = (
    alt.Chart(weekend_df)
    .mark_bar()
    .encode(
        x=alt.X("city_name:N", title="City"),
        xOffset="day_type:N",
        y=alt.Y("pm2_5:Q", title="Average PM2.5 (ug/m3)"),
        color=alt.Color("day_type:N", title="Day Type"),
        tooltip=["city_name", "day_type", alt.Tooltip("pm2_5:Q", format=".2f")],
    )
)
st.altair_chart(q5_chart, width="stretch")

st.divider()
st.caption(
    "Data: Open-Meteo.com, CAMS ENSEMBLE data provider. Model-based values; they can differ from ground-sensor sites."
)
