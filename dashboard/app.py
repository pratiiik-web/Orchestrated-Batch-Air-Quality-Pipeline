import os
from urllib.parse import quote_plus

import altair as alt
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="India Air Quality Dashboard", layout="wide")


def get_engine():
    host = os.environ.get("WAREHOUSE_HOST", "warehouse")
    port = os.environ.get("WAREHOUSE_PORT", "5432")
    dbname = os.environ.get("WAREHOUSE_DB", "aq")
    user = os.environ["WAREHOUSE_USER"]
    password = quote_plus(os.environ["WAREHOUSE_PASSWORD"])
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}")


@st.cache_data(ttl=300)
def load_metadata() -> dict:
    engine = get_engine()
    with engine.connect() as conn:
        pub_row = conn.execute(
            text("SELECT published_at AT TIME ZONE 'Asia/Kolkata' FROM ops.publish_log ORDER BY published_at DESC LIMIT 1")
        ).fetchone()
        obs_row = conn.execute(
            text("SELECT MAX(observed_at_utc) AT TIME ZONE 'Asia/Kolkata' FROM analytics.fct_air_quality_hourly")
        ).fetchone()
        cities_df = pd.read_sql(
            text("SELECT city_id, city_name, state FROM analytics.dim_city ORDER BY city_id"),
            conn,
        )
        date_row = conn.execute(
            text("SELECT MIN(observed_date_ist), MAX(observed_date_ist) FROM analytics.mart_daily_city_aqi")
        ).fetchone()

    return {
        "published_at_ist": pub_row[0] if pub_row else None,
        "latest_observed_ist": obs_row[0] if obs_row else None,
        "cities": cities_df,
        "min_date": date_row[0] if date_row else None,
        "max_date": date_row[1] if date_row else None,
    }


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


st.title("India Air Quality Pipeline Dashboard")

try:
    meta = load_metadata()
except Exception as exc:
    st.error(f"Could not read published analytics data: {exc}")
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
with st.sidebar:
    st.header("Filters")
    selected_cities = st.multiselect("Cities", options=all_cities, default=all_cities)
    date_range = st.date_input(
        "Date range (IST)",
        value=(meta["min_date"], meta["max_date"]),
        min_value=meta["min_date"],
        max_value=meta["max_date"],
    )

if not selected_cities:
    st.warning("Select at least one city in the sidebar.")
    st.stop()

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
    st.error(f"Failed to load dashboard metrics: {exc}")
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
k2.metric(f"Latest daily avg PM2.5 ({latest_date})", f"{latest_daily_avg:.1f} ug/m3")
k3.metric("Worst city (avg PM2.5)", worst_city_row["city_name"], f"{worst_city_row['pm2_5']:.1f} ug/m3")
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
    st.altair_chart(q3_chart, width="stretch") ## hah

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
    "Data: Open-Meteo.com, CAMS ENSEMBLE data provider. Values are model estimates, not ground-sensor readings."
)
