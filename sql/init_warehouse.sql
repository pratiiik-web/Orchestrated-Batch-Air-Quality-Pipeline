CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS analytics_candidate;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS raw.air_quality_hourly (
    city_id int NOT NULL,
    observed_at timestamptz NOT NULL,
    pm10 numeric,
    pm2_5 numeric,
    carbon_monoxide numeric,
    nitrogen_dioxide numeric,
    sulphur_dioxide numeric,
    ozone numeric,
    us_aqi numeric,
    loaded_at timestamptz DEFAULT now(),
    run_id text,
    PRIMARY KEY (city_id, observed_at)
);

CREATE TABLE IF NOT EXISTS ops.load_log (
    run_id text,
    interval_start timestamptz,
    interval_end timestamptz,
    rows_loaded int,
    status text,
    logged_at timestamptz DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.publish_log (
    run_id text,
    published_at timestamptz DEFAULT now(),
    fct_rows int
);
