# Orchestrated Batch Air Quality Pipeline

**Live Dashboard:** https://orchestrated-batch-air-quality-pipeline-k6xzukpyieexn4nbmkczrh.streamlit.app/

An idempotent, fail-closed batch data engineering pipeline that ingests hourly air quality data for six Indian cities (`Pune`, `Mumbai`, `Delhi`, `Bengaluru`, `Chennai`, `Kolkata`) from the Open-Meteo Air Quality API (Copernicus CAMS ENSEMBLE model data), validates and loads it into PostgreSQL (local Docker or Neon Cloud), transforms and tests it into a star schema with dbt Core, atomically publishes verified marts via Apache Airflow, and serves a live read-only Streamlit dashboard.

## Architecture

```mermaid
flowchart LR
    API["Open-Meteo Air Quality API"] --> G1["1. check_source (Gate)"]
    G1 --> E["2. extract (JSON landing)"]
    E --> G2["3. validate_extract (Gate)"]
    G2 --> L["4. load_raw (PostgreSQL upsert)"]
    L --> G3["5. reconcile_raw (Gate)"]
    G3 --> G4["6. dbt_source_freshness (Gate)"]
    G4 --> G5["7. dbt_build: staging + marts + tests (Gate)"]
    G5 --> G6["8. anomaly_check (Gate)"]
    G6 --> P["9. publish (Atomic schema swap)"]
    P --> DB["PostgreSQL / Neon (analytics schema)"]
    DB --> CloudUI["Streamlit Community Cloud (dashboard_reader)"]
    DB --> LocalUI["Local Streamlit (:8501)"]
```

- **Orchestration & Ingestion:** Apache Airflow (`CeleryExecutor`) runs `aq_daily_pipeline` with 9 tasks, 6 sequential quality gates, and IPv4-pinned TLS connections for managed cloud warehouses.
- **Warehouse & Publishing:** Raw hourly rows land in `raw.air_quality_hourly`. dbt builds views in `staging` and candidate tables in `analytics_candidate`. Only after every gate passes does `publish` atomically swap `analytics_candidate` into `analytics` and log the release in `ops.publish_log`.
- **Cloud Visualization:** The public dashboard on Streamlit Community Cloud connects read-only over TLS (`sslmode=require`) to **Neon PostgreSQL** as the least-privilege `dashboard_reader` role (`SELECT` on `analytics`, `analytics_candidate`—since the two schemas swap names on `publish`—and `ops.publish_log` only).

## Technology Stack

- **Orchestration & Ingestion:** Python 3.13, Apache Airflow `3.4.0` (`CeleryExecutor`, `PostgresHook`, `BashOperator`), `requests`, Open-Meteo Air Quality API
- **Warehouse:** PostgreSQL 16 (local Docker `warehouse` or managed **Neon PostgreSQL** over TLS)
- **Transformations & Data Quality:** dbt Core `1.12.7` + `dbt-postgres 1.11.0` (isolated in `/opt/dbt_venv`)
- **Dashboard:** Streamlit, Pandas, SQLAlchemy, `psycopg2-binary`, Altair
- **Infrastructure & Testing:** Docker, Docker Compose, `pytest`

## Folder Layout

```text
aq-pipeline/
  docker-compose.yaml            # Airflow 3.4.0 stack, Redis, local warehouse, dashboard
  Dockerfile                     # Airflow image + /opt/dbt_venv (dbt-core + dbt-postgres)
  requirements.txt               # Python dependencies for Airflow tasks and unit tests
  .env.example                   # Environment template for local Docker and Neon warehouse
  .streamlit/
    secrets.toml.example         # Streamlit Secrets template for cloud deployment
  dags/
    aq_daily_pipeline.py         # 9-task daily DAG with 6 fail-closed gates
  include/aq/
    db.py                        # Shared PostgresHook helper with IPv4 hostaddr + timeout
    extract.py                   # API contract check and landing JSON extraction
    validate.py                  # Multi-error landing file validation
    load.py                      # Transactional upsert into raw + row reconciliation
    publish.py                   # Anomaly check + atomic schema swap publish
  sql/
    init_warehouse.sql           # Schemas (raw, staging, analytics_candidate, analytics, ops) & tables
    setup_readonly_role.sql      # Least-privilege dashboard_reader role for public dashboard
  dbt/
    dbt_project.yml
    profiles.yml                 # Parameterized env_var() connection with TLS + connect_timeout
    seeds/cities.csv             # 6 monitored Indian cities
    macros/generate_schema_name.sql
    models/sources.yml
    models/staging/stg_air_quality_hourly.sql
    models/marts/                # dim_city, fct_air_quality_hourly, mart_daily_city_aqi, schema.yml
    tests/                       # Singular tests (missing days, complete days, ranges, break_switch)
  dashboard/
    app.py                       # Read-only Streamlit dashboard (Secrets + env fallback, IPv4 TLS)
    Dockerfile
    requirements.txt
  tests/                         # pytest unit tests (db, extract, validate, load, publish)
  scripts/
    failure_demo.md              # Live 5-minute failure demonstration runbook
  docs/
    design_decisions.md          # Architectural decision records
```

## Quality Gates

Every run of `aq_daily_pipeline` passes through six sequential gates before `publish` exposes new tables in `analytics`:

1. **`check_source`**: Queries Open-Meteo for the first city and verifies `hourly.time` and all 7 pollutant/AQI variables exist.
2. **`validate_extract`**: Validates JSON parsing, exact 24 UTC hours for the target date, matching array lengths, `<= 3` nulls per variable, and plausible value ranges (`pm10`/`pm2_5` in `[0, 1000]`, `us_aqi` in `[0, 500]`, gases `>= 0`).
3. **`reconcile_raw`**: Confirms `raw.air_quality_hourly` count for the UTC day matches `len(cities) * 24` and the landing JSON counts.
4. **`dbt_source_freshness`**: Enforces freshness on `raw.air_quality_hourly.loaded_at` (warn at 36h, error at 48h).
5. **`dbt_build`**: Runs staging/mart models and 11 dbt tests (`not_null`, `unique`, `relationships`, `accepted_values`, `fct_no_duplicate_hours`, `fct_value_ranges`, `fct_no_missing_days`, `fct_complete_days`, and `break_switch`).
6. **`anomaly_check`**: Blocks publish if candidate `fct_air_quality_hourly` has fewer rows or an older max `observed_at_utc` than the currently published `analytics` schema.

## Dashboard Overview

The dashboard ([live link](https://orchestrated-batch-air-quality-pipeline-k6xzukpyieexn4nbmkczrh.streamlit.app/) or `http://localhost:8501` locally) reads only published `analytics` tables and `ops.publish_log`. All timestamps are converted from UTC to IST, and current metrics filter `observed_at_utc <= now()` so future forecast hours are never displayed as current readings.

- **Multi-city overview (2+ cities):** **Cities at a glance** card grid sorted worst current US AQI first, showing AQI badge, category, PM2.5, and latest observation time.
- **Single-city detail (1 city):**
  - **Hero card:** Current US AQI, coloured band badge, PM2.5, PM10, `Last updated <time> IST`, and pollutant tiles (`CO`, `NO2`, `SO2`, `O3`).
  - **Scale meter:** 6-band horizontal US AQI meter (`0`, `50`, `100`, `150`, `200`, `300`, `301+`) with current AQI marker.
  - **Last 24 Hours chart:** Band-coloured hourly US AQI bars up to `now` with 24h min/max badges.
  - **Monthly AQI Calendar:** Sun–Sat IST calendar grid showing daily mean US AQI (`"--"` for missing or future dates).
- **Business-Question Analytics (`Q1`–`Q5`):** Filtered by the sidebar date range (defaulting to the last 7 days): worst average PM2.5 by city (`Q1`), hourly PM2.5 pattern in IST (`Q2`), hours above US AQI 100 (`Q3`), daily PM2.5 trend (`Q4`), and weekday vs. weekend PM2.5 comparison (`Q5`).

The dashboard shows simplified band names (`Poor`, `Severe`) for the same US AQI thresholds that dbt labels `"Unhealthy for Sensitive Groups"` and `"Very Unhealthy"`.

### US AQI Band Table

| US AQI Range | Category | Colour |
|---|---|---|
| `0–50` | Good | Green (`#16A34A`) |
| `51–100` | Moderate | Yellow (`#EAB308`) |
| `101–150` | Poor | Orange (`#F97316`) |
| `151–200` | Unhealthy | Red (`#EF4444`) |
| `201–300` | Severe | Purple (`#9333EA`) |
| `301+` | Hazardous | Maroon (`#7F1D1D`) |

## Quickstart (Local Docker Compose)

1. Create your local environment file from `.env.example` (set `FERNET_KEY` and warehouse settings):
   ```powershell
   Copy-Item .env.example .env
   ```
   For a purely local Docker Postgres warehouse, set:
   ```dotenv
   WAREHOUSE_HOST=warehouse
   WAREHOUSE_PORT=5432
   WAREHOUSE_DB=aq
   WAREHOUSE_USER=aq_user
   WAREHOUSE_PASSWORD=replace-with-password
   WAREHOUSE_SSLMODE=prefer
   ```
2. Build the Airflow, dbt, and dashboard images:
   ```powershell
   docker compose build
   ```
3. Initialize Airflow metadata and the default admin user (`airflow` / `airflow`):
   ```powershell
   docker compose up airflow-init
   ```
4. Start the full stack:
   ```powershell
   docker compose up -d
   ```
5. Run the pipeline for a UTC date (or trigger `aq_daily_pipeline` in Airflow at `http://localhost:8080`):
   ```powershell
   docker compose exec airflow-scheduler airflow dags test aq_daily_pipeline 2026-12-03
   ```
   - Airflow UI: `http://localhost:8080`
   - Airflow UI on port 8080 uses default local credentials; do not expose it publicly.
   - Local Dashboard: `http://localhost:8501`

## Cloud Deployment (Neon PostgreSQL + Streamlit Community Cloud)

### 1. Prepare Neon PostgreSQL

1. Create a PostgreSQL 16 project in Neon and open the **Neon SQL Editor**.
2. Execute [sql/init_warehouse.sql](sql/init_warehouse.sql) to create schemas (`raw`, `staging`, `analytics`, `analytics_candidate`, `ops`) and base tables.
3. Update the placeholder password in [sql/setup_readonly_role.sql](sql/setup_readonly_role.sql) and execute it to provision `dashboard_reader` with `SELECT` on `analytics`, `analytics_candidate`, and `ops.publish_log` only (including `ALTER DEFAULT PRIVILEGES` so permissions survive schema swaps).
4. Point `.env` to your Neon owner credentials (`WAREHOUSE_HOST`, `WAREHOUSE_PORT=5432`, `WAREHOUSE_DB=neondb`, `WAREHOUSE_USER`, `WAREHOUSE_PASSWORD`, `WAREHOUSE_SSLMODE=require`), run `docker compose up -d`, and run/trigger `aq_daily_pipeline` to populate Neon.

### 2. Deploy on Streamlit Community Cloud

1. Open [share.streamlit.io](https://share.streamlit.io) and create an app:
   - **Repository:** `pratiiik-web/Orchestrated-Batch-Air-Quality-Pipeline`
   - **Branch:** `master`
   - **Main file path:** `dashboard/app.py` (uses `dashboard/requirements.txt`)
2. Under **Settings → Secrets**, configure `[database]` using your `dashboard_reader` credentials (see [.streamlit/secrets.toml.example](.streamlit/secrets.toml.example)):
   ```toml
   [database]
   WAREHOUSE_HOST = "your-neon-host.aws.neon.tech"
   WAREHOUSE_PORT = "5432"
   WAREHOUSE_DB = "neondb"
   WAREHOUSE_USER = "dashboard_reader"
   WAREHOUSE_PASSWORD = "your-readonly-password"
   WAREHOUSE_SSLMODE = "require"
   ```

**Live Deployed App:** https://orchestrated-batch-air-quality-pipeline-k6xzukpyieexn4nbmkczrh.streamlit.app/

## Running Tests & Manual dbt Commands

- **Python unit tests (`pytest`):**
  ```powershell
  docker compose exec airflow-worker python -m pytest /opt/airflow/tests -q
  ```
- **DAG import validation:**
  ```powershell
  docker compose exec airflow-scheduler airflow dags list-import-errors
  ```
- **Manual dbt commands:**
  ```powershell
  docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt debug --project-dir . --profiles-dir ."
  docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt source freshness --project-dir . --profiles-dir ."
  docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt build --project-dir . --profiles-dir ."
  ```
- **dbt break-switch proof (must fail and skip `mart_daily_city_aqi`):**
  ```powershell
  docker compose exec -e DBT_BREAK_TEST=yes airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt build --project-dir . --profiles-dir ."
  ```

## Troubleshooting

- **`Missing database configuration` on Streamlit Cloud:** Ensure `[database]` is present in **App settings → Secrets**, save changes, and reboot the app.
- **`Database query failed (OperationalError)` on Streamlit Cloud:** Check **Manage app** logs for the sanitized Postgres error. If `password authentication failed for user 'dashboard_reader'` appears, run `ALTER ROLE dashboard_reader WITH PASSWORD '<your-password>';` in Neon SQL Editor to match Secrets.
- **Dashboard shows "No published data found":** Run [sql/init_warehouse.sql](sql/init_warehouse.sql) and complete at least one full `aq_daily_pipeline` run through `publish`.
- **Date gap failure (`fct_no_missing_days`):** Ensure `raw.air_quality_hourly` contains contiguous UTC days from the earliest loaded date before unpausing scheduled daily runs.
- **Blocked `load_raw` / `publish` runs (`depends_on_past`):** With `depends_on_past`, a failed day blocks later `load_raw` and `publish` runs—fix the cause, then clear the failed task in the Airflow UI.

## Known Limits

- **Daily batch only:** Processes one UTC day per run (`@daily`); not a streaming pipeline.
- **Model data, not ground sensors:** Values come from Copernicus CAMS atmospheric model data via Open-Meteo (`Data: Open-Meteo.com, CAMS ENSEMBLE data provider`).
- **Scope:** Sized for 6 Indian cities (`144` hourly rows/day) to demonstrate production batch orchestration, quality gates, and atomic publishing.
