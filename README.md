# Orchestrated Batch Air Quality Pipeline

An idempotent, fail-closed batch data engineering pipeline that ingests hourly air quality forecasts/model estimates for six Indian cities (`Pune`, `Mumbai`, `Delhi`, `Bengaluru`, `Chennai`, `Kolkata`) from the Open-Meteo Air Quality API, validates and loads them into PostgreSQL, transforms and tests them into a star schema using dbt Core, and atomically publishes verified data to a Streamlit dashboard via Apache Airflow.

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
    P --> DB["analytics schema"]
    DB --> UI["Streamlit Dashboard (:8501)"]
```

## Technology Stack

- **Ingestion & Orchestration**: Python 3.13, Apache Airflow `3.4.0` (`CeleryExecutor`, `PostgresHook`, `BashOperator`), Open-Meteo Air Quality API
- **Storage & Warehouse**: PostgreSQL 16 (local Docker `warehouse` or managed cloud PostgreSQL such as Neon)
- **Transformations & Data Quality**: dbt Core `1.12.7` + `dbt-postgres 1.11.0` (isolated in `/opt/dbt_venv`)
- **Visualization**: Streamlit, Pandas, SQLAlchemy, `psycopg2-binary`, Altair
- **Infrastructure**: Docker & Docker Compose

## Prerequisites

- Docker Desktop (Docker Compose v2.14.0+ and at least 4 GB RAM allocated to Docker)
- Git
- Internet access to `air-quality-api.open-meteo.com` (no API key required)

## Run It in 5 Commands

1. Configure local environment variables:
   ```bash
   cp .env.example .env
   ```
   *(Edit `.env` to set a Fernet key and `WAREHOUSE_PASSWORD` if desired.)*
2. Build the custom Airflow + dbt + dashboard images:
   ```bash
   docker compose build
   ```
3. Initialize Airflow metadata database and default admin user (`airflow` / `airflow`):
   ```bash
   docker compose up airflow-init
   ```
4. Start Airflow, PostgreSQL warehouse, Redis, and Streamlit dashboard:
   ```bash
   docker compose up -d
   ```
5. Run a daily DAG execution for one UTC date (or enable `aq_daily_pipeline` in Airflow UI at `http://localhost:8080`):
   ```bash
   docker compose exec airflow-scheduler airflow dags test aq_daily_pipeline 2026-11-30
   ```
   Open Airflow at `http://localhost:8080` (`airflow` / `airflow`) and the Streamlit dashboard at `http://localhost:8501`.

## Folder Layout

```text
aq-pipeline/
  docker-compose.yaml      # Airflow 3.4.0 services, warehouse Postgres, dashboard
  Dockerfile               # Airflow image + /opt/dbt_venv (dbt-core<2 + dbt-postgres)
  requirements.txt         # requests, pytest for Airflow tasks
  .env.example             # Environment variable template
  dags/
    aq_daily_pipeline.py   # 9-task daily DAG with 6 fail-closed gates
  include/aq/
    extract.py             # API contract check and landing JSON extraction
    validate.py            # Multi-error landing file validation
    load.py                # Transactional upsert into raw + reconciliation
    publish.py             # Anomaly check + atomic schema swap publish
  sql/
    init_warehouse.sql     # Schemas (raw, staging, analytics_candidate, analytics, ops) & tables
    setup_readonly_role.sql # Least-privilege dashboard_reader role for cloud dashboard
  .streamlit/
    secrets.toml.example   # Streamlit Secrets template for cloud deployment
  dbt/
    dbt_project.yml
    profiles.yml
    seeds/cities.csv       # 6 monitored Indian cities
    macros/generate_schema_name.sql
    models/sources.yml
    models/staging/stg_air_quality_hourly.sql
    models/marts/          # dim_city, fct_air_quality_hourly, mart_daily_city_aqi, schema.yml
    tests/                 # Singular tests + break_switch.sql
  dashboard/
    app.py                 # Streamlit dashboard (city detail, overview, calendar, 5-question charts)
    Dockerfile
    requirements.txt
  tests/                   # pytest unit tests for include/aq
  scripts/
    failure_demo.md        # Live 5-minute failure demonstration runbook
  docs/
    design_decisions.md    # Architectural decision records
```

## Quality Gates

Every DAG run passes through six sequential gates before `publish` swaps `analytics_candidate` into `analytics`:

1. **`check_source`**: Calls Open-Meteo for the first city and verifies `hourly.time` and all 7 expected variables exist.
2. **`validate_extract`**: Checks every city file parses as JSON, has all 24 exact UTC hours of the target date, matching array lengths, at most 3 nulls per variable, and plausible value ranges (`pm10`/`pm2_5` in `[0, 1000]`, `us_aqi` in `[0, 500]`, gases `>= 0`).
3. **`reconcile_raw`**: Verifies `raw.air_quality_hourly` row count for the UTC day equals `len(cities) * 24` and matches landing file counts.
4. **`dbt_source_freshness`**: Fails if `raw.air_quality_hourly.loaded_at` exceeds the freshness threshold (warn 36h, error 48h).
5. **`dbt_build` (generic + singular tests)**: Enforces `not_null`, `unique`, `relationships`, `accepted_values`, no duplicate city-hours, value ranges, no missing IST days, complete middle IST days (`24` hours), and the `DBT_BREAK_TEST` switch.
6. **`anomaly_check`**: Blocks publish if candidate `fct_air_quality_hourly` has fewer rows or an older max `observed_at_utc` than the currently published `analytics` schema.

## Dashboard

The Streamlit dashboard (`http://localhost:8501`, [dashboard/app.py](dashboard/app.py)) is read-only against the published `analytics` schema (plus `ops.publish_log` for the last-published timestamp). All timestamps are displayed in IST, and current readings filter `observed_at_utc <= now()` so future forecast hours are never shown as current.

- **Multi-city view (2+ cities selected)**: Displays a **Cities at a glance** card grid sorted worst current US AQI first, showing current AQI, band label, PM2.5, and observation time.
- **Single-city detail view (1 city selected)**:
  - **Hero card**: Current US AQI, coloured band badge, PM2.5, PM10, `Last updated <time> IST`, and pollutant tiles (`CO`, `NO2`, `SO2`, `O3`).
  - **Scale meter**: 6-band US AQI bar (`0`, `50`, `100`, `150`, `200`, `300`, `301+`) with a marker at the current AQI.
  - **Last 24 Hours chart**: Hourly US AQI bars up to `now` coloured by band, with 24h min/max badges and IST hours.
  - **Monthly AQI Calendar**: Sun–Sat month grid showing each IST day's mean hourly US AQI (`"--"` for missing or future days), month selector (current and previous month), and band legend.
- **Empty selection (0 cities)**: Displays a friendly prompt to select at least one city.
- **5 Business-Question Charts** (filtered by the sidebar date range, defaulting to the last 7 days): worst city average PM2.5 (`Q1`), hourly PM2.5 pattern (`Q2`), hours above AQI 100 (`Q3`), daily PM2.5 trend (`Q4`), and weekday vs. weekend comparison (`Q5`).

### US AQI Band Table

| US AQI Range | Category | Colour |
|---|---|---|
| `0–50` | Good | Green (`#16A34A`) |
| `51–100` | Moderate | Yellow (`#EAB308`) |
| `101–150` | Poor | Orange (`#F97316`) |
| `151–200` | Unhealthy | Red (`#EF4444`) |
| `201–300` | Severe | Purple (`#9333EA`) |
| `301+` | Hazardous | Maroon (`#7F1D1D`) |

## PostgreSQL & dbt Execution

### Local vs. Cloud Warehouse Configuration
Connection settings default to the local Docker `warehouse` service (`WAREHOUSE_HOST=warehouse`, `WAREHOUSE_PORT=5432`, `WAREHOUSE_DB=aq`, `WAREHOUSE_SSLMODE=prefer`), configured via `.env` (for Airflow/dbt/Docker) or `[database]` in Streamlit Secrets.

- Initialize schemas and tables on a fresh database:
  ```bash
  psql "$DATABASE_URL" -f sql/init_warehouse.sql
  ```
- Create the least-privilege read-only role (`dashboard_reader`) for the public dashboard (replace the placeholder password first):
  ```bash
  psql "$DATABASE_URL" -f sql/setup_readonly_role.sql
  ```

### Running dbt Manually
```bash
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt debug --project-dir . --profiles-dir .'
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt source freshness --project-dir . --profiles-dir .'
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt build --project-dir . --profiles-dir .'
```

### Starting Only the Streamlit Dashboard Locally
- Via Docker Compose: `docker compose up -d --build dashboard` (served at `http://localhost:8501`).
- Directly in a local Python virtualenv (with `WAREHOUSE_*` env vars set): `streamlit run dashboard/app.py`.

## Streamlit Community Cloud Deployment

### Cloud Architecture
Streamlit Community Cloud hosts the public read-only dashboard (`dashboard/app.py`) reading from a managed **Neon PostgreSQL** database (`sslmode=require`) using the `dashboard_reader` role. Airflow + dbt write to the same Cloud PostgreSQL database whenever your local Docker stack (or future cloud runner) runs; published data stays available 24/7 in Cloud PostgreSQL even when Airflow is stopped.

### Cloud Database Requirements (Neon Free Tier)
- IPv4-accessible PostgreSQL 16 endpoint with TLS (`sslmode=require`).
- Sufficient storage for batch air quality history (`144` rows/day; ~`<10 MB`/year vs. Neon's `1 GB` free storage limit).
- Run `sql/init_warehouse.sql` once, then `sql/setup_readonly_role.sql` (with a strong password) so `dashboard_reader` has `SELECT` on `analytics` and `ops.publish_log` only.
- To point local Airflow + dbt at Neon, set `WAREHOUSE_HOST`, `WAREHOUSE_PORT=5432`, `WAREHOUSE_DB`, `WAREHOUSE_USER`, `WAREHOUSE_PASSWORD`, and `WAREHOUSE_SSLMODE=require` in `.env`, then run `docker compose up -d` and execute the DAG.

### Deployment Settings & Streamlit Secrets
1. Go to [share.streamlit.io](https://share.streamlit.io) and create a new app:
   - **Repository**: `pratiiik-web/Orchestrated-Batch-Air-Quality-Pipeline`
   - **Branch**: `master`
   - **Main file path**: `dashboard/app.py` (uses `dashboard/requirements.txt`)
2. Under **App settings → Secrets**, paste (see `.streamlit/secrets.toml.example`):
   ```toml
   [database]
   WAREHOUSE_HOST = "your-neon-host.aws.neon.tech"
   WAREHOUSE_PORT = "5432"
   WAREHOUSE_DB = "aq"
   WAREHOUSE_USER = "dashboard_reader"
   WAREHOUSE_PASSWORD = "your-readonly-password"
   WAREHOUSE_SSLMODE = "require"
   ```

## Troubleshooting

- **`Missing database configuration` in Streamlit**: Ensure `[database]` is set in Streamlit Cloud **Secrets** (or `WAREHOUSE_USER` / `WAREHOUSE_PASSWORD` in `.env` locally).
- **SSL or connection error on Cloud Postgres**: Verify `WAREHOUSE_SSLMODE = "require"`, confirm the host is reachable over IPv4, and ensure `dashboard_reader` has `USAGE` on `analytics` and `ops` and `SELECT` on `analytics.*` and `ops.publish_log`.
- **Dashboard shows "No published data found"**: Run `sql/init_warehouse.sql` and complete at least one successful Airflow DAG run (`check_source` through `publish`) against that database.
- **Neon cold-start timeout**: Neon suspends compute after 5 minutes of idle time; `pool_pre_ping=True` and `connect_timeout=10` automatically wake and reconnect on refresh.
- **Date gap failure (`fct_no_missing_days`) during catch-up**: Ensure `raw.air_quality_hourly` has contiguous UTC days from `start_date` before unpausing `aq_daily_pipeline`.

## Running Tests

- **Python unit tests (`pytest`)**:
  ```bash
  docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests -q
  ```
- **dbt models + tests (normal)**:
  ```bash
  docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt build --project-dir . --profiles-dir .'
  ```
- **dbt break-switch proof (must exit non-zero and skip `mart_daily_city_aqi`)**:
  ```bash
  docker compose exec -e DBT_BREAK_TEST=yes airflow-scheduler bash -c 'cd /opt/airflow/dbt && /opt/dbt_venv/bin/dbt build --project-dir . --profiles-dir .'
  ```

## Known Limits

- **Daily batch only**: Processes one UTC day per run (`@daily`); not a streaming pipeline.
- **Model data, not ground sensors**: Values come from Copernicus CAMS atmospheric model data via Open-Meteo (`Data: Open-Meteo.com, CAMS ENSEMBLE data provider`).
- **Single-laptop deployment**: Sized for local Docker Compose demonstration (6 cities, 144 rows/day) rather than distributed cluster scale.
