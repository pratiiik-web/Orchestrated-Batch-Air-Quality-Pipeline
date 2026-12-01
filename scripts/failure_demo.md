# Failure Demo Runbook (5-Minute Live Proof)

Run these three demonstrations in order to prove fail-closed quality gates, zero-downtime publishing protection, and idempotent loads.

> Before starting, ensure the stack is up and at least one day (for example `2026-11-29`) has already been published.

---

## Demo (a): Bad API host stops ingestion with retries, then recovers

1. Edit `.env` and change `AQ_API_URL` to a non-existent host:
   ```text
   AQ_API_URL=https://invalid.open-meteo.invalid/v1/air-quality
   ```
2. Recreate the Airflow containers so they pick up the updated `.env`:
   ```bash
   docker compose up -d
   ```
3. Run the `extract` task for a date (or run the DAG) and observe it fail clearly instead of writing bad or empty files:
   ```bash
   docker compose exec airflow-scheduler airflow tasks test aq_daily_pipeline extract 2026-11-30
   ```
   Expected: `ExtractError` referencing the failed host (`invalid.open-meteo.invalid`). In a live scheduled/UI run, Airflow retries `check_source` (2 retries) and `extract` (3 retries with exponential backoff) before marking the task `failed` and stopping downstream tasks (`upstream_failed`).
4. Restore `AQ_API_URL` in `.env`:
   ```text
   AQ_API_URL=https://air-quality-api.open-meteo.com/v1/air-quality
   ```
5. Recreate containers and re-run (in the UI, click the failed task -> **Clear task**; or via CLI):
   ```bash
   docker compose up -d
   docker compose exec airflow-scheduler airflow dags test aq_daily_pipeline 2026-11-30
   ```
   Expected: All 9 tasks succeed.

---

## Demo (b): Failed dbt test blocks publish and leaves dashboard unchanged

1. Record the current published row count and latest `published_at`:
   ```bash
   docker compose exec warehouse psql -U aq_user -d aq -c "SELECT count(*) AS published_fct_rows FROM analytics.fct_air_quality_hourly"
   docker compose exec warehouse psql -U aq_user -d aq -c "SELECT run_id, published_at, fct_rows FROM ops.publish_log ORDER BY published_at DESC LIMIT 3"
   ```
2. Edit `.env` to enable the deliberate dbt test failure switch:
   ```text
   DBT_BREAK_TEST=yes
   ```
3. Recreate containers:
   ```bash
   docker compose up -d
   ```
4. Run `dbt_build` (or a full `airflow dags test` run):
   ```bash
   docker compose exec airflow-scheduler airflow dags test aq_daily_pipeline 2026-11-30
   ```
   Expected: `dbt_build` fails on `tests/break_switch.sql` (`Got 1 result, configured to fail if != 0`), skips `mart_daily_city_aqi`, and exits non-zero. Neither `anomaly_check` nor `publish` runs.
5. Confirm `analytics.fct_air_quality_hourly` and `ops.publish_log` are completely unchanged (matching step 1), and the Streamlit dashboard at `http://localhost:8501` still shows the last good published data.
6. Turn off the break switch in `.env`:
   ```text
   DBT_BREAK_TEST=no
   ```
7. Recreate containers, clear the failed task in the Airflow UI (or re-run via CLI), and verify `publish` succeeds:
   ```bash
   docker compose up -d
   docker compose exec airflow-scheduler airflow dags test aq_daily_pipeline 2026-11-30
   docker compose exec warehouse psql -U aq_user -d aq -c "SELECT run_id, published_at, fct_rows FROM ops.publish_log ORDER BY published_at DESC LIMIT 3"
   ```
   Expected: A new row appears in `ops.publish_log`.

---

## Demo (c): Idempotent raw load (re-running the same day creates zero duplicates)

1. Check the current row count in `raw.air_quality_hourly` for `2026-11-30` and total rows:
   ```bash
   docker compose exec warehouse psql -U aq_user -d aq -c "SELECT count(*) AS total_rows, count(*) FILTER (WHERE observed_at >= '2026-11-30' AND observed_at < '2026-12-01') AS day_rows FROM raw.air_quality_hourly"
   ```
2. Re-run `load_raw` for `2026-11-30`:
   ```bash
   docker compose exec airflow-scheduler airflow tasks test aq_daily_pipeline load_raw 2026-11-30
   ```
3. Query the row counts again:
   ```bash
   docker compose exec warehouse psql -U aq_user -d aq -c "SELECT count(*) AS total_rows, count(*) FILTER (WHERE observed_at >= '2026-11-30' AND observed_at < '2026-12-01') AS day_rows FROM raw.air_quality_hourly"
   ```
   Expected: `day_rows` stays `144` and `total_rows` is identical before and after the re-run, because `load_raw` uses `INSERT ... ON CONFLICT (city_id, observed_at) DO UPDATE`.
