# Design Decisions

1. **Upsert instead of append**
   - **Decision**: Load `raw.air_quality_hourly` with `INSERT ... ON CONFLICT (city_id, observed_at) DO UPDATE`.
   - **Alternative**: Plain `INSERT` (append-only) or `DELETE` + `INSERT`.
   - **Reason**: Upserts keyed by `(city_id, observed_at)` make every daily load idempotent—re-running a date updates values in place without creating duplicates or leaving gaps on partial failure.

2. **UTC everywhere (IST only in marts and UI)**
   - **Decision**: Fetch API timestamps in UTC, store `observed_at` as `timestamptz` in UTC, and convert to `Asia/Kolkata` (`observed_date_ist`, `hour_of_day_ist`) only in `fct_air_quality_hourly` and dashboard display strings.
   - **Alternative**: Fetch and store local IST timestamps everywhere.
   - **Reason**: Airflow runs on UTC intervals (`data_interval_start`), and UTC avoids daylight-saving or offset ambiguity while still supporting IST-aligned business questions in the marts.

3. **Publish by schema swap**
   - **Decision**: dbt builds and tests into `analytics_candidate`; `publish` atomically swaps `analytics` and `analytics_candidate` in one PostgreSQL transaction (`ALTER SCHEMA ... RENAME TO ...`).
   - **Alternative**: Write models directly into `analytics` or copy tables one by one.
   - **Reason**: Readers (`dashboard/app.py`) never see half-built or untested tables; if any gate fails, `analytics` remains untouched with the previous good snapshot.

4. **Retries only on extract/network tasks**
   - **Decision**: Configure retries on `check_source` (2 retries) and `extract` (3 retries with exponential backoff), and `retries=0` on `validate_extract`, `load_raw`, `reconcile_raw`, dbt tasks, `anomaly_check`, and `publish`.
   - **Alternative**: Apply uniform retries across all tasks.
   - **Reason**: Transient network glitches can succeed on retry, whereas retrying deterministic validation, reconciliation, or dbt test failures wastes time and cannot fix bad data.

5. **dbt in its own virtualenv (`/opt/dbt_venv`)**
   - **Decision**: Install `'dbt-core<2'` and `dbt-postgres` in `/opt/dbt_venv` inside the Airflow image, invoked via `BashOperator`.
   - **Alternative**: Install `dbt-core` directly into Airflow's global Python environment.
   - **Reason**: Airflow and dbt have strict, frequently conflicting transitive dependencies (e.g., protobuf, click, packaging); isolating dbt prevents dependency breakage and avoids pulling incompatible `dbt 2.0` pre-releases.

6. **`depends_on_past` on `load_raw` and `publish`**
   - **Decision**: Set `depends_on_past=True` on `load_raw` and `publish` along with `max_active_runs=1`.
   - **Alternative**: Allow daily runs to load and publish independently out of order.
   - **Reason**: Ensures days are committed and published in chronological order so a failed day halts subsequent publishes instead of silently leaving a date gap (which `fct_no_missing_days` also enforces).

7. **Full rebuild of marts**
   - **Decision**: Materialize `dim_city`, `fct_air_quality_hourly`, and `mart_daily_city_aqi` as full tables on every run.
   - **Alternative**: Incremental models with merge/delete-insert logic.
   - **Reason**: At 144 rows/day (~4,320 rows/month), a full rebuild takes under a second, eliminates incremental state drift, and guarantees that `analytics_candidate` is always a complete, self-consistent snapshot ready for schema swap.

8. **Fail closed on validation**
   - **Decision**: Raise exceptions immediately on any contract, validation, reconciliation, freshness, dbt test, or anomaly failure—never catch and suppress errors or use `all_done` trigger rules.
   - **Alternative**: Log warnings and continue or skip bad cities/hours.
   - **Reason**: Protecting dashboard trustworthiness requires stopping the pipeline at the first failed gate so unverified data can never reach `analytics`.
