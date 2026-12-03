import datetime as dt

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, get_current_context, task

from aq.extract import check_source as run_check_source
from aq.extract import extract_day as run_extract_day
from aq.extract import load_cities
from aq.load import load_raw as run_load_raw
from aq.load import reconcile_raw as run_reconcile_raw
from aq.publish import anomaly_check as run_anomaly_check
from aq.publish import publish as run_publish
from aq.validate import validate_day as run_validate_day

CITIES_PATH = "/opt/airflow/dbt/seeds/cities.csv"
LANDING_DIR = "/opt/airflow/data/landing"
WAREHOUSE_CONN_ID = "warehouse"
DBT_CMD_BASE = "/opt/dbt_venv/bin/dbt {subcommand} --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"


def _interval_utc_date() -> dt.date:
    ctx = get_current_context()

    interval_start = (
        ctx.get("data_interval_start")
        or ctx.get("logical_date")
        or ctx["dag_run"].run_after
    )

    return interval_start.astimezone(dt.timezone.utc).date()

@dag(
    dag_id="aq_daily_pipeline",
    schedule="@daily",
    start_date=dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=dt.timedelta(hours=2),
    tags=["aq"],
)
def aq_daily_pipeline():
    @task(retries=2)
    def check_source():
        run_check_source(cities_path=CITIES_PATH)

    @task(
        retries=3,
        retry_delay=dt.timedelta(minutes=5),
        retry_exponential_backoff=True,
    )
    def extract():
        day = _interval_utc_date()
        cities = load_cities(CITIES_PATH)
        run_extract_day(cities=cities, day=day, out_dir=LANDING_DIR)

    @task(retries=0)
    def validate_extract():
        day = _interval_utc_date()
        cities = load_cities(CITIES_PATH)
        run_validate_day(landing_dir=LANDING_DIR, cities=cities, day=day)

    @task(retries=2, retry_delay=dt.timedelta(seconds=30))
    def load_raw():
        ctx = get_current_context()
        day = _interval_utc_date()
        cities = load_cities(CITIES_PATH)
        run_load_raw(
            conn_id=WAREHOUSE_CONN_ID,
            landing_dir=LANDING_DIR,
            cities=cities,
            day=day,
            run_id=ctx["run_id"],
        )

    @task(retries=2, retry_delay=dt.timedelta(seconds=30))
    def reconcile_raw():
        day = _interval_utc_date()
        cities = load_cities(CITIES_PATH)
        run_reconcile_raw(
            conn_id=WAREHOUSE_CONN_ID,
            landing_dir=LANDING_DIR,
            cities=cities,
            day=day,
        )

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=DBT_CMD_BASE.format(subcommand="source freshness"),
        retries=2,
        retry_delay=dt.timedelta(seconds=30),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=DBT_CMD_BASE.format(subcommand="build"),
        retries=2,
        retry_delay=dt.timedelta(seconds=20),
    )

    @task(retries=0)
    def anomaly_check():
        run_anomaly_check(conn_id=WAREHOUSE_CONN_ID)

    @task(retries=2, retry_delay=dt.timedelta(seconds=20))
    def publish():
        ctx = get_current_context()
        run_publish(conn_id=WAREHOUSE_CONN_ID, run_id=ctx["run_id"])

    (
        check_source()
        >> extract()
        >> validate_extract()
        >> load_raw()
        >> reconcile_raw()
        >> dbt_source_freshness
        >> dbt_build
        >> anomaly_check()
        >> publish()
    )


aq_daily_pipeline()
