FROM apache/airflow:3.4.0

USER root
RUN mkdir -p /opt/dbt_venv && chown -R airflow:0 /opt/dbt_venv

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
    && python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir 'dbt-core<2' dbt-postgres
