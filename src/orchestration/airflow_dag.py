"""
Airflow DAG for the Modern Lakehouse Pipeline.

This DAG orchestrates the ELT flow as discrete tasks:
  extract -> load_bronze -> load_silver -> dbt_seed -> dbt_run -> dbt_test

How to use:
  - Copy this file into your Airflow DAGs folder (or mount the repo into the Airflow container).
  - Set environment variables (or an Airflow Connection/Variables) for the pipeline config.
  - Ensure the project dependencies + dbt-duckdb are installed in the Airflow environment.

The DAG uses BashOperator for transparency and portability. In production you would
typically use dedicated operators (e.g., Cosmos for dbt, or KubernetesPodOperator).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# Adjust this to the location where the project is deployed in your Airflow environment.
PROJECT_DIR = "{{ var.value.get('lakehouse_project_dir', '/opt/airflow/modern-lakehouse-pipeline') }}"
VENV_PY = f"{PROJECT_DIR}/.venv/bin/python"
DBT = f"{PROJECT_DIR}/.venv/bin/dbt"
DBT_DIR = f"{PROJECT_DIR}/dbt_project"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="modern_lakehouse_nyc_taxi",
    description="Batch ELT: NYC Taxi -> Bronze/Silver/Gold (DuckDB + dbt) with data quality tests",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "dbt", "nyc-taxi", "batch"],
) as dag:

    extract = BashOperator(
        task_id="extract_raw",
        bash_command=f"cd {PROJECT_DIR} && {VENV_PY} -m src.extract.nyc_taxi",
    )

    load_bronze = BashOperator(
        task_id="load_bronze",
        bash_command=f"cd {PROJECT_DIR} && {VENV_PY} -m src.load.bronze",
    )

    load_silver = BashOperator(
        task_id="load_silver",
        bash_command=f"cd {PROJECT_DIR} && {VENV_PY} -m src.load.silver",
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=f"cd {DBT_DIR} && {DBT} seed --profiles-dir .",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && {DBT} run --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && {DBT} test --profiles-dir .",
    )

    extract >> load_bronze >> load_silver >> dbt_seed >> dbt_run >> dbt_test
