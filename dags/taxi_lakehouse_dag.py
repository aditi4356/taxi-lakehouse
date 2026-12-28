"""Step 5: Airflow DAG for monthly NYC Taxi Lakehouse orchestration & safe backfills."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT_ROOT = os.environ.get("TAXI_LAKEHOUSE_HOME", "/opt/taxi-lakehouse")
PYTHON_BIN = os.environ.get("TAXI_PYTHON_BIN", "python")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="taxi_lakehouse_monthly",
    description=(
        "Monthly batch pipeline: Raw Parquet -> Bronze Iceberg -> Silver Iceberg -> Gold dbt"
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 11, 1),
    schedule="@monthly",
    catchup=False,
    max_active_runs=1,
    params={
        "month": Param(
            default="",
            type="string",
            description="Optional YYYY-MM override; defaults to logical_date",
        )
    },
    tags=["lakehouse", "pyspark", "iceberg", "dbt"],
) as dag:
    month_expr = "{{ params.get('month') or logical_date.strftime('%Y-%m') }}"

    ensure_raw_data = BashOperator(
        task_id="ensure_raw_data",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} scripts/download_data.py --months {month_expr}"
        ),
    )

    bronze_ingest = BashOperator(
        task_id="bronze_ingest",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -m taxi_lakehouse.bronze --months {month_expr}"
        ),
    )

    silver_transform = BashOperator(
        task_id="silver_transform",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -m taxi_lakehouse.silver --months {month_expr}"
        ),
    )

    gold_dbt_run = BashOperator(
        task_id="gold_dbt_run",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -m taxi_lakehouse.gold --action run"
        ),
    )

    gold_dbt_test = BashOperator(
        task_id="gold_dbt_test",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -m taxi_lakehouse.gold --action test"
        ),
    )

    ensure_raw_data >> bronze_ingest >> silver_transform >> gold_dbt_run >> gold_dbt_test
