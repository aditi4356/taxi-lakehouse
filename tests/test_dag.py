"""Validate Airflow DAG structure, task graph, and backfill configuration."""

from __future__ import annotations

import ast
from pathlib import Path


def test_airflow_dag_syntax_and_tasks():
    dag_path = Path(__file__).resolve().parent.parent / "dags" / "taxi_lakehouse_dag.py"
    source = dag_path.read_text()
    tree = ast.parse(source)

    assert "taxi_lakehouse_monthly" in source
    assert "catchup=True" in source
    assert "max_active_runs=1" in source
    assert "ensure_raw_data >> bronze_ingest >> silver_transform >> gold_dbt_run >> gold_dbt_test" in source
    assert len(tree.body) > 0
