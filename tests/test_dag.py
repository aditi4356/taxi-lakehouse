"""Real Airflow DagBag and template-rendering tests for taxi_lakehouse_monthly."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

from airflow.models import DagBag, DagRun, TaskInstance  # noqa: E402
from airflow.utils.state import DagRunState  # noqa: E402
from airflow.utils.types import DagRunType  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"
EXPECTED_CHAIN = [
    "ensure_raw_data",
    "bronze_ingest",
    "silver_transform",
    "gold_dbt_run",
    "gold_dbt_test",
]


@pytest.fixture(scope="module")
def airflow_dag(tmp_path_factory):
    """Load the DAG against an isolated temporary SQLite Airflow DB."""
    import os

    airflow_home = tmp_path_factory.mktemp("airflow_home")
    db_path = airflow_home / "airflow.db"

    prev_home = os.environ.get("AIRFLOW_HOME")
    prev_conn = os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN")
    prev_examples = os.environ.get("AIRFLOW__CORE__LOAD_EXAMPLES")

    os.environ["AIRFLOW_HOME"] = str(airflow_home)
    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = f"sqlite:///{db_path}"
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "false"

    try:
        from airflow.utils import db as airflow_db

        airflow_db.initdb()
        dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
        yield dagbag
    finally:
        if prev_home is None:
            os.environ.pop("AIRFLOW_HOME", None)
        else:
            os.environ["AIRFLOW_HOME"] = prev_home
        if prev_conn is None:
            os.environ.pop("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", None)
        else:
            os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = prev_conn
        if prev_examples is None:
            os.environ.pop("AIRFLOW__CORE__LOAD_EXAMPLES", None)
        else:
            os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = prev_examples


def _render_task_command(dag, task_id: str, logical_date: datetime, conf: dict) -> str:
    task = dag.get_task(task_id)
    dag_run = DagRun(
        dag_id=dag.dag_id,
        run_id=f"test__{task_id}__{logical_date.isoformat()}__{bool(conf)}",
        execution_date=logical_date,
        run_type=DagRunType.MANUAL if conf else DagRunType.SCHEDULED,
        state=DagRunState.RUNNING,
        conf=conf,
    )
    ti = TaskInstance(task=task, run_id=dag_run.run_id)
    ti.dag_run = dag_run
    context = ti.get_template_context()
    # Render using Airflow's own Jinja environment & template context
    return task.render_template(task.bash_command, context)


def test_dag_loads_without_import_errors(airflow_dag):
    assert airflow_dag.import_errors == {}, f"DAG import errors: {airflow_dag.import_errors}"
    assert "taxi_lakehouse_monthly" in airflow_dag.dags

    dag = airflow_dag.dags["taxi_lakehouse_monthly"]
    assert dag.max_active_runs == 1
    assert set(dag.task_ids) == set(EXPECTED_CHAIN)

    for upstream, downstream in zip(EXPECTED_CHAIN, EXPECTED_CHAIN[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_tasks_render_default_logical_date(airflow_dag):
    dag = airflow_dag.dags["taxi_lakehouse_monthly"]
    logical_date = datetime(2024, 11, 1, tzinfo=timezone.utc)

    for task_id in ("ensure_raw_data", "bronze_ingest", "silver_transform"):
        rendered = _render_task_command(dag, task_id, logical_date, conf={})
        assert "--months 2024-11" in rendered, f"{task_id} rendered unexpected command: {rendered}"


def test_tasks_render_month_override_param(airflow_dag):
    dag = airflow_dag.dags["taxi_lakehouse_monthly"]
    logical_date = datetime(2024, 11, 1, tzinfo=timezone.utc)

    for task_id in ("ensure_raw_data", "bronze_ingest", "silver_transform"):
        rendered = _render_task_command(dag, task_id, logical_date, conf={"month": "2025-01"})
        assert "--months 2025-01" in rendered, f"{task_id} rendered unexpected command: {rendered}"
