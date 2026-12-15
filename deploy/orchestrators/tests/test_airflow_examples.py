"""The Airflow examples import without errors and render a valid, per-try idempotency key.

Needs Apache Airflow (see requirements-airflow.txt). Run with `pytest deploy/orchestrators/tests/test_airflow_examples.py`.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAG_FOLDER = Path(__file__).resolve().parent.parent / "airflow"
KEY = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
RUN_IDS = [
    "scheduled__2026-01-01T00:00:00+00:00",
    "manual__2026-01-01T00:00:00.123456+00:00",
]


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAG_FOLDER), include_examples=False)


def _dag(dagbag: DagBag, dag_id: str):
    """The DAG the file parse produced. `DagBag.get_dag` asks the metadata database for the DAG row
    first, and this job has no initialised database (the checks here need none)."""
    return dagbag.dags[dag_id]


def test_every_dag_imports_without_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert {"runnel_cloud_run_extract", "runnel_kubernetes_extract", "runnel_serve_http_extract", "runnel_repair"} <= set(
        dagbag.dag_ids
    )


def _key_template(task) -> str:
    if hasattr(task, "overrides"):
        args = task.overrides["container_overrides"][0]["args"]
    else:
        args = task.arguments
    return args[args.index("--idempotency-key") + 1]


@pytest.mark.parametrize("dag_id", ["runnel_cloud_run_extract", "runnel_kubernetes_extract"])
def test_the_rendered_key_is_valid_and_differs_per_try(dagbag: DagBag, dag_id: str) -> None:
    dag = _dag(dagbag, dag_id)
    template = _key_template(dag.get_task("runnel_run"))
    env = dag.get_template_env()
    for run_id in RUN_IDS:
        keys = []
        for try_number in (1, 2):
            context = {
                "dag": SimpleNamespace(dag_id=dag_id),
                "run_id": run_id,
                "ti": SimpleNamespace(try_number=try_number),
            }
            keys.append(env.from_string(template).render(**context))
        assert all(KEY.match(key) for key in keys), keys
        assert keys[0] != keys[1]


def test_a_long_dag_id_still_gives_a_key_within_128_characters(dagbag: DagBag) -> None:
    dag = _dag(dagbag, "runnel_cloud_run_extract")
    template = _key_template(dag.get_task("runnel_run"))
    context = {
        "dag": SimpleNamespace(dag_id="d" * 250),
        "run_id": RUN_IDS[1],
        "ti": SimpleNamespace(try_number=3),
    }
    assert KEY.match(dag.get_template_env().from_string(template).render(**context))


def test_the_repair_dag_has_no_schedule_and_runs_repair_run(dagbag: DagBag) -> None:
    dag = _dag(dagbag, "runnel_repair")
    assert dag.schedule_interval is None
    args = dag.get_task("runnel_repair_run").overrides["container_overrides"][0]["args"]
    assert args[:2] == ["repair", "run"]
    assert "--idempotency-key" not in args
