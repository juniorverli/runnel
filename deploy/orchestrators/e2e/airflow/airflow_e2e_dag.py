# The Airflow DAG of the end-to-end check: four tasks, each one running the real `runnel run --json`
# through `deploy/orchestrators/e2e/e2e_steps.py` against a loopback source and a `local`
# destination. It is a test file, not a model DAG: the example DAGs are in `deploy/orchestrators/airflow/`.
# Run it with `airflow dags test runnel_e2e_airflow 2026-01-01` (`.github/workflows/orchestrators.yml`).
# Statements about Airflow here are unverified (written from memory, not checked against the pinned
# version): the `PythonOperator` import path and `op_kwargs`, and that `dags test` runs the tasks in order.

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from airflow import DAG
from airflow.operators.python import PythonOperator

from e2e_steps import STEP_ORDER, run_step

with DAG(
    dag_id="runnel_e2e_airflow",
    description="End-to-end check of the real runnel binary from Airflow (test file).",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["runnel", "e2e"],
) as dag:
    previous = None
    for step in STEP_ORDER:
        task = PythonOperator(task_id=f"runnel_{step}", python_callable=run_step, op_kwargs={"name": step})
        if previous is not None:
            previous >> task
        previous = task
