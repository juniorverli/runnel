# Example Apache Airflow / Cloud Composer DAG that triggers a Runnel Cloud Run Job via
# `CloudRunExecuteJobOperator`.
# This is an example only and has not been run in CI or against Airflow / Cloud Composer.
#
# Auth note:
# - A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job only (`roles/run.invoker`
#   or `run.jobs.run` / `run.jobs.runWithOverrides`). No serve token applies.
# - To call `runnel serve` over HTTP instead, see `runnel_serve_http_dag.py`.
#
# Idempotency and retry contract:
# - Runnel maps `--idempotency-key` to a deterministic UUIDv5 `run_id`.
# - A terminal failure (`exit 3`) is final for its key: re-running the same key returns the
#   stored failure with `"reused": true` and exit code `3`.
# - Therefore, retrying a failed task in Airflow must use a NEW key (here `-try-{{ ti.try_number }}`).
# - Exception: if the previous attempt was killed (SIGKILL/OOM) and ended by lease expiry
#   (`ended_by_expiry`), GCS and DuckDB allow the SAME key to run again up to 3 attempts.
# - Use `{{ ts_nodash }}` (alphanumeric) rather than `{{ run_id }}`, which may contain `+`
#   (invalid in `--idempotency-key`, which accepts `[A-Za-z0-9._:-]`, 1..=128 chars).

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator

PROJECT_ID = "example-project"
REGION = "us-central1"
JOB_NAME = "runnel-batch"
CONNECTION_PATH = "gs://example-config-bucket/_runnel/config/connections/example-connection.yaml"

with DAG(
    dag_id="runnel_cloud_run_extract",
    description="Example DAG invoking Runnel via a Cloud Run Job (not run in CI).",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["runnel", "example"],
) as dag:
    # A non-zero exit code (2 invalid config, 3 failed/connection_active, 4 cancelled, 101 panic)
    # fails the Cloud Run Job execution and marks this Airflow task failed.
    extract = CloudRunExecuteJobOperator(
        task_id="runnel_run",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=JOB_NAME,
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "run",
                        "--connection",
                        CONNECTION_PATH,
                        "--idempotency-key",
                        "airflow-{{ dag.dag_id }}-{{ ts_nodash }}-try-{{ ti.try_number }}",
                        "--json",
                    ],
                }
            ],
        },
    )
