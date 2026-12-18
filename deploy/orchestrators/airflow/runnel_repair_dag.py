# Example Apache Airflow DAG that repairs a named range of one stream with `runnel repair run`.
# This is an example only and has not been run in CI or against Airflow / Cloud Composer.
#
# Why a separate DAG: `runnel run` reads from the committed cursor to now, so an Airflow data
# interval, `catchup` or `dags backfill` does not select data. A range is a repair
# (docs/reference/repair.md), which is experimental on Snowflake and Redshift only: it supports
# the object-store destinations that commit through a pointer and, through one transaction per
# window, DuckDB, PostgreSQL, MySQL, SQL Server, Snowflake and Redshift with write mode `append`.
# It refuses full-refresh streams, id or sync-token cursors, child streams, `append_deduped` and
# overwrite, BigQuery, Databricks and ClickHouse, and a `to` ahead of the live cursor
# (RNL-REPAIR-TO-AHEAD-OF-CURSOR) or a `from` before the stream's start date
# (RNL-REPAIR-BEFORE-START-DATE).
#
# Keys and retries: a repair has no idempotency key. The same `--pipeline`, `--stream`, `--from`,
# `--to` and `--dedup` name the same repair, so running the same command again CONTINUES it from the
# windows it already committed and reports `complete` when nothing is left. A task retry is therefore
# safe. A different range or `--dedup` is a different repair. Run `runnel repair plan` first and copy
# its `run_arguments` into the DAG parameters.
#
# Trigger it by hand with a configuration such as:
#   {"stream": "items", "from_instant": "2025-10-01T00:00:00Z",
#    "to_instant": "2026-01-01T00:00:00Z", "dedup": "skip_existing", "step": "P1D"}
#
# The Cloud Run operator returns the execution, not the container's JSON: read the progress with
# `runnel repair list --pipeline <file> --json`. Statements about Airflow here are unverified
# (written from memory, not checked against a pinned version), including `params` in operator
# templates and the operator's `overrides` shape.

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator

PROJECT_ID = "example-project"
REGION = "us-central1"
JOB_NAME = "runnel-batch"
PIPELINE_PATH = "gs://example-config-bucket/_runnel/config/pipelines/example-pipeline.yaml"

with DAG(
    dag_id="runnel_repair",
    description="Example DAG repairing one range of one stream with `runnel repair run` (not run in CI).",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "stream": Param("items", type="string"),
        "from_instant": Param("2025-10-01T00:00:00Z", type="string"),
        "to_instant": Param("2026-01-01T00:00:00Z", type="string"),
        "dedup": Param("skip_existing", enum=["replace", "skip_existing", "when_changed"]),
        "step": Param("P1D", type="string"),
    },
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=6),
    },
    tags=["runnel", "repair", "example"],
) as dag:
    repair = CloudRunExecuteJobOperator(
        task_id="runnel_repair_run",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=JOB_NAME,
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "repair",
                        "run",
                        "--pipeline",
                        PIPELINE_PATH,
                        "--stream",
                        "{{ params.stream }}",
                        "--from",
                        "{{ params.from_instant }}",
                        "--to",
                        "{{ params.to_instant }}",
                        "--dedup",
                        "{{ params.dedup }}",
                        "--step",
                        "{{ params.step }}",
                        "--json",
                    ],
                }
            ],
        },
    )
