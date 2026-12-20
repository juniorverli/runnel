# Example Dagster job that repairs a named range of one stream with `runnel repair run`.
# This is an example only and has not been run in CI or against a Dagster deployment.
#
# Why a job and not a partitioned asset: `runnel run` reads from the committed cursor to now, so a
# Dagster partition or partition backfill does not select data. A range is a repair
# (docs/reference/repair.md). A repair works on the object-store destinations that commit through a
# pointer (gcs, local, s3, azure_blob) and on DuckDB, PostgreSQL, MySQL and SQL Server, each with an
# end-to-end proof in the hosted Gate; it is experimental on Snowflake and Redshift, which only
# in-repository fakes have exercised. It takes streams with write mode `append` (with
# `--dedup replace|skip_existing|when_changed`) and `append_deduped` (no `--dedup`), child streams of
# parent records, partitioned streams and asynchronous job streams. It refuses full-refresh streams,
# id or sync-token cursors, the write modes `overwrite` and `overwrite_deduped`, BigQuery,
# Databricks, ClickHouse and the other destinations that hold no table of rows
# (RNL-REPAIR-DESTINATION-UNSUPPORTED), a `to` ahead of the live cursor
# (RNL-REPAIR-TO-AHEAD-OF-CURSOR) and a `from` before the stream's start date
# (RNL-REPAIR-BEFORE-START-DATE).
#
# Keys and retries: a repair has no idempotency key. The same pipeline, stream, `from`, `to` and
# `dedup` name the same repair, so running the command again CONTINUES it from the windows already
# committed. A retry is safe, and a refusal (exit 2) is not retried. Run `runnel repair plan` first
# and copy its `run_arguments` into the run config.
#
# Statements about Dagster here are unverified (written from memory, not checked against a pinned
# version): `Config`, `@op`, `@job` and `Failure(allow_retries=False)`.

# No `from __future__ import annotations` here on purpose: Dagster reads the `config` or resource
# annotation of the step function when it decorates it, and a postponed annotation is a string that
# Dagster 1.9 cannot resolve (DagsterInvalidConfigDefinitionError).

import json
import os
import signal
import subprocess

from dagster import Config, Failure, OpExecutionContext, RetryPolicy, job, op

TERMINATION_GRACE_SECONDS = 30


class RepairConfig(Config):
    pipeline_path: str = "/etc/runnel/config/pipelines/example-pipeline/pipeline.yaml"
    runnel_bin: str = "runnel"
    stream: str
    from_instant: str
    to_instant: str
    dedup: str = "skip_existing"
    step: str = "P1D"


@op(retry_policy=RetryPolicy(max_retries=2, delay=60))
def runnel_repair_run(context: OpExecutionContext, config: RepairConfig) -> None:
    cmd = [
        config.runnel_bin,
        "repair",
        "run",
        "--pipeline",
        config.pipeline_path,
        "--stream",
        config.stream,
        "--from",
        config.from_instant,
        "--to",
        config.to_instant,
        "--dedup",
        config.dedup,
        "--step",
        config.step,
        "--json",
    ]
    proc = subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=os.environ.copy()
    )
    try:
        stdout, stderr = proc.communicate()
    except BaseException:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=TERMINATION_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        raise
    for line in stderr.splitlines():
        if line.strip():
            context.log.info(line.strip())
    if proc.returncode in (2, 64):
        raise Failure(
            description=(
                f"Repair refused (exit {proc.returncode}); change the range or arguments. "
                "A retry would fail the same way."
            ),
            allow_retries=False,
        )
    if proc.returncode != 0:
        raise Failure(description=f"Repair stopped with exit {proc.returncode}; run it again to continue.")
    last = [line for line in stdout.splitlines() if line.strip()]
    if last:
        try:
            context.log.info(json.dumps(json.loads(last[-1])))
        except json.JSONDecodeError:
            context.log.info(last[-1])


@job
def runnel_repair() -> None:
    runnel_repair_run()
