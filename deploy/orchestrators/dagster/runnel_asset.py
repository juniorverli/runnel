# Example Dagster asset that runs `runnel run --json` as a subprocess and reads the JSON result.
# This is an example only and has not been run in CI or against a Dagster deployment.
# Subprocess `runnel run` has no HTTP endpoint (so no serve token applies). To call `runnel serve`
# over HTTP instead, see `runnel_serve_asset.py`.
#
# Contract notes (from `runnel/cli/src/commands/run.rs` and `common/runtime/src/result.rs`):
# - Exit `0`: JSON result is on stdout (`run_id`, `status`, `reused`, `run_record`, `outputs`,
#   `bigquery_outputs`, `duckdb_outputs`, `error_code`, optional `idle`, `windows_remaining`).
# - Exit `3` or `4` when `reused: true`: the stored outcome JSON is printed on stdout.
# - Exit `2` (refused before start), `3` (fresh run failure or `pipeline_active`), or `4`
#   (cancelled): the JSON error object (`code`, optional `run_id`) is printed on stderr alongside
#   one-line JSON lifecycle events (`runnel_run_lifecycle`, `runnel_run_terminal`, which carry
#   `severity` and `message` rather than `code`).
# - Exit `101`: uncaught panic on main thread (`runnel_panic` JSON line on stderr).
#
# Key policy (docs/operations/orchestrators.md, "Keys and retries"):
# - The first try uses the stable key `dagster-<run_id>`. A step retry (`context.retry_number` > 0)
#   follows a failure, which is final for its key, so it uses `dagster-<run_id>-r<n>`.
# - `pipeline_active` (exit 3) means nothing started: wait and keep the same key.
# - Exit `2` and `64` mean the input must change first: the step fails without a retry.
#
# Statements about Dagster below are unverified (written from memory, not checked against a pinned
# version): that `Failure(allow_retries=False)` skips the step `RetryPolicy`, that a `RetryPolicy`
# reuses `context.run_id` and increments `context.retry_number`, and that an interrupted step
# raises an exception inside the step function. Check each against the Dagster version you pin.
#
# Termination: `subprocess.run` ends a child with SIGKILL when the step is interrupted (unverified,
# from memory of the CPython source), which would skip Runnel's cooperative `cancelled` path.
# This example uses `Popen`, forwards SIGTERM, waits for the grace period, and only then kills.

# No `from __future__ import annotations` here on purpose: Dagster reads the `config` or resource
# annotation of the step function when it decorates it, and a postponed annotation is a string that
# Dagster 1.9 cannot resolve (DagsterInvalidConfigDefinitionError).

import os
import signal
import subprocess
import time
from typing import Callable

from dagster import (
    AssetExecutionContext,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)

# Copy deploy/orchestrators/lib/runnel_result.py beside this file (the tested classifier).
from runnel_result import classify, next_idempotency_key, result_object

# Runnel stops at the next checkpoint after SIGTERM; give it time to record `cancelled`.
TERMINATION_GRACE_SECONDS = 30
# `pipeline_active`: wait this long between tries, at most this many times, keeping the key.
BUSY_WAIT_SECONDS = 30
BUSY_ATTEMPTS = 5


class RunnelPipelineConfig(Config):
    pipeline_path: str = "/etc/runnel/config/pipelines/example-pipeline/pipeline.yaml"
    runnel_bin: str = "runnel"


def _run_runnel(cmd: list[str]) -> tuple[int, str, str]:
    """Run the command; on an interrupt, send SIGTERM first and kill only after the grace period."""
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=os.environ.copy(),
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
    return proc.returncode, stdout, stderr


def _idempotency_key(context: AssetExecutionContext) -> str:
    try:
        return next_idempotency_key(f"dagster-{context.run_id}", context.retry_number)
    except ValueError as error:
        raise Failure(description=str(error), allow_retries=False) from error


@asset(
    description="Example Dagster asset executing `runnel run --json` (not run in CI).",
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def runnel_pipeline_extract(
    context: AssetExecutionContext,
    config: RunnelPipelineConfig,
) -> MaterializeResult:
    return run_extract(context.log.info, config, _idempotency_key(context))


def run_extract(
    log: Callable[[str], None], config: RunnelPipelineConfig, idempotency_key: str
) -> MaterializeResult:
    """One try of the step: run `runnel run` under `idempotency_key`, wait and keep the key while the
    pipeline is busy, and turn the outcome into a `MaterializeResult` or a `Failure`.

    Apart from the key, the step reads nothing from the Dagster context (only `log`), so a test can
    call it with a plain function: a direct-invocation context has no `retry_number` in Dagster 1.9.
    """
    cmd = [
        config.runnel_bin,
        "run",
        "--pipeline",
        config.pipeline_path,
        "--idempotency-key",
        idempotency_key,
        "--json",
    ]

    returncode, stdout, stderr = _run_runnel(cmd)
    outcome = classify(returncode, stdout, stderr)
    for attempt in range(BUSY_ATTEMPTS):
        for line in stderr.splitlines():
            if line.strip():
                log(line.strip())
        if outcome.kind != "busy" or attempt == BUSY_ATTEMPTS - 1:
            break
        # Nothing started: wait and keep the same key.
        time.sleep(BUSY_WAIT_SECONDS)
        returncode, stdout, stderr = _run_runnel(cmd)
        outcome = classify(returncode, stdout, stderr)

    metadata = {
        "exit_code": returncode,
        "kind": MetadataValue.text(outcome.kind),
        "code": MetadataValue.text(str(outcome.error_code or "")),
        "run_id": MetadataValue.text(str(outcome.run_id or "")),
        "idempotency_key": MetadataValue.text(idempotency_key),
    }
    if outcome.kind == "refused":
        raise Failure(
            description=(
                f"Runnel refused the input before starting (exit {returncode}, "
                f"code={outcome.error_code}). Fix the pipeline, the key or the environment; "
                "a retry would fail the same way."
            ),
            metadata=metadata,
            allow_retries=False,
        )
    if outcome.kind == "busy":
        raise Failure(
            description=(
                "Another run still holds the pipeline (`pipeline_active`) after "
                f"{BUSY_ATTEMPTS} tries. Nothing ran under this key. A step retry numbers the "
                "key anew, which is safe for an incremental stream with a cursor."
            ),
            metadata=metadata,
        )
    if outcome.kind == "unknown_outcome":
        raise Failure(
            description=(
                "The outcome is unknown (no result, a killed process, or `commit_outcome_unknown`). "
                "Check `runnel status --run-id` before retrying."
            ),
            metadata=metadata,
            allow_retries=False,
        )
    if outcome.kind != "succeeded" and outcome.kind != "idle" and outcome.kind != "reused_success":
        raise Failure(
            description=(
                f"Runnel ended as {outcome.kind} (exit {returncode}, code={outcome.error_code}, "
                f"run_id={outcome.run_id})."
            ),
            metadata={**metadata, "reused": outcome.reused},
        )

    result = result_object(stdout) or {}
    outputs = (
        result.get("outputs")
        or result.get("bigquery_outputs")
        or result.get("duckdb_outputs")
        or []
    )
    total_records = sum(int(item.get("records", 0)) for item in outputs if isinstance(item, dict))

    return MaterializeResult(
        metadata={
            "run_id": MetadataValue.text(str(result.get("run_id", ""))),
            "status": MetadataValue.text(str(result.get("status", ""))),
            "reused": bool(result.get("reused", False)),
            "idle": bool(result.get("idle", False)),
            "windows_remaining": bool(result.get("windows_remaining", False)),
            "run_record": MetadataValue.text(str(result.get("run_record") or "")),
            "idempotency_key": MetadataValue.text(idempotency_key),
            "output_count": len(outputs),
            "records": total_records,
        }
    )
