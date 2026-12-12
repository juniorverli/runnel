# Example Dagster asset that runs `runnel run --json` as a subprocess and reads the JSON result.
# This is an example only and has not been run in CI or against a Dagster deployment.
# Subprocess `runnel run` has no HTTP endpoint (so no serve token applies). To call `runnel serve`
# over HTTP instead, see `runnel_serve_asset.py`.
#
# Contract notes (from `runnel/cli/src/commands/run.rs` and `common/runtime/src/result.rs`):
# - Exit `0`: JSON result is on stdout (`run_id`, `status`, `reused`, `run_record`, `outputs`,
#   `bigquery_outputs`, `duckdb_outputs`, `error_code`, optional `idle`, `windows_remaining`).
# - Exit `3` or `4` when `reused: true`: the stored outcome JSON is printed on stdout.
# - Exit `2` (refused before start), `3` (fresh run failure or `connection_active`), or `4`
#   (cancelled): the JSON error object (`code`, optional `run_id`) is printed on stderr alongside
#   one-line JSON lifecycle events (`runnel_run_lifecycle`, `runnel_run_terminal`, which carry
#   `severity` and `message` rather than `code`).
# - Exit `101`: uncaught panic on main thread (`runnel_panic` JSON line on stderr).
# - Idempotency & Dagster `RetryPolicy`: a step `RetryPolicy` reuses the same `context.run_id`
#   and increments `context.retry_number`. Because terminal failures (`exit 3`) are final for their
#   key, include `context.retry_number` in `--idempotency-key` so each retry gets a fresh key.

from __future__ import annotations

import json
import os
import subprocess
from typing import Any

from dagster import (
    AssetExecutionContext,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)


class RunnelConnectionConfig(Config):
    connection_path: str = "/etc/runnel/config/connections/example-connection/connection.yaml"
    runnel_bin: str = "runnel"


def _last_json_object(text: str) -> dict[str, Any] | None:
    """Return the last JSON object line from stdout, if present."""
    for line in reversed(text.splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


def _stderr_error_object(text: str) -> dict[str, Any] | None:
    """Pick Runnel's structured error JSON (has `code`, no `severity`) or `runnel_panic` on stderr."""
    panic_obj: dict[str, Any] | None = None
    for line in reversed(text.splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(parsed, dict):
            continue
        if "code" in parsed and "severity" not in parsed:
            return parsed
        if panic_obj is None and parsed.get("message") == "runnel_panic":
            panic_obj = parsed
    return panic_obj


@asset(
    description="Example Dagster asset executing `runnel run --json` (not run in CI).",
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def runnel_connection_extract(
    context: AssetExecutionContext,
    config: RunnelConnectionConfig,
) -> MaterializeResult:
    # Dagster `RetryPolicy` reuses `context.run_id` across retries and increments
    # `context.retry_number`; including `retry_number` avoids `reused: true` on terminal failures.
    idempotency_key = f"dagster-{context.run_id}-retry-{context.retry_number}"
    cmd = [
        config.runnel_bin,
        "run",
        "--connection",
        config.connection_path,
        "--idempotency-key",
        idempotency_key,
        "--json",
    ]
    completed = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=os.environ.copy(),
        check=False,
    )

    for line in completed.stderr.splitlines():
        line = line.strip()
        if line:
            context.log.info(line)

    result = _last_json_object(completed.stdout)
    error_payload = _stderr_error_object(completed.stderr)

    if completed.returncode != 0:
        payload = result if result is not None else (error_payload or {})
        code = (
            payload.get("code")
            or payload.get("error_code")
            or payload.get("message")
            or "unknown"
        )
        run_id = payload.get("run_id")
        if completed.returncode == 2:
            raise Failure(
                description=(
                    f"Runnel refused configuration before starting (exit 2, code={code}). "
                    "Fix the connection or environment before retrying."
                ),
                metadata={
                    "exit_code": completed.returncode,
                    "code": MetadataValue.text(str(code)),
                },
            )
        if completed.returncode == 3 and code == "connection_active":
            raise Failure(
                description="Another run is currently active on this connection (`connection_active`); retry later.",
                metadata={
                    "exit_code": completed.returncode,
                    "code": MetadataValue.text(str(code)),
                    "run_id": MetadataValue.text(str(run_id or "")),
                },
            )
        raise Failure(
            description=(
                f"Runnel failed with exit code {completed.returncode} "
                f"(code={code}, run_id={run_id})."
            ),
            metadata={
                "exit_code": completed.returncode,
                "code": MetadataValue.text(str(code)),
                "run_id": MetadataValue.text(str(run_id or "")),
                "reused": bool(payload.get("reused", False)),
            },
        )

    if result is None:
        raise Failure(
            description="Runnel exited 0 without a JSON result on stdout.",
        )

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
            "output_count": len(outputs),
            "records": total_records,
        }
    )
