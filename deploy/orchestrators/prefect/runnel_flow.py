# Example Prefect flow that runs `runnel run --json` once per deployment run.
# Example only: not run in CI or against Prefect. Every statement about Prefect below is
# unverified (written from memory, not checked against a pinned version): the `flow` and `task`
# decorators with `retries`, `retry_delay_seconds` and `retry_condition_fn`, and the names
# `prefect.runtime.flow_run.id` and `prefect.runtime.task_run.run_count`.
#
# Key       : `prefect-<flow run id>` on the first try and `prefect-<flow run id>-r<n>` on a retry
#             of the task (`run_count` is 1 on the first try, unverified). A failure is final for its
#             key, so a retry needs a new key; `pipeline_active` waits and keeps the key.
# Retry     : the task retries only a retryable outcome (`failed`, `cancelled`, `panic`). A refusal
#             (`refused`) and an unknown outcome are not retried. A new key is safe for an incremental
#             stream with a cursor and NOT for `full_refresh` with `append`.
# Cancel    : the flow run is cancelled by Prefect; the subprocess gets SIGTERM and 30 seconds
#             before SIGKILL, so Runnel can record `cancelled`.
# Schedule  : create a deployment with a cron schedule on a Docker, Kubernetes or Cloud Run work
#             pool that holds the Runnel image (unverified: the work pool types).
# Needs     : copy deploy/orchestrators/lib/runnel_result.py beside this file.

from __future__ import annotations

import os
import signal
import subprocess
import time

from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run, task_run
from runnel_result import classify, next_idempotency_key

TERMINATION_GRACE_SECONDS = 30
BUSY_WAIT_SECONDS = 30
BUSY_ATTEMPTS = 5
PIPELINE_PATH = "/etc/runnel/config/pipelines/example-pipeline/pipeline.yaml"


class RunnelRefused(Exception):
    """The input must change first: do not retry."""


class RunnelRetryable(Exception):
    """A failed, cancelled or panicked run: a retry with a new key can help."""


def _retry_only_retryable(task, task_run, state) -> bool:  # noqa: ARG001
    try:
        state.result()
    except RunnelRetryable:
        return True
    except BaseException:  # noqa: BLE001
        return False
    return False


def _run(cmd: list[str]) -> tuple[int, str, str]:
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
    return proc.returncode, stdout, stderr


@task(retries=2, retry_delay_seconds=60, retry_condition_fn=_retry_only_retryable)
def runnel_run() -> dict:
    logger = get_run_logger()
    key = next_idempotency_key(f"prefect-{flow_run.id}", max(task_run.run_count - 1, 0))
    cmd = ["runnel", "run", "--pipeline", PIPELINE_PATH, "--idempotency-key", key, "--json"]
    for attempt in range(BUSY_ATTEMPTS):
        code, stdout, stderr = _run(cmd)
        outcome = classify(code, stdout, stderr)
        for line in stderr.splitlines():
            if line.strip():
                logger.info(line.strip())
        if outcome.kind != "busy" or attempt == BUSY_ATTEMPTS - 1:
            break
        time.sleep(BUSY_WAIT_SECONDS)  # nothing started: keep the key
    if outcome.kind in ("succeeded", "idle", "reused_success"):
        return outcome.as_dict()
    if outcome.kind == "refused":
        raise RunnelRefused(f"refused (exit {code}, {outcome.error_code})")
    if outcome.kind == "unknown_outcome":
        raise RuntimeError("unknown outcome: check `runnel status --run-id` before retrying")
    raise RunnelRetryable(f"{outcome.kind} (exit {code}, {outcome.error_code}, run {outcome.run_id})")


@flow
def runnel_sync() -> dict:
    return runnel_run()
