"""A Dagster resource that runs `runnel run --json` and applies the key and retry rules.

The rules are the ones of docs/operations/orchestrators.md ("Keys and retries"):

- The first try of a Dagster run uses the key `dagster-<dagster run id>`; a step retry follows a
  failure, which is final for its key, so try `n` uses `dagster-<dagster run id>-r<n>`.
- `pipeline_active` (exit 75, or exit 3 on a build before the distinct code): nothing started, so the
  resource waits and tries again with the same key, up to `busy_attempts` times.
- Exit 2 and 64, and an unknown outcome, are not retried: the input or the state must be looked at first.
- A stop of the step sends SIGTERM to `runnel` and waits `termination_grace_seconds` before it kills,
  so the run can record `cancelled`.

Statements about Dagster are unverified (written from memory, not checked against a pinned version):
`ConfigurableResource` with plain methods, `Failure(allow_retries=...)`, and that an interrupted step
raises inside the step function.
"""

import os
import signal
import subprocess
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from dagster import ConfigurableResource, Failure, MetadataValue

from .result import Outcome, classify, next_idempotency_key, result_object

SUCCESS_KINDS = ("succeeded", "idle", "reused_success")


@dataclass(frozen=True)
class RunnelRun:
    """What one orchestrated run left: the classified outcome, the key of the last try, the result
    object of stdout (empty when there is none) and the text of stderr."""

    outcome: Outcome
    key: str
    result: dict[str, Any] = field(default_factory=dict)
    stderr: str = ""


class RunnelResource(ConfigurableResource):
    runnel_bin: str = "runnel"
    # Runnel stops at the next checkpoint after SIGTERM; give it time to record `cancelled`.
    termination_grace_seconds: int = 30
    # `pipeline_active`: wait this long between tries, at most `busy_attempts` tries, keeping the key.
    busy_wait_seconds: int = 30
    busy_attempts: int = 5

    def _spawn(self, command: list[str]) -> tuple[int, str, str]:
        process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=os.environ.copy(),
        )
        try:
            stdout, stderr = process.communicate()
        except BaseException:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=self.termination_grace_seconds)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            raise
        return process.returncode, stdout, stderr

    def run_pipeline(
        self,
        pipeline_path: str,
        dagster_run_id: str,
        retry_number: int = 0,
        log: Optional[Callable[[str], None]] = None,
    ) -> RunnelRun:
        """Run `runnel run --pipeline <pipeline_path> --idempotency-key <key> --json` and classify it."""
        try:
            key = next_idempotency_key(f"dagster-{dagster_run_id}", retry_number)
        except ValueError as error:
            raise Failure(description=str(error), allow_retries=False) from error
        command = [self.runnel_bin, "run", "--pipeline", pipeline_path, "--idempotency-key", key, "--json"]
        attempts = max(1, self.busy_attempts)
        for attempt in range(attempts):
            returncode, stdout, stderr = self._spawn(command)
            outcome = classify(returncode, stdout, stderr)
            if log is not None:
                for line in stderr.splitlines():
                    if line.strip():
                        log(line.strip())
            if outcome.kind != "busy" or attempt == attempts - 1:
                break
            # Nothing started: wait and keep the same key.
            time.sleep(self.busy_wait_seconds)
        return RunnelRun(outcome=outcome, key=key, result=result_object(stdout) or {}, stderr=stderr)


def raise_unless_succeeded(run: RunnelRun) -> None:
    """Raise the `Failure` that the key and retry rules give for an outcome that is not a success."""
    outcome = run.outcome
    if outcome.kind in SUCCESS_KINDS:
        return
    metadata = {
        "exit_code": outcome.exit_code,
        "kind": MetadataValue.text(outcome.kind),
        "code": MetadataValue.text(str(outcome.error_code or "")),
        "run_id": MetadataValue.text(str(outcome.run_id or "")),
        "idempotency_key": MetadataValue.text(run.key),
    }
    if outcome.kind == "refused":
        raise Failure(
            description=(
                f"Runnel refused the input before starting (exit {outcome.exit_code}, "
                f"code={outcome.error_code}). Fix the pipeline, the key or the environment; "
                "a retry would fail the same way."
            ),
            metadata=metadata,
            allow_retries=False,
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
    if outcome.kind == "busy":
        description = (
            "Another run still holds the pipeline (`pipeline_active`) after the waits. Nothing ran under "
            "this key. A step retry numbers the key anew, which is safe for an incremental stream with a "
            "cursor."
        )
    else:
        description = (
            f"Runnel ended as {outcome.kind} (exit {outcome.exit_code}, code={outcome.error_code}, "
            f"run_id={outcome.run_id})."
        )
    raise Failure(description=description, metadata={**metadata, "reused": outcome.reused})
