"""The four steps of the Airflow end-to-end check, and the table that checks their results.

Each step runs the real `runnel run --json` once, classifies the outcome with
`deploy/orchestrators/lib/runnel_result.py`, writes `<step>.json` into the output directory and
raises when the outcome is not the expected one. `check_results.py` reads the same table, so a step
that never ran is as visible as a step that failed.

The environment names the inputs: `RUNNEL_E2E_BIN` (the binary), `RUNNEL_E2E_PIPELINE` (the
Pipeline file) and `RUNNEL_E2E_OUT` (the output directory).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))

from runnel_result import classify, next_idempotency_key  # noqa: E402

BASE_KEY = "e2e-orchestrator"

# step name -> (the key of the try, the outcome kind that is expected, the error code that is expected)
CASES = {
    "first": (next_idempotency_key(BASE_KEY, 0), "succeeded", None),
    "same_key": (next_idempotency_key(BASE_KEY, 0), "reused_success", None),
    # A key with a space: refused before anything starts, whatever the pipeline holds.
    "refused": ("bad key", "refused", "RNL-RUN-IDEMPOTENCY-KEY-INVALID"),
    # After a failure the key moves on; here it moves on after a success, which also commits.
    "new_key": (next_idempotency_key(BASE_KEY, 1), "succeeded", None),
}

STEP_ORDER = list(CASES)


def run_step(name: str) -> dict:
    key, expected_kind, expected_code = CASES[name]
    process = subprocess.run(
        [
            os.environ["RUNNEL_E2E_BIN"],
            "run",
            "--pipeline",
            os.environ["RUNNEL_E2E_PIPELINE"],
            "--idempotency-key",
            key,
            "--json",
        ],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    outcome = classify(process.returncode, process.stdout, process.stderr)
    record = {
        "step": name,
        "key": key,
        "exit_code": process.returncode,
        "kind": outcome.kind,
        "error_code": outcome.error_code,
        "run_id": outcome.run_id,
        "reused": outcome.reused,
        "records": outcome.records,
        "expected_kind": expected_kind,
        "stdout": process.stdout[-4000:],
        "stderr": process.stderr[-4000:],
    }
    out = Path(os.environ["RUNNEL_E2E_OUT"])
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{name}.json").write_text(json.dumps(record, indent=2))
    print(json.dumps({k: v for k, v in record.items() if k not in ("stdout", "stderr")}))
    problems = check_record(name, record)
    if problems:
        raise AssertionError(f"step {name}: " + "; ".join(problems) + f"\nstdout: {record['stdout']}\nstderr: {record['stderr']}")
    return record


def check_record(name: str, record: dict) -> list[str]:
    _, expected_kind, expected_code = CASES[name]
    problems = []
    if record["kind"] != expected_kind:
        problems.append(f"kind {record['kind']!r}, expected {expected_kind!r}")
    if expected_code is not None and record["error_code"] != expected_code:
        problems.append(f"error code {record['error_code']!r}, expected {expected_code!r}")
    if expected_kind == "succeeded" and record["records"] < 1:
        problems.append("the run committed no record")
    if expected_kind == "refused" and record["exit_code"] not in (2, 64):
        problems.append(f"exit code {record['exit_code']}, expected 2")
    return problems
