"""Classify the outcome of one `runnel run --json` process for an orchestrator wrapper.

Standard library only. Copy this file next to the DAG, asset or flow that uses it.

The contract it reads is the table "The orchestrator contract" and the section "Keys and
retries" of docs/operations/orchestrators.md. `classify` takes the exit code, the text of stdout
and the text of stderr, and returns one `Outcome`:

| kind              | exit | meaning                                                         | retryable | next_key |
|-------------------|------|-----------------------------------------------------------------|-----------|----------|
| succeeded         | 0    | the run committed                                               | no        | none     |
| idle              | 0    | nothing new; no record is stored                                | no        | none     |
| reused_success    | 0    | the stored success of this key was returned                     | no        | none     |
| refused           | 2/64 | refused before start; change the input first                    | no        | none     |
| busy              | 75/3 | `pipeline_active`: another run holds the lease; nothing started | yes       | keep     |
| failed            | 3    | the run failed, or its stored failure was returned (reused)     | yes (1)   | new (1)  |
| unknown_outcome   | 3/-  | `commit_outcome_unknown`, a killed process, or exit 0 with no   | yes       | keep     |
|                   |      | result: check `runnel status` before any retry                  |           |          |
| cancelled         | 4    | cancelled by a signal                                           | yes       | new      |
| panic             | 101  | a panic reached the main thread; no outcome stored              | yes       | new      |

`retryable` says whether trying again can help; `next_key` says which key to use: `keep` the
same one, take a `new` one (`next_idempotency_key`), or `none`. "new" is safe for an incremental
stream with a cursor and not for `full_refresh` with `append`, which delivers everything again.

(1) A failed run says by itself whether running it again can end differently: its JSON carries
`retryable` and `retry_class` (`transient`, `config`, `input` or `unknown`). When `retryable` is
false (a refused credential, a request the API rejects, an invalid manifest) the outcome is
`failed` with `retryable` false and `next_key` none: change the input first. A build or a stored
failure that carries neither field keeps the earlier answer, retryable with a new key.
"""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import asdict, dataclass
from typing import Any

KEY_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
UNKNOWN_OUTCOME_CODES = frozenset({"commit_outcome_unknown", "RNL-COMMIT-OUTCOME-UNKNOWN"})


@dataclass(frozen=True)
class Outcome:
    kind: str
    retryable: bool
    next_key: str  # "keep", "new" or "none"
    exit_code: int
    run_id: str | None = None
    error_code: str | None = None
    reused: bool = False
    idle: bool = False
    records: int = 0
    windows_remaining: bool = False
    retry_class: str | None = None  # "transient", "config", "input" or "unknown", when the run said

    def as_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if data["retry_class"] is None:
            del data["retry_class"]
        return data


def next_idempotency_key(base: str, attempt: int) -> str:
    """The key of try `attempt` (from 0): `base` itself first, then `<base>-r<attempt>`.

    Raises ValueError when the result is not 1 to 128 characters of `[A-Za-z0-9._:-]`, because
    `runnel` would refuse it with exit 2 (RNL-RUN-IDEMPOTENCY-KEY-INVALID).
    """
    key = base if attempt <= 0 else f"{base}-r{attempt}"
    if not KEY_PATTERN.match(key):
        raise ValueError(f"idempotency key {key!r} is not 1 to 128 characters of [A-Za-z0-9._:-]")
    return key


def run_id(pipeline_id: str, key: str, run: int = 1) -> str:
    """The run id of `key` for `pipeline_id`, so a caller can ask `runnel status --run-id`.

    A UUIDv5 in the URL namespace over `runnel:pipeline:{pipeline_id}:invocation:{key}`. The
    `run`th run (from 1) of a `--max-runs` chain uses the key `<key>:<run>`; the first uses `key`.
    The same formula is pinned in `common/runtime/src/invocation.rs`.
    """
    chained = key if run <= 1 else f"{key}:{run}"
    name = f"runnel:pipeline:{pipeline_id}:invocation:{chained}"
    return str(uuid.uuid5(uuid.NAMESPACE_URL, name))


def _json_objects(text: str) -> list[dict[str, Any]]:
    objects: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            objects.append(parsed)
    return objects


def result_object(stdout: str) -> dict[str, Any] | None:
    """The last JSON object on stdout: the run result, the stored outcome of a reused key, or the error object."""
    objects = _json_objects(stdout)
    return objects[-1] if objects else None


def error_object(stderr: str) -> dict[str, Any] | None:
    """The structured error object on stderr (has `code`, no `severity`), else a `runnel_panic`.

    A build that writes the error object to stdout (docs/operations/orchestrators.md) is read through
    `result_object`; this function serves a build that still writes it to stderr.
    """
    panic: dict[str, Any] | None = None
    for parsed in reversed(_json_objects(stderr)):
        if "code" in parsed and "severity" not in parsed:
            return parsed
        if panic is None and parsed.get("message") == "runnel_panic":
            panic = parsed
    return panic


def _records(result: dict[str, Any]) -> int:
    outputs = result.get("outputs") or result.get("bigquery_outputs") or result.get("duckdb_outputs") or []
    return sum(int(item.get("records", 0)) for item in outputs if isinstance(item, dict))


def classify(exit_code: int, stdout: str, stderr: str) -> Outcome:
    result = result_object(stdout)
    error = error_object(stderr)
    payload = result if result is not None else (error or {})
    code = payload.get("code") or payload.get("error_code")
    common: dict[str, Any] = {
        "exit_code": exit_code,
        "run_id": payload.get("run_id"),
        "error_code": code,
        "reused": bool(payload.get("reused", False)),
    }

    if exit_code == 0:
        if result is None or "run_id" not in result:
            return Outcome("unknown_outcome", True, "keep", **{**common, "run_id": None})
        common.update(
            idle=bool(result.get("idle", False)),
            records=_records(result),
            windows_remaining=bool(result.get("windows_remaining", False)),
        )
        if common["idle"]:
            return Outcome("idle", False, "none", **common)
        if common["reused"]:
            return Outcome("reused_success", False, "none", **common)
        return Outcome("succeeded", False, "none", **common)
    if exit_code in (2, 64):
        return Outcome("refused", False, "none", **common)
    if exit_code == 75:
        # The distinct exit code of a refusal because another run holds the pipeline.
        return Outcome("busy", True, "keep", **common)
    if exit_code == 3:
        if code == "pipeline_active":
            return Outcome("busy", True, "keep", **common)
        if code in UNKNOWN_OUTCOME_CODES:
            return Outcome("unknown_outcome", True, "keep", **common)
        retry_class = payload.get("retry_class")
        common["retry_class"] = retry_class if isinstance(retry_class, str) else None
        if payload.get("retryable") is False:
            return Outcome("failed", False, "none", **common)
        return Outcome("failed", True, "new", **common)
    if exit_code == 4:
        return Outcome("cancelled", True, "new", **common)
    if exit_code == 101:
        return Outcome("panic", True, "new", **common)
    # Any other status (1, a signal, 128 and above, a negative `returncode`): the process ended
    # without a result of its own. A killed attempt is recovered when its lease expires.
    return Outcome("unknown_outcome", True, "keep", **common)
