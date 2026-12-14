#!/usr/bin/env python3
"""Check the result files of the Airflow end-to-end steps: `check_results.py <output directory>`.

Exits 1 when a step left no file or its record breaks the table of `e2e_steps.py`, and when the
two runs that committed share a run id (the second must be a run of its own, and the repeat of the
first key must return the first run's id).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from e2e_steps import STEP_ORDER, check_record  # noqa: E402


def main() -> int:
    out = Path(sys.argv[1])
    records = {}
    problems = []
    for name in STEP_ORDER:
        path = out / f"{name}.json"
        if not path.is_file():
            problems.append(f"{name}: no result file {path}")
            continue
        records[name] = json.loads(path.read_text())
        problems.extend(f"{name}: {problem}" for problem in check_record(name, records[name]))
    if "first" in records and "same_key" in records and records["first"]["run_id"] != records["same_key"]["run_id"]:
        problems.append("same_key: the repeat of the first key returned another run id")
    if "first" in records and "new_key" in records and records["first"]["run_id"] == records["new_key"]["run_id"]:
        problems.append("new_key: the new key returned the run id of the first key")
    for problem in problems:
        print(problem, file=sys.stderr)
    print("orchestrator end-to-end results: " + ("FAILED" if problems else "ok"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
