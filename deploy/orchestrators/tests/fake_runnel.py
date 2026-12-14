#!/usr/bin/env python3
"""A stand-in for `runnel` that replays one recorded fixture.

`RUNNEL_FIXTURE` names the fixture file. The script writes the fixture's stdout and stderr, appends
its argument list to the file `RUNNEL_ARGV_LOG` when that is set, and exits with the fixture's code.
"""

from __future__ import annotations

import json
import os
import sys


def main() -> int:
    fixture = json.load(open(os.environ["RUNNEL_FIXTURE"]))
    log = os.environ.get("RUNNEL_ARGV_LOG")
    if log:
        with open(log, "a") as handle:
            handle.write(json.dumps(sys.argv[1:]) + "\n")
    sys.stdout.write(fixture["stdout"])
    sys.stderr.write(fixture["stderr"])
    return int(fixture["exit_code"])


if __name__ == "__main__":
    sys.exit(main())
