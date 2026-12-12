#!/usr/bin/env python3
"""Runs a command, records its wall time, peak resident memory and a timeline of its stderr lines.

Run with `python3 -I timed_run.py OUT_PREFIX COMMAND [ARG...]`. Writes OUT_PREFIX.stdout and
OUT_PREFIX.stderr, and prints one JSON line: exit status, wall seconds, peak RSS in bytes (macOS
`ru_maxrss` is in bytes), and for each stderr line that starts with "transform" its second offset.
Exit status is the command's.
"""

import json
import resource
import subprocess
import sys
import threading
import time


def main(argv):
    prefix, command = argv[1], argv[2:]
    started = time.monotonic()
    timeline = []
    with open(prefix + ".stdout", "wb") as out, open(prefix + ".stderr", "wb") as err:
        child = subprocess.Popen(command, stdout=out, stderr=subprocess.PIPE)

        def pump():
            for line in child.stderr:
                err.write(line)
                err.flush()
                text = line.decode("utf-8", "replace").rstrip()
                if text.startswith("transform"):
                    timeline.append({"at": round(time.monotonic() - started, 3), "line": text[:160]})

        thread = threading.Thread(target=pump)
        thread.start()
        status = child.wait()
        thread.join()
    wall = time.monotonic() - started
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    print(
        json.dumps(
            {
                "exit": status,
                "wall_seconds": round(wall, 3),
                "peak_rss_bytes": usage.ru_maxrss,
                "user_seconds": round(usage.ru_utime, 3),
                "system_seconds": round(usage.ru_stime, 3),
                "timeline": timeline,
            }
        )
    )
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv))
