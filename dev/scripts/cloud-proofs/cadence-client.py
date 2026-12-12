#!/usr/bin/env python3
"""Client of the 30-second cadence step of the Cloud Run proof. Run with `python3 -I`.

  cadence-client.py SERVICE_URL OUT_JSONL [TICKS] [INTERVAL_SECONDS] [OVERLAP_TICK]

Every INTERVAL_SECONDS (default 30) it sends `POST /run` to the extract service with a fresh
`x-runnel-idempotency-key`, TICKS times (default 40, so 20 minutes). Half an interval after each tick
it replays the key of that tick, which the service answers from the stored run without reading the
source: the cost of a run that finds nothing new. At OVERLAP_TICK it sends two fresh requests at once.
One JSON line per request goes to OUT_JSONL: start time (UTC), kind, HTTP status, total time, time to
first byte, connect time, and the run's status, run id, reused flag and record count.

The identity token comes from the operator's gcloud login and is never printed or written. The first
HTTP 429 from the service or the source stops the loop.
"""

import datetime
import json
import subprocess
import sys
import threading
import time

url, out_path = sys.argv[1], sys.argv[2]
ticks = int(sys.argv[3]) if len(sys.argv) > 3 else 40
interval = float(sys.argv[4]) if len(sys.argv) > 4 else 30.0
overlap_tick = int(sys.argv[5]) if len(sys.argv) > 5 else 20
token = subprocess.check_output(["gcloud", "auth", "print-identity-token"], text=True).strip()
lock = threading.Lock()
stop = threading.Event()


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def post(kind, key, tick):
    started = utc_now()
    fmt = "%{http_code} %{time_total} %{time_starttransfer} %{time_connect}"
    done = subprocess.run(
        [
            "curl", "-s", "-m", "900", "-X", "POST",
            "-H", "Authorization: Bearer " + token,
            "-H", "x-runnel-idempotency-key: " + key,
            "-o", "/dev/stdout", "-w", "\n" + fmt, url + "/run",
        ],
        capture_output=True, text=True,
    )
    body, _, tail = done.stdout.rpartition("\n")
    code, total, ttfb, connect = tail.split()
    row = {
        "tick": tick, "kind": kind, "key": key, "start_utc": started, "http": int(code),
        "total_s": float(total), "ttfb_s": float(ttfb), "connect_s": float(connect),
    }
    try:
        answer = json.loads(body)
        row["status"] = answer.get("status")
        row["reused"] = answer.get("reused")
        row["run_id"] = answer.get("run_id")
        row["records"] = sum(o.get("records", 0) for o in answer.get("outputs", []))
        row["error_code"] = answer.get("code") or answer.get("error_code")
    except ValueError:
        row["body_head"] = body[:120]
    with lock:
        with open(out_path, "a") as out:
            out.write(json.dumps(row) + "\n")
    if code == "429":
        stop.set()


open(out_path, "w").close()
begin = time.monotonic()
for tick in range(1, ticks + 1):
    if stop.is_set():
        break
    key = "proof-cad-%02d" % tick
    if tick == overlap_tick:
        second = threading.Thread(target=post, args=("overlap-second", key + "-b", tick))
        second.start()
        post("overlap-first", key, tick)
        second.join()
    else:
        post("fresh", key, tick)
    time.sleep(max(0.0, begin + (tick - 0.5) * interval - time.monotonic()))
    if tick != overlap_tick and not stop.is_set():
        post("replay", key, tick)
    time.sleep(max(0.0, begin + tick * interval - time.monotonic()))
print("done", ticks)
