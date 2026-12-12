#!/usr/bin/env python3
"""Summarises a scheduled `runnel serve` Cloud Run service from its Cloud Logging entries.

  cloud-run-cadence-report.py ENTRIES_JSON [--json]
  cloud-run-cadence-report.py --self-test

ENTRIES_JSON is the output of `gcloud logging read` with `--format=json` for one service and one time
window, for example:

  gcloud logging read 'resource.type="cloud_run_revision" AND
      resource.labels.service_name="example-service" AND timestamp>="2026-01-01T00:00:00Z"' \
      --project example-project --order asc --limit 50000 --format json > entries.json

It reads only the fields Runnel and Cloud Run already log: the `runnel_run_lifecycle`,
`runnel_run_progress` and `runnel_serve_interval_skipped` events, the request log of each HTTP
request and Cloud Run's own instance start and probe lines. It prints one line per run (start,
duration, terminal state, records, pages, peak RSS, error kind) and a summary: run duration
percentiles, runs that overlapped another run, skipped interval starts, instance starts with their
time to a passing startup probe, and the request count per path and status. No value outside those
fields is read, so no record content, URL query or secret reaches the output.

Run it with `python3 -I`. `--self-test` checks the parser against a built-in fixture and needs no
network.
"""

import datetime
import json
import re
import sys

TERMINAL_STATES = ("succeeded", "idle", "failed", "cancelled")
INSTANCE_START = "Starting new instance"
PROBE_PASSED = re.compile(r"STARTUP \w+ probe succeeded after (\d+) attempts?")


def parse_time(text):
    """RFC 3339 with up to nanoseconds, as Cloud Logging writes it."""
    text = text.rstrip("Z")
    if "." in text:
        head, frac = text.split(".", 1)
        text = head + "." + frac[:6]
        return datetime.datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=datetime.timezone.utc)
    return datetime.datetime.strptime(text, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)


def latency_seconds(text):
    """Cloud Logging writes request latency as a decimal string ending in `s`."""
    return float(text.rstrip("s")) if text else None


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(fraction * (len(ordered) - 1)))))
    return ordered[index]


def summarise(entries):
    runs = {}
    skipped = 0
    requests = {}
    request_latencies = {}
    instance_starts = []
    probe_passes = []
    for entry in entries:
        stamp = entry.get("timestamp")
        if not stamp:
            continue
        when = parse_time(stamp)
        payload = entry.get("jsonPayload") or {}
        message = payload.get("message")
        if message == "runnel_run_lifecycle" and payload.get("run_id"):
            run = runs.setdefault(payload["run_id"], {"run_id": payload["run_id"]})
            state = payload.get("state")
            # `runnel serve` logs the start of an invocation (`phase: invocation`); `runnel run`
            # logs `phase: run`. The earliest start of either is the run's start.
            if state == "started" and (run.get("start") is None or when < run["start"]):
                run["start"] = when
            if state in TERMINAL_STATES and payload.get("phase") == "run":
                run["end"] = when
                run["state"] = state
                if payload.get("process_peak_rss_kib") is not None:
                    run["peak_rss_kib"] = payload["process_peak_rss_kib"]
                if isinstance(payload.get("error"), dict):
                    run["error_kind"] = payload["error"].get("kind")
                if payload.get("error_code"):
                    run["error_code"] = payload["error_code"]
        elif message == "runnel_run_progress" and payload.get("run_id"):
            run = runs.setdefault(payload["run_id"], {"run_id": payload["run_id"]})
            run["records"] = max(run.get("records", 0), payload.get("records") or 0)
            run["pages"] = max(run.get("pages", 0), payload.get("pages") or 0)
        elif message == "runnel_serve_interval_skipped":
            skipped += 1
        http = entry.get("httpRequest")
        if http and http.get("requestUrl"):
            path = "/" + http["requestUrl"].split("://", 1)[-1].split("/", 1)[-1].split("?", 1)[0]
            key = "%s %s %s" % (http.get("requestMethod", "?"), path, http.get("status", "?"))
            requests[key] = requests.get(key, 0) + 1
            seconds = latency_seconds(http.get("latency"))
            if seconds is not None:
                request_latencies.setdefault(key, []).append(seconds)
        text = entry.get("textPayload") or ""
        if text.startswith(INSTANCE_START):
            instance_starts.append(when)
        matched = PROBE_PASSED.search(text)
        if matched:
            probe_passes.append(when)
    ordered = sorted(
        (run for run in runs.values() if "start" in run),
        key=lambda run: run["start"],
    )
    for run in ordered:
        if "end" in run:
            run["duration_s"] = (run["end"] - run["start"]).total_seconds()
    overlaps = 0
    for earlier, later in zip(ordered, ordered[1:]):
        if "end" in earlier and later["start"] < earlier["end"]:
            overlaps += 1
    cold_starts = []
    for started in instance_starts:
        passed = [moment for moment in probe_passes if moment >= started]
        if passed:
            cold_starts.append((min(passed) - started).total_seconds())
    durations = [run["duration_s"] for run in ordered if "duration_s" in run]
    gaps = [
        (later["start"] - earlier["start"]).total_seconds() for earlier, later in zip(ordered, ordered[1:])
    ]
    states = {}
    for run in ordered:
        state = run.get("state", "unfinished")
        states[state] = states.get(state, 0) + 1
    return {
        "runs": ordered,
        "states": states,
        "duration_s": {
            "p50": percentile(durations, 0.5),
            "p95": percentile(durations, 0.95),
            "max": max(durations) if durations else None,
        },
        "start_gap_s": {
            "p50": percentile(gaps, 0.5),
            "max": max(gaps) if gaps else None,
        },
        "records_total": sum(run.get("records", 0) for run in ordered),
        "overlapping_runs": overlaps,
        "skipped_interval_starts": skipped,
        "instance_starts": len(instance_starts),
        "cold_start_to_ready_s": cold_starts,
        "requests": requests,
        "request_latency_p50_s": {key: percentile(values, 0.5) for key, values in request_latencies.items()},
    }


def render(summary):
    lines = ["start_utc            duration_s state      records pages peak_rss_mib error"]
    for run in summary["runs"]:
        rss = run.get("peak_rss_kib")
        lines.append(
            "%s %10s %-10s %7s %5s %12s %s"
            % (
                run["start"].strftime("%Y-%m-%dT%H:%M:%S"),
                "%.1f" % run["duration_s"] if "duration_s" in run else "-",
                run.get("state", "unfinished"),
                run.get("records", 0),
                run.get("pages", 0),
                "%.1f" % (rss / 1024) if rss is not None else "-",
                run.get("error_kind") or run.get("error_code") or "",
            )
        )
    rest = {key: value for key, value in summary.items() if key != "runs"}
    lines.append(json.dumps(rest, indent=2, sort_keys=True))
    return "\n".join(lines)


def fixture():
    def lifecycle(stamp, run_id, state, **extra):
        phase = "invocation" if state == "started" else "run"
        payload = {"message": "runnel_run_lifecycle", "run_id": run_id, "phase": phase, "state": state}
        payload.update(extra)
        return {"timestamp": stamp, "jsonPayload": payload}

    def progress(stamp, run_id, records, pages):
        payload = {"message": "runnel_run_progress", "run_id": run_id, "records": records, "pages": pages}
        return {"timestamp": stamp, "jsonPayload": payload}

    def request(stamp, path, status, latency):
        return {
            "timestamp": stamp,
            "httpRequest": {
                "requestMethod": "POST",
                "requestUrl": "https://example-service.example.com" + path,
                "status": status,
                "latency": latency,
            },
        }

    return [
        {"timestamp": "2026-01-01T00:00:00.100000000Z", "textPayload": "Starting new instance. Reason: AUTOSCALING"},
        {
            "timestamp": "2026-01-01T00:00:02.600Z",
            "textPayload": "STARTUP HTTP probe succeeded after 1 attempt for container \"c\" on path \"/readyz\".",
        },
        lifecycle("2026-01-01T00:00:03Z", "run-a", "started"),
        progress("2026-01-01T00:00:20Z", "run-a", 7, 1),
        lifecycle("2026-01-01T00:00:21.5Z", "run-a", "succeeded", process_peak_rss_kib=51200),
        request("2026-01-01T00:00:21.6Z", "/run", 200, "21.5s"),
        lifecycle("2026-01-01T00:01:03Z", "run-b", "started"),
        lifecycle("2026-01-01T00:01:13Z", "run-b", "idle"),
        request("2026-01-01T00:01:13.1Z", "/run", 200, "10.1s"),
        lifecycle("2026-01-01T00:02:03Z", "run-c", "started"),
        lifecycle("2026-01-01T00:03:30Z", "run-c", "failed", error={"kind": "timeout"}, error_code="execution_failed"),
        lifecycle("2026-01-01T00:03:05Z", "run-d", "started"),
        lifecycle("2026-01-01T00:03:40Z", "run-d", "succeeded"),
        {"timestamp": "2026-01-01T00:03:03Z", "jsonPayload": {"message": "runnel_serve_interval_skipped"}},
        request("2026-01-01T00:03:30Z", "/run", 502, "87s"),
    ]


def self_test():
    summary = summarise(fixture())
    assert [run["run_id"] for run in summary["runs"]] == ["run-a", "run-b", "run-c", "run-d"], summary["runs"]
    assert summary["runs"][0]["duration_s"] == 18.5
    assert summary["runs"][0]["records"] == 7 and summary["runs"][0]["peak_rss_kib"] == 51200
    assert summary["runs"][2]["error_kind"] == "timeout"
    assert summary["states"] == {"succeeded": 2, "idle": 1, "failed": 1}, summary["states"]
    assert summary["overlapping_runs"] == 1
    assert summary["skipped_interval_starts"] == 1
    assert summary["instance_starts"] == 1 and summary["cold_start_to_ready_s"] == [2.5]
    assert summary["requests"] == {"POST /run 200": 2, "POST /run 502": 1}, summary["requests"]
    assert summary["duration_s"]["max"] == 87.0
    assert summary["records_total"] == 7
    render(summary)
    print("self-test passed")


def main(argv):
    if argv[1:] == ["--self-test"]:
        self_test()
        return 0
    if len(argv) not in (2, 3) or (len(argv) == 3 and argv[2] != "--json"):
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    with open(argv[1], encoding="utf-8") as handle:
        entries = json.load(handle)
    summary = summarise(entries)
    if len(argv) == 3:
        print(json.dumps(summary, default=str, indent=2, sort_keys=True))
    else:
        print(render(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
