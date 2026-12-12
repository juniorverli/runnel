#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --help ]]; then
  cat <<'HELP'
Run E1, E2, E3, E4 and E7 using experiment-specific executable drivers.
Set CADENCE_DRIVER_DIR to a directory containing executables E1, E2, E3, E4
and E7. Each receives its experiment ID as an argument and writes one JSON
object to stdout, with environment-specific setup and diagnostics on stderr.
The object has a nonempty "metrics" object for the experiment and a "samples"
array of {"store":"...", "event_at_ms":..., "committed_at_ms":...} objects.
Use integer Unix timestamps on a common clock. Record commit time when the
destination row becomes committed. Experiments that produce no rows use [].

Required metrics by experiment:
  E1  noop_operations and data_operations (GCS operation counts per run)
  E2  cold_wall_ms and warm_wall_ms (arrays of /run wall times)
  E3  run_wall_ms and history_audits (run times and segment-count audits)
  E4  commit_failed, storage_failed (counts) and pointer_write_gap_ms (array)
  E7  push_delivery_ms (array from Pub/Sub publishTime to request log time)
Drivers get CADENCE_EVIDENCE_DIR. E4 can read E3.json and E3.log there
to analyze the same runs. E2 and E7 report nearest-rank P50 and P95.

Set SLO_STORES to the expected space-separated store IDs and SLO_P50_MS,
SLO_P95_MS, SLO_P99_MS to the allowed event-to-commit latencies. Thresholds
apply independently to every store. SLO_MIN_SAMPLES (default 1) applies per
store. CADENCE_OUTPUT_DIR selects a new directory for evidence and report.json.
Requires Python 3. Drivers supply the workload and manage their own resources.
HELP
  exit 0
fi

driver_dir=${CADENCE_DRIVER_DIR:?Set CADENCE_DRIVER_DIR; see --help}
stores=${SLO_STORES:?Set SLO_STORES; see --help}
p50=${SLO_P50_MS:?Set SLO_P50_MS}
p95=${SLO_P95_MS:?Set SLO_P95_MS}
p99=${SLO_P99_MS:?Set SLO_P99_MS}
minimum=${SLO_MIN_SAMPLES:-1}
out=${CADENCE_OUTPUT_DIR:-target/benchmarks/cadence-$(date -u +%Y%m%dT%H%M%SZ)-$$}
experiments=(E1 E2 E3 E4 E7)

command -v python3 >/dev/null
if [[ ! $p50 =~ ^(0|[1-9][0-9]{0,8})$ || ! $p95 =~ ^(0|[1-9][0-9]{0,8})$ ||
      ! $p99 =~ ^(0|[1-9][0-9]{0,8})$ || ! $minimum =~ ^[1-9][0-9]{0,8}$ ]] ||
   (( p50 > p95 || p95 > p99 )); then
  printf 'Set ordered nonnegative SLO thresholds and a positive sample minimum\n' >&2
  exit 2
fi
read -r -a store_ids <<<"$stores"
if [[ ${#store_ids[@]} -eq 0 || $stores == *$'\n'* ]]; then
  printf 'Set SLO_STORES to the expected store IDs on one line\n' >&2
  exit 2
fi
for id in "${experiments[@]}"; do
  driver="$driver_dir/$id"
  if [[ ! -f $driver || ! -x $driver ]]; then
    printf 'Missing experiment executable %s\n' "$driver" >&2
    exit 2
  fi
done

mkdir -p "$(dirname "$out")"
mkdir "$out"
export CADENCE_EVIDENCE_DIR
CADENCE_EVIDENCE_DIR=$(cd "$out" && pwd)
for id in "${experiments[@]}"; do
  printf 'Running cadence experiment %s\n' "$id" >&2
  status=0
  "$driver_dir/$id" "$id" >"$out/$id.json" 2>"$out/$id.log" || status=$?
  printf '%s\n' "$status" >"$out/$id.exit"
done

python3 - "$out" "$p50" "$p95" "$p99" "$minimum" "$stores" "${experiments[@]}" <<'PY'
import json
from pathlib import Path
import sys

directory, p50, p95, p99, minimum, stores, *experiments = sys.argv[1:]
root = Path(directory)
thresholds = {50: int(p50), 95: int(p95), 99: int(p99)}
samples = {store: [] for store in stores.split()}
report = {
    "measurement": "source_event_to_committed_destination_row",
    "percentile_method": "nearest_rank",
    "thresholds_ms": {f"p{p}": limit for p, limit in thresholds.items()},
    "min_samples_per_store": int(minimum),
    "experiments": {},
    "stores": {},
}


def nearest_rank(values, percentile):
    return values[(len(values) * percentile + 99) // 100 - 1]


def count(value):
    return type(value) is int and value >= 0


def series(metrics, key):
    values = metrics[key]
    if not isinstance(values, list) or not values or not all(count(value) for value in values):
        raise ValueError(f"{key} must be a nonempty array of nonnegative integer milliseconds")
    return sorted(values)


def experiment_summary(experiment, metrics):
    if experiment == "E1":
        for key in ("noop_operations", "data_operations"):
            operations = metrics[key]
            if not isinstance(operations, list) or not operations or any(
                not isinstance(run, dict) or not all(count(value) for value in run.values())
                for run in operations
            ):
                raise ValueError(f"{key} must contain per-run maps of operation counts")
        return {}
    if experiment == "E3":
        series(metrics, "run_wall_ms")
        audits = metrics["history_audits"]
        if not isinstance(audits, list) or not audits or any(
            not isinstance(audit, dict) or not count(audit.get("segments_verified"))
            for audit in audits
        ):
            raise ValueError("history_audits must contain results with segments_verified")
        return {}
    if experiment == "E4":
        series(metrics, "pointer_write_gap_ms")
        failures = [metrics[key] for key in ("commit_failed", "storage_failed")]
        if not all(count(value) for value in failures):
            raise ValueError("commit_failed and storage_failed must be nonnegative counts")
        return {"zero_pointer_write_failures": sum(failures) == 0}
    keys = ("cold_wall_ms", "warm_wall_ms") if experiment == "E2" else ("push_delivery_ms",)
    summary = {}
    for key in keys:
        values = series(metrics, key)
        summary[key] = {f"p{p}": nearest_rank(values, p) for p in (50, 95)}
    return summary


def reject_constant(value):
    raise ValueError(f"invalid JSON number {value}")


for experiment in experiments:
    status = int((root / f"{experiment}.exit").read_text())
    result = {"exit_code": status, "passed": False}
    report["experiments"][experiment] = result
    if status:
        result["error"] = f"driver failed, see {experiment}.log"
        continue
    try:
        data = json.loads((root / f"{experiment}.json").read_text(),
                          parse_constant=reject_constant)
        metrics, rows = data["metrics"], data["samples"]
        if not isinstance(metrics, dict) or not metrics or not isinstance(rows, list):
            raise ValueError("expected a nonempty metrics object and a samples array")
        json.dumps(metrics, allow_nan=False)
        summary = experiment_summary(experiment, metrics)
        validated = []
        for index, row in enumerate(rows):
            store = row["store"]
            event, commit = row["event_at_ms"], row["committed_at_ms"]
            if store not in samples:
                raise ValueError(f"sample {index} has an unexpected store")
            if type(event) is not int or type(commit) is not int or not 0 <= event <= commit:
                raise ValueError(f"sample {index} has invalid event or commit timestamps")
            validated.append((store, commit - event))
    except (KeyError, OSError, TypeError, ValueError) as exc:
        result["error"] = str(exc)
        continue
    for store, latency in validated:
        samples[store].append(latency)
    result.update(metrics=metrics, summary=summary, sample_count=len(validated), passed=True)

for store, values in samples.items():
    values.sort()
    count = len(values)
    percentiles = {f"p{p}": nearest_rank(values, p) if count else None
                   for p in thresholds}
    passed = count >= int(minimum) and all(
        percentiles[f"p{p}"] <= limit for p, limit in thresholds.items()
    )
    report["stores"][store] = {"sample_count": count, "latency_ms": percentiles, "passed": passed}

report["passed"] = all(result["passed"] for result in report["experiments"].values()) and all(
    result["passed"] for result in report["stores"].values()
)
path = root / "report.json"
path.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
print(path)
sys.exit(0 if report["passed"] else 1)
PY
