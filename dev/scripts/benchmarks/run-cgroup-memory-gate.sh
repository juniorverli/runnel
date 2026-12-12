#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --help ]]; then
  cat <<'HELP'
Run the hosted Linux 512 MiB gate with prebuilt Linux artifacts.
GATE_WORKLOADS_BIN, GATE_RUNNEL_BIN, GATE_CI_BIN select the workload harness,
release runnel and runnel-ci. Defaults are under target/ in the repository.
GATE_MIMALLOC_LIB must name a compatible Linux libmimalloc.so.
GATE_RUNTIME_IMAGE, GATE_PAGES (40), GATE_MARGIN_MIB (350),
GATE_ARENA_MAX (2), and GATE_OUTPUT_DIR are optional. Set GATE_WORKLOADS_TMPDIR
to the harness compile-time CARGO_TARGET_TMPDIR for custom builds.
Writes per-allocator evidence and a combined report.json. Requires Docker,
Python 3, an already available runtime image, and cgroup v2 with memory.peak.
HELP
  exit 0
fi

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo"
source dev/scripts/ci-environment.sh
runnel_require_hosted_linux

die() { printf '%s\n' "$*" >&2; exit 2; }

workloads=${GATE_WORKLOADS_BIN:-target/memory-gate/memory-workloads}
runnel=${GATE_RUNNEL_BIN:-target/memory-gate/runnel}
verifier=${GATE_CI_BIN:-target/debug/runnel-ci}
mimalloc=${GATE_MIMALLOC_LIB:?Set GATE_MIMALLOC_LIB to a Linux shared library}
image=${GATE_RUNTIME_IMAGE:-debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc}
fixture_tmp=${GATE_WORKLOADS_TMPDIR:-/workspace/target/memory-gate/cargo/tmp}
[[ $fixture_tmp == /* && $fixture_tmp != / ]] || die "Expected an absolute harness temp directory"
pages=${GATE_PAGES:-40}
margin=${GATE_MARGIN_MIB:-350}
arena=${GATE_ARENA_MAX:-2}
out=${GATE_OUTPUT_DIR:-target/benchmarks/memory-$(date -u +%Y%m%dT%H%M%SZ)-$$}
[[ $pages =~ ^[1-9][0-9]{0,8}$ && $margin =~ ^[1-9][0-9]{0,2}$ &&
   $arena =~ ^[1-9][0-9]{0,8}$ ]] || die "Invalid pages, margin, or arena count"
(( margin < 512 )) || die "The margin must be below 512 MiB"
for path in "$workloads" "$runnel" "$verifier"; do
  [[ -f $path && -x $path ]] || die "Missing executable: $path"
done
[[ -f $mimalloc && -r $mimalloc ]] || die "Unreadable library: $mimalloc"
command -v python3 >/dev/null
docker image inspect "$image" >/dev/null
# Use a new directory so reports from earlier runs cannot satisfy this gate.
mkdir -p "$(dirname "$out")"
mkdir "$out"

absolute() { printf '%s/%s\n' "$(cd "$(dirname "$1")" && pwd)" "$(basename "$1")"; }
workloads=$(absolute "$workloads")
runnel=$(absolute "$runnel")
mimalloc=$(absolute "$mimalloc")

container=
cleanup() {
  if [[ -n $container ]]; then docker rm -fv "$container" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# shellcheck disable=SC2016 # Code passed to the container's Bash.
inner='
set -euo pipefail
unset LD_PRELOAD MALLOC_ARENA_MAX
case $1 in
  arena) export MALLOC_ARENA_MAX=$2 ;;
  mimalloc)
    export LD_PRELOAD=/allocator/libmimalloc.so
    bash -c '\''grep -qF /allocator/libmimalloc.so /proc/$$/maps'\''
    ;;
esac
test_name=$3
full=$(/gate/workloads --list | awk -v name="$test_name" '\''
  $2 == "test" {
    sub(/:$/, "", $1)
    n = split($1, parts, "::")
    if (parts[n] == name) print $1
  }
'\'')
[[ -n $full && $full != *$'\''\n'\''* ]] || exit 64
args=(--exact "$full" --nocapture --test-threads=1)
if [[ $test_name == gate_* ]]; then args+=(--ignored); fi
status=0
/gate/workloads "${args[@]}" || status=$?
printf "gate-cgroup workload_exit=%s max_bytes=%s peak_bytes=%s " \
  "$status" "$(cat /sys/fs/cgroup/memory.max)" "$(cat /sys/fs/cgroup/memory.peak)"
awk '\''{printf "events_%s=%s ", $1, $2} END {print ""}'\'' /sys/fs/cgroup/memory.events
exit "$status"
'

run_case() {
  local mode=$1 test_name=$2 count=$3 stem="$out/$1/$2-$3"
  local -a mounts=()
  case $fixture_tmp in
    /tmp | /tmp/*) ;;
    *) mounts+=(--tmpfs "$fixture_tmp") ;;
  esac
  container="runnel-memory-$RANDOM-$$-$mode"
  if [[ $mode == mimalloc ]]; then
    mounts+=(-v "$mimalloc:/allocator/libmimalloc.so:ro")
  fi
  docker run --pull never --name "$container" --memory 512m --memory-swap 512m \
    --cpus 1 --pids-limit 512 --network none --tmpfs /tmp -w /tmp \
    -v "$workloads:/gate/workloads:ro" -v "$runnel:/gate/runnel:ro" \
    ${mounts[@]+"${mounts[@]}"} -e GATE_RUNNEL=/gate/runnel \
    -e GATE_PAGES="$count" -e GATE_LIMIT_MIB=512 --entrypoint bash "$image" \
    -c "$inner" _ "$mode" "$arena" "$test_name" >"$stem.log" 2>&1 || true
  docker inspect -f 'exit_code={{.State.ExitCode}} oom_killed={{.State.OOMKilled}}' \
    "$container" >"$stem.docker" 2>/dev/null || printf 'exit_code=none oom_killed=unknown\n' >"$stem.docker"
  docker rm -fv "$container" >/dev/null 2>&1 || {
    # A failed create has no container to remove. Any other removal failure stops the gate.
    if [[ $(<"$stem.docker") != "exit_code=none oom_killed=unknown" ]]; then
      die "Could not remove container $container"
    fi
  }
  container=
}

spill_cases=(append_deduped_spill_peak_stays_flat_as_the_view_grows
  overwrite_deduped_spill_publishes_the_in_memory_rows_under_a_small_buffer
  a_spill_past_its_byte_cap_is_refused_and_leaves_no_file)
for mode in baseline arena mimalloc; do
  printf 'Measuring %s at 512 MiB\n' "$mode" >&2
  mkdir "$out/$mode"
  while IFS=$'\t' read -r name scale _; do
    case $name in '' | \#*) continue ;; esac
    run_case "$mode" "$name" "$pages"
    if [[ $scale == scaled ]]; then run_case "$mode" "$name" "$((pages * 4))"; fi
  done < dev/scripts/memory-gate-workloads.tsv
  for name in "${spill_cases[@]}"; do run_case "$mode" "$name" "$pages"; done
  if "$verifier" memory "$out/$mode" --limit-mib 512 --pages "$pages" --margin-mib "$margin" \
      >"$out/$mode/verifier.log" 2>&1; then
    printf '0\n' >"$out/$mode/verifier.exit"
  else
    printf '%s\n' "$?" >"$out/$mode/verifier.exit"
  fi
done

python3 - "$out" "$pages" "$margin" "$arena" "${spill_cases[@]}" <<'PY'
import json
from pathlib import Path
import re
import sys

out, pages, margin, arena, *cases = sys.argv[1:]
root = Path(out)
report = {"limit_mib": 512, "margin_mib": int(margin), "pages": int(pages),
          "runtime": "linux-cgroup-v2", "variants": {}}
for mode in ("baseline", "arena", "mimalloc"):
    directory = root / mode
    try:
        gate = json.loads((directory / "summary.json").read_text())
    except (OSError, ValueError):
        gate = None
    verifier_exit = int((directory / "verifier.exit").read_text())
    variant = {"malloc_arena_max": int(arena) if mode == "arena" else None,
               "preload_mimalloc": mode == "mimalloc", "gate": gate,
               "verifier_exit": verifier_exit, "dedup_spill": {}}
    for name in cases:
        stem = directory / f"{name}-{pages}"
        log = stem.with_suffix(".log").read_text(errors="replace")
        state = stem.with_suffix(".docker").read_text().strip()
        cgroup = re.search(
            r"^gate-cgroup workload_exit=0 max_bytes=(\d+) peak_bytes=(\d+) (.*)$",
            log, re.MULTILINE,
        )
        limit, peak = (map(int, cgroup.groups()[:2]) if cgroup else (None, None))
        events = dict(re.findall(r"events_(\w+)=(\d+)", cgroup[3])) if cgroup else {}
        heap_peaks = [int(value) for value in re.findall(r"spill peak (\d+) bytes", log)]
        cap_case = name == cases[-1]
        passed = (state == "exit_code=0 oom_killed=false"
                  and "1 passed; 0 failed" in log and limit == 512 * 1024**2
                  and 0 < peak <= int(margin) * 1024**2
                  and events.get("oom") == events.get("oom_kill") == "0"
                  and (cap_case or len(heap_peaks) == 2))
        variant["dedup_spill"][name] = {
            "passed": passed, "cgroup_peak_bytes": peak, "heap_peaks_bytes": heap_peaks,
            "fixture_spill_cap_bytes": 64 * 1024 if cap_case else None,
            "cap_refusal_verified": passed if cap_case else None,
        }
    variant["passed"] = (verifier_exit == 0 and bool(gate and gate.get("passed"))
                         and all(case["passed"] for case in variant["dedup_spill"].values()))
    report["variants"][mode] = variant
report["passed"] = all(variant["passed"] for variant in report["variants"].values())
path = root / "report.json"
path.write_text(json.dumps(report, indent=2) + "\n")
print(path)
sys.exit(0 if report["passed"] else 1)
PY
