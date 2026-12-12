#!/usr/bin/env bash
# Measurements only: review raw child RSS and separate service cgroup evidence.
set -euo pipefail
cd "$(dirname "$0")/../.."
source dev/scripts/ci-environment.sh
runnel_require_hosted_linux
[[ ${RUNNEL_TEST_POSTGRES_DISPOSABLE:-} == 1 ]] || { echo 'requires disposable PostgreSQL fixture' >&2; exit 64; }
port=${RUNNEL_TEST_POSTGRES_PORT:-}
container=${RUNNEL_TEST_POSTGRES_CONTAINER:-}
if ! [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65535)); then
  echo 'requires explicit loopback PostgreSQL port' >&2
  exit 64
fi
[[ $container =~ ^[a-f0-9]{64}$ ]] || { echo 'requires hosted service container ID' >&2; exit 64; }
evidence=target/ci/postgres/memory
[[ ! -e $evidence ]] || { echo 'refusing mixed PostgreSQL memory evidence' >&2; exit 64; }
mkdir -p "$evidence"
cat > "$evidence/BOUNDARY.txt" <<'EOF'
Test-profile source child peak RSS is in GNU time rss-*.txt, separate from PostgreSQL.
The existing Rust workload checks exact requested rows, cursor and bounded batches.
Service memory.peak is a lifetime high-water mark including earlier correctness/setup.
memory.current is an instant sample; memory.max is actual, possibly max (unlimited).
Review raw memory.events deltas and OOMKilled plus actual A4_MEMORY counters and RSS.
This capture does not automatically certify cgroup limits, absence of OOM, constant
memory, minimum production sizing, writer memory or provider support.
EOF
/usr/bin/time -v true > "$evidence/time-probe.txt" 2>&1
server_pid=$(docker inspect --format '{{.State.Pid}}' "$container")
[[ $server_pid =~ ^[1-9][0-9]*$ ]]
cg_relative=$(awk -F: '$1 == "0" && $2 == "" { print $3 }' "/proc/$server_pid/cgroup")
[[ $cg_relative == /* && $cg_relative != / && $cg_relative != *..* && $cg_relative != *$'\n'* ]]
cg_dir="/sys/fs/cgroup$cg_relative"
[[ $(stat -fc %T "$cg_dir") == cgroup2fs ]]
grep -Fxq "$server_pid" "$cg_dir/cgroup.procs"
printf '%s\n' "$container" "$server_pid" "$cg_dir" > "$evidence/service-cgroup.txt"
snapshot() {
  local label=$1 metric
  [[ $(docker inspect --format '{{.State.Pid}} {{.State.Running}}' "$container") == "$server_pid true" ]] || return 1
  grep -Fxq "$server_pid" "$cg_dir/cgroup.procs" || return 1
  docker inspect --format 'id={{.Id}} image={{.Image}} pid={{.State.Pid}} oom_killed={{.State.OOMKilled}} configured_memory_bytes={{.HostConfig.Memory}}' "$container" > "$evidence/$label-service.txt" || return 1
  for metric in memory.current memory.peak memory.max memory.events memory.stat; do
    cat "$cg_dir/$metric" > "$evidence/$label-$metric.txt" || return 1
  done
}
ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
cargo test --locked -p runnel-postgres --lib --no-run --message-format=json > "$evidence/build.jsonl" 2> "$evidence/build.stderr"
test_bin=$("$ci_bin" cargo-executable --target runnel_postgres --log "$evidence/build.jsonl")
[[ -x $test_bin ]]
sha256sum "$test_bin" > "$evidence/test-binary.sha256"
for rows in 4000 40000; do
  snapshot "before-$rows"
  printf 'RUNNEL_TEST_POSTGRES_ROWS=%s /usr/bin/time -v -o rss-%s.txt %q --ignored --exact tests::memory::local_postgres_json_memory_workload --nocapture --test-threads=1\n' "$rows" "$rows" "$test_bin" > "$evidence/argv-$rows.txt"
  child_status=0
  RUNNEL_TEST_POSTGRES_ROWS=$rows /usr/bin/time -v -o "$evidence/rss-$rows.txt" \
    "$test_bin" --ignored --exact tests::memory::local_postgres_json_memory_workload \
    --nocapture --test-threads=1 > "$evidence/workload-$rows.log" 2>&1 || child_status=$?
  snapshot_status=0
  snapshot "after-$rows" || snapshot_status=$?
  printf 'child_exit=%s snapshot_exit=%s\n' "$child_status" "$snapshot_status" > "$evidence/status-$rows.txt"
  ((child_status == 0)) || exit "$child_status"
  ((snapshot_status == 0)) || exit "$snapshot_status"
  "$ci_bin" verify-harness "$evidence/workload-$rows.log"
  cat "$evidence/workload-$rows.log"
done
sha256sum --check "$evidence/test-binary.sha256"
