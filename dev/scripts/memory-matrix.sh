#!/usr/bin/env bash
# Size matrix: one fresh process per cell, each cell described by `MX_*` variables
# (dev/benchmarks/memory/tests/memory/matrix.rs and matrix_inprocess.rs).
#
#   dev/scripts/memory-matrix.sh host  CELLS_FILE [OUT_DIR]    # in this process: heap, exact error, store requests
#   dev/scripts/memory-matrix.sh linux build                   # compile for the gate image (Docker)
#   dev/scripts/memory-matrix.sh linux run LIMIT_MIB CELLS_FILE [OUT_DIR]   # shipped `runnel`, one container per cell
#
# CELLS_FILE has one cell per line: `name<TAB>MX_VAR=value MX_VAR=value ...` (`#` starts a comment).
# OUT_DIR gets one log per cell and `results.tsv` with the result lines (and, for `linux run`,
# Docker's exit code and OOM flag per cell).
#
# `host` runs the executor and the real sink in the test process against an in-memory provider and
# store (no network): the counting allocator's heap peak, the exact refusal, the run's memory
# counters and the control-store requests. It needs MATRIX_TEST_BIN (the `memory` test binary).
# MATRIX_INSTANCE_MIB (default 512) is the instance size the budgets derive from. A host figure is a
# heap figure of one process: it shows how a mechanism scales, and is not a container limit.
#
# `linux` runs the shipped `runnel run` against a scripted TLS provider and a fake Cloud Storage in a
# container with a memory limit, one CPU and no swap, as dev/scripts/memory-cgroup-gate.sh does, and
# reads the child's peak resident set and CPU time, the cgroup's `memory.peak` and Docker's OOM flag.
# It runs on a local Docker VM (colima) as a maintainer's choice, which that script refuses outside
# GitHub-hosted Linux, so it needs MATRIX_LOCAL_DOCKER=1 as a deliberate opt-in. It writes
# everything under MATRIX_TARGET (default $HOME/cargo-target-memory-gate), never inside the worktree.
set -euo pipefail

cd "$(dirname "$0")/../.."
repo=$PWD
toolchain_image=${GATE_TOOLCHAIN_IMAGE:-rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730}
runtime_image=${GATE_RUNTIME_IMAGE:-debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc}
target=${MATRIX_TARGET:-$HOME/cargo-target-memory-gate}

die() {
  echo "memory-matrix: $*" >&2
  exit 2
}

cells() {
  local file=$1
  [[ -f $file ]] || die "no cells file $file"
  grep -vE '^[[:space:]]*(#|$)' "$file"
}

host() {
  local file=${1:?usage: $0 host CELLS_FILE [OUT_DIR]} out=${2:-/tmp/memory-matrix-host}
  [[ -x ${MATRIX_TEST_BIN:-} ]] || die "set MATRIX_TEST_BIN to the memory test binary"
  mkdir -p "$out"
  local name vars line
  while IFS=$'\t' read -r name vars; do
    # shellcheck disable=SC2086 # the variables are words by design
    env MX_INSTANCE_MIB="${MATRIX_INSTANCE_MIB:-512}" $vars "$MATRIX_TEST_BIN" --ignored \
      --exact matrix::inprocess::matrix_inprocess --nocapture --test-threads=1 >"$out/$name.log" 2>&1 || true
    line=$(grep -h '^matrix-inproc-result' "$out/$name.log" | tail -1 || true)
    printf '%s\t%s\n' "$name" "${line:-no result}" >>"$out/results.tsv"
    echo "$name: ${line:-no result}"
  done < <(cells "$file")
}

linux_build() {
  [[ ${MATRIX_LOCAL_DOCKER:-} == 1 ]] || die "linux mode needs MATRIX_LOCAL_DOCKER=1 (see the header)"
  docker info >/dev/null 2>&1 || die "the docker daemon is not reachable"
  local cargo_home=${CARGO_HOME:-$HOME/.cargo} mounts=() dir toolchain
  toolchain=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
  mkdir -p "$target/out" "$target/cargo"
  for dir in registry git; do
    [[ -d $cargo_home/$dir ]] && mounts+=(-v "$cargo_home/$dir:/usr/local/cargo/$dir")
  done
  local common=(docker run --rm -v "$repo:/workspace:ro" -v "$target:/target" "${mounts[@]}" -w /workspace
    -e CARGO_TARGET_DIR=/target/cargo -e CARGO_INCREMENTAL=0 -e RUSTUP_TOOLCHAIN="$toolchain"
    -e CARGO_BUILD_JOBS="${GATE_BUILD_JOBS:-4}" "$toolchain_image")
  "${common[@]}" cargo test --locked --release -p runnel-memory-benchmark --test memory --no-run \
    --message-format=json >"$target/build.jsonl"
  python3 - "$target/build.jsonl" "$target/out/memory-workloads" <<'PY'
import json, shutil, sys
exe = None
for line in open(sys.argv[1]):
    try:
        message = json.loads(line)
    except ValueError:
        continue
    if message.get("reason") == "compiler-artifact" and message["target"]["name"] == "memory" \
            and message.get("executable"):
        exe = message["executable"]
if not exe:
    sys.exit("no memory test executable in the build log")
shutil.copy(exe.replace("/target/", sys.argv[2].rsplit("/out/", 1)[0] + "/", 1), sys.argv[2])
PY
  "${common[@]}" cargo build --locked --release --package runnel --no-default-features \
    --features "${GATE_RUNNEL_FEATURES:-http,gcs,localfs,secrets,otel-otlp}" >"$target/build-runnel.log" 2>&1 ||
    { tail -20 "$target/build-runnel.log" >&2; die "the production binary did not build"; }
  cp "$target/cargo/release/runnel" "$target/out/runnel"
  echo "built $target/out"
}

container=
trap '[[ -z $container ]] || docker rm -f "$container" >/dev/null 2>&1' EXIT

linux_run() {
  [[ ${MATRIX_LOCAL_DOCKER:-} == 1 ]] || die "linux mode needs MATRIX_LOCAL_DOCKER=1 (see the header)"
  local limit=${1:?usage: $0 linux run LIMIT_MIB CELLS_FILE [OUT_DIR]} file=${2:?cells file}
  local out=${3:-$target/evidence-$limit}
  [[ $limit =~ ^[0-9]+$ ]] || die "LIMIT_MIB must be a number"
  [[ -x $target/out/memory-workloads && -x $target/out/runnel ]] || die "run '$0 linux build' first"
  docker image inspect "$runtime_image" >/dev/null 2>&1 || die "missing image $runtime_image"
  mkdir -p "$out"
  rm -f "$out/results.tsv"
  local name vars
  while IFS=$'\t' read -r name vars; do
    local envs=() var
    for var in $vars; do envs+=(-e "$var"); done
    container="memory-matrix-$$-$name"
    docker run --name "$container" --memory "${limit}m" --memory-swap "${limit}m" --cpus 1 \
      --pids-limit 512 --tmpfs /tmp -v "$target/out/memory-workloads:/gate/workloads:ro" \
      -v "$target/out/runnel:/gate/runnel:ro" -e GATE_RUNNEL=/gate/runnel -e GATE_LIMIT_MIB="$limit" \
      -e MX_SPILL_DIR=/tmp/spill "${envs[@]}" "$runtime_image" bash -c '
        /gate/workloads --ignored --exact matrix::matrix_cell --nocapture --test-threads=1
        status=$?
        echo "matrix-cgroup workload_exit=$status max_bytes=$(cat /sys/fs/cgroup/memory.max)" \
          "peak_bytes=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo na)" \
          "cpu_usec=$(awk "/^usage_usec/{print \$2}" /sys/fs/cgroup/cpu.stat)" \
          "$(awk "{printf \"events_%s=%s \", \$1, \$2}" /sys/fs/cgroup/memory.events)"
        exit $status' >"$out/$name.log" 2>&1 || true
    local docker_state line cg
    docker_state=$(docker inspect -f 'docker_exit={{.State.ExitCode}} docker_oom={{.State.OOMKilled}}' \
      "$container" 2>/dev/null || echo 'docker_exit=none docker_oom=unknown')
    docker rm -f "$container" >/dev/null 2>&1 || true
    container=
    line=$(grep -h '^matrix-result' "$out/$name.log" | tail -1 || true)
    cg=$(grep -h '^matrix-cgroup' "$out/$name.log" | tail -1 || true)
    printf '%s\t%s\t%s\t%s\n' "$name" "${line:-no result}" "$docker_state" "$cg" >>"$out/results.tsv"
    echo "$name: ${line:-no result} $docker_state"
  done < <(cells "$file")
}

case ${1:-} in
host) shift && host "$@" ;;
linux)
  shift
  case ${1:-} in
  build) linux_build ;;
  run) shift && linux_run "$@" ;;
  *) die "usage: $0 linux build | linux run LIMIT_MIB CELLS_FILE [OUT_DIR]" ;;
  esac
  ;;
*) die "usage: $0 host CELLS_FILE [OUT_DIR] | linux build | linux run LIMIT_MIB CELLS_FILE [OUT_DIR]" ;;
esac
