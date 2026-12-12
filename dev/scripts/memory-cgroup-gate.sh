#!/usr/bin/env bash
# Linux cgroup memory gate for the small-instance extraction profile.
#
#   dev/scripts/memory-cgroup-gate.sh pull
#   dev/scripts/memory-cgroup-gate.sh runtime-image
#   dev/scripts/memory-cgroup-gate.sh build
#   dev/scripts/memory-cgroup-gate.sh run LIMIT_MIB [EVIDENCE_DIR]
#
# `pull` fetches the toolchain and runtime images by their pinned references, so the runner holds
# exactly those artifacts. It is the only step that pulls: a tag pulled by another step does not
# provide the digest `run` inspects. `runtime-image` prints the runtime image reference, for a step
# that must start a container from the same image the gate measures.
#
# `build` compiles the workloads in dev/benchmarks/memory/tests (the `gate_*` tests) and the
# production `runnel` binary (the deploy/Dockerfile's release build with GATE_RUNNEL_FEATURES, by default
# `http,gcs,localfs,secrets,otel-otlp`, the default build, passed explicitly so the gate does not depend on the runnel
# default features)
# in the toolchain image the production deploy/Dockerfile uses, and keeps both. It is the only step that compiles;
# nothing it spends is part of a measurement.
#
# `run` starts every workload of dev/scripts/memory-gate-workloads.tsv in its own container from the
# production runtime base image with LIMIT_MIB of memory, no swap, one CPU and a memory-backed
# /tmp, so the memory of the whole process tree and its temporary files counts. A workload whose
# process is `production-binary` runs the shipped `runnel` as a child of its test binary (the
# binary is mounted at /gate/runnel, named by GATE_RUNNEL); the provider it reads from lives in
# the test process, so both are inside the same cgroup. It only collects: for each workload a
# log (the workload's output plus the cgroup's `memory.peak`, `memory.events` and `memory.max`
# read inside the container after it finished) and the exit status and OOM flag Docker
# recorded. runnel-ci memory judges that evidence against the margin and exits
# nonzero on any failure; `run` returns its status.
#
# Evidence goes to EVIDENCE_DIR (default target/memory-gate/evidence-LIMIT_MIB). Needs a GitHub-managed Linux runner with Docker
# and cgroup v2 (a kernel with `memory.peak`, 5.19 or later), Rust, and the toolchain and
# runtime images named below (GATE_TOOLCHAIN_IMAGE, GATE_RUNTIME_IMAGE). Their defaults are the
# digest-pinned references of the deploy/Dockerfile's builder and runtime stages, and
# runnel/cli/tests/dockerfile_pins.rs fails when they differ; set a variable only for a run
# that must use another image. Only `pull` pulls an image; `run` refuses when the runtime image is missing.
set -euo pipefail

cd "$(dirname "$0")/../.."
repo=$PWD
source dev/scripts/ci-environment.sh
# Refuse before Docker discovery, build, cleanup, or a daemon connection.
runnel_require_hosted_linux
toolchain_image=${GATE_TOOLCHAIN_IMAGE:-rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730}
runtime_image=${GATE_RUNTIME_IMAGE:-debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc}
target=target/memory-gate
binary=$target/memory-workloads
runnel=$target/runnel
workloads_table=dev/scripts/memory-gate-workloads.tsv
base_pages=${GATE_PAGES:-40}
[[ $base_pages =~ ^[1-9][0-9]*$ ]] || {
  echo "memory-cgroup-gate: GATE_PAGES must be a positive whole number, not '$base_pages'" >&2
  exit 2
}

# Scaled workloads run at 1x and 4x GATE_PAGES, to show a longer run does not raise the peak; the
# others run once. The verifier reads the same table.
scaled=() single=()
while IFS=$'\t' read -r name scale _; do
  case $name in '' | '#'*) continue ;; esac
  case $scale in
  scaled) scaled+=("$name") ;;
  single) single+=("$name") ;;
  *) echo "memory-cgroup-gate: bad scale '$scale' for $name in $workloads_table" >&2; exit 2 ;;
  esac
done <"$workloads_table"

die() {
  echo "memory-cgroup-gate: $*" >&2
  exit 2
}

need_docker() {
  command -v docker >/dev/null || die "docker is required"
  docker info >/dev/null 2>&1 || die "the docker daemon is not reachable"
}

pull() {
  need_docker
  local image
  for image in "$toolchain_image" "$runtime_image"; do
    docker pull --quiet "$image" >/dev/null || die "could not pull $image"
    docker image inspect "$image" >/dev/null 2>&1 || die "pulled $image but the daemon does not hold it by that reference"
    echo "pulled $image"
  done
}

build() {
  need_docker
  local ci_bin
  ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
  mkdir -p "$target"
  local cargo_home=${CARGO_HOME:-$HOME/.cargo} mounts=() dir toolchain
  # The image already has this toolchain; naming it stops rustup downloading the components
  # rust-toolchain.toml lists, as the production deploy/Dockerfile does.
  toolchain=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
  [[ -n $toolchain ]] || die "no channel in rust-toolchain.toml"
  for dir in registry git; do
    [[ -d $cargo_home/$dir ]] && mounts+=(-v "$cargo_home/$dir:/usr/local/cargo/$dir")
  done
  docker run --rm -v "$repo:/workspace" ${mounts[@]+"${mounts[@]}"} -w /workspace \
    -e CARGO_TARGET_DIR="/workspace/$target/cargo" -e CARGO_INCREMENTAL=0 \
    -e RUSTUP_TOOLCHAIN="$toolchain" \
    -e CARGO_BUILD_JOBS="${GATE_BUILD_JOBS:-4}" "$toolchain_image" \
    cargo test --locked --release -p runnel-memory-benchmark --test memory --no-run \
    --message-format=json >"$target/build.jsonl"
  "$ci_bin" cargo-executable --target memory --log "$target/build.jsonl" \
    --copy-to "$binary" --workspace-root "$repo"
  echo "built $binary"
  # The production binary, built as deploy/Dockerfile builds it.
  docker run --rm -v "$repo:/workspace" ${mounts[@]+"${mounts[@]}"} -w /workspace \
    -e CARGO_TARGET_DIR="/workspace/$target/cargo" -e CARGO_INCREMENTAL=0 \
    -e RUSTUP_TOOLCHAIN="$toolchain" \
    -e CARGO_BUILD_JOBS="${GATE_BUILD_JOBS:-4}" "$toolchain_image" \
    cargo build --locked --release --package runnel --no-default-features \
    --features "${GATE_RUNNEL_FEATURES:-http,gcs,localfs,secrets,otel-otlp}" >"$target/build-runnel.log" 2>&1 ||
    { tail -20 "$target/build-runnel.log" >&2; die "the production binary did not build"; }
  cp "$target/cargo/release/runnel" "$runnel"
  echo "built $runnel"
}

# Read inside the container once the workload ends, so a workload the kernel killed still
# leaves its cgroup record. $1 is the test name.
# shellcheck disable=SC2016 # expanded by the container's shell, not this one
# The workload's full test name is its table name behind any module path (`gate_shapes::`); a name
# that matches no test, or more than one, is a failure of the gate, not a skipped workload.
inner='
  set +e
  full=$(/gate/workloads --ignored --list 2>/dev/null | sed -n "s/: test\$//p" |
    grep -E "(^|::)$1\$")
  if [ "$(printf %s "$full" | grep -c .)" != 1 ]; then
    echo "gate: workload $1 matches $(printf %s "$full" | grep -c .) tests" >&2
    status=64
  else
    /gate/workloads --ignored --exact "$full" --nocapture --test-threads=1
    status=$?
  fi
  echo "gate-cgroup workload_exit=$status max_bytes=$(cat /sys/fs/cgroup/memory.max)" \
    "peak_bytes=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo na)" \
    "$(awk "{printf \"events_%s=%s \", \$1, \$2}" /sys/fs/cgroup/memory.events)"
  exit $status'

container=
# An interrupted run must not leave its container, and so its memory, behind.
trap '[[ -z $container ]] || docker rm -f "$container" >/dev/null 2>&1' EXIT

run_workload() {
  local limit=$1 workload=$2 pages=$3 evidence=$4
  local stem="$evidence/$workload-$pages"
  container="memory-gate-$$-$workload-$pages"
  docker run --name "$container" --memory "${limit}m" --memory-swap "${limit}m" --cpus 1 \
    --pids-limit 512 --tmpfs /tmp -v "$repo/$binary:/gate/workloads:ro" \
    -v "$repo/$runnel:/gate/runnel:ro" -e GATE_RUNNEL=/gate/runnel \
    -e GATE_PAGES="$pages" -e GATE_LIMIT_MIB="$limit" "$runtime_image" bash -c "$inner" _ "$workload" \
    >"$stem.log" 2>&1 || true
  # A container that never started has no record: the verifier then fails that workload.
  docker inspect -f 'exit_code={{.State.ExitCode}} oom_killed={{.State.OOMKilled}}' \
    "$container" >"$stem.docker" 2>/dev/null || echo "exit_code=none oom_killed=unknown" >"$stem.docker"
  docker rm -f "$container" >/dev/null 2>&1 || true
  container=
  echo "ran $workload at $pages pages: $(cat "$stem.docker")"
}

run() {
  local limit=${1:?usage: $0 run LIMIT_MIB [EVIDENCE_DIR]}
  [[ $limit =~ ^[0-9]+$ ]] || die "LIMIT_MIB must be a number"
  need_docker
  [[ -x $binary && -x $runnel ]] || die "no workload or production binary: run '$0 build' first"
  docker image inspect "$runtime_image" >/dev/null 2>&1 ||
    die "missing image $runtime_image: run '$0 pull' first"
  local evidence=${2:-$target/evidence-$limit} workload ci_bin
  ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
  mkdir -p "$evidence"
  rm -f "$evidence"/*.log "$evidence"/*.docker "$evidence/summary.json"
  for workload in "${scaled[@]}"; do
    run_workload "$limit" "$workload" "$base_pages" "$evidence"
    run_workload "$limit" "$workload" $((base_pages * 4)) "$evidence"
  done
  for workload in "${single[@]}"; do
    run_workload "$limit" "$workload" "$base_pages" "$evidence"
  done
  "$ci_bin" memory "$evidence" --limit-mib "$limit" \
    --pages "$base_pages" ${GATE_MARGIN_MIB:+--margin-mib "$GATE_MARGIN_MIB"}
}

case ${1:-} in
pull) pull ;;
runtime-image) echo "$runtime_image" ;;
build) build ;;
run) shift && run "$@" ;;
*) die "usage: $0 pull | runtime-image | build | run LIMIT_MIB [EVIDENCE_DIR]" ;;
esac
