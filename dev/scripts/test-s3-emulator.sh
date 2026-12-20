#!/usr/bin/env bash
# Every emulator-backed test of the Amazon S3 destination, against the floci AWS emulator. The
# emulator is a third-party implementation: a pass shows that Runnel sends the conditional-write
# headers it should and that its commit protocol works over the S3 client against a server it did
# not write. It says nothing about Amazon's service.
#
# --local-podman (default) starts one floci container for this run only: pinned image, 768 MiB
# memory limit, published on 127.0.0.1 only, removed when the script ends.
# --external uses a loopback emulator you already run: FLOCI_AWS_ENDPOINT, default
# http://127.0.0.1:4566.
#
# A test that finds no emulator returns early and counts as passed, so the script fails when the
# emulator does not answer before the tests start.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/test-s3-emulator.sh [--local-podman|--external]'
[[ $# -le 1 ]] || { echo "$usage" >&2; exit 64; }
mode=${1:---local-podman}
image=docker.io/floci/floci:2.6.0
port=4566
container_name=
cleanup() {
  [[ -z $container_name ]] || podman rm --force "$container_name" >/dev/null 2>&1 || true
}
trap cleanup EXIT
case "$mode" in
  --external) endpoint=${FLOCI_AWS_ENDPOINT:-http://127.0.0.1:$port} ;;
  --local-podman)
    command -v podman >/dev/null || { echo '--local-podman needs podman' >&2; exit 69; }
    container_name="runnel-floci-aws-${RANDOM}-${RANDOM}"
    podman run --detach --rm --name "$container_name" --memory 768m --cpus 2 \
      --publish "127.0.0.1::$port" "$image" >/dev/null
    port=$(podman port "$container_name" "$port/tcp" | head -n 1 | sed 's/.*://')
    endpoint=http://127.0.0.1:$port
    ;;
  *) echo "$usage" >&2; exit 64 ;;
esac
ready=false
for _ in $(seq 1 60); do
  # Any HTTP answer, including an error status, shows that the server listens.
  if curl --silent --max-time 2 --output /dev/null "$endpoint/"; then ready=true; break; fi
  sleep 1
done
[[ $ready == true ]] || { echo "The floci AWS emulator did not answer at $endpoint." >&2; exit 1; }
export RUNNEL_TEST_FLOCI_AWS=1 FLOCI_AWS_ENDPOINT=$endpoint
test_log=$(mktemp)
trap 'rm -f "$test_log"; cleanup' EXIT
{
  cargo test --locked -p runnel-s3-client --test emulator_s3 -- --ignored --nocapture
  cargo test --locked -p runnel-s3 --test emulator_conformance -- --ignored --nocapture
  cargo test --locked -p runnel --features s3 --test object_store_emulators -- --ignored s3_proof:: --nocapture
  cargo test --locked -p runnel --features s3 --test emulator_repair -- --ignored s3_emulator_repair --nocapture
  cargo test --locked -p runnel --features s3 --test object_store_emulators -- --ignored drift::s3 --nocapture
  cargo test --locked -p runnel --features s3 --test object_store_emulators -- --ignored migration::s3 --nocapture
  cargo test --locked -p runnel-ops --features gcs,s3 --test emulator_object_stores -- --ignored s3:: --nocapture
  cargo test --locked -p runnel-transform-cli --features s3 --test emulator_object_stores -- --ignored s3_emulator_stage --nocapture
  cargo test --locked -p runnel-transform-cli --features s3 --test emulator_object_stores -- --ignored s3_emulator_files_source --nocapture
  cargo test --locked -p runnel --features s3,files --test emulator_files_source -- --ignored s3_emulator_run --nocapture
  cargo test --locked -p runnel-enrich-cli --features s3 --test emulator_object_stores -- --ignored s3_emulator_stage --nocapture
} 2>&1 | tee "$test_log"
# A test that finds no emulator returns early and counts as passed: a skip, or a run of no test, fails the script.
# The floor is counted by reading the `#[ignore]` attributes the commands above select: 4 client, 2 conformance, 6 repair attributes (the proof cells are more) and one each for the proof, drift, the contract migration proof (`s3_contract_migration_proof`), ops, the two stage tests and the two files-source tests (`s3_emulator_files_source_reads_a_prefix`, `s3_emulator_run_reads_a_files_prefix`).
# A filter that stops matching drops the count under it and fails the script.
dev/scripts/count-executed-tests.sh 'Amazon S3 emulator' "$test_log" 20+
