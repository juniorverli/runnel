#!/usr/bin/env bash
# Every emulator-backed test of the Cloud Storage destination, against the floci-gcp emulator. The
# emulator is a third-party implementation: a pass shows that Runnel sends the preconditions it
# should and that its commit protocol works over the real client against a server it did not write.
# It says nothing about Google's service.
#
# --local-podman (default) starts one floci-gcp container for this run only: pinned image, 768 MiB
# memory limit, published on 127.0.0.1 port 4588 only, removed when the script ends. The port is
# fixed because the resumable upload tests hang until their deadline when the emulator is reached on
# another host port (observed with 4599; the same binary passes on 4588). The script stops when 4588
# is already taken.
# --external uses a loopback emulator you already run: RUNNEL_FLOCI_GCP_ENDPOINT, default
# http://127.0.0.1:4588.
#
# A test that finds no emulator returns early and counts as passed, so the script fails when any
# test prints ": skipped, ", and it ends by printing how many tests ran, how many were ignored or
# filtered out and how many skipped themselves, failing when none ran (dev/scripts/count-executed-tests.sh).
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/test-gcs-emulator.sh [--local-podman|--external]'
[[ $# -le 1 ]] || { echo "$usage" >&2; exit 64; }
mode=${1:---local-podman}
image=docker.io/floci/floci-gcp:0.14.0
port=4588
container_name=
test_log=
cleanup() {
  [[ -z $container_name ]] || podman rm --force "$container_name" >/dev/null 2>&1 || true
  [[ -z $test_log ]] || rm -f "$test_log"
}
trap cleanup EXIT
case "$mode" in
  --external) endpoint=${RUNNEL_FLOCI_GCP_ENDPOINT:-http://127.0.0.1:$port} ;;
  --local-podman)
    command -v podman >/dev/null || { echo '--local-podman needs podman' >&2; exit 69; }
    container_name="runnel-floci-gcp-${RANDOM}-${RANDOM}"
    if curl --silent --max-time 2 --output /dev/null "http://127.0.0.1:$port/"; then
      echo "Port $port on 127.0.0.1 is already in use; stop that service or use --external." >&2
      exit 1
    fi
    podman run --detach --rm --name "$container_name" --memory 768m --cpus 2 \
      --publish "127.0.0.1:$port:$port" "$image" >/dev/null
    endpoint=http://127.0.0.1:$port
    ;;
  *) echo "$usage" >&2; exit 64 ;;
esac
for _ in $(seq 1 60); do
  curl --fail --silent --max-time 2 "$endpoint/_floci/health" >/dev/null && break
  sleep 1
done
curl --fail --silent --max-time 2 "$endpoint/_floci/health" >/dev/null || {
  echo "The floci-gcp emulator did not answer its health check at $endpoint." >&2
  exit 1
}
export RUNNEL_TEST_FLOCI_GCP=1 RUNNEL_FLOCI_GCP_ENDPOINT=$endpoint
test_log=$(mktemp)
{
  cargo test --locked -p runnel-gcs-client --test emulator_gcs --test emulator_uploads -- --ignored --nocapture
  cargo test --locked -p runnel-gcs --test emulator_conformance -- --ignored --nocapture
  cargo test --locked -p runnel-runtime --features gcs --test emulator_flat_parts_run -- --ignored --nocapture
  cargo test --locked -p runnel --test audit_regression -- --ignored emulator:: --nocapture
  cargo test --locked -p runnel --test object_store_emulators -- --ignored gcs_proof:: --nocapture
  cargo test --locked -p runnel --test emulator_repair -- --ignored gcs_emulator_repair --nocapture
  cargo test --locked -p runnel --test object_store_emulators -- --ignored drift::gcs --nocapture
  cargo test --locked -p runnel --test object_store_emulators -- --ignored migration::gcs --nocapture
  cargo test --locked -p runnel --test write_modes -- --ignored gcs:: --nocapture
  cargo test --locked -p runnel-ops --features gcs --test emulator_object_stores -- --ignored gcs:: --nocapture
  cargo test --locked -p runnel-transform-cli --test emulator_object_stores -- --ignored gcs_emulator_stage --nocapture
  cargo test --locked -p runnel-enrich-cli --test emulator_object_stores -- --ignored gcs_emulator_stage --nocapture
} 2>&1 | tee "$test_log"
if grep -q ': skipped, ' "$test_log"; then
  echo 'An emulator test skipped itself.' >&2
  exit 1
fi
# The count of what ran: the script fails when no test ran or a test binary ran none.
# The floor is counted by reading the `#[ignore]` attributes the commands above select: the 20 of the first four commands, one each for the proof, drift, the contract migration proof (`gcs_contract_migration_proof`), ops and the two stage tests, the nine of the write-mode suite (the eight scenarios and `full_gcs_resumes_after_a_crash`, each over every format of the manifest), and the fourteen `gcs_emulator_repair_*` and proof-cell tests of the repair file at the least.
# A filter that stops matching drops the count under it and fails the script.
dev/scripts/count-executed-tests.sh 'Cloud Storage emulator' "$test_log" 47+
