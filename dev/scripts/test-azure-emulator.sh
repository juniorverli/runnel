#!/usr/bin/env bash
# Every emulator-backed test of the Azure Blob Storage destination, against the floci-az emulator.
# The emulator is a third-party implementation: a pass shows that Runnel sends the conditional-write
# headers it should and that its commit protocol works over the Blob client against a server it did
# not write. It says nothing about Microsoft's service. The emulator ignores If-None-Match on Put
# Block List, so the one block-upload test is marked as expected to fail there and is not run.
#
# --local-podman (default) starts one floci-az container for this run only: pinned image, 768 MiB
# memory limit, published on 127.0.0.1 only, removed when the script ends.
# --external uses a loopback emulator you already run: RUNNEL_TEST_FLOCI_AZ, default
# http://127.0.0.1:4577. The emulator takes any account key, so the script makes one up.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/test-azure-emulator.sh [--local-podman|--external]'
[[ $# -le 1 ]] || { echo "$usage" >&2; exit 64; }
mode=${1:---local-podman}
image=docker.io/floci/floci-az:0.18.0
port=4577
container_name=
cleanup() {
  [[ -z $container_name ]] || podman rm --force "$container_name" >/dev/null 2>&1 || true
}
trap cleanup EXIT
case "$mode" in
  --external) endpoint=${RUNNEL_TEST_FLOCI_AZ:-http://127.0.0.1:$port} ;;
  --local-podman)
    command -v podman >/dev/null || { echo '--local-podman needs podman' >&2; exit 69; }
    container_name="runnel-floci-az-${RANDOM}-${RANDOM}"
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
[[ $ready == true ]] || { echo "The floci-az emulator did not answer at $endpoint." >&2; exit 1; }
account_key=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
container=runnel-conformance
curl --silent --max-time 5 --output /dev/null --request PUT \
  --header 'x-ms-version: 2021-08-06' --header 'Content-Length: 0' \
  "$endpoint/devacct/$container?restype=container"
export RUNNEL_TEST_FLOCI_AZ=$endpoint RUNNEL_TEST_FLOCI_AZ_KEY=$account_key RUNNEL_TEST_FLOCI_AZ_CONTAINER=$container
test_log=$(mktemp)
trap 'rm -f "$test_log"; cleanup' EXIT
{
  cargo test --locked -p runnel-azure-blob-client --test emulator_blob -- --ignored --skip a_block_upload_refuses_to_replace_an_existing_blob --nocapture
  cargo test --locked -p runnel-azure-blob --test emulator_conformance -- --ignored --nocapture
  cargo test --locked -p runnel --features azure --test object_store_emulators -- --ignored azure_proof:: --nocapture
  cargo test --locked -p runnel --features azure --test emulator_repair -- --ignored azure_blob_emulator_repair --nocapture
  cargo test --locked -p runnel --features azure --test object_store_emulators -- --ignored drift::azure --nocapture
  cargo test --locked -p runnel --features azure --test object_store_emulators -- --ignored migration::azure --nocapture
  cargo test --locked -p runnel-ops --features gcs,azure --test emulator_object_stores -- --ignored azure:: --nocapture
  cargo test --locked -p runnel-transform-cli --features azure --test emulator_object_stores -- --ignored azure_emulator_stage --nocapture
  cargo test --locked -p runnel-transform-cli --features azure --test emulator_object_stores -- --ignored azure_emulator_files_source --nocapture
  cargo test --locked -p runnel --features azure,files --test emulator_files_source -- --ignored azure_emulator_run --nocapture
  cargo test --locked -p runnel-enrich-cli --features azure --test emulator_object_stores -- --ignored azure_emulator_stage --nocapture
} 2>&1 | tee "$test_log"
# A test that finds no emulator returns early and counts as passed: a skip, or a run of no test, fails the script.
# The floor is counted by reading the `#[ignore]` attributes the commands above select: 6 client, 2 conformance, 6 repair attributes (the proof cells are more) and one each for the proof, drift, the contract migration proof (`azure_contract_migration_proof`), ops, the two stage tests and the two files-source tests (`azure_emulator_files_source_reads_a_prefix`, `azure_emulator_run_reads_a_files_prefix`).
# A filter that stops matching drops the count under it and fails the script.
dev/scripts/count-executed-tests.sh 'Azure Blob emulator' "$test_log" 22+
