#!/usr/bin/env bash
# 34-13. Requires GCP_PROJECT, GCP_ZONE, and VM_RUNNEL_BIN (Linux amd64 release binary).
# VM_CANCEL_BASE_URL is an approved HTTPS fixture ending in /. GET /slow should hold an
# accepted request open for at least 30 seconds and return a valid PokeAPI-shaped result.
# The fixture makes it possible to send SIGTERM while a run is active.
# VM_IMAGE_PROJECT / VM_IMAGE_FAMILY default to Debian 12. VM_MACHINE_TYPE defaults to e2-small.
# VM_USE_IAP=1 uses an internal-only VM with IAP SSH. The chosen subnet then needs outbound
# access to GCS and the fixtures. VM_NETWORK and VM_SUBNET select a development network.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=dev/scripts/live-proofs/prove-gcp-gcs-bq.sh
source "$here/prove-gcp-gcs-bq.sh"
: "${GCP_ZONE:?Set GCP_ZONE}"
: "${VM_RUNNEL_BIN:?Set VM_RUNNEL_BIN to a Linux amd64 release binary}"
: "${VM_CANCEL_BASE_URL:?Set VM_CANCEL_BASE_URL to the approved slow HTTPS fixture}"
[[ "$VM_CANCEL_BASE_URL" =~ ^https://[A-Za-z0-9.-]+(/[A-Za-z0-9._/-]*)?/$ ]]
[[ -f "$VM_RUNNEL_BIN" && -x "$VM_RUNNEL_BIN" ]]
command -v gcloud >/dev/null
command -v jq >/dev/null
proof_init
vm="$tag"
sa_name="$tag"
sa="$sa_name@$GCP_PROJECT.iam.gserviceaccount.com"
vm_created=0 bucket_created=0 sa_created=0
cleanup() {
    local rc=$?
    if [[ -n "${stage:-}" ]]; then rm -rf -- "$stage" || rc=1; fi
    if (( vm_created )); then gcp compute instances delete "$vm" --zone "$GCP_ZONE" || rc=1; fi
    if (( bucket_created )); then gcp storage rm --recursive "gs://$bucket" || rc=1; fi
    if (( sa_created )); then gcp iam service-accounts delete "$sa" || rc=1; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

stage=$(mktemp -d)
chmod 755 "$stage"
cp -- "$VM_RUNNEL_BIN" "$stage/runnel"
cp -- "$here/../../../deploy/systemd/runnel.service" "$here/../../../deploy/systemd/runnel.timer" "$stage/"
printf 'GOOGLE_CLOUD_PROJECT=%s\n' "$GCP_PROJECT" >"$stage/runnel.env"
# One bundle: the two manifests under manifests/ and each Pipeline under pipelines/<id>/.
mkdir -p -- "$stage/bundle/manifests/proof-poke" "$stage/bundle/manifests/proof-slow"
write_poke_manifest >"$stage/bundle/manifests/proof-poke/manifest.yaml"
sed -e "s#https://pokeapi.co/api/v2/#$VM_CANCEL_BASE_URL#" -e 's/path: pokemon?limit=20/path: slow/' \
    -e 's/^id: proof-poke$/id: proof-slow/' \
    "$stage/bundle/manifests/proof-poke/manifest.yaml" >"$stage/bundle/manifests/proof-slow/manifest.yaml"
pipeline() {
    local id=$1 manifest=$2
    mkdir -p -- "$stage/bundle/pipelines/$id"
    cat >"$stage/bundle/pipelines/$id/pipeline.yaml" <<YAML
api_version: runnel/v1
kind: pipeline
id: $id
source: {manifest: $manifest}
destination: {manifest: gcs, config: {bucket: $bucket, format: parquet}}
output:
  write_mode: overwrite
  prefix: $id
  schema: {type: object, properties: {name: {type: string}, url: {type: string}}, required: [name, url]}
streams: [{name: pokemon, sync_mode: full_refresh}]
limits: {max_requests: 2, max_pages: 2, max_records: 20, deadline_seconds: 90}
YAML
}
pipeline "$tag-timer" proof-poke
pipeline "$tag-cancel" proof-slow
cat >"$stage/verify.sh" <<'REMOTE'
#!/usr/bin/env bash
set -euo pipefail
bucket=$1
tag=$2
sudo install -m 755 runnel /usr/local/bin/runnel
sudo install -d -m 755 /etc/runnel /etc/systemd/system/runnel.timer.d /etc/systemd/system/runnel.service.d
sudo cp -r bundle/. /etc/runnel/
sudo chmod -R a+rX /etc/runnel
sudo install -m 600 runnel.env /etc/runnel/runnel.env
sudo install -m 644 runnel.service runnel.timer /etc/systemd/system/
# Exercise the shipped timer and service on the proof VM without waiting for a quarter-hour.
printf '[Timer]\nOnCalendar=\nOnActiveSec=5s\nPersistent=false\n' |
    sudo tee /etc/systemd/system/runnel.timer.d/proof.conf >/dev/null
# The shipped unit runs one fixed document; the proof points it at one Pipeline of the bundle.
set_pipeline() {
    printf '[Service]\nExecStart=\nExecStart=/usr/local/bin/runnel run --pipeline /etc/runnel/pipelines/%s/pipeline.yaml --json\n' "$1" |
        sudo tee /etc/systemd/system/runnel.service.d/proof.conf >/dev/null
}
set_pipeline "$tag-timer"
sudo systemd-analyze verify /etc/systemd/system/runnel.service /etc/systemd/system/runnel.timer
sudo systemctl daemon-reload
trap 'sudo journalctl -b -u runnel.timer -u runnel.service --no-pager --output=cat >&2' EXIT

run_id() {
    sudo journalctl -b -u runnel.service --no-pager --output=cat |
        python3 -c '
import json, sys
for line in sys.stdin:
    try:
        event = json.loads(line)
    except ValueError:
        continue
    if (event.get("message") == "runnel_run_lifecycle" and event.get("phase") == ("invocation" if sys.argv[2] == "started" else "run")
            and event.get("pipeline_id") == sys.argv[1] and event.get("state") == sys.argv[2]):
        print(event["run_id"])
' "$1" "$2" | tail -n 1
}
wait_for_run() {
    local id deadline=$((SECONDS + $3))
    while (( SECONDS < deadline )); do
        id=$(run_id "$1" "$2")
        if [[ -n "$id" ]]; then printf '%s\n' "$id"; return 0; fi
        sleep 1
    done
    echo "Timed out waiting for $1 to record $2" >&2
    return 1
}
status() {
    local id=$1 run=$2 expected=$3 conn=/etc/runnel/pipelines/$1/pipeline.yaml
    runnel status --pipeline "$conn" --run-id "$run" --json |
        python3 -c '
import json, sys
value = json.load(sys.stdin)
print(json.dumps(value))
if value.get("run_id") != sys.argv[1] or value.get("state") != sys.argv[2]:
    sys.exit("Unexpected persisted run outcome")
' "$run" "$expected"
}
sudo systemctl start runnel.timer
timer_run=$(wait_for_run "$tag-timer" succeeded 150)
sudo systemctl stop runnel.timer
sudo systemctl show runnel.timer --property=LastTriggerUSec >&2
status "$tag-timer" "$timer_run" succeeded
sudo systemctl stop runnel.service
set_pipeline "$tag-cancel"
sudo systemctl daemon-reload
sudo systemctl start --no-block runnel.service
cancel_run=$(wait_for_run "$tag-cancel" started 30)
# Allow the run claim to become visible before stopping the service.
deadline=$((SECONDS + 15))
while ! status "$tag-cancel" "$cancel_run" pending >/dev/null 2>&1; do
    if (( SECONDS >= deadline )); then echo 'Cancellation run never claimed its lease' >&2; exit 1; fi
    sleep 1
done
sudo systemctl stop runnel.service
status "$tag-cancel" "$cancel_run" cancelled
REMOTE

proof_bucket_create
bucket_created=1
gcp iam service-accounts create "$sa_name" --display-name "Disposable Runnel VM proof"
sa_created=1
gcp storage buckets add-iam-policy-binding "gs://$bucket" \
    --member="serviceAccount:$sa" --role=roles/storage.objectAdmin
network=() ssh_options=()
if [[ -n "${VM_NETWORK:-}" ]]; then network+=(--network "$VM_NETWORK"); fi
if [[ -n "${VM_SUBNET:-}" ]]; then network+=(--subnet "$VM_SUBNET"); fi
if [[ "${VM_USE_IAP:-0}" == 1 ]]; then network+=(--no-address); ssh_options+=(--tunnel-through-iap); fi
gcp compute instances create "$vm" --zone "$GCP_ZONE" --machine-type "${VM_MACHINE_TYPE:-e2-small}" \
    --image-project "${VM_IMAGE_PROJECT:-debian-cloud}" --image-family "${VM_IMAGE_FAMILY:-debian-12}" \
    --service-account "$sa" --scopes cloud-platform ${network[@]+"${network[@]}" >"$out/vm-create.log"
vm_created=1
vm_ssh() {
    gcp compute ssh "$vm" --zone "$GCP_ZONE" ${ssh_options[@]+"${ssh_options[@]}"} --command "$1"
}
# shellcheck disable=SC2016 # HOME is expanded by the VM shell.
wait_until 180 vm_ssh 'command -v python3 >/dev/null && umask 077 && mkdir -p "$HOME/runnel-proof"'
gcp compute scp --recurse "$stage/"* "$vm:runnel-proof/" --zone "$GCP_ZONE" ${ssh_options[@]+"${ssh_options[@]}"}
vm_ssh "cd runnel-proof && bash verify.sh '$bucket' '$tag'" >"$out/status.jsonl" 2>"$out/journal.log"
gcp storage cat "$(pointer_uri "$tag-timer" "$tag-timer")" >"$out/timer-pointer.json"
jq -e '[.streams[].objects[].records] | add == 20' "$out/timer-pointer.json" >/dev/null
echo "VM systemd timer commit and SIGTERM cancellation passed. Evidence: $out"
