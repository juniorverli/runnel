#!/usr/bin/env bash
# 25-4, 25-5, 25-6, 28-13. See prove-gcp-gcs-bq.sh for common GCP/evidence settings.
# Required: GCP_REGION, PROOF_IMAGE (digest-pinned release image with Runnel Transform events), PROOF_RUNTIME_SA,
# PROOF_PUSH_SA (existing service accounts in GCP_PROJECT). The caller needs actAs on both.
# Pub/Sub's service agent must already be able to mint tokens for PROOF_PUSH_SA.
# Required parity inputs: SURVEY_READINGS_PIPELINE (the Pipeline document, inside a local bundle with
# `manifests/` and `pipelines/`, whose one Runnel Transform stage reads one day of real raw data), SURVEY_READINGS_DBT_PARQUET (local dbt export of that same day), and
# SURVEY_READINGS_COLUMNS (comma-separated business columns, including keys, in both results).
# The bundle must name the generated output bucket/prefix, supplied as @PROOF_BUCKET@
# in its YAML files; its Pipeline holds a single `transform` stage (else name it in SURVEY_READINGS_STAGE). It reads raw through its existing origin configuration.
# Optional: PROOF_POKE_PROXY (HTTPS URL ending /) and PROOF_POKE_SECRET (pinned Secret
# Manager version accessible by the runtime SA); these exercise authenticated PokeAPI input.
# Requires gcloud, curl, jq, duckdb, python3, and RUNNEL_TRANSFORM_BIN (default runnel-transform).
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=dev/scripts/live-proofs/prove-gcp-gcs-bq.sh
source "$here/prove-gcp-gcs-bq.sh"
: "${GCP_REGION:?Set GCP_REGION}"
: "${PROOF_IMAGE:?Set PROOF_IMAGE to the digest-pinned Runnel release image}"
: "${PROOF_RUNTIME_SA:?Set PROOF_RUNTIME_SA}"
: "${PROOF_PUSH_SA:?Set PROOF_PUSH_SA}"
: "${SURVEY_READINGS_PIPELINE:?Set SURVEY_READINGS_PIPELINE}"
: "${SURVEY_READINGS_DBT_PARQUET:?Set SURVEY_READINGS_DBT_PARQUET}"
: "${SURVEY_READINGS_COLUMNS:?Set SURVEY_READINGS_COLUMNS}"
[[ "$PROOF_IMAGE" =~ @sha256:[0-9a-f]{64}$ ]]
[[ "$SURVEY_READINGS_COLUMNS" =~ ^[a-z_][a-z0-9_]*(,[a-z_][a-z0-9_]*)*$ ]]
[[ -f "$SURVEY_READINGS_PIPELINE" && -f "$SURVEY_READINGS_DBT_PARQUET" ]]
grep -Eq "^[[:space:]]+bucket: [\"']?@PROOF_BUCKET@[\"']?[[:space:]]*$" "$SURVEY_READINGS_PIPELINE"
if [[ -n "${PROOF_POKE_PROXY:-}${PROOF_POKE_SECRET:-}" ]]; then
    [[ "${PROOF_POKE_PROXY:-}" =~ ^https://[A-Za-z0-9.-]+(/[A-Za-z0-9._/-]*)?/$ ]]
    [[ "${PROOF_POKE_SECRET:-}" =~ ^projects/[A-Za-z0-9-]+/secrets/[A-Za-z0-9_-]+/versions/[1-9][0-9]*$ ]]
fi
RUNNEL_TRANSFORM_BIN=${RUNNEL_TRANSFORM_BIN:-runnel-transform}
# The bundle of the parity Pipeline: the folder that holds `pipelines/`, which the manifests are read from.
survey_pipeline=$(cd -- "$(dirname -- "$SURVEY_READINGS_PIPELINE")" && pwd)/$(basename -- "$SURVEY_READINGS_PIPELINE")
survey_bundle=$(dirname -- "$survey_pipeline")
while [[ "$survey_bundle" != / && "$(basename -- "$survey_bundle")" != pipelines ]]; do
    survey_bundle=$(dirname -- "$survey_bundle")
done
[[ "$(basename -- "$survey_bundle")" == pipelines ]]
survey_bundle=$(dirname -- "$survey_bundle")
for command_name in gcloud curl jq duckdb python3 "$RUNNEL_TRANSFORM_BIN"; do command -v "$command_name" >/dev/null; done
proof_init
scheduler_location=${GCP_SCHEDULER_LOCATION:-$GCP_REGION}
extract="$tag-extract" derived="$tag-derived"
tick="$tag-tick" cadence="$tag-cadence"
raw_topic="$tag-raw" tick_topic="$tag-trigger" event_topic="$tag-events" bad_topic="$tag-bad" dlq="$tag-dlq"
topics=() subscriptions=() services=() jobs=()
created=0
cleanup() {
    local rc=$? resource
    for resource in ${jobs[@]+"${jobs[@]}"}; do
        gcp scheduler jobs delete "$resource" --location "$scheduler_location" || rc=1
    done
    for resource in ${subscriptions[@]+"${subscriptions[@]}"}; do
        gcp pubsub subscriptions delete "$resource" || rc=1
    done
    for resource in ${services[@]+"${services[@]}"}; do
        gcp run services delete "$resource" --region "$GCP_REGION" || rc=1
    done
    for resource in ${topics[@]+"${topics[@]}"}; do gcp pubsub topics delete "$resource" || rc=1; done
    if (( created )); then gcp storage rm --recursive "gs://$bucket" || rc=1; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

proof_bucket_create
created=1
gcp storage buckets add-iam-policy-binding "gs://$bucket" \
    --member="serviceAccount:$PROOF_RUNTIME_SA" --role=roles/storage.objectAdmin
project_number=$(gcp projects describe "$GCP_PROJECT" --format='value(projectNumber)')
pubsub_agent="serviceAccount:service-$project_number@gcp-sa-pubsub.iam.gserviceaccount.com"
storage_agent=$(gcp storage service-agent)
[[ "$storage_agent" == *@gs-project-accounts.iam.gserviceaccount.com ]]
for topic in "$raw_topic" "$tick_topic" "$event_topic" "$bad_topic" "$dlq"; do
    gcp pubsub topics create "$topic"
    topics+=("$topic")
done
gcp pubsub topics add-iam-policy-binding "$raw_topic" --member="serviceAccount:$storage_agent" --role=roles/pubsub.publisher
gcp pubsub topics add-iam-policy-binding "$event_topic" --member="serviceAccount:$PROOF_RUNTIME_SA" --role=roles/pubsub.publisher
gcp pubsub topics add-iam-policy-binding "$dlq" --member="$pubsub_agent" --role=roles/pubsub.publisher
for topic in "$dlq" "$event_topic"; do
    gcp pubsub subscriptions create "$topic-read" --topic "$topic" --message-retention-duration=1h
    subscriptions+=("$topic-read")
done

# The bundle the two services mount: one manifest, and one Pipeline that extracts and holds the
# Runnel Transform stage that reads what it committed. `runnel run` ignores the stage; the serve
# project below runs it with `runnel-transform run --stage`.
mkdir -p "$out/config/manifests/proof-poke" "$out/config/pipelines/$extract"
write_poke_manifest >"$out/config/manifests/proof-poke/manifest.yaml"
if [[ -n "${PROOF_POKE_PROXY:-}" ]]; then
    python3 - "$out/config/manifests/proof-poke/manifest.yaml" "$PROOF_POKE_PROXY" <<'PY'
from pathlib import Path
import sys

manifest = Path(sys.argv[1])
text = (manifest.read_text().replace("https://pokeapi.co/api/v2/", sys.argv[2])
        .replace("auth: {type: none}", 'auth: {type: bearer, token: "{{ config.proof_token }}"}'))
schema = ("config_schema:\n  type: object\n  additionalProperties: false\n  properties:\n"
          "    proof_token: {type: string, minLength: 1, secret: true}\n")
manifest.write_text(text.replace("version: 1.0.0\n", "version: 1.0.0\n" + schema, 1))
PY
fi

cat >"$out/config/pipelines/$extract/pipeline.yaml" <<YAML
api_version: runnel/v1
kind: pipeline
id: $extract
source:
  manifest: proof-poke
$(if [[ -n "${PROOF_POKE_SECRET:-}" ]]; then printf '  secrets:\n    proof_token: %s\n' "$PROOF_POKE_SECRET"; fi)
destination:
  manifest: gcs
  config:
    bucket: $bucket
    format: parquet
streams: [{name: pokemon, sync_mode: full_refresh}]
output:
  prefix: raw
  write_mode: append
  schema: {type: object, properties: {name: {type: string}, url: {type: string}}, required: [name, url]}
schedule: '* * * * *'
interval_seconds: 30
limits: {max_requests: 2, max_pages: 2, max_records: 20, deadline_seconds: 25}
transform:
  $derived:
    inputs: [{stream: pokemon}]
    output:
      prefix: derived
      events:
        topic: projects/$GCP_PROJECT/topics/$event_topic
        source: urn:runnel:proof:$derived
        key: "{{ record['name'] }}"
        commit_notifications: true
    outputs:
      pokemon:
        sql: pokemon.sql
        primary_key: [name]
        schema: {type: object, properties: {name: {type: string}, url: {type: string}}, required: [name, url]}
YAML
printf 'SELECT name, url FROM pokemon\n' >"$out/config/pipelines/$extract/pokemon.sql"
cat >"$out/config/serve.yaml" <<YAML
api_version: runnel/v1
kind: serve
limits: {max_concurrent_runs: 1, memory_bytes: 536870912, shutdown_seconds: 9}
pipelines:
  - pipeline: pipelines/$extract/pipeline.yaml
    stage: $derived
YAML
gcp storage cp --recursive "$out/config" "gs://$bucket/"
deploy() {
    local name=$1 args=$2
    gcp run deploy "$name" --image "$PROOF_IMAGE" --region "$GCP_REGION" \
        --service-account "$PROOF_RUNTIME_SA" --no-allow-unauthenticated --cpu 1 --memory 1Gi \
        --concurrency 1 --min-instances 0 --max-instances 1 --timeout 120 \
        --add-volume "name=config,type=cloud-storage,bucket=$bucket,readonly=true" \
        --add-volume-mount "volume=config,mount-path=/mnt/proof" --args "$args"
    services+=("$name")
    gcp run services add-iam-policy-binding "$name" --region "$GCP_REGION" \
        --member="serviceAccount:$PROOF_PUSH_SA" --role=roles/run.invoker
}
deploy "$extract" "serve,--pipeline,/mnt/proof/config/pipelines/$extract/pipeline.yaml,--port,8080"
deploy "$derived" 'serve,--serve-project,/mnt/proof/config/serve.yaml,--port,8080'
url() { gcp run services describe "$1" --region "$GCP_REGION" --format='value(status.url)'; }
extract_url=$(url "$extract")
derived_url=$(url "$derived")
push_subscription() {
    local topic=$1 base=$2 endpoint=$3
    gcp pubsub subscriptions create "$topic-push" --topic "$topic" \
        --push-endpoint="$base$endpoint" --push-auth-service-account="$PROOF_PUSH_SA" \
        --push-auth-token-audience="$base" --dead-letter-topic="$dlq" --max-delivery-attempts=5 \
        --ack-deadline=60 --min-retry-delay=10s --max-retry-delay=30s --message-retention-duration=1h
    subscriptions+=("$topic-push")
    gcp pubsub subscriptions add-iam-policy-binding "$topic-push" \
        --member="$pubsub_agent" --role=roles/pubsub.subscriber
}
push_subscription "$tick_topic" "$extract_url" /pubsub
push_subscription "$raw_topic" "$derived_url" "/pubsub?pipeline=$derived"
push_subscription "$bad_topic" "$derived_url" /proof-missing
gcp storage buckets notifications create "gs://$bucket" --topic "$raw_topic" --event-types OBJECT_FINALIZE \
    --payload-format json --object-prefix "raw/_runnel/control/pipelines/$extract/commit-pointer.json"
for endpoint in "$extract_url/pubsub" "$derived_url/pubsub?pipeline=$derived"; do
    [[ $(curl --disable --silent --show-error --max-time 30 --output /dev/null --write-out '%{http_code}' \
        --request POST "$endpoint") =~ ^40[13]$ ]]
done

gcp scheduler jobs create pubsub "$tick" --location "$scheduler_location" --schedule '0 0 * * *' \
    --time-zone Etc/UTC --topic "projects/$GCP_PROJECT/topics/$tick_topic" --message-body '{"tick":true}'
jobs+=("$tick")
gcp scheduler jobs run "$tick" --location "$scheduler_location"
gcp scheduler jobs pause "$tick" --location "$scheduler_location"
gcp pubsub topics publish "$bad_topic" --message "$tag-dead-letter" >"$out/bad-message.txt"
pull_until() {
    local topic=$1 filter=$2
    gcp pubsub subscriptions pull "$topic-read" --limit 50 --auto-ack --format=json >"$out/$topic-pull.json" &&
        jq -e --arg text "$tag-dead-letter" "$filter" "$out/$topic-pull.json" >/dev/null
}
# shellcheck disable=SC2016 # jq receives text via --arg.
wait_until 600 pull_until "$dlq" 'any(.[]; (.message.data | @base64d | contains($text)))'
wait_until 300 pull_until "$event_topic" 'any(.[]; .message.attributes["ce-type"] == "run.committed")'
derived_pointer=$(pointer_uri derived "$derived--pokemon")
gcp storage cat "$derived_pointer" >"$out/derived-pointer.json"
jq -e '[.streams[].objects[].records] | add == 20' "$out/derived-pointer.json" >/dev/null

# Compare multisets in both directions, including duplicate multiplicity. Do not save row data.
cp -R -- "$survey_bundle" "$out/survey-readings"
python3 - "$out/survey-readings" "$bucket" <<'PY'
from pathlib import Path
import sys

for file in Path(sys.argv[1]).rglob("*.yaml"):
    text = file.read_text()
    if "@PROOF_BUCKET@" in text:
        file.write_text(text.replace("@PROOF_BUCKET@", sys.argv[2]))
PY
survey_stage=()
if [[ -n "${SURVEY_READINGS_STAGE:-}" ]]; then survey_stage=(--stage "$SURVEY_READINGS_STAGE"); fi
"$RUNNEL_TRANSFORM_BIN" run --pipeline "$out/survey-readings/${survey_pipeline#"$survey_bundle"/}" \
    ${survey_stage[@]+"${survey_stage[@]}"} --idempotency-key "$tag-parity" --json >"$out/survey-readings.json" 2>"$out/survey-readings.log"
python3 - "$out/survey-readings.json" "$SURVEY_READINGS_DBT_PARQUET" "$SURVEY_READINGS_COLUMNS" "$bucket" <<'PY'
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

result, baseline, columns, bucket = sys.argv[1:]
def literal(value):
    return "'" + value.replace("'", "''") + "'"

run = json.loads(Path(result).read_text())
outputs = [obj for obj in run["outputs"] if obj["stream"] == "survey_readings"]
if run["status"] != "succeeded" or not outputs:
    raise SystemExit("Runnel Transform produced no survey_readings output")
with tempfile.TemporaryDirectory() as work:
    paths = []
    for idx, obj in enumerate(outputs):
        if not obj["uri"].startswith(f"gs://{bucket}/") or not re.fullmatch(r"[1-9][0-9]*", str(obj["generation"])):
            raise SystemExit("Unexpected survey_readings object reference")
        path = str(Path(work) / f"{idx}.parquet")
        subprocess.run(["gcloud", "storage", "cp", f'{obj["uri"]}#{obj["generation"]}', path],
                       check=True, stdout=sys.stderr)
        paths.append(literal(path))
    sql = f"""
        WITH actual AS (SELECT {columns} FROM read_parquet([{','.join(paths)}])),
             expected AS (SELECT {columns} FROM read_parquet({literal(str(Path(baseline).resolve()))}))
        SELECT (SELECT count(*) FROM expected) AS expected_rows,
               (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) AS extra,
               (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)) AS missing
    """
    report = subprocess.check_output(["duckdb", "-init", "/dev/null", "-json", "-c", sql], text=True)
    Path(result).with_name("survey-readings-parity.json").write_text(report)
    counts = json.loads(report)[0]
    if counts["expected_rows"] <= 0 or counts["extra"] or counts["missing"]:
        raise SystemExit("survey_readings differs from the dbt baseline")
PY

# Start shortly before a minute boundary, allow exactly 60 scheduler occurrences, and
# count distinct started runs from the extract service during that window.
python3 -c 'import time; time.sleep((40 - time.time()) % 60)'
start_epoch=$(( $(date +%s) / 60 * 60 + 60 ))
end_epoch=$((start_epoch + 3600))
gcp scheduler jobs create http "$cadence" --location "$scheduler_location" --schedule '* * * * *' \
    --time-zone Etc/UTC --uri "$extract_url/run" --http-method POST --attempt-deadline 90s \
    --max-retry-attempts 0 --oidc-service-account-email "$PROOF_PUSH_SA" --oidc-token-audience "$extract_url"
jobs+=("$cadence")
now=$(date +%s)
if (( now >= start_epoch )); then echo 'Scheduler creation missed the first minute boundary' >&2; exit 1; fi
sleep "$((end_epoch - now - 10))"
gcp scheduler jobs pause "$cadence" --location "$scheduler_location"
read -r start_time end_time < <(python3 - "$start_epoch" "$end_epoch" <<'PY'
import datetime, sys
print(*(datetime.datetime.fromtimestamp(int(x), datetime.timezone.utc).isoformat() for x in sys.argv[1:]))
PY
)
cadence_count() {
    gcp logging read "resource.type=cloud_run_revision AND resource.labels.service_name=\"$extract\" AND timestamp>=\"$start_time\" AND timestamp<\"$end_time\" AND (jsonPayload.message=runnel_run_lifecycle OR jsonPayload.message=runnel_serve_interval_skipped)" \
        --limit 2000 --format=json >"$out/e10-logs.json" &&
        jq -e '([.[].jsonPayload | select(.phase == "invocation" and .state == "started") | .run_id] | unique | length) == 120
            and ([.[].jsonPayload | select(.phase == "run" and .state == "succeeded") | .run_id] | unique | length) == 120
            and all(.[].jsonPayload; .message != "runnel_serve_interval_skipped")' "$out/e10-logs.json" >/dev/null
}
wait_until 300 cadence_count
echo "Cloud Run OIDC push, DLQ, Scheduler, Runnel Transform parity, and E10 passed. Evidence: $out"
