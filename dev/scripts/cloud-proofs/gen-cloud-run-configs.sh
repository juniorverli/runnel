#!/usr/bin/env bash
# Writes the two runtime config trees of the Cloud Run proof, `extract/` and `derived/`, into
# the directory given as the second argument. The caller copies that directory over
# `deploy/runtime-config/` of a scratch copy of the tree before the image build, so one image holds
# both services' configuration under /etc/runnel/extract/ and /etc/runnel/derived/.
#
#   gen-cloud-run-configs.sh BUCKET OUT_DIR [COMMANDS_FILE]
#
# It also writes the deploy commands of the proof to COMMANDS_FILE (default OUT_DIR.commands.sh,
# beside the directory, never inside it, so it cannot reach the image). The file is a list of
# commands to read and run one block at a time; this script runs none of them. It sets derived to
# max-instances 1 and concurrency 1, gives the notification the exact raw pointer object name,
# stages the Cloud Build source in the proof bucket, and gives Cloud Scheduler the full topic path.
#
# The configs name a bucket, so they are project-specific and are never committed (see
# deploy/runtime-config/README.md). The PokeAPI manifest is copied byte for byte from
# sources/pokeapi/manifest.yaml, the file sources/image-manifest-allowlist.sha256 lists.
# Prints the SHA-256 of each connection document, the values of RUNNEL_CONNECTION_CONFIG_SHA256.
set -euo pipefail

bucket="${1:?usage: gen-cloud-run-configs.sh BUCKET OUT_DIR}"
out="${2:?usage: gen-cloud-run-configs.sh BUCKET OUT_DIR}"
commands="${3:-$out.commands.sh}"
project="${RUNNEL_PROOF_PROJECT:-example-project}"
raw_id="runnel-e2e-run-raw"
derived_id="runnel-e2e-run-derived"
events_topic="projects/${project}/topics/runnel-e2e-derived-events"
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../.." && pwd)"

[[ "$bucket" =~ ^runnel-e2e-run-[a-z0-9]{8}$ ]] || {
    echo "bucket name outside the approved pattern: $bucket" >&2
    exit 2
}

rm -rf -- "$out"
mkdir -p -- "$out/extract" "$out/derived"

# Extract: the PokeAPI example's document form, append mode so each run adds one raw object.
cp -- "$root/sources/pokeapi/manifest.yaml" "$out/extract/manifest.yaml"
cat >"$out/extract/source.yaml" <<EOF
api_version: runnel/v1
config:
  page_size: 200
id: pokeapi
kind: source
manifest: manifest.yaml
EOF
cat >"$out/extract/destination.yaml" <<EOF
api_version: runnel/v1
bucket: $bucket
format: parquet
id: gcs-$raw_id
kind: destination
type: gcs
EOF
cat >"$out/extract/connection.yaml" <<EOF
api_version: runnel/v1
id: $raw_id
destination: destination.yaml
kind: connection
output:
  prefix: raw/
  column_profile: runnel
  record_layout: direct
  schema:
    properties:
      name:
        type: string
      url:
        format: uri
        type: string
    required:
    - name
    - url
    type: object
  write_mode: append
source: source.yaml
streams:
- name: pokemon
  sync_mode: full_refresh
EOF

# Derived: a project, because native sources are configured through the project form. The view
# stream writes append_deduped on _runnel_raw_id and publishes one event per row it wrote.
cat >"$out/derived/runnel.yaml" <<EOF
api_version: runnel/v1
source:
  id: pokemon-view
  type: view
  manifest: source.yaml
connection: connection.yaml
destination:
  type: gcs
  config: destination.yaml
EOF
cat >"$out/derived/source.yaml" <<EOF
api_version: runnel/v1
kind: runnel-view
origin:
  connection_id: $raw_id
  bucket: $bucket
  format: parquet
streams:
  - name: pokemon
EOF
cat >"$out/derived/connection.yaml" <<EOF
id: $derived_id
streams:
  - name: pokemon
    sync_mode: incremental
EOF
cat >"$out/derived/destination.yaml" <<EOF
type: gcs
bucket: $bucket
prefix: derived/
format: parquet
write_mode: append_deduped
column_profile: runnel
record_layout: direct
schema:
  type: object
  properties:
    name: {type: string}
    url: {type: string, format: uri}
  required: [name, url]
events:
  topic: $events_topic
  source: urn:runnel:example-org:connections:$derived_id
  key: "{{ record['name'] }}"
  attributes:
    pokemon_url: "{{ record['url'] }}"
EOF

# Cadence: the extract tree again with page_size 1000, so a run costs two PokeAPI requests, its own
# connection id and its own prefix. It feeds no derived and no notification (the notification prefix is
# the raw pointer only). Used by the 30-second cadence step of the Cloud Run proof.
cadence_id="runnel-e2e-run-cadence"
mkdir -p -- "$out/cadence"
cp -- "$root/sources/pokeapi/manifest.yaml" "$out/cadence/manifest.yaml"
sed 's/page_size: 200/page_size: 1000/' "$out/extract/source.yaml" >"$out/cadence/source.yaml"
sed -e "s/id: gcs-$raw_id/id: gcs-$cadence_id/" -e 's#prefix: raw/#prefix: cadence/#' \
    "$out/extract/destination.yaml" >"$out/cadence/destination.yaml"
sed "s/^id: $raw_id/id: $cadence_id/" "$out/extract/connection.yaml" >"$out/cadence/connection.yaml"

extract_pin="$(shasum -a 256 "$out/extract/connection.yaml" | cut -d' ' -f1)"
derived_pin="$(shasum -a 256 "$out/derived/connection.yaml" | cut -d' ' -f1)"
cadence_pin="$(shasum -a 256 "$out/cadence/connection.yaml" | cut -d' ' -f1)"

cat >"$commands" <<'TEMPLATE'
#!/usr/bin/env bash
# Commands of the Cloud Run proof. Generated by gen-cloud-run-configs.sh. Read it and run one
# block at a time; set IMAGE (a digest reference) and DERIVED_URL when a block needs them.
set -euo pipefail
export GOOGLE_CLOUD_PROJECT=@PROJECT@ P=@PROJECT@ REGION=us-central1 BUCKET=@BUCKET@
RUNSA="runnel-e2e-run@$P.iam.gserviceaccount.com"
PUSHSA="runnel-e2e-push@$P.iam.gserviceaccount.com"
gcloud auth application-default print-access-token >/dev/null && echo "adc ok"

# 1. Build. The bucket must exist first. Without --gcs-source-staging-dir, Cloud Build writes the source
#    archive to the existing bucket "$P"_cloudbuild, an object the proof would then have to delete there.
#    Staging in the proof bucket keeps it with the proof's own objects. (The proof itself used the default
#    bucket; this staging directory is the suggestion for next time and has not been run.)
gcloud builds submit ctx --config cloudbuild.yaml \
  --gcs-source-staging-dir="gs://$BUCKET/_cloudbuild-source" --project "$P" --region "$REGION"

# 2. Notification. The prefix is the exact object name of the RAW pointer. A prefix of connections/
#    loops through the derived pointer (derived writes connections/<derived id>/commit-pointer.json in the
#    same bucket). The exact name does not reduce the three notifications per extraction (one per pointer
#    write); it only prevents the loop.
gcloud storage buckets notifications create "gs://$BUCKET" --topic=runnel-e2e-raw-commits \
  --event-types=OBJECT_FINALIZE --payload-format=json \
  --object-prefix=connections/@RAW_ID@/commit-pointer.json --project "$P"

# 3. Extract: the reference settings.
gcloud run deploy runnel-e2e-extract --image "$IMAGE" --project "$P" --region "$REGION" \
  --service-account "$RUNSA" --no-allow-unauthenticated \
  --cpu 1 --memory 512Mi --concurrency 1 --min-instances 0 --max-instances 1 --timeout 900 \
  --set-env-vars "RUNNEL_CONNECTION_CONFIG_SHA256=@EXTRACT_PIN@" \
  --args=serve,--connection,/etc/runnel/extract/connection.yaml,--port,8080

# 4. Derived: concurrency 1 and max-instances 1. The proof ran derived with max-instances 2 and saw
#    502 connection_active (and once 502 commit_failed) between its own three pushes; every message was
#    redelivered and acknowledged. One instance is recommended and inferred from the cadence service,
#    which queued two simultaneous requests without error; it is not measured on derived.
gcloud run deploy runnel-e2e-derived --image "$IMAGE" --project "$P" --region "$REGION" \
  --service-account "$RUNSA" --no-allow-unauthenticated \
  --cpu 1 --memory 512Mi --concurrency 1 --min-instances 0 --max-instances 1 --timeout 900 \
  --set-env-vars "RUNNEL_CONNECTION_CONFIG_SHA256=@DERIVED_PIN@" \
  --args=serve,--project,/etc/runnel/derived/runnel.yaml,--port,8080

# 5. Invoker binding and push subscription. A new run.invoker binding takes about 30 to 60 seconds to apply;
#    the first deliveries answer 403 until then and Pub/Sub redelivers them. Bind early, or wait and retry.
gcloud run services add-iam-policy-binding runnel-e2e-derived --member="serviceAccount:$PUSHSA" \
  --role=roles/run.invoker --region "$REGION" --project "$P"
gcloud pubsub subscriptions create runnel-e2e-derived-push --topic runnel-e2e-raw-commits \
  --push-endpoint="$DERIVED_URL/pubsub" --push-auth-service-account="$PUSHSA" \
  --push-auth-token-audience="$DERIVED_URL" \
  --dead-letter-topic=runnel-e2e-dlq --max-delivery-attempts=5 --ack-deadline=600 \
  --min-retry-delay=10s --max-retry-delay=60s --project "$P"

# 6. Cadence service (the extract tree with page_size 1000), second image only.
gcloud run deploy runnel-e2e-extract-cadence --image "$IMAGE" --project "$P" --region "$REGION" \
  --service-account "$RUNSA" --no-allow-unauthenticated \
  --cpu 1 --memory 512Mi --concurrency 1 --min-instances 0 --max-instances 1 --timeout 900 \
  --set-env-vars "RUNNEL_CONNECTION_CONFIG_SHA256=@CADENCE_PIN@" \
  --args=serve,--connection,/etc/runnel/cadence/connection.yaml,--port,8080

# 7. Scheduler tick. --topic takes the FULL path: a short name is resolved in the gcloud default project
#    (production here) and the API refuses it. "jobs run" needs an ENABLED job, so a paused job is resumed
#    for the call and paused again. Delete the job afterwards.
gcloud scheduler jobs create pubsub runnel-e2e-tick --schedule="*/5 * * * *" --time-zone=Etc/UTC \
  --topic="projects/$P/topics/runnel-e2e-raw-commits" --message-body='{"tick":true}' \
  --attributes=source=scheduler-tick --location "$REGION" --project "$P"
gcloud scheduler jobs pause runnel-e2e-tick --location "$REGION" --project "$P"
gcloud scheduler jobs resume runnel-e2e-tick --location "$REGION" --project "$P"
gcloud scheduler jobs run runnel-e2e-tick --location "$REGION" --project "$P"
gcloud scheduler jobs pause runnel-e2e-tick --location "$REGION" --project "$P"
gcloud scheduler jobs delete runnel-e2e-tick --location "$REGION" --project "$P" --quiet
TEMPLATE
sed -i.bak -e "s#@PROJECT@#$project#g" -e "s#@BUCKET@#$bucket#g" -e "s#@RAW_ID@#$raw_id#g" \
    -e "s#@EXTRACT_PIN@#$extract_pin#g" -e "s#@DERIVED_PIN@#$derived_pin#g" -e "s#@CADENCE_PIN@#$cadence_pin#g" "$commands"
rm -f -- "$commands.bak"

echo "extract_sha256=$extract_pin"
echo "cadence_sha256=$cadence_pin"
echo "derived_sha256=$derived_pin"
