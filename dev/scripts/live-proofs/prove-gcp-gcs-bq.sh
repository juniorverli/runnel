#!/usr/bin/env bash
# 8-1, 8-2, 36-7. Requires GCP_PROJECT, ADC, gcloud, bq, jq, and a RUNNEL_BIN with GCS and BigQuery.
# PROOF_FIXTURE_BASE_URL is an approved HTTPS endpoint ending in / (no credentials or query).
# Its GET /rows returns {"rows":[{"id":1,"day":"2025-01-01","payload":{"label":"one"}},...]}
# with unique integer ids, the same date and nonempty payload labels. It accepts start/end
# date parameters for the single incremental window and returns the same fixture in that window.
# Set PROOF_ROWS to the exact fixture row count (1..100). Evidence is retained in PROOF_OUTPUT_DIR.
# BigQuery checks the normal streaming-staging path and invocation replay. Provider job-ID
# collisions, the placeholder-job fence, and interruption during publication require fault injection.
set -euo pipefail

# Shared by the GCP proofs. All resources use a generated name and are cleaned up by the caller.
gcp() { gcloud --project "$GCP_PROJECT" --quiet "$@"; }
proof_bucket_create() {
    gcp storage buckets create "gs://$bucket" --location "$GCP_LOCATION" \
        --uniform-bucket-level-access --public-access-prevention --soft-delete-duration=0
}
proof_init() {
    : "${GCP_PROJECT:?Set GCP_PROJECT to the approved proof project}"
    [[ "$GCP_PROJECT" =~ ^[a-z][a-z0-9-]+$ ]]
    GCP_LOCATION=${GCP_LOCATION:-us-central1}
    [[ "$GCP_LOCATION" =~ ^[A-Za-z0-9-]+$ ]]
    RUNNEL_BIN=${RUNNEL_BIN:-runnel}
    tag="rnl-proof-$(date +%s)-$(openssl rand -hex 4)"
    bucket="$tag"
    out="${PROOF_OUTPUT_DIR:-$PWD}/$tag"
    mkdir -p -- "${PROOF_OUTPUT_DIR:-$PWD}"
    mkdir -m 700 -- "$out"
    export GOOGLE_CLOUD_PROJECT="$GCP_PROJECT"
    echo "Proof resources: $tag. Evidence: $out"
}
pointer_uri() {
    local prefix=$1 connection=$2
    printf 'gs://%s/%s_runnel/control/connections/%s/commit-pointer.json\n' "$bucket" "${prefix:+$prefix/}" "$connection"
}
wait_until() {
    local seconds=$1
    shift
    local deadline=$((SECONDS + seconds))
    until "$@"; do
        if (( SECONDS >= deadline )); then
            echo "Timed out waiting for $1" >&2
            return 1
        fi
        sleep 5
    done
}
verify_gcs_outputs() {
    local result=$1 uri generation digest file actual
    jq -e '.status == "succeeded" and (.outputs | length > 0)' "$result" >/dev/null
    jq -r '.outputs[] | [.uri, (.generation | tostring), .sha256] | @tsv' "$result" >"$result.objects"
    file="$result.download"
    while IFS=$'\t' read -r uri generation digest; do
        [[ "$uri" == "gs://$bucket/"* && "$generation" =~ ^[1-9][0-9]*$ && "$digest" =~ ^[0-9a-f]{64}$ ]]
        gcp storage cp "$uri#$generation" "$file"
        actual=$(shasum -a 256 "$file")
        [[ "${actual%% *}" == "$digest" ]]
    done <"$result.objects"
    rm -f -- "$file"
}

write_poke_manifest() {
    cat <<'YAML'
api_version: runnel/v1
kind: manifest
id: proof-poke
version: 1.0.0
base_url: https://pokeapi.co/api/v2/
auth: {type: none}
streams:
  - name: pokemon
    path: pokemon?limit=20
    method: GET
    records_path: [results]
    primary_key: [name]
    schema:
      type: object
      properties:
        name: {type: string}
        url: {type: string}
      required: [name, url]
YAML
}

write_fixture() {
    cat >"$out/manifest.yaml" <<YAML
api_version: runnel/v1
kind: manifest
id: proof-fixture
version: 1.0.0
base_url: "$PROOF_FIXTURE_BASE_URL"
auth: {type: none}
streams:
  - name: rows
    path: rows
    method: GET
    records_path: [rows]
    primary_key: [id]
    incremental:
      cursor_field: day
      format: '%Y-%m-%d'
      start: '2025-01-01'
      end: '2025-01-02'
      step: P1D
      granularity: P1D
      start_param: start
      end_param: end
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: {type: integer}
        day: {type: string, format: date}
        payload:
          type: object
          properties:
            label: {type: string}
          required: [label]
      required: [id, day, payload]
YAML
}

write_connection() {
    local id=$1 type=$2 format=$3 sync=$4 mode=$5 profile=$6 layout=$7
    {
        cat <<YAML
api_version: runnel/v1
kind: connection
id: $id
source:
  api_version: runnel/v1
  kind: source
  id: proof-fixture
  manifest: manifest.yaml
destination:
  api_version: runnel/v1
  kind: destination
  id: $type-proof
  type: $type
YAML
        if [[ "$type" == gcs ]]; then
            printf '  bucket: %s\n  format: %s\n  prefix: %s\n' "$bucket" "$format" "$id"
        else
            printf '  project_id: %s\n  dataset_id: %s\n  location: %s\n  table_prefix: proof\n' \
                "$GCP_PROJECT" "$dataset" "$GCP_LOCATION"
        fi
        cat <<YAML
streams: [{name: rows, sync_mode: $sync}]
commit_granularity: run
limits: {max_requests: 5, max_pages: 5, max_records: 100, deadline_seconds: 120}
output:
  write_mode: $mode
  column_profile: $profile
  record_layout: $layout
  schema:
    type: object
    properties:
      id: {type: integer}
      day: {type: string, format: date}
      payload:
        type: object
        properties:
          label: {type: string}
        required: [label]
    required: [id, day, payload]
YAML
    } >"$out/$id.yaml"
}

run_fixture() {
    local id=$1 key=$2
    "$RUNNEL_BIN" run --connection "$out/$id.yaml" --idempotency-key "$key" --json \
        >"$out/$id-$key.json" 2>"$out/$id-$key.log"
    jq -e '.status == "succeeded"' "$out/$id-$key.json" >/dev/null
}

gcs_view_count() {
    jq -er '[.streams[] | .objects[].records] | add // 0' "$1"
}

check_gcs() {
    local id=$1 expected=$2 uri old_generation new_generation manifest
    uri=$(pointer_uri "$id" "$id")
    run_fixture "$id" first
    verify_gcs_outputs "$out/$id-first.json"
    manifest=$(jq -er '.run_record | strings' "$out/$id-first.json")
    [[ "$manifest" == "gs://$bucket/"* ]]
    gcp storage cat "$manifest" >"$out/$id-run-record.json"
    jq -e --arg run "$(jq -er '.run_id' "$out/$id-first.json")" \
        '.run_id == $run and .status == "succeeded"' "$out/$id-run-record.json" >/dev/null
    old_generation=$(gcp storage objects describe "$uri" --format='value(generation)')
    gcp storage cat "$uri#$old_generation" >"$out/$id-old-pointer.json"
    [[ $(gcs_view_count "$out/$id-old-pointer.json") == "$PROOF_ROWS" ]]
    run_fixture "$id" second
    new_generation=$(gcp storage objects describe "$uri" --format='value(generation)')
    [[ "$old_generation" != "$new_generation" ]]
    gcp storage cat "$uri#$new_generation" >"$out/$id-pointer.json"
    [[ $(gcs_view_count "$out/$id-pointer.json") == "$expected" ]]
    gcp storage cat "$uri#$old_generation" >"$out/$id-pinned-pointer.json"
    cmp "$out/$id-old-pointer.json" "$out/$id-pinned-pointer.json"
    # Use the latest bytes for the rejected write, so an unexpected success cannot restore old state.
    if gcp storage cp --if-generation-match="$old_generation" "$out/$id-pointer.json" "$uri" \
        >"$out/$id-cas.log" 2>&1; then
        echo "Stale generation was accepted for $uri" >&2
        return 1
    fi
    grep -Eiq '412|conditionNotMet|precondition' "$out/$id-cas.log"
    [[ $(gcp storage objects describe "$uri" --format='value(generation)') == "$new_generation" ]]
}

bq_proof() { bq --project_id="$GCP_PROJECT" --location="$GCP_LOCATION" "$@"; }
check_bq() {
    local id=$1 expected=$2 profile=$3 layout=$4 target table raw_id envelope valid_row
    run_fixture "$id" first
    run_fixture "$id" second
    # Reissue the exact invocation after a completed operation, preserving the original evidence.
    "$RUNNEL_BIN" run --connection "$out/$id.yaml" --idempotency-key first --json >"$out/$id-replay.json"
    jq -e --arg run "$(jq -er '.run_id' "$out/$id-first.json")" \
        '.status == "succeeded" and .reused == true and .run_id == $run' "$out/$id-replay.json" >/dev/null
    gcp storage cat "$(pointer_uri '' "$id")" >"$out/$id-pointer.json"
    target=$(jq -er '.external_streams[] | [.target.project, .target.dataset, .target.table] | join(".")' "$out/$id-pointer.json")
    # The persisted external stream wraps the physical table reference in target.
    [[ "$target" == "$GCP_PROJECT.$dataset."* ]]
    table=${target##*.}
    [[ "$table" =~ ^[A-Za-z0-9_]+$ ]]
    bq_proof show --format=prettyjson "$GCP_PROJECT:$dataset.$table" >"$out/$id-table.json"
    raw_id="_${profile}_raw_id"
    if [[ "$profile/$layout" == airbyte/direct ]]; then raw_id=airbyte_raw_id; fi
    valid_row="$raw_id IS NOT NULL AND id IS NOT NULL AND day = DATE '2025-01-01' AND JSON_VALUE(payload, '$.label') != ''"
    if [[ "$layout" == legacy_raw ]]; then
        envelope="_${profile}_data"
        valid_row="$raw_id IS NOT NULL AND JSON_VALUE($envelope, '$.id') IS NOT NULL
            AND JSON_VALUE($envelope, '$.day') = '2025-01-01' AND JSON_VALUE($envelope, '$.payload.label') != ''"
    else
        jq -e '(.schema.fields | map({key: .name, value: .type}) | from_entries) |
            (.id == "INTEGER" or .id == "INT64") and .day == "DATE" and .payload == "JSON"' \
            "$out/$id-table.json" >/dev/null
    fi
    bq_proof query --use_legacy_sql=false --maximum_bytes_billed=104857600 --format=json \
        "SELECT COUNT(*) AS rows, COUNTIF($valid_row) AS valid FROM \`$target\`" >"$out/$id-count.json"
    jq -e --argjson expected "$expected" \
        'length == 1 and (.[0].rows | tonumber) == $expected and (.[0].valid | tonumber) == $expected' \
        "$out/$id-count.json" >/dev/null
}

gcp_cleanup() {
    local rc=$?
    if (( dataset_created )) && ! bq_proof rm -f -r -d "$GCP_PROJECT:$dataset"; then rc=1; fi
    if (( bucket_created )) && ! gcp storage rm --recursive "gs://$bucket"; then rc=1; fi
    exit "$rc"
}

main() {
    : "${PROOF_FIXTURE_BASE_URL:?Set PROOF_FIXTURE_BASE_URL to the approved HTTPS fixture}"
    [[ "$PROOF_FIXTURE_BASE_URL" =~ ^https://[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9._/-]*)?/$ ]]
    [[ ${PROOF_ROWS:-} =~ ^([1-9][0-9]?|100)$ ]]
    proof_init
    local command_name
    for command_name in gcloud bq jq shasum "$RUNNEL_BIN"; do command -v "$command_name" >/dev/null; done
    dataset=${tag//-/_}
    dataset_created=0 bucket_created=0
    trap gcp_cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    write_fixture
    proof_bucket_create
    bucket_created=1
    gcp storage buckets update "gs://$bucket" --versioning
    bq_proof mk --dataset --default_table_expiration=3600 "$GCP_PROJECT:$dataset"
    dataset_created=1
    export RUNNEL_CONTROL_BUCKET="$bucket"

    local sync mode format profile layout expected id
    while read -r sync mode; do
        expected=$PROOF_ROWS
        if [[ "$sync/$mode" == full_refresh/append ]]; then expected=$((PROOF_ROWS * 2)); fi
        for format in avro parquet; do
            id="gcs-$format-${sync//_/-}-${mode//_/-}"
            write_connection "$id" gcs "$format" "$sync" "$mode" runnel direct
            check_gcs "$id" "$expected"
        done
        for profile in runnel airbyte; do
            for layout in direct legacy_raw; do
                if [[ "$mode" == *_deduped && "$layout" == legacy_raw ]]; then continue; fi
                id="bq-$profile-${layout//_/-}-${sync//_/-}-${mode//_/-}"
                write_connection "$id" bigquery '' "$sync" "$mode" "$profile" "$layout"
                check_bq "$id" "$expected" "$profile" "$layout"
            done
        done
    done <<'MODES'
full_refresh append
full_refresh overwrite
full_refresh overwrite_deduped
incremental append
incremental append_deduped
MODES
    echo "GCS and BigQuery native manifest checks passed. Evidence: $out"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then main "$@"; fi
