#!/usr/bin/env bash
# Writes the scratch configs of the cloud proof into $CLOUD_PROOF_WORK/configs and validates
# them offline. No cloud call is made. The documents are the PokeAPI example's shape, with
# connection ids, prefixes and the bucket of this proof. The source manifest is the repository's.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run1 CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/view/runnel ./gen-configs.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work

CONFIGS="$CLOUD_PROOF_WORK/configs"
rm -rf -- "$CONFIGS"
mkdir -p -- "$CONFIGS"

# A PokeAPI origin: the example's connection document with this proof's id, prefix and page size.
# Append mode, so every run adds an object and the view grows; overwrite would replace it.
write_origin() {
    local dir="$1" id="$2" page="$3" prefix="$4" manifest="$5"
    cloud_proof_require_connection_id "$id"
    mkdir -p -- "$dir"
    cat >"$dir/source.yaml" <<EOF
api_version: runnel/v1
config:
  page_size: $page
id: pokeapi
kind: source
manifest: $manifest
EOF
    cat >"$dir/destination.yaml" <<EOF
api_version: runnel/v1
bucket: $CLOUD_PROOF_BUCKET
format: parquet
id: gcs-$id
kind: destination
type: gcs
EOF
    cat >"$dir/connection.yaml" <<EOF
api_version: runnel/v1
id: $id
destination: destination.yaml
kind: connection
output:
  prefix: $prefix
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
}

# A runnel-view derived connection. It is a project, because native sources are configured through
# the project form, and the view source reads the origin's committed view through its pointer.
write_derived() {
    local dir="$1" id="$2" origin="$3" prefix="$4" write_mode="$5"
    cloud_proof_require_connection_id "$id"
    cloud_proof_require_connection_id "$origin"
    mkdir -p -- "$dir"
    cat >"$dir/runnel.yaml" <<EOF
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
    cat >"$dir/source.yaml" <<EOF
api_version: runnel/v1
kind: runnel-view
origin:
  connection_id: $origin
  bucket: $CLOUD_PROOF_BUCKET
  format: parquet
streams:
  - name: pokemon
EOF
    cat >"$dir/connection.yaml" <<EOF
id: $id
streams:
  - name: pokemon
    sync_mode: incremental
EOF
    cat >"$dir/destination.yaml" <<EOF
type: gcs
bucket: $CLOUD_PROOF_BUCKET
prefix: $prefix
format: parquet
write_mode: $write_mode
column_profile: runnel
record_layout: direct
schema:
  type: object
  properties:
    name: {type: string}
    url: {type: string, format: uri}
  required: [name, url]
EOF
}

write_origin "$CONFIGS/origin" runnel-e2e-pokemon 200 e2e-view/pokemon/ "$CLOUD_PROOF_SOURCE_MANIFEST"
write_origin "$CONFIGS/cas" runnel-e2e-cas 200 e2e-view/cas/ "$CLOUD_PROOF_SOURCE_MANIFEST"
write_origin "$CONFIGS/bulk" runnel-e2e-pokemon-bulk 1000 e2e-view/pokemon-bulk/ "$CLOUD_PROOF_SOURCE_MANIFEST"

# A PokeAPI origin whose list path does not exist: its run fails after it claims the connection.
mkdir -p -- "$CONFIGS/failing"
sed 's/path: pokemon$/path: runnel-e2e-does-not-exist/' "$CLOUD_PROOF_SOURCE_MANIFEST" >"$CONFIGS/failing/manifest.yaml"
write_origin "$CONFIGS/failing" runnel-e2e-failing 200 e2e-view/failing/ "$CONFIGS/failing/manifest.yaml"

# A runnel-view stream must write a deduplicating mode (the M3 guard refuses append): the view source
# keys rows on _runnel_raw_id, so a replay does not duplicate them. The RSS measurement (item 5) is
# therefore of a view read with dedup buffering included.
write_derived "$CONFIGS/derived" runnel-e2e-derived runnel-e2e-pokemon e2e-view/derived/ append_deduped
write_derived "$CONFIGS/derived-rss" runnel-e2e-derived-rss runnel-e2e-pokemon-bulk e2e-view/derived-rss/ append_deduped

echo "proof: configs written to $CONFIGS" >&2

if [[ -n "${CLOUD_PROOF_BIN:-}" ]]; then
    cloud_proof_require_binary
    for config in origin cas bulk failing; do
        "$CLOUD_PROOF_BIN" validate --connection "$CONFIGS/$config/connection.yaml" --json >/dev/null
        echo "PASS validate $config (document form)"
    done
    for config in derived derived-rss; do
        "$CLOUD_PROOF_BIN" validate --project "$CONFIGS/$config/runnel.yaml" --json >/dev/null
        echo "PASS validate $config (project form)"
    done
fi
