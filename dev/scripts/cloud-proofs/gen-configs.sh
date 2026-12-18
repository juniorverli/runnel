#!/usr/bin/env bash
# Writes the scratch configs of the cloud proof into $CLOUD_PROOF_WORK/configs and validates
# them offline. No cloud call is made. The documents are the PokeAPI example's shape, with
# pipeline ids, prefixes and the bucket of this proof. The source manifest is the repository's.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run1 CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/view/runnel ./gen-configs.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work

CONFIGS="$CLOUD_PROOF_WORK/configs"
rm -rf -- "$CONFIGS"
mkdir -p -- "$CONFIGS"

# A PokeAPI origin: a bundle (manifests/ and pipelines/) with this proof's id, prefix and page size.
# Append mode, so every run adds an object and the view grows; overwrite would replace it.
write_origin() {
    local dir="$1" id="$2" page="$3" prefix="$4" manifest="$5"
    cloud_proof_require_pipeline_id "$id"
    mkdir -p -- "$dir/manifests/pokeapi" "$dir/pipelines/$id"
    cp -- "$manifest" "$dir/manifests/pokeapi/manifest.yaml"
    cat >"$dir/pipelines/$id/pipeline.yaml" <<EOF
api_version: runnel/v1
kind: pipeline
id: $id
source:
  manifest: pokeapi
  config:
    page_size: $page
destination:
  manifest: gcs
  config:
    bucket: $CLOUD_PROOF_BUCKET
    format: parquet
streams:
  - name: pokemon
    sync_mode: full_refresh
output:
  prefix: $prefix
  write_mode: append
  schema:
    type: object
    properties:
      name: {type: string}
      url: {type: string, format: uri}
    required: [name, url]
EOF
}

# A runnel-view derived pipeline: the view manifest reads the origin's committed view through its pointer.
write_derived() {
    local dir="$1" id="$2" origin="$3" prefix="$4" write_mode="$5"
    cloud_proof_require_pipeline_id "$id"
    cloud_proof_require_pipeline_id "$origin"
    local origin_prefix
    origin_prefix="$(cloud_proof_data_prefix_of "$origin")"
    mkdir -p -- "$dir/manifests/pokemon-view" "$dir/pipelines/$id"
    cat >"$dir/manifests/pokemon-view/manifest.yaml" <<EOF
api_version: runnel/v1
kind: runnel-view
origin:
  pipeline_id: $origin
  bucket: $CLOUD_PROOF_BUCKET
  prefix: ${origin_prefix%/}
  format: parquet
streams:
  - name: pokemon
EOF
    cat >"$dir/pipelines/$id/pipeline.yaml" <<EOF
api_version: runnel/v1
kind: pipeline
id: $id
source:
  manifest: pokemon-view
destination:
  manifest: gcs
  config:
    bucket: $CLOUD_PROOF_BUCKET
    format: parquet
streams:
  - name: pokemon
    sync_mode: incremental
output:
  prefix: $prefix
  write_mode: $write_mode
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

# A PokeAPI origin whose list path does not exist: its run fails after it claims the pipeline.
failing_manifest="$CONFIGS/failing-manifest.yaml"
sed 's/path: pokemon$/path: runnel-e2e-does-not-exist/' "$CLOUD_PROOF_SOURCE_MANIFEST" >"$failing_manifest"
write_origin "$CONFIGS/failing" runnel-e2e-failing 200 e2e-view/failing/ "$failing_manifest"
rm -f -- "$failing_manifest"

# A runnel-view stream must write a deduplicating mode (the M3 guard refuses append): the view source
# keys rows on _runnel_raw_id, so a replay does not duplicate them. The RSS measurement (item 5) is
# therefore of a view read with dedup buffering included.
write_derived "$CONFIGS/derived" runnel-e2e-derived runnel-e2e-pokemon e2e-view/derived/ append_deduped
write_derived "$CONFIGS/derived-rss" runnel-e2e-derived-rss runnel-e2e-pokemon-bulk e2e-view/derived-rss/ append_deduped

echo "proof: configs written to $CONFIGS" >&2

if [[ -n "${CLOUD_PROOF_BIN:-}" ]]; then
    cloud_proof_require_binary
    for config in origin cas bulk failing derived derived-rss; do
        "$CLOUD_PROOF_BIN" validate --pipeline "$(cloud_proof_pipeline_file "$config")" --json >/dev/null
        echo "PASS validate $config"
    done
fi
