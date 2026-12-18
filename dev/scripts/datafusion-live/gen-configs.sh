#!/usr/bin/env bash
# Writes the scratch configs of the DataFusion live proof into $CLOUD_PROOF_WORK/configs and validates them
# offline. No cloud call is made.
#
#   origin/       the correctness origin: streams pokemon, type and ability (manifest.yaml), windowed by
#                 source config. Its extract config is rewritten per window by origin-config.sh.
#   bulk/         the scale origin: the repository's PokeAPI example manifest (one stream, page 1000).
#   derived/       the correctness transform: three outputs over pokemon, type and ability.
#   derived-fail/  the same, with a type_membership SQL that fails at run time on any row.
#   derived-mismatch/  the same, with a declared column the SQL cannot meet (required, but nullable).
#   scale1, scale10, scale100/  the scale transforms: three outputs over the bulk origin's pokemon.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/datafusion/runnel ./gen-configs.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work

CONFIGS="$CLOUD_PROOF_WORK/configs"
rm -rf -- "$CONFIGS"
mkdir -p -- "$CONFIGS"

# The raw table every origin stream writes: the columns the SQL reads, plus the _runnel_data_json and
# _runnel_* columns the destination profile adds. A record field that is not declared stays in _runnel_data_json.
ORIGIN_SCHEMA='properties:
  id: {type: integer}
  name: {type: string}
  url: {type: string}
type: object
additionalProperties: true'

indent() { sed "s/^/$1/"; }

# An extract pipeline: source.yaml, pipeline.yaml, destination.yaml of one origin.
write_origin() {
    local dir="$1" id="$2" prefix="$3" manifest="$4" config="$5" streams="$6"
    cloud_proof_require_pipeline_id "$id"
    mkdir -p -- "$dir"
    cat >"$dir/source.yaml" <<EOF
api_version: runnel/v1
config:
$(printf '%s\n' "$config" | indent '  ')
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
    {
        cat <<EOF
api_version: runnel/v1
id: $id
destination: destination.yaml
kind: pipeline
limits:
  max_requests: 200
output:
  prefix: $prefix
  column_profile: runnel
  record_layout: direct
  schema:
$(printf '%s\n' "$ORIGIN_SCHEMA" | indent '    ')
  write_mode: append
source: source.yaml
streams:
EOF
        for stream in $streams; do
            printf -- '- name: %s\n  sync_mode: full_refresh\n' "$stream"
        done
    } >"$dir/pipeline.yaml"
}

# The declared table schema of each transform output, as YAML under stream_schemas.
corr_schemas() {
    cat <<'EOF'
ability_holder:
  type: object
  properties:
    ability_id: {type: integer}
    ability_name: {type: string}
    pokemon_id: {type: integer}
    pokemon_name: {type: string}
    is_hidden: {type: boolean}
    slot: {type: integer}
    ability_rank: {type: integer}
    abilities_in_window: {type: integer}
  required: [abilities_in_window]
type_membership:
  type: object
  properties:
    type_id: {type: integer}
    type_key: {type: string}
    type_name: {type: string}
    pokemon_id: {type: integer}
    pokemon_name: {type: string}
    slot: {type: integer}
    slot_kind: {type: string}
    listed_name: {type: string}
    listed_id: {type: integer}
type_summary:
  type: object
  properties:
    type_id: {type: integer}
    type_name: {type: string}
    damage_class: {type: string}
    member_count: {type: integer}
    primary_count: {type: integer}
    avg_slot: {type: number, format: decimal, x-runnel-precision: 10, x-runnel-scale: 3}
    big_decimal: {type: number, format: decimal, x-runnel-precision: 38, x-runnel-scale: 6}
    size_class: {type: string}
    extracted_at: {type: string, format: date-time}
  required: [member_count]
EOF
}

scale_schemas() {
    cat <<'EOF'
pokemon_by_initial:
  type: object
  properties:
    initial: {type: string}
    pokemon_rows: {type: integer}
    distinct_urls: {type: integer}
    min_id: {type: integer}
    max_id: {type: integer}
  required: [pokemon_rows]
pokemon_rows:
  type: object
  properties:
    source_raw_id: {type: string}
    pokemon_id: {type: integer}
    pokemon_key: {type: string}
    json_name: {type: string}
    name_class: {type: string}
    weighted_id: {type: number, format: decimal, x-runnel-precision: 14, x-runnel-scale: 2}
    extracted_at: {type: string, format: date-time}
    tenth_name: {type: string}
pokemon_segments:
  type: object
  properties:
    source_raw_id: {type: string}
    segment: {type: string}
    ordinal: {type: integer}
EOF
}

live_schemas() {
    cat <<'EOF'
hash_names:
  type: object
  properties:
    source_raw_id: {type: string}
    prefix: {type: string}
    name_md5: {type: string}
    lowered: {type: string}
    shouted: {type: string}
pokemon_type:
  type: object
  properties:
    pokemon_name: {type: string}
    type_name: {type: string}
EOF
}

# The schema of one table: the lines of `schemas` (stdin) that are indented under the table's own line.
table_schema() {
    awk -v table="$1:" '$0 == table { found = 1; next } /^[^ ]/ { found = 0 } found'
}

# A runnel-view project whose pipeline holds one transform stage, named by the pipeline's id. $5 is
# corr, live or scale; $6 is the SQL directory.
write_derived() {
    local dir="$1" id="$2" origin="$3" prefix="$4" kind="$5" sqldir="$6" streams blocks schemas inputs
    cloud_proof_require_pipeline_id "$id"
    cloud_proof_require_pipeline_id "$origin"
    mkdir -p -- "$dir/sql"
    if [[ "$kind" == corr ]]; then
        streams="pokemon type ability"
        schemas="$(corr_schemas)"
        blocks='ability_holder|ability_id, pokemon_id
type_membership|type_id, pokemon_id
type_summary|type_id'
        for table in $DF_CORR_TABLES; do cp -- "$sqldir/$table.sql" "$dir/sql/$table.sql"; done
    elif [[ "$kind" == live ]]; then
        streams="pokemon type"
        schemas="$(live_schemas)"
        blocks='hash_names|source_raw_id
pokemon_type|pokemon_name'
        for table in $DF_LIVE_TABLES; do cp -- "$sqldir/$table.sql" "$dir/sql/$table.sql"; done
    else
        streams="pokemon"
        schemas="$(scale_schemas)"
        blocks='pokemon_by_initial|initial
pokemon_rows|source_raw_id
pokemon_segments|source_raw_id, ordinal'
        for table in $DF_SCALE_TABLES; do cp -- "$sqldir/$table.sql" "$dir/sql/$table.sql"; done
    fi
    cat >"$dir/runnel.yaml" <<EOF
api_version: runnel/v1
source:
  id: pokemon-view
  type: view
  manifest: source.yaml
pipeline: pipeline.yaml
destination:
  type: gcs
  config: destination.yaml
EOF
    {
        cat <<EOF
api_version: runnel/v1
kind: runnel-view
origin:
  pipeline_id: $origin
  bucket: $CLOUD_PROOF_BUCKET
  format: parquet
streams:
EOF
        for stream in $streams; do printf '  - name: %s\n' "$stream"; done
    } >"$dir/source.yaml"
    {
        printf 'id: %s\nstreams:\n' "$id"
        for stream in $streams; do printf '  - name: %s\n    sync_mode: incremental\n' "$stream"; done
        inputs=""
        for stream in $streams; do inputs="${inputs:+$inputs, }{stream: $stream}"; done
        printf 'transform:\n  %s:\n    inputs: [%s]\n    output:\n      prefix: %s\n    outputs:\n' "$id" "$inputs" "$prefix"
        while IFS='|' read -r table key; do
            printf '      %s:\n        sql: sql/%s.sql\n        primary_key: [%s]\n        schema:\n' "$table" "$table" "$key"
            printf '%s\n' "$schemas" | table_schema "$table" | indent '        '
        done <<<"$blocks"
    } >"$dir/pipeline.yaml"
    cat >"$dir/destination.yaml" <<EOF
type: gcs
bucket: $CLOUD_PROOF_BUCKET
format: parquet
column_profile: runnel
record_layout: direct
EOF
}

SQL="$DF_SCRIPT_DIR/sql"
cp -- "$DF_SCRIPT_DIR/manifest.yaml" "$CONFIGS/manifest.yaml"
mkdir -p -- "$CONFIGS/origin"
write_origin "$CONFIGS/origin" "$DF_ORIGIN" e2e-datafusion/origin/ "$CONFIGS/manifest.yaml" \
    'pokemon_offset: 0
pokemon_limit: 600
type_offset: 0
type_limit: 12
ability_offset: 0
ability_limit: 15' "pokemon type ability"
# The scale origin uses the repository's example manifest, with the same one-call-per-two-seconds budget
# inserted before its `streams:` key.
awk '/^streams:/ {
  print "api_budget:"
  print "  type: RequestBudget"
  print "  status_codes_for_ratelimit_hit: [429]"
  print "  policies:"
  print "    - type: MovingWindowRate"
  print "      rates:"
  print "        - limit: 1"
  print "          interval: PT2S"
  print "      matchers: []"
}
{ print }' "$CLOUD_PROOF_SOURCE_MANIFEST" >"$CONFIGS/bulk-manifest.yaml"
write_origin "$CONFIGS/bulk" "$DF_BULK" e2e-datafusion/bulk/ "$CONFIGS/bulk-manifest.yaml" 'page_size: 1000' "pokemon"

write_derived "$CONFIGS/derived" "$DF_DERIVED" "$DF_ORIGIN" e2e-datafusion/derived/ corr "$SQL"

# The failing variant: type_membership casts the type name to an integer, which fails at run time on
# every row. The second output (table order) fails, the first has run and not committed.
write_derived "$CONFIGS/derived-fail" "$DF_DERIVED" "$DF_ORIGIN" e2e-datafusion/derived/ corr "$SQL"
sed 's/CAST(f.type_id AS VARCHAR) AS type_key/CAST(CAST(f.type_name AS BIGINT) AS VARCHAR) AS type_key/' \
    "$SQL/type_membership.sql" >"$CONFIGS/derived-fail/sql/type_membership.sql"
cmp -s "$SQL/type_membership.sql" "$CONFIGS/derived-fail/sql/type_membership.sql" &&
    cloud_proof_die "the failing SQL variant did not change type_membership.sql"

# The mismatch variant: type_membership declares type_key required, but the SQL cannot prove it so.
write_derived "$CONFIGS/derived-mismatch" "$DF_DERIVED" "$DF_ORIGIN" e2e-datafusion/derived/ corr "$SQL"
sed -i.bak 's/^      type_summary:$/          required: [type_key]\n      type_summary:/' \
    "$CONFIGS/derived-mismatch/pipeline.yaml"
grep -q 'required: \[type_key\]' "$CONFIGS/derived-mismatch/pipeline.yaml" ||
    cloud_proof_die "the mismatch variant did not change pipeline.yaml"
rm -f -- "$CONFIGS/derived-mismatch/pipeline.yaml.bak"

# The changed-SQL pass: substr, md5 and a join with an idle side, over the correctness origin.
write_derived "$CONFIGS/derived-live" "$DF_LIVE" "$DF_ORIGIN" e2e-datafusion/live/ live "$SQL"

for size in 1 10 100; do
    write_derived "$CONFIGS/scale$size" "runnel-e2e-df-scale$size" "$DF_BULK" "e2e-datafusion/scale$size/" scale "$SQL"
done

echo "proof: configs written to $CONFIGS" >&2

if [[ -x "$CLOUD_PROOF_BIN" ]]; then
    cloud_proof_require_binary
    for config in origin bulk; do
        "$CLOUD_PROOF_BIN" validate --pipeline "$CONFIGS/$config/pipeline.yaml" --json >/dev/null
        echo "PASS validate $config (document form)"
    done
    for config in derived derived-fail derived-mismatch derived-live scale1 scale10 scale100; do
        "$CLOUD_PROOF_BIN" validate --project "$CONFIGS/$config/runnel.yaml" --json >/dev/null
        echo "PASS validate $config (project form)"
    done
fi
