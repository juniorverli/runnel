#!/usr/bin/env bash
# Shared settings and guards of the DataFusion live proof. Sourced by the step scripts; not run on
# its own.
#
# It reuses the proof helpers (dev/scripts/cloud-proofs/lib.sh) and narrows their scope. Everything the
# scripts read, write or delete falls in one of these places, and nothing else in the bucket is touched:
#   project   example-project (never the gcloud default project)
#   bucket    example-bucket
#   data      e2e-datafusion/
#   control   {connections,runs,commits,outcomes,derived-outputs}/runnel-e2e-df-*

DF_SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../cloud-proofs/lib.sh
source "$DF_SCRIPT_DIR/../cloud-proofs/lib.sh"

CLOUD_PROOF_DATA_PREFIX="e2e-datafusion/"
CLOUD_PROOF_CONNECTION_PREFIX="runnel-e2e-df-"
DF_ORIGIN=runnel-e2e-df-origin
DF_BULK=runnel-e2e-df-bulk
DF_DERIVED=runnel-e2e-df-derived
DF_SCALE_IDS="runnel-e2e-df-scale1 runnel-e2e-df-scale10 runnel-e2e-df-scale100"
# The tables of the correctness transform and of the scale transform.
DF_CORR_TABLES="ability_holder type_membership type_summary"
DF_SCALE_TABLES="pokemon_by_initial pokemon_rows pokemon_segments"
# The derived connection of the changed-SQL pass and its tables.
DF_LIVE=runnel-e2e-df-live
DF_LIVE_TABLES="hash_names pokemon_type"
# Every connection id this proof can create, output connections included. Cleanup works from this
# list and never from a pattern.
DF_OWN_CONNECTIONS="$DF_ORIGIN $DF_BULK $DF_DERIVED"
for _id in $DF_SCALE_IDS; do DF_OWN_CONNECTIONS="$DF_OWN_CONNECTIONS $_id"; done
DF_OWN_CONNECTIONS="$DF_OWN_CONNECTIONS $DF_LIVE"
for _table in $DF_LIVE_TABLES; do DF_OWN_CONNECTIONS="$DF_OWN_CONNECTIONS ${DF_LIVE}--${_table}"; done
for _id in $DF_DERIVED $DF_SCALE_IDS; do
    case "$_id" in
        "$DF_DERIVED") _tables="$DF_CORR_TABLES" ;;
        *) _tables="$DF_SCALE_TABLES" ;;
    esac
    for _table in $_tables; do DF_OWN_CONNECTIONS="$DF_OWN_CONNECTIONS ${_id}--${_table}"; done
done
unset _id _table _tables
CLOUD_PROOF_OWN_CONNECTIONS="$DF_OWN_CONNECTIONS"
# The stream key of a PokeAPI stream in a commit pointer.
df_stream_key() { printf '[null,"%s"]' "$1"; }

# A connection id this proof may use: the df prefix, then lowercase letters, digits, hyphens and the
# `--` that joins an input connection and an output table.
cloud_proof_require_connection_id() {
    local id="$1"
    [[ "$id" =~ ^runnel-e2e-df-[a-z0-9_-]{1,80}$ ]] ||
        cloud_proof_die "connection id outside the approved names: $id"
}

cloud_proof_in_scope() {
    case "$1" in
        "$CLOUD_PROOF_DATA_PREFIX"*) return 0 ;;
        connections/runnel-e2e-df-*) return 0 ;;
        runs/runnel-e2e-df-*) return 0 ;;
        commits/runnel-e2e-df-*) return 0 ;;
        outcomes/runnel-e2e-df-*) return 0 ;;
        derived-outputs/runnel-e2e-df-*) return 0 ;;
        *) return 1 ;;
    esac
}

# The control and data prefixes of the connections named in $@. A connection's data lives under
# e2e-datafusion/<short name>/, the convention of gen-configs.sh; the transform's output
# connections write under their input connection's destination prefix.
cloud_proof_prefixes_for() {
    local id short
    for id in "$@"; do
        cloud_proof_require_connection_id "$id"
        short="${id#"$CLOUD_PROOF_CONNECTION_PREFIX"}"
        echo "connections/$id/"
        echo "runs/$id/"
        echo "commits/$id/"
        echo "outcomes/$id/"
        echo "derived-outputs/$id.json"
        case "$id" in
            *--*) ;;
            *) echo "${CLOUD_PROOF_DATA_PREFIX}${short}/" ;;
        esac
    done
}

DF_BIN_DEFAULT="$HOME/runnel-proof-bin/datafusion/runnel"
CLOUD_PROOF_BIN="${CLOUD_PROOF_BIN:-$DF_BIN_DEFAULT}"

# The stderr marker the transform stage prints when an output run commits.
df_commit_marker() { printf 'transform output %s: committed by run' "$1"; }

# Runs the connection once. Usage: df_run LABEL KIND PATH, KIND is --connection or --project. The
# answer goes to $OUT/LABEL.stdout, the log to $OUT/LABEL.stderr, the exit status is printed.
df_run() {
    local label="$1" kind="$2" path="$3" status
    set +e
    "$CLOUD_PROOF_BIN" run "$kind" "$path" --json >"$OUT/$label.stdout" 2>"$OUT/$label.stderr"
    status=$?
    set -e
    echo "$status"
}

# Downloads the whole view of one stream of a connection into $3 and checks every object against
# its pointer reference. The pointer is saved at $4.
df_fetch_view() {
    local connection="$1" stream="$2" dir="$3" pointer="$4"
    cloud_proof_fetch_pointer "$connection" "$pointer"
    cloud_proof_download_view "$pointer" "$stream" "$dir"
}

# Rewrites the extract config of the correctness origin: the window of each stream. Arguments:
# pokemon_offset pokemon_limit type_offset type_limit ability_offset ability_limit.
df_set_window() {
    cat >"$CLOUD_PROOF_WORK/configs/origin/source.yaml" <<YAML
api_version: runnel/v1
config:
  pokemon_offset: $1
  pokemon_limit: $2
  type_offset: $3
  type_limit: $4
  ability_offset: $5
  ability_limit: $6
id: pokeapi
kind: source
manifest: $CLOUD_PROOF_WORK/configs/manifest.yaml
YAML
}

# Stops the script when a run's log shows HTTP 429, the first sign of throttling by PokeAPI.
df_stop_on_429() {
    if cloud_proof_names_429 "$1"; then
        cloud_proof_die "PokeAPI answered HTTP 429 in $1; stopped, nothing retried"
    fi
}

# Downloads the views of the origin streams $2.. of connection $1 into $OUT/origin-view/<stream>.
df_download_origin() {
    local connection="$1" stream
    shift
    for stream in "$@"; do
        df_fetch_view "$connection" "$stream" "$OUT/origin-view/$stream" "$OUT/origin-pointer-$stream.json"
    done
}

# Downloads the views of the output tables $2.. of transform connection $1 into $OUT/derived-view/<table>.
# A table with no pointer yet has an empty file list.
df_download_outputs() {
    local connection="$1" table
    shift
    for table in "$@"; do
        if cloud_proof_fetch_pointer "${connection}--${table}" "$OUT/derived-pointer-$table.json"; then
            cloud_proof_download_view "$OUT/derived-pointer-$table.json" "$table" "$OUT/derived-view/$table"
        else
            rm -rf -- "$OUT/derived-view/$table"
            mkdir -p -- "$OUT/derived-view/$table"
            : >"$OUT/derived-view/$table/files.txt"
        fi
    done
}

# Runs the oracle (oracle.py). Arguments: origin streams, output tables, windows (space-separated
# origin object indexes, one per transform run whose output is in the views), report path. Every
# origin stream has one object per extract, in view order, so a window is the objects at one index.
df_oracle() {
    local streams="$1" tables="$2" windows="$3" report="$4" spec="$OUT/oracle-spec.json"
    local index stream table file window windows_json='[]' actual_json='{}' tables_json
    for index in $windows; do
        window='{}'
        for stream in $streams; do
            file="$(sed -n "$((index + 1))p" "$OUT/origin-view/$stream/files.txt")"
            [[ -n "$file" ]] || cloud_proof_die "origin stream $stream has no object at index $index"
            window="$(jq -c --arg s "$stream" --arg f "$file" '. + {($s): [$f]}' <<<"$window")"
        done
        windows_json="$(jq -c --argjson w "$window" '. + [$w]' <<<"$windows_json")"
    done
    for table in $tables; do
        file="$(jq -R -s -c 'split("\n") | map(select(length > 0))' <"$OUT/derived-view/$table/files.txt")"
        actual_json="$(jq -c --arg t "$table" --argjson f "$file" '. + {($t): $f}' <<<"$actual_json")"
    done
    tables_json="$(printf '%s\n' $tables | jq -R -s -c 'split("\n") | map(select(length > 0))')"
    jq -n --argjson tables "$tables_json" --argjson windows "$windows_json" --argjson actual "$actual_json" --arg report "$report" \
        '{tables: $tables, windows: $windows, actual: $actual, report: $report}' >"$spec"
    python3 -E "$DF_SCRIPT_DIR/oracle.py" "$spec"
}

# Runs check_outputs.py for each table of $2.. on the views in $OUT/derived-view. $1 is a label.
df_check_outputs() {
    shift
    local table status=0
    for table in "$@"; do
        local -a files=()
        while IFS= read -r line; do files+=("$line"); done <"$OUT/derived-view/$table/files.txt"
        python3 -E "$DF_SCRIPT_DIR/check_outputs.py" "$table" ${files[@]+"${files[@]}"} || status=1
    done
    return "$status"
}

# Counts PokeAPI requests in a ledger file, and stops when the proof's budget would be passed.
DF_REQUEST_BUDGET=600
df_spend() {
    local count="$1" ledger="$CLOUD_PROOF_WORK/requests.ledger" spent=0
    [[ -f "$ledger" ]] && spent="$(awk '{ total += $1 } END { print total + 0 }' "$ledger")"
    if [[ $((spent + count)) -gt $DF_REQUEST_BUDGET ]]; then
        cloud_proof_die "PokeAPI request budget of $DF_REQUEST_BUDGET would be passed ($spent spent, $count more)"
    fi
    echo "$count ${2:-}" >>"$ledger"
}
