#!/usr/bin/env bash
# Shared settings and guards for the cloud end-to-end scripts. Sourced by the item
# scripts; not run on its own.
#
# Scope, fixed by the operator's approval. Every object the scripts read, write or delete must
# fall in one of these two places, and nothing else in the bucket is touched:
#   project   $RUNNEL_PROOF_PROJECT, a placeholder when unset (never the gcloud default project)
#   bucket    $RUNNEL_PROOF_BUCKET, a placeholder when unset
#   data      e2e-view/                          (run output and, under each pipeline's own prefix,
#                                                 its control records: e2e-view/<name>/_runnel/control/)

CLOUD_PROOF_PROJECT="${RUNNEL_PROOF_PROJECT:-example-project}"
CLOUD_PROOF_BUCKET="${RUNNEL_PROOF_BUCKET:-example-bucket}"
CLOUD_PROOF_DATA_PREFIX="e2e-view/"
CLOUD_PROOF_PIPELINE_PREFIX="runnel-e2e-"
# The pipelines this proof creates. Other proofs use names with the same prefix (for example
# runnel-e2e-pokeapi, which belongs to the Iceberg proof), so cleanup works from this list and
# never from a pattern. gen-configs.sh writes exactly these ids.
CLOUD_PROOF_OWN_PIPELINES="runnel-e2e-pokemon runnel-e2e-pokemon-bulk runnel-e2e-cas runnel-e2e-failing runnel-e2e-derived runnel-e2e-derived-rss"
# The key of the PokeAPI stream in a commit pointer: a JSON tuple of namespace and name.
CLOUD_PROOF_STREAM_KEY='[null,"pokemon"]'
export GOOGLE_CLOUD_PROJECT="$CLOUD_PROOF_PROJECT"

CLOUD_PROOF_SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
CLOUD_PROOF_REPOSITORY_ROOT="$(cd -- "$CLOUD_PROOF_SCRIPT_DIR/../../.." && pwd)"
CLOUD_PROOF_SOURCE_MANIFEST="$CLOUD_PROOF_REPOSITORY_ROOT/sources/pokeapi/0.1.0/manifest.yaml"

# The binary is a copy the operator made after the build. Set it explicitly; there is no default.
CLOUD_PROOF_BIN="${CLOUD_PROOF_BIN:-}"

# The Pipeline document of one generated config (a bundle under $CLOUD_PROOF_WORK/configs/<config>).
cloud_proof_pipeline_file() {
    local found
    found="$(find "$CLOUD_PROOF_WORK/configs/$1/pipelines" -name pipeline.yaml | sort | head -n 1)"
    [[ -n "$found" ]] || cloud_proof_die "no pipeline document under configs/$1"
    printf '%s\n' "$found"
}

cloud_proof_die() {
    echo "proof: $*" >&2
    exit 2
}

# A scratch directory for generated configs, responses and downloads. It must sit outside the
# repository so that no generated file can be committed by accident.
cloud_proof_require_work() {
    : "${CLOUD_PROOF_WORK:?set CLOUD_PROOF_WORK to a scratch directory outside the repository}"
    case "$CLOUD_PROOF_WORK" in
        "$CLOUD_PROOF_REPOSITORY_ROOT" | "$CLOUD_PROOF_REPOSITORY_ROOT"/*)
            cloud_proof_die "CLOUD_PROOF_WORK must be outside the repository" ;;
    esac
    mkdir -p -- "$CLOUD_PROOF_WORK"
}

# Prints which binary runs and which tree the operator says built it. The binary embeds no git
# hash, so the HEAD printed here is the tree the operator must have built before copying it.
cloud_proof_require_binary() {
    : "${CLOUD_PROOF_BIN:?set CLOUD_PROOF_BIN to the copied binary, for example \$HOME/runnel-proof-bin/view/runnel}"
    [[ -x "$CLOUD_PROOF_BIN" ]] || cloud_proof_die "binary is missing or not executable: $CLOUD_PROOF_BIN"
    local head version
    head="$(git -C "$CLOUD_PROOF_REPOSITORY_ROOT" rev-parse --short HEAD)"
    version="$("$CLOUD_PROOF_BIN" --version)"
    echo "proof: binary=$CLOUD_PROOF_BIN" >&2
    echo "proof: $version tree-head=$head (the tree the copy was built from)" >&2
}

# Stops before any work unless both credentials work: gcloud can list the approved data
# prefix (an empty prefix is fine), and the application-default credential that the runnel binary uses can fetch a token.
# A listing failure inside a command substitution cannot stop a script, so the preflight is here.
cloud_proof_require_cloud() {
    local err="$CLOUD_PROOF_WORK/preflight.err"
    if ! gcloud storage ls --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$CLOUD_PROOF_DATA_PREFIX" >/dev/null 2>"$err" &&
        ! grep -q 'matched no objects' "$err"; then
        cat "$err" >&2
        cloud_proof_die "gcloud cannot list the bucket; check the operator login"
    fi
    if ! gcloud auth application-default print-access-token >/dev/null 2>"$err"; then
        cat "$err" >&2
        cloud_proof_die "application-default credential does not work; run: gcloud auth application-default login --project $CLOUD_PROOF_PROJECT"
    fi
    echo "proof: cloud preflight ok (gcloud listing and application-default token)" >&2
}

# A pipeline id this work may use: the approved prefix, then lowercase letters, digits, hyphens.
cloud_proof_require_pipeline_id() {
    local id="$1"
    [[ "$id" =~ ^runnel-e2e-[a-z0-9-]{1,80}$ ]] ||
        cloud_proof_die "pipeline id outside the approved names: $id"
}

# True when a bucket object name is inside the approved data prefix. Every pipeline writes under its
# own output prefix, and its control records lie under that prefix in `_runnel/control/`.
cloud_proof_in_scope() {
    case "$1" in
        "$CLOUD_PROOF_DATA_PREFIX"*) return 0 ;;
        *) return 1 ;;
    esac
}

# The output prefix of a pipeline of this proof, the convention of gen-configs.sh: e2e-view/<name>/.
cloud_proof_data_prefix_of() {
    cloud_proof_require_pipeline_id "$1"
    echo "${CLOUD_PROOF_DATA_PREFIX}${1#"$CLOUD_PROOF_PIPELINE_PREFIX"}/"
}

# The object-name prefix of a pipeline's control records, and the name of its commit pointer.
cloud_proof_control_prefix_of() {
    echo "$(cloud_proof_data_prefix_of "$1")_runnel/control/pipelines/$1/"
}
cloud_proof_pointer_name_of() {
    echo "$(cloud_proof_control_prefix_of "$1")commit-pointer.json"
}

cloud_proof_require_in_scope() {
    cloud_proof_in_scope "$1" || cloud_proof_die "object name outside the approved prefixes: $1"
}

# Lists object names under an in-scope prefix, one per line. Prints nothing when the prefix
# holds no object. Any other listing failure stops the script.
cloud_proof_list() {
    local prefix="$1" out err
    cloud_proof_require_in_scope "$prefix"
    err="$(mktemp)"
    if out="$(gcloud storage ls --recursive --project "$CLOUD_PROOF_PROJECT" \
        "gs://$CLOUD_PROOF_BUCKET/$prefix" 2>"$err")"; then
        printf '%s\n' "$out" | sed '/^$/d'
    elif grep -q 'matched no objects' "$err"; then
        :
    else
        cat "$err" >&2
        rm -f -- "$err"
        cloud_proof_die "listing failed for $prefix"
    fi
    rm -f -- "$err"
}

# Stops unless the pipeline has no control state yet. A rerun needs CLOUD_PROOF_REUSE=1 or cleanup.
cloud_proof_require_fresh() {
    local id="$1"
    cloud_proof_require_pipeline_id "$id"
    if [[ -n "$(cloud_proof_list "$(cloud_proof_control_prefix_of "$id")")" ]]; then
        if [[ "${CLOUD_PROOF_REUSE:-0}" == 1 ]]; then
            echo "proof: reusing existing control state of $id" >&2
        else
            cloud_proof_die "$id already has control state; run cleanup.sh first, or set CLOUD_PROOF_REUSE=1"
        fi
    fi
}

# Copies one in-scope object to a local path.
cloud_proof_download() {
    local name="$1" dest="$2"
    cloud_proof_require_in_scope "$name"
    gcloud storage cp --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$name" "$dest" >/dev/null
}

# Copies a pipeline's commit pointer to a local path. Returns 1 when the pointer is absent.
cloud_proof_fetch_pointer() {
    local id="$1" dest="$2"
    cloud_proof_require_pipeline_id "$id"
    local name
    name="$(cloud_proof_pointer_name_of "$id")"
    if [[ -z "$(cloud_proof_list "$name")" ]]; then
        return 1
    fi
    cloud_proof_download "$name" "$dest"
}

# The pointer generation of a pipeline, or 0 when the pointer is absent.
cloud_proof_pointer_generation() {
    local id="$1" name
    cloud_proof_require_pipeline_id "$id"
    name="$(cloud_proof_pointer_name_of "$id")"
    if [[ -z "$(cloud_proof_list "$name")" ]]; then
        echo 0
        return 0
    fi
    gcloud storage objects describe --project "$CLOUD_PROOF_PROJECT" \
        "gs://$CLOUD_PROOF_BUCKET/$name" --format='value(generation)'
}

# Prints the whole view of one stream of a pointer as TSV, oldest first: path, generation, sha256,
# bytes, records. The view's segment files are downloaded into the directory $3 first, and each is
# checked against its pointer reference (size, digest and object count) by pointer.py.
cloud_proof_pointer_objects() {
    local pointer="$1" stream="$2" segdir="$3" path name list
    mkdir -p -- "$segdir"
    list="$segdir.paths"
    python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" segment-paths "$pointer" "$stream" >"$list"
    while IFS= read -r path; do
        [[ -n "$path" ]] || continue
        # A segment path is a logical control path (pipelines/<id>/view-segments/...): the object lies
        # under the pipeline's output prefix, in _runnel/control/.
        name="$path"
        if [[ "$path" == pipelines/* ]]; then
            name="$(cloud_proof_data_prefix_of "$(cut -d/ -f2 <<<"$path")")_runnel/control/$path"
        fi
        cloud_proof_download "$name" "$segdir/$(basename -- "$path")"
    done <"$list"
    rm -f -- "$list"
    python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" objects "$pointer" "$stream" "$segdir"
}

# One JSON object with the row count and the distinct _runnel_raw_id count of local Parquet files.
cloud_proof_parquet_stats() {
    if [[ $# -eq 0 ]]; then
        echo '{"rows":0,"distinct_raw_ids":0}'
        return 0
    fi
    local list
    list="$(cloud_proof_parquet_list "$@")"
    duckdb -json -c "SELECT count(*) AS rows, count(DISTINCT _runnel_raw_id) AS distinct_raw_ids FROM read_parquet(${list}, union_by_name = true)" |
        python3 -I -c 'import json,sys; print(json.dumps(json.load(sys.stdin)[0]))'
}

# A DuckDB list literal of local file paths, for read_parquet. The paths come from this work
# directory and contain no quotes.
cloud_proof_parquet_list() {
    local item list=""
    for item in "$@"; do
        case "$item" in *"'"*) cloud_proof_die "file name with a quote: $item" ;; esac
        list="${list}'${item}', "
    done
    printf '[%s]' "${list%, }"
}

# The last JSON line of a run's output file: the success answer, or the error the run printed.
cloud_proof_last_json() {
    tail -n 1 -- "$1"
}

# Sets CLOUD_PROOF_PORT_FREE to a loopback port nobody listens on, starting at the given number.
cloud_proof_free_port() {
    local port="$1"
    while lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; do
        port=$((port + 1))
    done
    CLOUD_PROOF_PORT_FREE="$port"
}

# Prints "max_rss_bytes wall_seconds" of a command, measured with BSD time on macOS.
cloud_proof_measure() {
    local report
    report="$(mktemp)"
    local status=0
    /usr/bin/time -l -o "$report" "$@" >"$report.out" 2>"$report.err" || status=$?
    if [[ "$status" -ne 0 ]]; then
        cat "$report" >&2
        rm -f -- "$report" "$report.out" "$report.err"
        return "$status"
    fi
    awk '
        /maximum resident set size/ { rss = $1 }
        /^ *[0-9.]+ real/ { real = $1 }
        END { printf "%s %s\n", rss, real }
    ' "$report"
    rm -f -- "$report" "$report.out" "$report.err"
}

cloud_proof_check() {
    # cloud_proof_check NAME CONDITION-RESULT DETAIL: prints PASS or FAIL and counts failures.
    local name="$1" result="$2" detail="${3:-}"
    if [[ "$result" == 0 ]]; then
        echo "PASS $name $detail"
    else
        echo "FAIL $name $detail"
        CLOUD_PROOF_FAILURES=$((CLOUD_PROOF_FAILURES + 1))
    fi
}

# Copies every object of a stream's view (segments and inline objects, oldest first) into $dir, one
# local file per object, and checks each file's digest and size against its pointer reference. The
# local name starts with the object's position, so two objects with the same base name in different
# directories never overwrite each other. The local files are listed in $dir/files.txt, in view order.
cloud_proof_download_view() {
    local pointer="$1" stream="$2" dir="$3" path generation sha256 bytes records index=0 file
    rm -rf -- "$dir"
    mkdir -p -- "$dir"
    cloud_proof_pointer_objects "$pointer" "$stream" "$dir/segments" >"$dir/objects.tsv"
    : >"$dir/files.txt"
    while IFS=$'\t' read -r path generation sha256 bytes records; do
        file="$dir/$(printf '%06d' "$index")-$(basename -- "$path")"
        cloud_proof_download "$path" "$file"
        if [[ "$(shasum -a 256 "$file" | cut -d' ' -f1)" != "$sha256" ]] ||
            [[ "$(wc -c <"$file" | tr -d ' ')" != "$bytes" ]]; then
            cloud_proof_die "object $path does not match its pointer digest or size"
        fi
        echo "$file" >>"$dir/files.txt"
        index=$((index + 1))
    done <"$dir/objects.tsv"
}

# A DuckDB list literal of the local file names listed in the file $1, in order.
cloud_proof_list_literal_from_file() {
    local -a items=()
    local line
    while IFS= read -r line; do
        items+=("$line")
    done <"$1"
    cloud_proof_parquet_list ${items[@]+"${items[@]}"}
}

# Rows and distinct _runnel_raw_id of the local files listed in $1, as one JSON object.
cloud_proof_view_stats() {
    local literal
    if [[ ! -s "$1" ]]; then
        echo '{"rows":0,"distinct_raw_ids":0}'
        return 0
    fi
    literal="$(cloud_proof_list_literal_from_file "$1")"
    duckdb -json -c "SELECT count(*) AS rows, count(DISTINCT _runnel_raw_id) AS distinct_raw_ids FROM read_parquet(${literal}, union_by_name = true)" |
        jq -c '.[0]'
}

# Number of distinct _runnel_raw_id values in the files listed in $1 that the files listed in $2 lack.
cloud_proof_ids_only_in() {
    local a b
    [[ -s "$1" ]] || { echo 0; return 0; }
    a="$(cloud_proof_list_literal_from_file "$1")"
    if [[ ! -s "$2" ]]; then
        duckdb -json -c "SELECT count(DISTINCT _runnel_raw_id) AS n FROM read_parquet(${a}, union_by_name = true)" | jq -r '.[0].n'
        return 0
    fi
    b="$(cloud_proof_list_literal_from_file "$2")"
    duckdb -json -c "SELECT count(*) AS n FROM (SELECT DISTINCT _runnel_raw_id FROM read_parquet(${a}, union_by_name = true) EXCEPT SELECT DISTINCT _runnel_raw_id FROM read_parquet(${b}, union_by_name = true))" |
        jq -r '.[0].n'
}

# True when the log file $1 names HTTP status 429, including a run that retried and then succeeded. The
# match needs a line about HTTP, status, retries or throttling, so an unrelated 429 in a count is ignored.
cloud_proof_names_429() {
    [[ -f "$1" ]] || return 1
    grep -i -E 'http|status|retry|throttl|too many' "$1" | grep -q '429'
}

# The prefixes of the pipelines named in $@: one per pipeline, e2e-view/<its name without the
# approved prefix>/, the convention of gen-configs.sh. It holds the data and the control records.
cloud_proof_prefixes_for() {
    local id
    for id in "$@"; do
        cloud_proof_data_prefix_of "$id"
    done
}

CLOUD_PROOF_FAILURES=0
