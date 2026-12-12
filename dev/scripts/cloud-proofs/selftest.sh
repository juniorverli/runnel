#!/usr/bin/env bash
# Offline self-test of the cloud scripts. It makes no cloud call and no PokeAPI request: the
# download is replaced by a local copy, and the binary is not needed. It checks the scope of object
# names, the stream key of commit pointers, the shared view download and statistics (including two
# objects with the same base name), the digest check, the envelope builder, the generated connection
# names and the prefix mapping that cleanup uses.
#
#   dev/scripts/cloud-proofs/selftest.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

TMP="$(mktemp -d)"
trap 'rm -rf -- "$TMP"' EXIT
export CLOUD_PROOF_WORK="$TMP/work"
mkdir -p -- "$CLOUD_PROOF_WORK"
FIXTURES="$TMP/bucket"
mkdir -p -- "$FIXTURES"

# Replaces the cloud download with a local copy keyed by object name, so the shared functions run as
# they do live. The name check keeps the test honest: an out-of-scope name must still be refused.
cloud_proof_download() {
    local name="$1" dest="$2"
    cloud_proof_require_in_scope "$name"
    cp -- "$FIXTURES/${name//\//_}" "$dest"
}

# A Parquet file of one column, _runnel_raw_id, holding the given ids. Stored under the object name.
make_object() {
    local name="$1"
    shift
    local sql="" id
    for id in "$@"; do
        sql="${sql}SELECT '${id}' AS _runnel_raw_id UNION ALL "
    done
    sql="${sql% UNION ALL }"
    duckdb -c "COPY (${sql}) TO '$FIXTURES/${name//\//_}' (FORMAT PARQUET)"
}

# A commit pointer with one stream, the two objects in view order, and their digests and sizes.
# $1 is the output path; the object names are fixed below.
write_pointer() {
    local out="$1" digest_b="${2:-}"
    local a="e2e-view/pokemon/staging/run-a/attempt-a/stream=pokemon/part-00000.parquet"
    local b="e2e-view/pokemon/staging/run-b/attempt-b/stream=pokemon/part-00000.parquet"
    python3 -I - "$out" "$FIXTURES/${a//\//_}" "$FIXTURES/${b//\//_}" "$a" "$b" "$digest_b" <<'PY'
import hashlib, json, os, sys
out, file_a, file_b, name_a, name_b, digest_override = sys.argv[1:7]

def describe(local, name):
    data = open(local, "rb").read()
    return {
        "path": name,
        "generation": 1,
        "sha256": hashlib.sha256(data).hexdigest(),
        "bytes": len(data),
        "records": 0,
    }

a = describe(file_a, name_a)
b = describe(file_b, name_b)
a["records"] = 2
b["records"] = 3
if digest_override:
    b["sha256"] = digest_override
pointer = {
    "schema_version": 5,
    "streams": {
        '[null,"pokemon"]': {
            "identity": {"schema": "s", "format": "parquet"},
            "objects": [a, b],
        }
    },
    "history": [],
}
with open(out, "w") as handle:
    json.dump(pointer, handle)
PY
}

make_object "e2e-view/pokemon/staging/run-a/attempt-a/stream=pokemon/part-00000.parquet" a1 a2
make_object "e2e-view/pokemon/staging/run-b/attempt-b/stream=pokemon/part-00000.parquet" a2 b1 b2
write_pointer "$TMP/pointer.json"

echo "proof: selftest"

# 1. The stream key: a pointer keys its stream by the JSON tuple, and the helper resolves the name.
keyed="$(python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" objects "$TMP/pointer.json" pokemon "$TMP/segdir" | wc -l | tr -d ' ')"
cloud_proof_check "pointer helper resolves pokemon to its tuple key" "$([[ "$keyed" -eq 2 ]] && echo 0 || echo 1)" "lines=$keyed"
shape_key="$(python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" shape "$TMP/pointer.json" | jq -r '.streams | keys[0]')"
cloud_proof_check "shape names the stream by the tuple key the scripts use" "$([[ "$shape_key" == "$CLOUD_PROOF_STREAM_KEY" ]] && echo 0 || echo 1)" "key=$shape_key"

# 2. Two objects with one base name are two local files, not one overwritten file.
cloud_proof_download_view "$TMP/pointer.json" pokemon "$TMP/view"
listed="$(sort -u "$TMP/view/files.txt" | wc -l | tr -d ' ')"
cloud_proof_check "same base name, two local files" "$([[ "$listed" -eq 2 ]] && echo 0 || echo 1)" "distinct=$listed"
first="$(sed -n 1p "$TMP/view/files.txt")"
second="$(sed -n 2p "$TMP/view/files.txt")"
cloud_proof_check "the two files keep their own content" "$(cmp -s "$first" "$second" && echo 1 || echo 0)"

# 3. Statistics over the whole view: five rows, four distinct ids (a2 is in both objects).
stats="$(cloud_proof_view_stats "$TMP/view/files.txt")"
cloud_proof_check "view rows and distinct ids" "$([[ "$(echo "$stats" | jq -r .rows)" -eq 5 && "$(echo "$stats" | jq -r .distinct_raw_ids)" -eq 4 ]] && echo 0 || echo 1)" "stats=$stats"

# 4. Set differences in both directions.
only_b="$(sed -n 2p "$TMP/view/files.txt" > "$TMP/only-b.txt"; cloud_proof_ids_only_in "$TMP/view/files.txt" "$TMP/only-b.txt")"
cloud_proof_check "ids the first object lacks, against the second" "$([[ "$only_b" -eq 1 ]] && echo 0 || echo 1)" "only-in-view=$only_b"
none="$(: > "$TMP/none.txt"; cloud_proof_ids_only_in "$TMP/view/files.txt" "$TMP/none.txt")"
cloud_proof_check "ids with no comparison view" "$([[ "$none" -eq 4 ]] && echo 0 || echo 1)" "distinct=$none"

# 5. A digest that does not match its pointer stops the download, before its rows are counted.
write_pointer "$TMP/bad-pointer.json" "$(printf '0%.0s' {1..64})"
if ( cloud_proof_download_view "$TMP/bad-pointer.json" pokemon "$TMP/bad-view" ) >/dev/null 2>&1; then
    cloud_proof_check "a digest mismatch stops the download" 1
else
    cloud_proof_check "a digest mismatch stops the download" 0
fi

# 6. Scope: only the approved data and control prefixes are in scope.
in_scope() {
    if cloud_proof_in_scope "$1"; then echo 0; else echo 1; fi
}
cloud_proof_check "data object in scope" "$(in_scope "e2e-view/derived/x.parquet")"
cloud_proof_check "own control pointer in scope" "$(in_scope "connections/runnel-e2e-derived/commit-pointer.json")"
cloud_proof_check "another proof's data prefix out of scope" "$([[ "$(in_scope "e2e-iceberg/pointer/x.parquet")" -eq 1 ]] && echo 0 || echo 1)"
cloud_proof_check "the example connection's control prefix out of scope" "$([[ "$(in_scope "connections/pokeapi-example/commit-pointer.json")" -eq 1 ]] && echo 0 || echo 1)"
# The Iceberg proof's connection matches the approved name pattern, so the scope check passes it. It is
# not this proof's connection, and cleanup never deletes it: cleanup works from the own-connection list.
own_list_has() {
    case " $CLOUD_PROOF_OWN_CONNECTIONS " in
        *" $1 "*) echo 0 ;;
        *) echo 1 ;;
    esac
}
cloud_proof_check "another proof's connection is not in this proof's own list" "$([[ "$(own_list_has runnel-e2e-pokeapi)" -eq 1 ]] && echo 0 || echo 1)"
cloud_proof_check "every own connection is in the own list" "$([[ "$(own_list_has runnel-e2e-derived)" -eq 0 ]] && echo 0 || echo 1)"

# 7. Connection ids: the approved prefix only.
if ( cloud_proof_require_connection_id pokeapi-example ) >/dev/null 2>&1; then
    cloud_proof_check "the example's connection id is refused" 1
else
    cloud_proof_check "the example's connection id is refused" 0
fi
if ( cloud_proof_require_connection_id runnel-e2e-derived-rss ) >/dev/null 2>&1; then
    cloud_proof_check "an approved connection id is accepted" 0
else
    cloud_proof_check "an approved connection id is accepted" 1
fi

# 8. Cleanup prefixes: the control prefix and the data prefix of each named connection.
prefixes="$(cloud_proof_prefixes_for runnel-e2e-derived-rss | tr '\n' ' ')"
cloud_proof_check "cleanup prefixes of one connection" "$([[ "$prefixes" == "connections/runnel-e2e-derived-rss/ e2e-view/derived-rss/ " ]] && echo 0 || echo 1)" "prefixes=$prefixes"

# 9. Envelopes: a body of exact size, and a push envelope that decodes to its message.
body="$(python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/envelope.py" --oversize 65537 | wc -c | tr -d ' ')"
cloud_proof_check "oversize body is exactly 65537 bytes" "$([[ "$body" -eq 65537 ]] && echo 0 || echo 1)" "bytes=$body"
decoded="$(python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/envelope.py" e2e-test-1 --data '{"x":1}' | python3 -I -c 'import base64,json,sys; e=json.load(sys.stdin); print(e["message"]["messageId"], base64.b64decode(e["message"]["data"]).decode())')"
cloud_proof_check "push envelope carries its message id and data" "$([[ "$decoded" == 'e2e-test-1 {"x":1}' ]] && echo 0 || echo 1)" "decoded=$decoded"

# 10. Generated configs: every connection id in every document is an approved name.
"$CLOUD_PROOF_SCRIPT_DIR/gen-configs.sh" >/dev/null
bad_ids="$(find "$CLOUD_PROOF_WORK/configs" -name connection.yaml -exec grep -h '^id:' {} + | { grep -v 'id: runnel-e2e-' || true; } | wc -l | tr -d ' ')"
cloud_proof_check "generated connection ids all use the approved prefix" "$([[ "$bad_ids" -eq 0 ]] && echo 0 || echo 1)" "bad=$bad_ids"
# A connection names itself with `id`; a view origin names the connection it reads with `connection_id`.
{
    find "$CLOUD_PROOF_WORK/configs" -name connection.yaml -exec grep -h '^id: ' {} +
    grep -rh '^ *connection_id: ' "$CLOUD_PROOF_WORK/configs" || true
} | sed -E 's/^ *(connection_)?id: //' | sort -u >"$TMP/generated-ids.txt"
# The own-connection list is space-separated, split on purpose.
# shellcheck disable=SC2086
printf '%s\n' $CLOUD_PROOF_OWN_CONNECTIONS | sort -u >"$TMP/own-ids.txt"
not_own="$(comm -23 "$TMP/generated-ids.txt" "$TMP/own-ids.txt" | wc -l | tr -d ' ')"
cloud_proof_check "generated connection ids were found" "$([[ "$(wc -l <"$TMP/generated-ids.txt" | tr -d ' ')" -ge 6 ]] && echo 0 || echo 1)"
cloud_proof_check "generated connection ids are all in the own list" "$([[ "$not_own" -eq 0 ]] && echo 0 || echo 1)" "not-own=$not_own"
bad_buckets="$(grep -rh -E '^bucket:|bucket: ' "$CLOUD_PROOF_WORK/configs" | { grep -v "bucket: $CLOUD_PROOF_BUCKET" || true; } | wc -l | tr -d ' ')"
cloud_proof_check "generated configs all name the approved bucket" "$([[ "$bad_buckets" -eq 0 ]] && echo 0 || echo 1)" "bad=$bad_buckets"
bad_prefixes="$(grep -rh '^prefix: ' "$CLOUD_PROOF_WORK/configs" | { grep -v 'prefix: e2e-view/' || true; } | wc -l | tr -d ' ')"
cloud_proof_check "generated data prefixes are under the approved prefix" "$([[ "$bad_prefixes" -eq 0 ]] && echo 0 || echo 1)" "bad=$bad_prefixes"

# 11. Rate limits: a 429 named in an HTTP line counts; a 429 inside an unrelated count does not.
printf '%s\n' '{"level":"warn","message":"HTTP request answered status 429, retrying"}' >"$TMP/log-429.txt"
printf '%s\n' '{"message":"runnel_run_lifecycle","records":429,"bytes":1024}' >"$TMP/log-count.txt"
cloud_proof_check "an HTTP 429 in a run log is named" "$(cloud_proof_names_429 "$TMP/log-429.txt" && echo 0 || echo 1)"
cloud_proof_check "a count of 429 is not taken for a rate limit" "$(cloud_proof_names_429 "$TMP/log-count.txt" && echo 1 || echo 0)"

echo "proof: selftest failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
