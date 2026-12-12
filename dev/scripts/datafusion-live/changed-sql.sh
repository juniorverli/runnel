#!/usr/bin/env bash
# The live pass for the SQL cases that changed after the first proof: `substr`, `trim`, `lower`, `upper` and a
# CASE over strings into declared `string` columns with no cast, `md5`, and a join in which one side has no
# new row. Two small extracts (6 and at most 5 PokeAPI requests), two transform runs, and Python as oracle.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./changed-sql.sh
#
# Start from a clean bucket. Clean up afterwards with cleanup.sh.
set -euo pipefail

DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$DIR/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud
OUT="$CLOUD_PROOF_WORK/changed-sql"
mkdir -p -- "$OUT"
"$DIR/gen-configs.sh" >/dev/null
"$DIR/check-collisions.sh" >/dev/null
export RUNNEL_DEDUP_SPILL_DIR="$CLOUD_PROOF_WORK/spill"
mkdir -p -- "$RUNNEL_DEDUP_SPILL_DIR"

pointer_cursor() {
    cloud_proof_fetch_pointer "$DF_LIVE" "$OUT/live-pointer.json" 2>/dev/null || { echo null; return; }
    jq -S -c '.cursor_states' "$OUT/live-pointer.json"
}

spec() {
    # spec P:T...: the oracle's spec from the downloaded views. Each argument is one transform run's
    # window, as the index of its pokemon object and of its type object ("-" when the type stream had
    # no object in it).
    local origin="$OUT/origin-view" built='[]' pair p t pokemon type hash_files pair_files
    for pair in "$@"; do
        p="${pair%%:*}"
        t="${pair##*:}"
        pokemon="$(sed -n "$((p + 1))p" "$origin/pokemon/files.txt")"
        type=""
        if [[ "$t" != "-" ]]; then type="$(sed -n "$((t + 1))p" "$origin/type/files.txt")"; fi
        built="$(jq -c --arg p "$pokemon" --arg t "$type" '. + [if $t == "" then {pokemon: [$p], type: []} else {pokemon: [$p], type: [$t]} end]' <<<"$built")"
    done
    hash_files="$(jq -R -s -c 'split("\n") | map(select(length > 0))' <"$OUT/derived-view/hash_names/files.txt")"
    pair_files="$(jq -R -s -c 'split("\n") | map(select(length > 0))' <"$OUT/derived-view/pokemon_type/files.txt")"
    jq -n --argjson windows "$built" --argjson h "$hash_files" --argjson t "$pair_files" \
        '{windows: $windows, hash_names: $h, pokemon_type: $t}' >"$OUT/spec.json"
    python3 -E "$DIR/live_check.py" "$OUT/spec.json"
}

echo "== window 1: pokemon 0..5, type 0..2" >&2
"$DIR/extract.sh" l1 0 5 0 2 0 1
status="$(df_run run1 --project "$CLOUD_PROOF_WORK/configs/derived-live/runnel.yaml")"
cloud_proof_check "run 1 exits 0" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
grep -E '^transform' "$OUT/run1.stderr" || true
df_download_origin "$DF_ORIGIN" pokemon type
df_download_outputs "$DF_LIVE" $DF_LIVE_TABLES
spec 0:0 || CLOUD_PROOF_FAILURES=$((CLOUD_PROOF_FAILURES + 1))
cursor1="$(pointer_cursor)"

echo "== window 2: pokemon 5..8, type has no new row" >&2
"$DIR/extract.sh" l2 5 3 100 1 100 1
status="$(df_run run2 --project "$CLOUD_PROOF_WORK/configs/derived-live/runnel.yaml")"
cloud_proof_check "run 2 (the type side is idle) exits 0" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
grep -E '^transform' "$OUT/run2.stderr" || true
df_download_origin "$DF_ORIGIN" pokemon type
df_download_outputs "$DF_LIVE" $DF_LIVE_TABLES
cursor2="$(pointer_cursor)"
cloud_proof_check "the origin cursor moved" "$([[ "$cursor1" != "$cursor2" ]] && echo 0 || echo 1)"
if grep -q "transform output pokemon_type: committed by run" "$OUT/run2.stderr"; then committed=0; else committed=1; fi
cloud_proof_check "the zero-row join output committed" "$committed"
# The second window of the origin: pokemon object index 1; the type stream has no object for it.
spec 0:0 1:- || CLOUD_PROOF_FAILURES=$((CLOUD_PROOF_FAILURES + 1))

echo "== window 3: nothing new in any stream" >&2
status="$(df_run run3 --project "$CLOUD_PROOF_WORK/configs/derived-live/runnel.yaml")"
cloud_proof_check "run 3 exits 0 and runs no SQL" "$([[ "$status" -eq 0 && -z "$(grep -E '^transform' "$OUT/run3.stderr" || true)" ]] && echo 0 || echo 1)"

echo "proof: changed-sql failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
