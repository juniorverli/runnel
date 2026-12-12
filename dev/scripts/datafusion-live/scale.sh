#!/usr/bin/env bash
# One scale point of the DataFusion live proof: grows the bulk origin (the repository's PokeAPI example
# manifest, page size 1000, so one extract adds about 1,351 rows with two requests) to SIZE objects, then
# runs the scale transform of a fresh derived connection over the whole view, measured, and compares its
# three outputs with the oracles.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./scale.sh 1      # about 1,351 rows
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./scale.sh 10     # about 13,510 rows
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./scale.sh 100    # about 135,100 rows
#
# Run the sizes in this order: each one resumes the bulk origin where the last stopped, and the origin
# must not hold more than SIZE objects when its derived connection runs. The first HTTP 429 stops the
# script; extracts are two seconds apart at the very least.
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

SIZE="${1:?size: 1, 10 or 100}"
case "$SIZE" in 1 | 10 | 100) ;; *) cloud_proof_die "size must be 1, 10 or 100" ;; esac
DERIVED_ID="runnel-e2e-df-scale$SIZE"
OUT="$CLOUD_PROOF_WORK/scale$SIZE"
mkdir -p -- "$OUT"
[[ -d "$CLOUD_PROOF_WORK/configs/bulk" ]] || "$DF_SCRIPT_DIR/gen-configs.sh" >/dev/null
export RUNNEL_DEDUP_SPILL_DIR="$CLOUD_PROOF_WORK/spill"
mkdir -p -- "$RUNNEL_DEDUP_SPILL_DIR"

bulk_objects() {
    if cloud_proof_fetch_pointer "$DF_BULK" "$OUT/bulk-pointer.json"; then
        jq -r --arg k "$(df_stream_key pokemon)" '(.streams[$k].objects | length) + ((.streams[$k].segments // []) | map(.objects) | add // 0)' "$OUT/bulk-pointer.json"
    else
        echo 0
    fi
}

objects="$(bulk_objects)"
echo "proof: bulk origin holds $objects objects, target $SIZE" >&2
[[ "$objects" -le "$SIZE" ]] || cloud_proof_die "the bulk origin already holds more than $SIZE objects"
while [[ "$objects" -lt "$SIZE" ]]; do
    df_spend 2 "bulk extract $((objects + 1))"
    sleep 2
    status="$(df_run "bulk-$((objects + 1))" --connection "$CLOUD_PROOF_WORK/configs/bulk/connection.yaml")"
    df_stop_on_429 "$OUT/bulk-$((objects + 1)).stderr"
    if [[ "$status" -ne 0 ]]; then
        tail -n 2 "$OUT/bulk-$((objects + 1)).stderr" >&2
        cloud_proof_die "bulk extract $((objects + 1)) exited $status"
    fi
    objects=$((objects + 1))
done

cloud_proof_require_fresh "$DERIVED_ID"
echo "proof: scale $SIZE derived run" >&2
set +e
python3 -I "$DF_SCRIPT_DIR/timed_run.py" "$OUT/derived" "$CLOUD_PROOF_BIN" run --project "$CLOUD_PROOF_WORK/configs/scale$SIZE/runnel.yaml" --json >"$OUT/measure.json"
status=$?
set -e
cat "$OUT/measure.json"
cloud_proof_check "scale $SIZE derived run exits 0" "$([[ $status -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
grep -E '^transform' "$OUT/derived.stderr" || true
[[ $status -eq 0 ]] || { tail -n 3 "$OUT/derived.stderr" >&2; exit 1; }

# The input rows: every row of the bulk view.
cloud_proof_fetch_pointer "$DF_BULK" "$OUT/bulk-pointer.json"
cloud_proof_download_view "$OUT/bulk-pointer.json" pokemon "$OUT/origin-view/pokemon"
rows="$(cloud_proof_view_stats "$OUT/origin-view/pokemon/files.txt" | jq '.rows')"
echo "proof: scale $SIZE input rows=$rows"

df_download_outputs "$DERIVED_ID" $DF_SCALE_TABLES
files_json="$(jq -R -s -c 'split("\n") | map(select(length > 0))' <"$OUT/origin-view/pokemon/files.txt")"
actual='{}'
for table in $DF_SCALE_TABLES; do
    list="$(jq -R -s -c 'split("\n") | map(select(length > 0))' <"$OUT/derived-view/$table/files.txt")"
    actual="$(jq -c --arg t "$table" --argjson f "$list" '. + {($t): $f}' <<<"$actual")"
done
jq -n --argjson files "$files_json" --argjson actual "$actual" --arg report "$OUT/oracle-report.json" \
    '{tables: ["pokemon_by_initial", "pokemon_rows", "pokemon_segments"], windows: [{pokemon: $files}], actual: $actual, report: $report}' >"$OUT/oracle-spec.json"
python3 -E "$DF_SCRIPT_DIR/oracle.py" "$OUT/oracle-spec.json" || CLOUD_PROOF_FAILURES=$((CLOUD_PROOF_FAILURES + 1))
df_check_outputs scale $DF_SCALE_TABLES || CLOUD_PROOF_FAILURES=$((CLOUD_PROOF_FAILURES + 1))
echo "proof: scale $SIZE failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
