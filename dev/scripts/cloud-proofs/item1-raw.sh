#!/usr/bin/env bash
# Item 1 of the cloud proof: a PokeAPI extract lands in GCS as raw objects with a
# commit pointer. Checks the pointer's shape, and that every object the pointer names is the
# Parquet file it claims: digest, size, magic bytes and row count.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run2 CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/integration/runnel ./item1-raw.sh
#
# CLOUD_PROOF_CHECK_ONLY=1 re-verifies the extract of an earlier attempt in the same work directory,
# without a second PokeAPI pass.
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

CONNECTION=runnel-e2e-pokemon
OUT="$CLOUD_PROOF_WORK/item1"
mkdir -p -- "$OUT"

"$CLOUD_PROOF_SCRIPT_DIR/gen-configs.sh" >/dev/null

if [[ "${CLOUD_PROOF_CHECK_ONLY:-0}" == 1 ]]; then
    echo "proof: check-only: the run output of the earlier attempt in $OUT is checked" >&2
    run_status=0
else
    cloud_proof_require_fresh "$CONNECTION"
    echo "proof: item 1 run of $CONNECTION" >&2
    set +e
    "$CLOUD_PROOF_BIN" run --connection "$CLOUD_PROOF_WORK/configs/origin/connection.yaml" --json \
        >"$OUT/run.stdout" 2>"$OUT/run.stderr"
    run_status=$?
    set -e
fi
cloud_proof_check "run exits 0" "$([[ $run_status -eq 0 ]] && echo 0 || echo 1)" "exit=$run_status"
if [[ $run_status -ne 0 ]]; then
    tail -n 2 "$OUT/run.stderr" >&2
    echo "item 1 stopped: the run did not succeed" >&2
    exit 1
fi

run_answer="$(cloud_proof_last_json "$OUT/run.stdout")"
cloud_proof_check "run reports succeeded" "$(echo "$run_answer" | jq -e '.status == "succeeded"' >/dev/null && echo 0 || echo 1)"
run_objects="$(echo "$run_answer" | jq '.outputs | length')"
run_records="$(echo "$run_answer" | jq '[.outputs[].records] | add // 0')"

cloud_proof_fetch_pointer "$CONNECTION" "$OUT/pointer.json"
python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" shape "$OUT/pointer.json" >"$OUT/pointer-shape.json"
echo "proof: pointer shape written to $OUT/pointer-shape.json" >&2

cloud_proof_pointer_objects "$OUT/pointer.json" pokemon "$OUT/segments" >"$OUT/objects.tsv"
pointer_objects="$(wc -l <"$OUT/objects.tsv" | tr -d ' ')"
pointer_records="$(awk -F'\t' '{ total += $5 } END { print total + 0 }' "$OUT/objects.tsv")"
cloud_proof_check "pointer lists the objects the run reported" "$([[ "$pointer_objects" -ge "$run_objects" ]] && echo 0 || echo 1)" "pointer=$pointer_objects run=$run_objects"

# Every object: fetched and checked against its digest and size (cloud_proof_download_view), then its magic bytes.
cloud_proof_download_view "$OUT/pointer.json" pokemon "$OUT/view"
magic_failures=0
while IFS= read -r file; do
    [[ "$(head -c 4 "$file")" == "PAR1" && "$(tail -c 4 "$file")" == "PAR1" ]] || magic_failures=$((magic_failures + 1))
done <"$OUT/view/files.txt"
cloud_proof_check "every pointer object is Parquet (magic bytes)" "$([[ $magic_failures -eq 0 ]] && echo 0 || echo 1)" "failures=$magic_failures"

stats="$(cloud_proof_view_stats "$OUT/view/files.txt")"
rows="$(echo "$stats" | jq '.rows')"
distinct="$(echo "$stats" | jq '.distinct_raw_ids')"
echo "proof: parquet rows=$rows distinct _runnel_raw_id=$distinct pointer records=$pointer_records" >&2
cloud_proof_check "Parquet row count equals the pointer's declared records" "$([[ "$rows" -eq "$pointer_records" ]] && echo 0 || echo 1)" "rows=$rows pointer=$pointer_records"
cloud_proof_check "every row has a distinct _runnel_raw_id" "$([[ "$distinct" -eq "$rows" ]] && echo 0 || echo 1)" "distinct=$distinct"
if [[ "$pointer_objects" -eq "$run_objects" ]]; then
    cloud_proof_check "the run's reported records equal the pointer's" "$([[ "$run_records" -eq "$pointer_records" ]] && echo 0 || echo 1)" "run=$run_records pointer=$pointer_records"
fi

echo "proof: item 1 failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
