#!/usr/bin/env bash
# Item 3 of the cloud proof: a runnel-view derived connection reads the origin's committed
# view from GCS, in append_deduped mode (the M3 rule: rows keyed on _runnel_raw_id). Steps: first
# read, incremental read after a second origin extract, replay after a state reset, and a read while
# the origin commits. After each step the derived output is compared with the origin's Parquet: the
# row counts, and the sets of _runnel_raw_id in both directions.
#
# The derived connection must start with no control state: cleanup.sh with CLOUD_PROOF_ONLY, or a fresh
# name, before the first step.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run2 CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/integration/runnel ./item3-view.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

ORIGIN=runnel-e2e-pokemon
DERIVED=runnel-e2e-derived
ORIGIN_CONFIG="$CLOUD_PROOF_WORK/configs/origin/connection.yaml"
DERIVED_PROJECT="$CLOUD_PROOF_WORK/configs/derived/runnel.yaml"
OUT="$CLOUD_PROOF_WORK/item3"
mkdir -p -- "$OUT"

"$CLOUD_PROOF_SCRIPT_DIR/gen-configs.sh" >/dev/null
cloud_proof_require_fresh "$DERIVED"

# Runs the origin once; the run's own answer is kept as $OUT/<label>.stdout.
run_origin() {
    local label="$1" status
    set +e
    "$CLOUD_PROOF_BIN" run --connection "$ORIGIN_CONFIG" --json >"$OUT/$label.stdout" 2>"$OUT/$label.stderr"
    status=$?
    set -e
    if [[ $status -ne 0 ]]; then
        tail -n 2 "$OUT/$label.stderr" >&2 || true
        cloud_proof_die "origin run $label exited $status"
    fi
}

# Runs the derived connection once and prints its exit status.
run_derived() {
    local label="$1" status
    set +e
    "$CLOUD_PROOF_BIN" run --project "$DERIVED_PROJECT" --json >"$OUT/$label.stdout" 2>"$OUT/$label.stderr"
    status=$?
    set -e
    echo "$status"
}

# Compares the derived view with the origin view for one step and records the checks: no extra id,
# no missing id, rows equal to the origin's rows, and distinct ids equal to rows.
compare() {
    local step="$1" origin_stats derived_stats extra missing
    local origin_rows origin_distinct derived_rows derived_distinct
    cloud_proof_fetch_pointer "$ORIGIN" "$OUT/$step-origin-pointer.json"
    cloud_proof_fetch_pointer "$DERIVED" "$OUT/$step-derived-pointer.json"
    cloud_proof_download_view "$OUT/$step-origin-pointer.json" pokemon "$OUT/$step/origin"
    cloud_proof_download_view "$OUT/$step-derived-pointer.json" pokemon "$OUT/$step/derived"

    origin_stats="$(cloud_proof_view_stats "$OUT/$step/origin/files.txt")"
    derived_stats="$(cloud_proof_view_stats "$OUT/$step/derived/files.txt")"
    extra="$(cloud_proof_ids_only_in "$OUT/$step/derived/files.txt" "$OUT/$step/origin/files.txt")"
    missing="$(cloud_proof_ids_only_in "$OUT/$step/origin/files.txt" "$OUT/$step/derived/files.txt")"
    origin_rows="$(echo "$origin_stats" | jq '.rows')"
    origin_distinct="$(echo "$origin_stats" | jq '.distinct_raw_ids')"
    derived_rows="$(echo "$derived_stats" | jq '.rows')"
    derived_distinct="$(echo "$derived_stats" | jq '.distinct_raw_ids')"
    echo "proof: $step origin rows=$origin_rows distinct=$origin_distinct derived rows=$derived_rows distinct=$derived_distinct derived-only-ids=$extra origin-only-ids=$missing" >&2

    cloud_proof_check "$step: derived holds no id the origin does not" "$([[ "$extra" -eq 0 ]] && echo 0 || echo 1)" "derived-only=$extra"
    cloud_proof_check "$step: derived holds every origin id" "$([[ "$missing" -eq 0 ]] && echo 0 || echo 1)" "origin-only=$missing"
    cloud_proof_check "$step: derived rows equal origin rows" "$([[ "$derived_rows" -eq "$origin_rows" ]] && echo 0 || echo 1)" "derived=$derived_rows origin=$origin_rows"
    cloud_proof_check "$step: derived ids are distinct" "$([[ "$derived_distinct" -eq "$derived_rows" ]] && echo 0 || echo 1)" "distinct=$derived_distinct rows=$derived_rows"
}

echo "proof: step 0 origin has at least one committed object" >&2
cloud_proof_fetch_pointer "$ORIGIN" "$OUT/origin-start.json" || true
if [[ ! -s "$OUT/origin-start.json" ]] || [[ "$(jq -r --arg k "$CLOUD_PROOF_STREAM_KEY" '.streams[$k].objects | length' "$OUT/origin-start.json")" -eq 0 ]]; then
    run_origin origin-seed
    cloud_proof_fetch_pointer "$ORIGIN" "$OUT/origin-start.json"
fi

echo "proof: step 1 first read" >&2
status="$(run_derived derived-1)"
cloud_proof_check "step 1 derived run succeeds" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
compare step1

echo "proof: step 2 incremental read after a second origin extract" >&2
rows_step1="$(cloud_proof_view_stats "$OUT/step1/derived/files.txt" | jq '.rows')"
run_origin origin-2
status="$(run_derived derived-2)"
cloud_proof_check "step 2 derived run succeeds" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
compare step2
rows_step2="$(cloud_proof_view_stats "$OUT/step2/derived/files.txt" | jq '.rows')"
newest_records="$(jq -r --arg k "$CLOUD_PROOF_STREAM_KEY" '.streams[$k].objects[-1].records' "$OUT/step2-origin-pointer.json")"
cloud_proof_check "step 2 derived gains exactly the newest origin object's rows" "$([[ $((rows_step2 - rows_step1)) -eq "$newest_records" ]] && echo 0 || echo 1)" "gained=$((rows_step2 - rows_step1)) newest=$newest_records"

echo "proof: step 3 replay after a state reset (M3 dedup)" >&2
set +e
"$CLOUD_PROOF_BIN" state reset --connection "$CLOUD_PROOF_WORK/configs/derived/connection.yaml" \
    --stream-key "$CLOUD_PROOF_STREAM_KEY" --confirm-stream "$CLOUD_PROOF_STREAM_KEY" >"$OUT/reset.stdout" 2>"$OUT/reset.stderr"
reset_status=$?
set -e
cloud_proof_check "step 3 state reset succeeds" "$([[ $reset_status -eq 0 ]] && echo 0 || echo 1)" "exit=$reset_status"
status="$(run_derived derived-3)"
cloud_proof_check "step 3 replay run succeeds" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
replay_answer="$(cloud_proof_last_json "$OUT/derived-3.stdout")"
echo "proof: step 3 replay run reported records=$(echo "$replay_answer" | jq -r '[.outputs[]?.records] | add // 0') outputs=$(echo "$replay_answer" | jq -r '.outputs | length')" >&2
compare step3
rows_step3="$(cloud_proof_view_stats "$OUT/step3/derived/files.txt" | jq '.rows')"
cloud_proof_check "no duplicate _runnel_raw_id after replay (M3 dedup)" "$([[ "$rows_step3" -eq "$rows_step2" ]] && echo 0 || echo 1)" "rows before=$rows_step2 after=$rows_step3"

echo "proof: step 4 read while the origin commits" >&2
set +e
run_origin origin-4 &
origin_pid=$!
status="$(run_derived derived-4)"
wait "$origin_pid"
origin_status=$?
set -e
cloud_proof_check "step 4 origin commit finishes" "$([[ $origin_status -eq 0 ]] && echo 0 || echo 1)" "exit=$origin_status"
cloud_proof_check "step 4 derived run succeeds during an origin commit" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
status="$(run_derived derived-4-catchup)"
cloud_proof_check "step 4 catch-up run succeeds" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
compare step4

echo "proof: item 3 failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
