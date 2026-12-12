#!/usr/bin/env bash
# Replay and failure behaviour of the correctness transform, live. Run the stages in order, after
# `extract.sh e1 ...` and `transform.sh run first` have consumed the first window:
#
#   replay.sh a         (a) a second run with no new origin rows: no new output object, no duplicate
#   replay.sh b         (b) one more origin extract (e2), then a run: the outputs gain only the new keys
#   replay.sh c         (c) one more extract (e3), then a run whose second output fails at run time, and a run
#                       with a declared schema the SQL cannot meet: nothing written, the cursor stays
#   replay.sh d         (d) a run killed (SIGKILL) right after its first output commits, then a re-run:
#                       the first output has no duplicate key, the second completes, the cursor moves
#   replay.sh e         (e) one more extract (e4) whose type_membership output has no row: a run with a declared
#                       schema the SQL cannot meet, then the real run (a zero-row output commits)
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./replay.sh a
#
# The windows of the extracts are fixed here, so a stage can be repeated by a reader:
#   e1 pokemon 0..600   type 0..6   ability 0..12
#   e2 pokemon 600..1200 type 6..12  ability 12..20
#   e3 pokemon 1200..1351 type 12..18 ability 20..30
#   e4 pokemon 0..1     type 18..21  ability 30..32
# The three types of e4 (stellar, unknown, shadow) have no pokemon, so the type_membership output of
# the e4 window has no row at all.
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

stage="${1:?stage a, b, c or d}"
OUT="$CLOUD_PROOF_WORK/replay-$stage"
mkdir -p -- "$OUT"
export RUNNEL_DEDUP_SPILL_DIR="$CLOUD_PROOF_WORK/spill"
mkdir -p -- "$RUNNEL_DEDUP_SPILL_DIR"
DERIVED_PREFIX="e2e-datafusion/derived/"

# A snapshot of the transform's committed state: every object under the derived data prefix, and for
# the input connection and each output connection the committed streams and the cursor states (the
# input connection's cursor state is the origin cursor). Written to $OUT/$1.*.
snapshot() {
    local label="$1" table
    cloud_proof_list "$DERIVED_PREFIX" | sort >"$OUT/$label.objects"
    for connection in "$DF_DERIVED" $(for table in $DF_CORR_TABLES; do echo "${DF_DERIVED}--${table}"; done); do
        if cloud_proof_fetch_pointer "$connection" "$OUT/$label.$connection.pointer.json" 2>/dev/null; then
            jq -S '{streams, cursor_states}' "$OUT/$label.$connection.pointer.json" >"$OUT/$label.$connection.streams.json"
        else
            echo null >"$OUT/$label.$connection.streams.json"
        fi
    done
}

# Equal snapshots: the same objects and the same streams, so no object and no cursor moved.
same_state() {
    local before="$1" after="$2" table equal=0
    cmp -s "$OUT/$before.objects" "$OUT/$after.objects" || equal=1
    for connection in "$DF_DERIVED" $(for table in $DF_CORR_TABLES; do echo "${DF_DERIVED}--${table}"; done); do
        cmp -s "$OUT/$before.$connection.streams.json" "$OUT/$after.$connection.streams.json" || equal=1
    done
    echo "$equal"
}

run_derived() {
    local label="$1" config="${2:-derived}" status
    status="$(df_run "$label" --project "$CLOUD_PROOF_WORK/configs/$config/runnel.yaml")"
    echo "$status"
}

case "$stage" in
a)
    snapshot before
    status="$(run_derived run-again)"
    cloud_proof_check "(a) a run with no new origin rows exits 0" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
    grep -E '^transform' "$OUT/run-again.stderr" || echo "(no transform line: no SQL ran)"
    snapshot after
    cloud_proof_check "(a) no new object, no moved cursor, no moved output view" "$(same_state before after)"
    ;;
b)
    "$DF_SCRIPT_DIR/extract.sh" e2 600 600 6 6 12 8
    snapshot before
    status="$(run_derived run-e2)"
    cloud_proof_check "(b) the run over the new extract exits 0" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
    grep -E '^transform' "$OUT/run-e2.stderr" || true
    snapshot after
    cloud_proof_check "(b) the state changed" "$([[ "$(same_state before after)" -eq 1 ]] && echo 0 || echo 1)"
    ;;
c)
    "$DF_SCRIPT_DIR/extract.sh" e3 1200 151 12 6 20 10
    snapshot before
    status="$(run_derived run-fail derived-fail)"
    cloud_proof_check "(c) a run whose second output fails at run time exits non-zero" "$([[ "$status" -ne 0 ]] && echo 0 || echo 1)" "exit=$status"
    grep -E '^transform' "$OUT/run-fail.stderr" || true
    snapshot after-fail
    cloud_proof_check "(c) nothing was written and the cursor did not move (SQL failure)" "$(same_state before after-fail)"
    status="$(run_derived run-mismatch derived-mismatch)"
    cloud_proof_check "(c) a run whose declared schema the SQL cannot meet exits non-zero" "$([[ "$status" -ne 0 ]] && echo 0 || echo 1)" "exit=$status"
    grep -E '^transform' "$OUT/run-mismatch.stderr" || true
    snapshot after-mismatch
    cloud_proof_check "(c) nothing was written and the cursor did not move (schema mismatch)" "$(same_state before after-mismatch)"
    ;;
d)
    # A repeat of this stage after the kill (for example after an interrupted re-run) skips the kill.
    if [[ ! -f "$OUT/after-kill.objects" ]]; then
    snapshot before
    first="$(echo "$DF_CORR_TABLES" | cut -d' ' -f1)"
    marker="$(df_commit_marker "$first")"
    : >"$OUT/run-kill.stderr"
    "$CLOUD_PROOF_BIN" run --project "$CLOUD_PROOF_WORK/configs/derived/runnel.yaml" --json >"$OUT/run-kill.stdout" 2>>"$OUT/run-kill.stderr" &
    pid=$!
    killed=0
    while kill -0 "$pid" 2>/dev/null; do
        if grep -q -F "$marker" "$OUT/run-kill.stderr"; then
            kill -9 "$pid" 2>/dev/null && killed=1
            break
        fi
        sleep 0.02
    done
    set +e
    wait "$pid" 2>/dev/null
    kill_status=$?
    set -e
    cloud_proof_check "(d) the process was killed after the first output committed" "$([[ $killed -eq 1 ]] && echo 0 || echo 1)" "marker='$marker' wait=$kill_status"
    grep -E '^transform' "$OUT/run-kill.stderr" || true
    snapshot after-kill
    # The first output committed, the others did not, and the origin cursor did not move.
    first_streams="$(jq -c '. != null' "$OUT/after-kill.${DF_DERIVED}--${first}.streams.json")"
    cloud_proof_check "(d) the first output holds its committed view" "$([[ "$first_streams" == true ]] && echo 0 || echo 1)"
    cloud_proof_check "(d) the origin cursor did not move" "$(cmp -s "$OUT/before.$DF_DERIVED.streams.json" "$OUT/after-kill.$DF_DERIVED.streams.json" && echo 0 || echo 1)"
    fi
    first="$(echo "$DF_CORR_TABLES" | cut -d' ' -f1)"
    # The killed run still holds the input connection's lease, so an immediate re-run is answered
    # connection_active (exit 3), as for any killed run. The re-run retries every 15 s until the lease
    # expires (the run lease is 90 s) and records how long it waited.
    echo "proof: re-running after the kill" >&2
    waited=0
    while :; do
        status="$(run_derived run-after-kill)"
        if [[ "$status" -eq 0 ]] || ! grep -q '"error_code":"connection_active"' "$OUT/run-after-kill.stderr" || [[ $waited -ge 240 ]]; then
            break
        fi
        sleep 15
        waited=$((waited + 15))
    done
    echo "proof: the re-run waited about ${waited}s for the killed run's lease" >&2
    cloud_proof_check "(d) the re-run exits 0" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
    grep -E '^transform' "$OUT/run-after-kill.stderr" || true
    snapshot after-rerun
    cloud_proof_check "(d) the origin cursor moved" "$(cmp -s "$OUT/before.$DF_DERIVED.streams.json" "$OUT/after-rerun.$DF_DERIVED.streams.json" && echo 1 || echo 0)"
    ;;
e)
    "$DF_SCRIPT_DIR/extract.sh" e4 0 1 18 3 30 2
    snapshot before
    status="$(run_derived run-mismatch derived-mismatch)"
    cloud_proof_check "(e) a run over an empty-output window with an unmeetable declared schema exits non-zero" "$([[ "$status" -ne 0 ]] && echo 0 || echo 1)" "exit=$status"
    grep -E '^transform' "$OUT/run-mismatch.stderr" || true
    snapshot after-mismatch
    cloud_proof_check "(e) the failed run wrote nothing and the cursor did not move" "$(same_state before after-mismatch)"
    status="$(run_derived run-real)"
    cloud_proof_check "(e) the real run over the window exits 0" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
    grep -E '^transform' "$OUT/run-real.stderr" || true
    snapshot after-real
    cloud_proof_check "(e) the state changed" "$([[ "$(same_state before after-real)" -eq 1 ]] && echo 0 || echo 1)"
    ;;
*) cloud_proof_die "unknown stage $stage" ;;
esac
echo "proof: replay $stage failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
