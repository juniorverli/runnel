#!/usr/bin/env bash
# Item 2 of the cloud proof: two concurrent runs of one connection. One wins the commit
# pointer and the other is refused with the documented code, connection_active. The winner's
# objects are the only ones the pointer gains (no lost update). A repeated idempotency key is
# reused and adds nothing.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/item2 CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/view/runnel ./item2-cas.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

CONNECTION=runnel-e2e-cas
CONFIG="$CLOUD_PROOF_WORK/configs/cas/connection.yaml"
OUT="$CLOUD_PROOF_WORK/item2"
mkdir -p -- "$OUT"

"$CLOUD_PROOF_SCRIPT_DIR/gen-configs.sh" >/dev/null
cloud_proof_require_fresh "$CONNECTION"

# The code of the last error the run printed, from its stdout or stderr.
error_code_of() {
    grep -h -E '"(code|error_code)"' "$1" | tail -n 1 | jq -r '.code // .error_code // empty' 2>/dev/null || true
}

generation_before="$(cloud_proof_pointer_generation "$CONNECTION")"
echo "proof: pointer generation before=$generation_before" >&2

echo "proof: two concurrent runs of $CONNECTION" >&2
"$CLOUD_PROOF_BIN" run --connection "$CONFIG" --idempotency-key e2e-cas-a --json \
    >"$OUT/a.stdout" 2>"$OUT/a.stderr" &
pid_a=$!
"$CLOUD_PROOF_BIN" run --connection "$CONFIG" --idempotency-key e2e-cas-b --json \
    >"$OUT/b.stdout" 2>"$OUT/b.stderr" &
pid_b=$!
set +e
wait "$pid_a"
status_a=$?
wait "$pid_b"
status_b=$?
set -e

winner=""
loser=""
if [[ $status_a -eq 0 && $status_b -ne 0 ]]; then
    winner=a
    loser=b
elif [[ $status_b -eq 0 && $status_a -ne 0 ]]; then
    winner=b
    loser=a
fi
echo "proof: exit a=$status_a b=$status_b winner=${winner:-none}" >&2
cloud_proof_check "exactly one of the two runs succeeds" "$([[ -n "$winner" ]] && echo 0 || echo 1)" "a=$status_a b=$status_b"

if [[ -n "$winner" ]]; then
    loser_code="$(error_code_of "$OUT/$loser.stdout")"
    [[ -n "$loser_code" ]] || loser_code="$(error_code_of "$OUT/$loser.stderr")"
    cloud_proof_check "the other run is refused with connection_active" "$([[ "$loser_code" == connection_active ]] && echo 0 || echo 1)" "code=${loser_code:-none}"

    winner_answer="$(cloud_proof_last_json "$OUT/$winner.stdout")"
    winner_run="$(echo "$winner_answer" | jq -r '.run_id')"
    winner_objects="$(echo "$winner_answer" | jq '.outputs | length')"
    winner_records="$(echo "$winner_answer" | jq '[.outputs[].records] | add // 0')"

    cloud_proof_fetch_pointer "$CONNECTION" "$OUT/pointer-after.json"
    history_runs="$(jq -r '[.history[].run_id] | unique | length' "$OUT/pointer-after.json")"
    history_has_winner="$(jq -r --arg r "$winner_run" '[.history[] | select(.run_id == $r)] | length' "$OUT/pointer-after.json")"
    pointer_objects="$(jq -r --arg k "$CLOUD_PROOF_STREAM_KEY" '.streams[$k].objects | length' "$OUT/pointer-after.json")"
    pointer_records="$(jq -r --arg k "$CLOUD_PROOF_STREAM_KEY" '[.streams[$k].objects[].records] | add // 0' "$OUT/pointer-after.json")"

    cloud_proof_check "the pointer records one committed run, the winner" "$([[ "$history_runs" -eq 1 && "$history_has_winner" -eq 1 ]] && echo 0 || echo 1)" "runs=$history_runs winner_in_history=$history_has_winner"
    cloud_proof_check "the pointer gains exactly the winner's objects" "$([[ "$pointer_objects" -eq "$winner_objects" ]] && echo 0 || echo 1)" "pointer=$pointer_objects winner=$winner_objects"
    cloud_proof_check "the pointer gains exactly the winner's records" "$([[ "$pointer_records" -eq "$winner_records" ]] && echo 0 || echo 1)" "pointer=$pointer_records winner=$winner_records"
fi

generation_after="$(cloud_proof_pointer_generation "$CONNECTION")"
echo "proof: pointer generation after=$generation_after" >&2

# A repeated key asks for the stored run: reused, no new object, no new commit.
if [[ -n "$winner" ]]; then
    key="e2e-cas-$winner"
    set +e
    "$CLOUD_PROOF_BIN" run --connection "$CONFIG" --idempotency-key "$key" --json >"$OUT/reuse.stdout" 2>"$OUT/reuse.stderr"
    reuse_status=$?
    set -e
    reuse_answer="$(cloud_proof_last_json "$OUT/reuse.stdout")"
    cloud_proof_check "repeated key exits 0" "$([[ $reuse_status -eq 0 ]] && echo 0 || echo 1)" "exit=$reuse_status"
    cloud_proof_check "repeated key is reused" "$(echo "$reuse_answer" | jq -e '.reused == true' >/dev/null && echo 0 || echo 1)"
    generation_reuse="$(cloud_proof_pointer_generation "$CONNECTION")"
    cloud_proof_check "repeated key leaves the pointer generation unchanged" "$([[ "$generation_reuse" == "$generation_after" ]] && echo 0 || echo 1)" "before=$generation_after after=$generation_reuse"
fi

echo "proof: item 2 failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
