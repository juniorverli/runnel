#!/usr/bin/env bash
# Item 4 of the cloud proof: POST /pubsub against a local `runnel serve`, with Pub/Sub push
# bodies built by hand. Two services run in turn, each on loopback with the connection document of
# one connection, because a service runs one configured connection.
#
#   service A, the PokeAPI origin: happy path, the same messageId twice, a malformed body, a body
#     over 64 KiB, and a body that names another connection (the body is ignored).
#   service B, a connection whose PokeAPI path does not exist: the first delivery of a failing run,
#     then its redelivery.
#
# Each case is checked against the documented answer. A 2xx acknowledges the message; a non-2xx
# makes Pub/Sub redeliver it.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/item4 CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/view/runnel ./item4-pubsub.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

OUT="$CLOUD_PROOF_WORK/item4"
mkdir -p -- "$OUT/bodies"
"$CLOUD_PROOF_SCRIPT_DIR/gen-configs.sh" >/dev/null
RESULTS="$OUT/results.tsv"
: >"$RESULTS"

HTTP_CODE=""
HTTP_BODY=""
SERVE_PID=""

# Starts `runnel serve` on a free loopback port for one connection document and waits until it
# answers. Sets SERVE_PID and SERVE_PORT.
start_service() {
    local config="$1" label="$2" port
    cloud_proof_free_port 18431
    port="$CLOUD_PROOF_PORT_FREE"
    "$CLOUD_PROOF_BIN" serve --connection "$config" --bind 127.0.0.1 --port "$port" \
        >"$OUT/$label.stdout" 2>"$OUT/$label.stderr" </dev/null &
    SERVE_PID=$!
    SERVE_PORT="$port"
    local i code
    for i in $(seq 1 60); do
        code="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/nope" || true)"
        if [[ "$code" == 404 ]]; then
            echo "proof: service $label listening on $port" >&2
            return 0
        fi
        sleep 0.5
    done
    cloud_proof_die "service $label did not start; see $OUT/$label.stderr"
}

stop_service() {
    if [[ -n "$SERVE_PID" ]]; then
        kill "$SERVE_PID" 2>/dev/null || true
        wait "$SERVE_PID" 2>/dev/null || true
        SERVE_PID=""
    fi
}

# POSTs a body file to /pubsub of the running service. Sets HTTP_CODE and HTTP_BODY.
post_push() {
    local file="$1" out
    out="$(curl -s -m 300 -X POST -H 'Content-Type: application/json' --data-binary "@$file" \
        -w '\n%{http_code}' "http://127.0.0.1:$SERVE_PORT/pubsub")"
    HTTP_CODE="$(printf '%s' "$out" | tail -n 1)"
    HTTP_BODY="$(printf '%s' "$out" | sed '$d')"
}

# One case: the expected HTTP status and a substring the body must contain. Records a PASS or FAIL.
expect_case() {
    local name="$1" want_code="$2" want_text="$3" verdict=0
    if [[ "$HTTP_CODE" != "$want_code" ]] || [[ "$HTTP_BODY" != *"$want_text"* ]]; then
        verdict=1
    fi
    printf '%s\t%s\t%s\t%s\n' "$name" "$HTTP_CODE" "$HTTP_BODY" "$([[ $verdict -eq 0 ]] && echo PASS || echo FAIL)" >>"$RESULTS"
    cloud_proof_check "$name" "$verdict" "http=$HTTP_CODE want=$want_code body=${HTTP_BODY:0:160}"
}

envelope() {
    python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/envelope.py" "$@"
}

trap stop_service EXIT

echo "proof: service A, PokeAPI origin connection" >&2
start_service "$CLOUD_PROOF_WORK/configs/origin/connection.yaml" service-a

envelope e2e-happy-1 --data '{"name":"proof"}' >"$OUT/bodies/happy.json"
post_push "$OUT/bodies/happy.json"
expect_case "happy path runs and is acknowledged" 200 '"status":"succeeded"'

post_push "$OUT/bodies/happy.json"
expect_case "same messageId twice is answered from the stored run" 200 '"reused":true'

envelope --malformed >"$OUT/bodies/malformed.json"
post_push "$OUT/bodies/malformed.json"
expect_case "malformed body is refused and redelivered" 400 'envelope_invalid'

envelope --oversize 65537 >"$OUT/bodies/oversize.json"
post_push "$OUT/bodies/oversize.json"
expect_case "body over 64 KiB is refused" 400 'envelope_too_large'

envelope e2e-unknown-1 --data '{"name":"x"}' --attribute connection_id=no-such-connection \
    --subscription projects/example-project/subscriptions/no-such-connection >"$OUT/bodies/unknown.json"
post_push "$OUT/bodies/unknown.json"
expect_case "a body naming another connection runs the configured one" 200 '"status":"succeeded"'

stop_service

echo "proof: service B, failing connection" >&2
cloud_proof_require_fresh runnel-e2e-failing
start_service "$CLOUD_PROOF_WORK/configs/failing/connection.yaml" service-b

envelope e2e-fail-1 --data '{"name":"x"}' >"$OUT/bodies/fail.json"
post_push "$OUT/bodies/fail.json"
first_code="$HTTP_CODE"
expect_case "first delivery of a failing run answers an error status" 502 'code'

post_push "$OUT/bodies/fail.json"
expect_case "redelivery of a stored failure is acknowledged as run_already_failed" 200 'run_already_failed'

if grep -q 'runnel_serve_pubsub_run_failed' "$OUT/service-b.stderr"; then
    cloud_proof_check "the redelivered failure logs runnel_serve_pubsub_run_failed" 0
else
    cloud_proof_check "the redelivered failure logs runnel_serve_pubsub_run_failed" 1 "first_code=$first_code"
fi
stop_service

echo "proof: item 4 failures=$CLOUD_PROOF_FAILURES results=$RESULTS"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
