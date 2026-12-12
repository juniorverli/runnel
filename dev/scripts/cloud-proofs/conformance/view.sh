#!/usr/bin/env bash
# Runs the runnel-view (derived) read over each raw profile, one after another. No PokeAPI call is made.
set -uo pipefail
export GOOGLE_CLOUD_PROJECT="${RUNNEL_PROOF_PROJECT:-example-project}"
W="${PROOF_WORK:?}"
BIN="${PROOF_BIN:?}"
read -r -a SETS <<<"${PROOF_SETS:-runnel airbyte airbyte-raw}"
for set in "${SETS[@]}"; do
    n="derived-${set}"
    echo "== view run $n $(date -u +%FT%TZ)"
    (cd "$W/configs/$n" && "$BIN" run --project runnel.yaml --json >"$W/view-$n.stdout" 2>"$W/view-$n.stderr")
    echo "exit=$?"
    tail -n 1 "$W/view-$n.stdout" | cut -c1-500
    grep -E '"error_code":"[^"]|RNL-' "$W/view-$n.stderr" | tail -n 2 | cut -c1-400
    sleep 2
done
