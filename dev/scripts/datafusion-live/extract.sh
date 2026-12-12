#!/usr/bin/env bash
# One paced PokeAPI extract of the correctness origin, for one window. Writes raw objects and a
# commit pointer to GCS, then checks the pointer against the objects.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./extract.sh LABEL POKEMON_OFFSET POKEMON_LIMIT TYPE_OFFSET TYPE_LIMIT ABILITY_OFFSET ABILITY_LIMIT
#
# The PokeAPI request count of the window is 1 + (1 + TYPE_LIMIT) + (1 + ABILITY_LIMIT) at most (a list
# that is shorter than its limit costs fewer details). The manifest's budget spaces every request two
# seconds apart. The first HTTP 429 stops the script.
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

[[ $# -eq 7 ]] || cloud_proof_die "usage: extract.sh LABEL POKEMON_OFFSET POKEMON_LIMIT TYPE_OFFSET TYPE_LIMIT ABILITY_OFFSET ABILITY_LIMIT"
LABEL="$1"
shift
OUT="$CLOUD_PROOF_WORK/extract-$LABEL"
mkdir -p -- "$OUT"
[[ -d "$CLOUD_PROOF_WORK/configs/origin" ]] || "$DF_SCRIPT_DIR/gen-configs.sh" >/dev/null

df_spend $((1 + 1 + $4 + 1 + $6)) "extract $LABEL"
df_set_window "$@"
status="$(df_run run --connection "$CLOUD_PROOF_WORK/configs/origin/connection.yaml")"
df_stop_on_429 "$OUT/run.stderr"
cloud_proof_check "extract $LABEL exits 0" "$([[ "$status" -eq 0 ]] && echo 0 || echo 1)" "exit=$status"
if [[ "$status" -ne 0 ]]; then
    tail -n 3 "$OUT/run.stderr" >&2
    exit 1
fi
answer="$(cloud_proof_last_json "$OUT/run.stdout")"
cloud_proof_check "extract $LABEL succeeded" "$(echo "$answer" | jq -e '.status == "succeeded"' >/dev/null && echo 0 || echo 1)"
echo "$answer" | jq -c '{status, outputs: [.outputs[] | {stream, records}]}' || true

df_download_origin "$DF_ORIGIN" pokemon type ability
for stream in pokemon type ability; do
    stats="$(cloud_proof_view_stats "$OUT/origin-view/$stream/files.txt" 2>/dev/null || echo '{}')"
    echo "proof: origin $stream objects=$(wc -l <"$OUT/origin-view/$stream/files.txt" | tr -d ' ') $stats"
done
echo "proof: extract $LABEL failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
