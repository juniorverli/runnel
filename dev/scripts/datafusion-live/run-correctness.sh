#!/usr/bin/env bash
# The whole correctness proof, in order: the first extract and transform with the oracles, then the replay
# and failure stages a to d, each followed by the oracles where output changed. It makes 65 PokeAPI
# requests, two seconds apart, and stops at the first failed step.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df nohup ./run-correctness.sh > run-correctness.log 2>&1 &
#
# Start from a clean bucket (check-collisions.sh passes, or cleanup.sh ran).
set -euo pipefail

DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
source "$DIR/lib.sh"
cloud_proof_require_work
"$DIR/gen-configs.sh"
"$DIR/check-collisions.sh"

echo "== extract e1" >&2
"$DIR/extract.sh" e1 0 600 0 6 0 12
echo "== transform: first run over e1" >&2
"$DIR/transform.sh" run first
"$DIR/transform.sh" verify first "0"
echo "== (a) replay with no new rows" >&2
"$DIR/replay.sh" a
echo "== (b) a new extract, only new keys" >&2
"$DIR/replay.sh" b
"$DIR/transform.sh" verify b "0 1"
echo "== (c) failures before the first commit" >&2
"$DIR/replay.sh" c
echo "== (d) kill after the first commit, then re-run" >&2
"$DIR/replay.sh" d
"$DIR/transform.sh" verify d "0 1 2"
echo "== (e) a window whose type_membership output has no row" >&2
"$DIR/replay.sh" e
"$DIR/transform.sh" verify e "0 1 2 3"
echo "== correctness proof done" >&2
