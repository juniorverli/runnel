#!/usr/bin/env bash
# Build the Rust validation tool once per orchestration script, or use an explicit binary.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ -n ${RUNNEL_CI_BIN:-} ]]; then
  ci_binary=$RUNNEL_CI_BIN
else
  cargo build --locked -p runnel-ci >&2
  ci_binary=${CARGO_TARGET_DIR:-target}/debug/runnel-ci
fi
[[ -x $ci_binary ]] || { echo "runnel-ci: executable not found: $ci_binary (set RUNNEL_CI_BIN)" >&2; exit 2; }
if [[ ${1:-} == --print-path && $# == 1 ]]; then
  printf '%s\n' "$ci_binary"
else
  exec "$ci_binary" "$@"
fi
