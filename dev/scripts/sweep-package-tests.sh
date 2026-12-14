#!/usr/bin/env bash
# The per-package test run of the release sweep: every workspace package on its own, with all of
# its features, so a feature that only one package turns on is compiled and tested in that package
# and not hidden by the feature unification of a workspace-wide run.
#
#   dev/scripts/sweep-package-tests.sh            # every package
#   dev/scripts/sweep-package-tests.sh 2 4        # the second of four shards of the sorted package list
#
# .github/workflows/full-sweep.yml runs the shards as parallel jobs. A package whose tests fail does
# not stop the run: its name is recorded, the next package still runs, and the script ends with the
# list and a non-zero status. The log of each package is `$RUNNEL_SWEEP_LOG_DIR/<package>.log`
# (default target/ci/sweep). Ignored tests do not run here: the database and emulator suites have
# their own scripts (dev/scripts/test-*-local.sh and test-*-emulator.sh). DuckDB needs native
# libduckdb 1.5.6 (see CONTRIBUTING.md). Needs `jq`.
set -euo pipefail

cd "$(dirname "$0")/../.."

usage='usage: dev/scripts/sweep-package-tests.sh [SHARD SHARDS]'
[[ $# -eq 0 || $# -eq 2 ]] || { echo "$usage" >&2; exit 64; }
shard=${1:-1}
shards=${2:-1}
[[ $shard =~ ^[1-9][0-9]*$ && $shards =~ ^[1-9][0-9]*$ ]] && ((shard <= shards)) || {
  echo "$usage" >&2
  exit 64
}

log_dir=${RUNNEL_SWEEP_LOG_DIR:-target/ci/sweep}
mkdir -p "$log_dir"

mapfile -t packages < <(cargo metadata --locked --no-deps --format-version 1 | jq -r '.packages[].name' | sort)
((${#packages[@]})) || { echo 'no workspace package found' >&2; exit 1; }

failures=()
tested=0
for index in "${!packages[@]}"; do
  ((index % shards + 1 == shard)) || continue
  package=${packages[index]}
  echo "== $package (all features)" >&2
  tested=$((tested + 1))
  if ! cargo test --locked --no-fail-fast -p "$package" --all-features 2>&1 | tee "$log_dir/$package.log"; then
    failures+=("$package")
  fi
done

if ((${#failures[@]})); then
  echo "package tests failed in ${#failures[@]} of $tested package(s):" >&2
  printf '  %s\n' "${failures[@]}" >&2
  exit 1
fi
echo "package tests passed: $tested package(s), shard $shard of $shards" >&2
