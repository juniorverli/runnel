#!/usr/bin/env bash
# Host peak-RSS measurement of the DuckDB destination at one volume and at four times it.
#
#   dev/scripts/measure-duckdb-memory.sh [PAGES]          (default 40 pages of 1,000 rows)
#
# Builds the `memory` test of runnel-duckdb once, then runs each workload under the platform's
# peak-RSS reporter at PAGES and at 4x PAGES, with the engine's default limits and with a
# configured `memory_limit_bytes`. It prints one line per run and fails if any run fails its exact
# row assertions. It is a HOST measurement: DuckDB needs a native libduckdb, which the Linux
# cgroup gate does not have, so these numbers are not a cgroup result and not a guarantee for
# a small instance. Needs DUCKDB_LIB_DIR/DUCKDB_INCLUDE_DIR (see docs/operations/build-features.md)
# and /usr/bin/time (GNU `-v` or BSD `-l`).
set -euo pipefail

cd "$(dirname "$0")/../.."
pages=${1:-40}
[[ $pages =~ ^[1-9][0-9]*$ ]] || { echo "PAGES must be a positive whole number" >&2; exit 2; }
[[ -x /usr/bin/time ]] || { echo "/usr/bin/time is required" >&2; exit 2; }
if /usr/bin/time -v true >/dev/null 2>&1; then flag=-v; else flag=-l; fi

ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
binary=$(cargo test --locked --release -p runnel-duckdb --features airbyte-import --test memory --no-run \
  --message-format=json 2>/dev/null |
  "$ci_bin" cargo-executable --target memory)
[[ -x $binary ]] || { echo "no runnel-duckdb memory test executable" >&2; exit 2; }

peak_kib() { # the peak resident set of one run, in KiB
  awk '
    /Maximum resident set size \(kbytes\):/ { print $NF; exit }
    /[0-9]+[[:space:]]+maximum resident set size/ { print int($1 / 1024); exit }
  ' "$1"
}

report=$(mktemp)
trap 'rm -f "$report"' EXIT
for workload in duckdb_default_engine_limits duckdb_limited_engine; do
  for factor in 1 4; do
    run_pages=$((pages * factor))
    DUCKDB_PAGES=$run_pages /usr/bin/time "$flag" -o "$report" "$binary" --ignored --exact \
      "$workload" --nocapture >/dev/null
    echo "$workload rows=$((run_pages * 1000)) peak_rss_mib=$(($(peak_kib "$report") / 1024))"
  done
done
