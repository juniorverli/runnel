#!/usr/bin/env bash
set -euo pipefail

if [[ $# -gt 1 ]]; then
    echo "usage: $0 [ALREADY_BUILT_TEST_BINARY]" >&2
    exit 2
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPOSITORY_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"

if [[ $# -eq 1 ]]; then
    TEST_BINARY="$1"
    if [[ "$TEST_BINARY" != /* ]]; then
        TEST_BINARY="${REPOSITORY_ROOT}/${TEST_BINARY}"
    fi
else
    # Each rebuild leaves a binary with a new hash, so use the newest one. Skip
    # build artifacts, which have an extension on the file name itself.
    TEST_BINARY=""
    for candidate in "${REPOSITORY_ROOT}"/target/debug/deps/duckdb_pokeapi-*; do
        if [[ -f "$candidate" && -x "$candidate" && "${candidate##*/}" != *.* ]]; then
            if [[ -z "$TEST_BINARY" || "$candidate" -nt "$TEST_BINARY" ]]; then
                TEST_BINARY="$candidate"
            fi
        fi
    done
    if [[ -z "$TEST_BINARY" ]]; then
        echo "no already-built duckdb_pokeapi test binary in target/debug/deps" >&2
        echo "build it separately, or pass its exact path to this script" >&2
        exit 2
    fi
fi

if [[ ! -f "$TEST_BINARY" || ! -x "$TEST_BINARY" ]]; then
    echo "test binary is missing or not executable: $TEST_BINARY" >&2
    exit 2
fi
if [[ ! -x /usr/bin/time ]]; then
    echo "/usr/bin/time is required for peak RSS measurement" >&2
    exit 2
fi
# GNU time (Linux) takes -v and reports kilobytes; BSD time (macOS) takes -l and
# reports bytes.
if /usr/bin/time -v true >/dev/null 2>&1; then
    TIME_FLAG=-v
else
    TIME_FLAG=-l
fi

TIME_REPORT="$(mktemp)"
cleanup() {
    rm -f -- "$TIME_REPORT"
}
trap cleanup EXIT

echo "Running the already-built live PokeAPI integration test: $TEST_BINARY" >&2
set +e
/usr/bin/time "$TIME_FLAG" -o "$TIME_REPORT" "$TEST_BINARY" \
    --ignored --exact reads_all_pokemon_pages_and_publishes_them_to_duckdb --nocapture
TEST_STATUS=$?
set -e

# Report kilobytes on both platforms: GNU time prints kilobytes, BSD time bytes.
PEAK_KB="$(awk '
    /Maximum resident set size \(kbytes\):/ { print $NF; exit }
    /[0-9]+[[:space:]]+maximum resident set size/ { print int($1 / 1024); exit }
' "$TIME_REPORT")"
if [[ -z "$PEAK_KB" ]]; then
    cat "$TIME_REPORT" >&2
    exit 1
fi
echo "Maximum resident set size (kbytes): $PEAK_KB"
exit "$TEST_STATUS"
