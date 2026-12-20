#!/usr/bin/env bash
# Count what a cargo test log actually executed, and fail when nothing did.
#
#   dev/scripts/count-executed-tests.sh LABEL LOG [EXPECTED]
#
# An emulator or server test that finds no service returns early and counts as passed, and a name
# filter that matches nothing passes an empty run, so a green exit code does not show that a test ran.
# This reads the `test result:` line of every test binary in LOG and prints, on one line, how many
# tests ran (passed and failed), how many were ignored and not selected, how many were filtered out,
# and how many printed `: skipped, ` (a test that skipped itself). It exits 1 when no test ran, when
# one did not pass, when one skipped itself, or when a test binary ran none (a filter that matched
# nothing); it exits 64 on a usage error.
#
# EXPECTED pins how many tests the job must have run. `13` means exactly 13: a filter that selects
# fewer fails the job, and so does a test added without the number moving. `13+` means at least 13,
# for a job whose set of tests is long and is counted by reading; it still fails when a filter that
# stops matching drops the count under the floor. Without EXPECTED the script counts and fails only
# on zero, as before. The number belongs next to the command that selects the tests, in the workflow.
set -euo pipefail
usage='usage: dev/scripts/count-executed-tests.sh LABEL LOG [EXPECTED|EXPECTED+]'
[[ $# -eq 2 || $# -eq 3 ]] || { echo "$usage" >&2; exit 64; }
label=$1
log=$2
expected=${3:-}
if [[ -n $expected && ! $expected =~ ^[1-9][0-9]*\+?$ ]]; then
  echo "$label: EXPECTED must be a positive number, with a trailing + for a floor: $expected" >&2
  exit 64
fi
[[ -f $log ]] || { echo "$label: no test log at $log" >&2; exit 64; }
read -r passed failed ignored filtered empty < <(
  awk '
    /^test result: / {
      for (i = 1; i <= NF; i++) {
        if ($(i + 1) ~ /^passed/) p += $i
        if ($(i + 1) ~ /^failed/) f += $i
        if ($(i + 1) ~ /^ignored/) g += $i
        if ($(i + 1) ~ /^filtered/) o += $i
      }
      ran = 0
      for (i = 1; i <= NF; i++) if ($(i + 1) ~ /^(passed|failed)/) ran += $i
      if (ran == 0) e++
    }
    END { printf "%d %d %d %d %d\n", p, f, g, o, e }
  ' "$log"
)
skipped=$(grep -c ': skipped, ' "$log" || true)
echo "$label: $((passed + failed)) tests ran ($passed passed, $failed failed), $ignored ignored and not selected, $filtered filtered out, $skipped skipped themselves, $empty test binaries ran none."
if ((passed + failed == 0)); then
  echo "$label: no test ran, so the run proves nothing." >&2
  exit 1
fi
if ((failed > 0 || skipped > 0 || empty > 0)); then
  echo "$label: a test failed, skipped itself, or a test binary ran none." >&2
  exit 1
fi
if [[ -n $expected ]]; then
  ran=$((passed + failed))
  want=${expected%+}
  if [[ $expected == *+ ]]; then
    if ((ran < want)); then
      echo "$label: $ran tests ran, at least $want were expected: a filter selects fewer tests than it did." >&2
      exit 1
    fi
  elif ((ran != want)); then
    echo "$label: $ran tests ran, exactly $want were expected: a filter or a test list changed without this number." >&2
    exit 1
  fi
fi
