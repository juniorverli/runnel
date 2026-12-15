#!/usr/bin/env bash
# Count what a cargo test log actually executed, and fail when nothing did.
#
#   dev/scripts/count-executed-tests.sh LABEL LOG
#
# An emulator or server test that finds no service returns early and counts as passed, and a name
# filter that matches nothing passes an empty run, so a green exit code does not show that a test ran.
# This reads the `test result:` line of every test binary in LOG and prints, on one line, how many
# tests ran (passed and failed), how many were ignored and not selected, how many were filtered out,
# and how many printed `: skipped, ` (a test that skipped itself). It exits 1 when no test ran, when
# one did not pass, when one skipped itself, or when a test binary ran none (a filter that matched
# nothing); it exits 64 on a usage error. It counts; it does not know which tests were expected, which is
# the name list of the script that calls it.
set -euo pipefail
[[ $# -eq 2 ]] || { echo 'usage: dev/scripts/count-executed-tests.sh LABEL LOG' >&2; exit 64; }
label=$1
log=$2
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
