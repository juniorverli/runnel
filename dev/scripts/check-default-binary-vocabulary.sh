#!/usr/bin/env bash
# Proves that a shipped binary does not carry the name of a product the tool does not mention.
#
#   dev/scripts/check-default-binary-vocabulary.sh <path-to-binary> [<path-to-binary> ...]
#
# The script runs `strings` on each binary and fails when the name (any case) appears in it, in
# prose, in an identifier or in a path. There is no allow-list: the name is not part of any text
# the binary carries. The name is written below in two pieces so that a search of the repository
# for it finds only a real use of it.
#
# Run it on a debug or a release binary.
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: check-default-binary-vocabulary.sh <path-to-binary> [<path-to-binary> ...]" >&2
  exit 2
fi
command -v strings >/dev/null || { echo "check-default-binary-vocabulary: strings is not installed" >&2; exit 2; }
command -v perl >/dev/null || { echo "check-default-binary-vocabulary: perl is not installed" >&2; exit 2; }

name="air""byte"
export name

status=0
for binary in "$@"; do
  [[ -f $binary ]] || { echo "check-default-binary-vocabulary: no such file: $binary" >&2; exit 2; }
  found=$(
    strings -a -n 4 "$binary" | perl -ne '
      BEGIN { $name = $ENV{name}; }
      while (/(.{0,50}\Q$name\E.{0,50})/gi) { print "$1\n"; }
    ' | sort | uniq -c | sort -rn
  )
  if [[ -n $found ]]; then
    echo "check-default-binary-vocabulary: $binary carries the restricted name:" >&2
    echo "$found" | head -40 >&2
    status=1
  else
    echo "check-default-binary-vocabulary: $binary: the restricted name does not appear"
  fi
done
exit $status
