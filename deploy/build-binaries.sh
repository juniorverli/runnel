#!/usr/bin/env bash
# Build every binary named in deploy/release-binaries.txt with the release profile and copy them to
# one output directory.
#
#   deploy/build-binaries.sh <output-directory>
#
# Environment:
#   RUNNEL_FEATURES      replaces the default features of the `runnel` package (see
#                        docs/operations/build-features.md); empty keeps the package default.
#   RUNNEL_OPS_FEATURES  the same for `runnel-ops`.
#   BINARY_LIST          the list file; defaults to release-binaries.txt beside this script.
#   CARGO                the cargo command; defaults to `cargo`. The tests replace it.
#   CARGO_TARGET_DIR     where cargo writes; defaults to `target` under the repository root.
#
# Every cargo call uses --locked. Profile overrides (CARGO_PROFILE_RELEASE_LTO and the like) pass
# through the environment, so the same script builds the fat-LTO release image and the no-LTO test image.
set -euo pipefail

if [[ $# -ne 1 || -z $1 ]]; then
  echo "usage: build-binaries.sh <output-directory>" >&2
  exit 2
fi
output=$1
here=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$here/.." && pwd)
list=${BINARY_LIST:-$here/release-binaries.txt}
cargo=${CARGO:-cargo}
target_dir=${CARGO_TARGET_DIR:-$repository/target}
[[ -f $list ]] || { echo "build-binaries: no binary list at $list" >&2; exit 2; }

features_of() {
  case $1 in
    runnel) printf '%s' "${RUNNEL_FEATURES:-}" ;;
    runnel-ops) printf '%s' "${RUNNEL_OPS_FEATURES:-}" ;;
    *) printf '' ;;
  esac
}

mkdir -p "$output"
count=0
while read -r package binary extra; do
  [[ -z ${package:-} || $package == \#* ]] && continue
  if [[ -z ${binary:-} || -n ${extra:-} ]]; then
    echo "build-binaries: malformed line in $list: expected '<package> <binary>', got '$package ${binary:-} ${extra:-}'" >&2
    exit 2
  fi
  features=$(features_of "$package")
  if [[ -n $features ]]; then
    "$cargo" build --locked --release --package "$package" --no-default-features --features "$features"
  else
    "$cargo" build --locked --release --package "$package"
  fi
  install -m 0755 "$target_dir/release/$binary" "$output/$binary"
  count=$((count + 1))
done <"$list"

if [[ $count -eq 0 ]]; then
  echo "build-binaries: $list names no binary" >&2
  exit 2
fi
echo "build-binaries: $count binaries in $output"
