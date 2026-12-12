#!/usr/bin/env bash
# Checked native library matching duckdb-rs =1.10506.0 on hosted Linux.
set -euo pipefail
[[ $(uname -s) == Linux ]] || { echo "CI DuckDB installer requires Linux" >&2; exit 64; }
case $(uname -m) in
  x86_64) architecture=amd64; digest=b845005f5132a7d8180057c35e14a7626632258782f871a90861b19c1c03841b ;;
  aarch64|arm64) architecture=arm64; digest=b72ed9f05003f5e9d2015f7ceada6416b377d9dd33169cdde3c9e33897856eee ;;
  *) echo "CI DuckDB installer: unsupported Linux architecture" >&2; exit 64 ;;
esac
output=${1:?destination directory required}
mkdir -p "$output"
curl --fail --silent --show-error --location --retry 3 \
  "https://github.com/duckdb/duckdb/releases/download/v1.5.6/libduckdb-linux-$architecture.zip" \
  -o "$output/libduckdb.zip"
printf '%s  %s\n' "$digest" "$output/libduckdb.zip" | sha256sum --check
unzip -oq "$output/libduckdb.zip" -d "$output"
