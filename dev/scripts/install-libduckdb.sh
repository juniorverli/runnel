#!/usr/bin/env bash
# Install the pinned libduckdb used by the DuckDB destination, for the host
# platform, into a prefix that can be put on LIBRARY_PATH and LD_LIBRARY_PATH.
# One mechanism for the five release targets; the digests are the ones GitHub
# publishes for v1.5.6.
#
#   dev/scripts/install-libduckdb.sh [--prefix DIR]
#
# Default prefix: target/libduckdb. The script prints the exports to run.
set -euo pipefail

cd "$(dirname "$0")/../.."

VERSION=1.5.6
PREFIX=target/libduckdb
while [[ $# -gt 0 ]]; do
  case "$1" in
    --prefix) PREFIX=$2; shift 2 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

os=$(uname -s)
arch=$(uname -m)
case "$os/$arch" in
  Linux/x86_64) asset=libduckdb-linux-amd64.zip; sum=b845005f5132a7d8180057c35e14a7626632258782f871a90861b19c1c03841b ;;
  Linux/aarch64|Linux/arm64) asset=libduckdb-linux-arm64.zip; sum=b72ed9f05003f5e9d2015f7ceada6416b377d9dd33169cdde3c9e33897856eee ;;
  Darwin/*) asset=libduckdb-osx-universal.zip; sum=e0bc007d9b0094c0970ac1847a8601d10aad07cbd2910ce586ec810f77b638d6 ;;
  MINGW*/x86_64|MSYS*/x86_64) asset=libduckdb-windows-amd64.zip; sum=44cf59583f9951d2cb09b1bf115a63ecb2d8901e363903029d86c7d8683fe96a ;;
  MINGW*/aarch64|MSYS*/aarch64) asset=libduckdb-windows-arm64.zip; sum=c63285647e94c46d309b60d5dd1ff3cb2cdf9ca03e415a818ff7d8dbf838e0e8 ;;
  *) echo "unsupported platform: $os/$arch (use TARGET=... or install libduckdb 1.5.6 by hand)" >&2; exit 2 ;;
esac

mkdir -p "$PREFIX"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
url="https://github.com/duckdb/duckdb/releases/download/v$VERSION/$asset"
curl -fsSL --retry 3 -o "$tmp/$asset" "$url"
if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "$tmp/$asset" | awk '{print $1}')
else
  actual=$(shasum -a 256 "$tmp/$asset" | awk '{print $1}')
fi
test "$actual" = "$sum" || { echo "checksum mismatch for $asset: $actual" >&2; exit 1; }
unzip -oq "$tmp/$asset" -d "$PREFIX"
for name in libduckdb.so libduckdb.dylib libduckdb.dll duckdb.dll; do
  test -f "$PREFIX/$name" && found=$name && break
done
test -n "${found-}" || { echo "no DuckDB library in $asset" >&2; exit 1; }
prefix_abs=$(cd "$PREFIX" && pwd)
printf 'Installed %s in %s\n' "$found" "$prefix_abs"
printf 'export LIBRARY_PATH="%s:${LIBRARY_PATH:-}"\n' "$prefix_abs"
printf 'export LD_LIBRARY_PATH="%s:${LD_LIBRARY_PATH:-}"\n' "$prefix_abs"
