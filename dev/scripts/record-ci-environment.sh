#!/usr/bin/env bash
# Allowlisted provenance only; never dump environment variables or credentials.
set -euo pipefail
output=${1:?CI evidence directory required}
mkdir -p "$output"
git rev-parse HEAD > "$output/revision.txt"
rustc -vV > "$output/rustc.txt"
cargo --version > "$output/cargo.txt"
uname -a > "$output/system.txt"
df -Pk . > "$output/disk.txt"
