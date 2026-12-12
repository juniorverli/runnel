#!/usr/bin/env bash
# Build separately with the documented command; this script never contacts a service.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
exec python3 dev/benchmarks/load/measure.py "$@"
