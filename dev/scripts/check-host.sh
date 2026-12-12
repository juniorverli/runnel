#!/usr/bin/env bash
# Focused repository tooling tests: fake commands and bounded loopback processes only.
# No Docker, VM, provider credentials, installation, or service provisioning.
set -euo pipefail
cd "$(dirname "$0")/../.."
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo test --locked -p runnel-ci --features test-fixtures
cargo clippy --locked -p runnel-ci --all-targets --features test-fixtures -- -D warnings
