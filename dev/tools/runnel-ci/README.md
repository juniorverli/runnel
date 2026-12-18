# Runnel CI evidence tooling

Rust-owned validation for the existing shell gates. No cloud SDK, credentials or Runnel runtime dependency. Shell scripts call `dev/scripts/runnel-ci.sh --print-path` once to build with `--locked` and select the executable. Set `RUNNEL_CI_BIN` for an already-built binary or custom target layout.

```sh
dev/scripts/check-host.sh   # focused Rust tests and strict lint; no Docker/VMs
dev/scripts/runnel-ci.sh memory target/memory-gate/evidence-512 --limit-mib 512
dev/scripts/runnel-ci.sh postman target/postman-conformance /path/to/expected-events.json
```

`memory` uses the checked-in workload TSV, requires every run, and writes the existing `summary.json` shape. Margins remain 350 MiB at 512 and 700 MiB at 1024. Every workload is subject to OOM, limit, peak, exit/test-count and outcome checks. Scaled runs require four times the records with no more than 125% plus 16 MiB RSS / 32 MiB cgroup growth. Refusals remain explicitly separate from completed extractions. Invalid arguments exit 2; failed or unusable evidence exits 1; success exits 0.

`postman` requires the same three exact harnesses, case sets, base durable checks, complete request multisets (including duplicates, query strings, status and size), no request errors, secret canaries absent and a simulator summary. Missing/malformed artifacts fail with diagnostics. `postman-address` tolerates partial startup NDJSON only while discovering a valid listening port; final validation is strict.

`cargo-executable` selects one Cargo JSON artifact, optionally maps `/workspace/` to the host checkout and copies it. Ambiguous or absent executables fail. `json-get`, `smoke-record`, `smoke-evidence` and `smoke-documents` replace JSON interpolation in shell. `smoke-server` serves the fixed two-row source on loopback TLS with bounded connections/headers/deadlines and the existing eight-second slow-request marker. `smoke-owned-tables` performs read-only discovery with the unchanged scoped ownership hash, table identity checks and 1000-table cap; it emits no partial discoveries. Cloud mutations stay behind the existing shell opt-in, naming, disposable-label and cleanup gates.

`test-fixtures` builds `runnel-ci-fixture` solely for isolated fake-command subprocess tests. It is never a provider emulator or release binary. The tests clear ambient environment, prepend only test-owned fake provider commands, and use temporary local files. No test invokes GCP. The TLS fixture test calls only loopback.

The migration and release boundary are recorded in [tooling policy](../../../docs/operations/tooling-policy.md). The earlier Python sources and one-time differential drivers are retained only under ignored target evidence; CI does not need Python.


Host/hosted orchestration is explicit: `dev/scripts/ci-environment.sh` guards container entrypoints before any daemon calls; `dev/scripts/test-postgres-local.sh --external` requires an acknowledged disposable loopback port and never provisions a server/container. The same exact test/count logic is used for ephemeral hosted PostgreSQL. Rust fake-command regressions exercise both branches without calling a real Docker binary. See the [CI gate map](../../../docs/operations/ci-and-release-smoke.md#host-safe-and-hosted-only-gates).

`verify-harness LOG` reuses the Postman gate's exact selected-test check for PostgreSQL/adapter scripts: `running 1 test` and one passed / zero failed / zero ignored are required. Missing, renamed, zero-selected or skipped qualification cannot pass through successful Cargo exit alone. Scripts keep exact test names and use this shared Rust check rather than new shell parsers.

## Provider conformance

Provider selectors and their evidence checks are Rust-owned. The former Python
harness is historical migration material and is not required by these commands.
The planning command itself makes no provider requests or subprocess calls. The
wrapper builds `runnel-ci` unless `RUNNEL_CI_BIN` names an existing binary:

```sh
dev/scripts/runnel-ci.sh provider-conformance host --scenario object-cas --dry-run
```

To run a selected local fixture, use an unused evidence path and the shared Cargo
slot. Execution uses locked, offline Cargo with two jobs, checks for at least
15 GiB free, and records exact selected-test results and source snapshots:

```sh
dev/scripts/runnel-ci.sh provider-conformance host --scenario object-cas --evidence target/provider-object-cas.json
```

The snapshot covers root Cargo files and eligible source/config files under
the product, common, source and destination directories and `dev/tools/runnel-ci/`; a changed or unreadable input refuses a pass.
A host fixture is not provider certification. Native plans require explicit
scope, identity and bounds and only report unrun scenarios. Native execution is
hard-disabled, and no command here discovers credentials or contacts AWS, GCS or
BigQuery. A future provider run requires its separately authorized disposable
scope, identity and effects/budget controls.
