# Runnel validation language and release readiness

This migration moves Runnel-owned Python verification and script safety tests to Rust. It does not relax PRD NFR-6, the PRD addendum's language decision, or architecture AD-1/AD-9. Product logic, evidence assertions and regression tests belong in Rust. Shell remains orchestration of Cargo, containers and external CLIs; JSON/evidence/ownership decisions formerly embedded in shell Python now live in [`dev/tools/runnel-ci`](../../dev/tools/runnel-ci/README.md).

## Ownership inventory

| Previous Python path | Rust replacement / caller |
|---|---|
| `dev/scripts/verify-memory-gate.py` and `test_memory_gate.py` | `runnel-ci memory`; `tests/memory_gate.rs`; existing cgroup shell gate |
| `dev/scripts/verify-postman-conformance.py` and verifier portion of `test_ci_scripts.py` | `runnel-ci postman`; `tests/postman_gate.rs`; existing replay shell gate |
| Cloud smoke safety tests in `test_ci_scripts.py` | Rust fake-command subprocess tests in `tests/script_safety.rs` |
| `dev/scripts/tests/test_postgres_local.py` | Same Rust subprocess suite; original counted snapshot/resume test plus four explicit PostgreSQL JSON correctness checks |
| Memory/DuckDB Cargo artifact selection | `runnel-ci cargo-executable` |
| Postman startup event parsing | `runnel-ci postman-address` |
| Cloud smoke JSON, evidence, scoped table discovery and HTTPS source | `runnel-ci json-get`, `smoke-*`; local token generation uses existing OpenSSL CLI |
| `tests/provider-conformance/conformance.py` and `test_conformance.py` | `runnel-ci provider-conformance`; Rust provider conformance unit and CLI tests |

The two workflows run Rust verifier/safety tests. No Runnel-owned Python code or invocation remains under `dev/scripts/`, `dev/tools/` or `.github/workflows/`. The old sources and one-time Python differential drivers live only in ignored local `target/` directories as migration evidence; they are not a build or test dependency. Historical reports retain their original commands and counts.

Installed `.agents/`, skills and third-party agent utilities belong to the development environment, not Runnel product/CI. Their Python implementations are outside this migration and have not been rewritten. Postman/Google CLIs, Docker, OpenSSL, native DuckDB and their implementation languages remain third-party tools. Existing non-CI Ruby manifest-generation utilities are unchanged; this note does not claim every repository file or external executable is Rust.

## Preserved contract and explicit hardening

The migration retains all memory thresholds, workload membership, production/test process classification, record scaling and expected refusals; Postman case/request multisets, durable checks and secret canaries; and PostgreSQL exact ignored-test counts, failure propagation, localhost binding and cleanup. Cloud safety still refuses before effects without explicit disposable targets/labels, fails on incomplete ownership discovery and verifies cleanup. No expected-events fixture was changed to obtain parity.

Malformed evidence is now diagnosed rather than panicking. Missing/malformed numeric `gate-result` fields fail for single memory workloads as well as scaled ones; Python could accept some single-run omissions. Cargo artifact selection additionally refuses ambiguous executables. Empty BigQuery discovery output is unusable evidence and fails closed instead of being assumed an empty listing. These are stronger failure detection, with no threshold relaxation. CLI usage errors exit 2, evidence failures exit 1, passes exit 0.

## Release checklist

- [ ] Independently review the migration implementation, parity ledger and all changes; resolve findings before integration.
- [ ] Run focused Rust tooling tests with `--features test-fixtures` and strict Clippy on the final integrated source.
- [ ] Run the full workspace, expanded feature matrix (including independent `gcp`, `http,gcp,duckdb` and cloud-free `local` tree guard), counted five-test disposable PostgreSQL gate, corpus and Postman replay on the integrated revision.
- [ ] Rebuild/rerun both cgroup profiles through the Rust judge. Retained historical artifact parity proves parser compatibility, not a new runtime measurement.
- [ ] Record tested revision, source hashes, environment, actual counts, skips and retained evidence; create coherent commits and normal push after the maintainers approve it.
- [ ] Observe safe hosted workflows on that exact published revision and retain run links/results before closing the migration.
- [ ] Preserve separate real-provider GCS and BigQuery and output-parity gates. No disposable cloud account was designated here; fake commands and loopback checks do not close those gates.

The local tooling slice is ready; the migration remains open until review, integrated and published/hosted evidence are supplied. No production, Fleetio, backfill, deployment or real cloud smoke action is authorized by this migration.

## Resumed hosted qualification boundary

The follow-up work preserves the Rust migration and later CLI NDJSON/error-envelope corrections. `dev/scripts/check-host.sh` is the shared focused tooling entrypoint: Rust tests plus strict lint, fake commands and bounded loopback only. It cannot start Docker. Container-dependent memory and PostgreSQL provisioning now use one shared hosted-Linux guard; explicit `test-postgres-local.sh --external` reuses the counted test list against an already running disposable loopback fixture. The hosted PostgreSQL job provisions the ephemeral service; the local machine does not.

The renewed user constraint keeps local Docker/Colima/Lima off. Host Cargo/heavy test batches run serially (one batch at a time) with jobs=2/locked/shared cache/debug0/incremental0 and at least 15 GiB free before starting. No source check or passing mock justifies starting a daemon. Hosted-only gates and adapter entrypoints are listed in the [CI guide](ci-and-release-smoke.md). New hosted configurations remain unvalidated until actual final runner/revision/results are recorded; earlier focused tooling test passes are historical only. No intentionally blocked provider release criterion is silently converted into a passing test.

Resumed release checklist additions:

- [ ] Observe all final `conformance` workflow jobs, including the ephemeral PostgreSQL service and any adapter jobs a maintainer qualified, on the published resumed revision.
- [ ] Observe both `memory-gate` profiles through the hosted-only guard; preserve failed/skipped/cancelled outcomes and kernel evidence.
- [ ] Attach the runner/revision/toolchain artifacts and the fixture reports a maintainer supplies; distinguish stand-ins from real AWS/GCP contracts.
- [ ] Keep any intentionally failed/unimplemented adapter qualification and missing hosted access explicit; do not close those with a green ordinary workspace suite.
- [ ] Reconcile fresh resumed focused tests and source hashes separately from earlier focused tooling baselines.


## Provider harness policy follow-up

The provider selector and evidence tooling introduced after the earlier migration
has been moved to `dev/tools/runnel-ci`; the former Python files are retained only in
published Git history as migration reference. See the [tool command guide](../../dev/tools/runnel-ci/README.md#provider-conformance).
Native execution remains hard-disabled; local fixture plans and test results are
not provider certification. Hosted/private-access and native-provider qualification
remain separate release prerequisites. The post-publication follow-up report
records actual validation and any remaining gaps without altering historical logs.
