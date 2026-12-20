# Contributing to Runnel

Product code and tests are Rust. An API is a manifest (`kind: manifest`), written as YAML.
Read the [README](README.md), the [glossary](docs/reference/glossary.md) and the [build features guide](docs/operations/build-features.md) first.

## Contribution terms

Issues and discussion are welcome; pull requests from outside are not accepted until the contribution terms are published.

## Toolchain

- `rust-toolchain.toml` pins the Rust toolchain. `rustup` installs it on first use.
- Pass `--locked` to every Cargo command.
- Commit `Cargo.lock` changes together with the dependency change that causes them.

**Rust versions.** `rust-version` in `Cargo.toml` is the minimum supported version. `rust-toolchain.toml`, the `deploy/Dockerfile` and `dev/scripts/memory-cgroup-gate.sh` use the pinned toolchain.
The minimum may be older than the pinned toolchain, never newer. Today the two are equal, so the gate already builds with the minimum and no separate workflow does.
`cargo test -p runnel --test integration toolchain_agreement::` checks these rules, and fails when the two differ and no job builds with the minimum.

## DuckDB needs a native library

The `duckdb` crate links a system libduckdb 1.5.6. It does not bundle one.
Set `DUCKDB_LIB_DIR` to an absolute path of a directory that holds the matching library.

- Linux: `dev/scripts/install-ci-duckdb.sh <dir>` downloads the pinned archive and checks its SHA-256.
  Then set `DUCKDB_LIB_DIR` and `LD_LIBRARY_PATH` to `<dir>`.
- macOS with Homebrew: set `DUCKDB_LIB_DIR=/opt/homebrew/lib` and `DYLD_LIBRARY_PATH=/opt/homebrew/lib`,
  only when that directory holds libduckdb 1.5.6.

## Checks before a pull request

Run the gate from the repository root. `.github/workflows/gate.yml` calls the same script, step by step.

```sh
dev/scripts/gate.sh
```

It runs these steps in order. Name one or more to run only those, for example `dev/scripts/gate.sh fmt clippy`.

| Step | What it runs | What it needs |
|---|---|---|
| `fmt` | `cargo fmt --all -- --check` | nothing |
| `clippy` | Clippy on the workspace and all targets, with warnings denied | libduckdb |
| `test` | `cargo test --workspace` | libduckdb |
| `deny` | `cargo deny check licenses bans sources advisories` | `cargo-deny` 0.20.2 |

To check one feature profile only, pass its name first: `dev/scripts/gate.sh --profile small` runs `fmt`, `clippy` and `test` of the `runnel` package with the features of that profile. The profiles (`small`, `default`, `sql`, `everything`) and their commands are in [build features](docs/operations/build-features.md#tested-profiles). Only `fmt`, `clippy` and `test` take a profile, and CI does not use the flag.

The `clippy` and `test` steps use the features `runnel/duckdb,runnel/bigquery,runnel/postgres,runnel/iceberg`. The script holds that list in one place.

The `test` step includes `repository_hygiene`, which fails on a tracked file that names
a real account, a project number, a home directory or a private address. See [Placeholders](#placeholders).
It also includes `workflow_policy`, which fails when a workflow names a path filter, a package or a script that does not exist.

The `test` step also runs the fast profile of the audit regression battery (`runnel/cli/tests/audit_regression.rs`): the `runnel` binary against a loopback source and a fake Cloud Storage, with no network. The scenarios that wait for a 90 s lease to expire are the full profile, about four minutes, and run only when named; so do the two streaming tests that kill a run between staging and commit (`streaming_source_run`, `-- --ignored full_a_kill`). The `full-profile` job of the release sweep runs both:

```sh
dev/scripts/gate.sh battery
```

A test of that file named `open_*` reproduces an open defect and is ignored with the finding's id. The change that fixes the defect removes the attribute.

Run these when your change touches them:

- `dev/scripts/check-host.sh`: tests for the `runnel-ci` tooling with its fixtures. It needs no Docker.
- `dev/scripts/check-features.sh <group>`: the feature matrix, one named group at a time
  (`dev/scripts/check-features.sh list` prints them). Run the group your change touches before
  merging changes to adapters, feature gates or the composition root. Without an argument it runs
  every group in one process, which takes hours on a small machine. CI runs each group as its own job.
  See [build features](docs/operations/build-features.md#feature-groups).
- `cargo audit`, with `cargo-audit` 0.23.0: see [supply-chain checks](docs/operations/supply-chain.md).

The PostgreSQL, MySQL and SQL Server container gates and the Linux memory gate run only in
GitHub Actions, in `.github/workflows/gate.yml` and `memory-gate.yml`. Each container job runs the
destination suite of its server through `dev/scripts/test-{postgres,mysql,mssql}-local.sh --external` and
then its repair proof, and fails unless the number of tests it ran is the number written in the workflow
(`dev/scripts/count-executed-tests.sh`).
The Gate workflow reports the checks `gate`, `feature-matrix` (one check that joins the parallel
`feature-group` jobs), `postgres`, `mysql`, `mssql` and `repair-emulators` (the last two run the
SQL Server suite and its repair proof, and the repair proof of the object stores, see
[repair](docs/reference/repair.md#evidence-per-destination)). The check `gcs-emulator` (the Cloud Storage client, the commit path, the contract
migration and the write-mode suite against the floci-gcp emulator) fails the workflow run when it fails; whether it blocks a merge is the
ruleset's decision, and a release tag does not read it. A release
tag is accepted only when those six checks succeeded for the tagged commit, see
[Release](docs/operations/release.md).
The release sweep (every package with all features, the database and emulator suites, the memory gate)
is the workflow `.github/workflows/full-sweep.yml`, started by hand from the Actions tab. See
[Release sweep](docs/operations/release-sweep.md).
A published version of a source manifest never changes: the test `the_published_entries_of_the_base_index_are_unchanged`
(`runnel/core/tests/shipped_sources.rs`) compares `sources/index.json` with the one of `origin/main`. A hosted
checkout has no `origin/main`, so the jobs that run the workspace tests run `dev/scripts/fetch-sources-index-base.sh`
first, and with `CI` set the test fails when it cannot read the base instead of passing. Locally it passes with a
note when there is no `origin/main`; name another base with `RUNNEL_SOURCES_INDEX_BASE`, which always fails when
that base cannot be read. A base that can be read and has no `sources/index.json` (a branch from before the index
existed) is not an unreadable base: nothing was published there, so the fetch script and the test pass with a note,
in CI too.
`.github/workflows/ci-platforms.yml` builds the shipped binaries and runs the library tests on
Linux x86_64, Linux arm64 and macOS arm64, the platforms Runnel is distributed for.

## Building on small machines

The workspace `[profile.release]` uses fat LTO (`lto = "fat"`) with a single codegen unit (`codegen-units = 1`). That combination is slow and memory-hungry: a single `cargo build --release -p runnel-transform-cli` took 1,185.7 s wall clock (1,388 s user) on a 10-core, 16 GiB machine with `CARGO_BUILD_JOBS=2`. Heavy local Cargo builds also need disk space — the [tooling policy](docs/operations/tooling-policy.md#resumed-hosted-qualification-boundary) recommends `CARGO_BUILD_JOBS=2`, `--locked`, a shared target directory, debug info disabled (`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`), incremental compilation off (`CARGO_INCREMENTAL=0`), and at least 15 GiB of free disk space before starting.

When building on a laptop or constrained host:

- **Never put `CARGO_TARGET_DIR` on a RAM-backed filesystem** (such as a `tmpfs` `/tmp`), because intermediate artifacts compete directly with the compiler and linker for memory.
- **Limit compiler parallelism** with `CARGO_BUILD_JOBS=2` (or `1` on very tight RAM), and scope commands with `-p <crate>` instead of building the entire workspace at once.
- **Use the `release-dev` profile** for local optimized builds (`cargo build --locked --profile release-dev -p runnel`). It inherits `release` and sets `lto = "thin"` and `codegen-units = 16`. Release images and published artifacts keep `--release`; `deploy/build-binaries.sh` builds `runnel-transform` with the `release-dev` values for LTO and codegen units.

## Worktrees and live-driver tests

- **Worktree target directories:** Each `git worktree` defaults to its own `target/` directory, which can duplicate tens of gigabytes of Rust artifacts. Share one `CARGO_TARGET_DIR` across worktrees (or run `cargo clean` before removing a worktree) so stale build directories do not accumulate on disk.
- **Live-driver tests:** Default `cargo test` runs strictly offline using in-memory or fake ports. Tests that hit real cloud services, PostgreSQL instances, or live HTTP drivers are marked `#[ignore]` and run only opt-in with explicit credentials or project environment variables.

## Architecture rules

- Core crates stay provider-agnostic. `runnel-core` must not depend on an adapter crate or an IO SDK,
  and its source must not name a destination provider such as BigQuery.
  Adapters register with the core through the destination contract.
  `runnel/cli/tests/architecture.rs` enforces these rules, and `cargo test --workspace` runs it.
- Transform crates, such as `transform/engine`, depend on third-party crates only. Core and adapters never
  depend on one. The `runnel-transform` binary (`transform/cli`) is the one composition root that depends on
  `runnel-transform`, and it never depends on `runnel-http` or the `runnel` package. The `runnel`
  package and `runnel-ops` never depend on `runnel-transform`, `runnel-transform-cli` or DataFusion, under any feature set.
  Dev-dependencies count too: `architecture.rs` reads them for these rules, and
  `dev/scripts/check-transform-tree.sh` proves them on the resolved dependency trees.
- A name that carries the product's name (an executable, an environment variable, the diagnostic prefix,
  a header, a document identifier, the MCP server name) is defined once, in `runnel/core/src/product.rs` or
  `runnel/core/src/product/env.rs`, and used by path. `product_names_are_defined_once` in
  `architecture.rs` counts the literals that still spell one, and its ceilings only go down. See
  [Where the names are defined](docs/architecture/repository-layout.md#where-the-names-are-defined).
- An API is a manifest under `sources/<name>/manifest.yaml`, with `api_version: runnel/v1` and
  `kind: manifest`. Add an API as YAML, not as Rust. `runnel/core/tests/shipped_sources.rs` fails when
  a directory of `sources/` holds anything else.
- Exception: `sources/postgres/manifest.yaml` is the `kind: postgres` document of the built-in
  `postgres` source type. See [PostgreSQL source](docs/reference/sources/postgres.md).
- The manifest format is a contract: a change to a schema or to the loader never turns a manifest
  that loaded into one that is refused. Four test files guard it. `runnel/core/tests/shipped_sources.rs`
  lowers every published version of every official source, not only the newest.
  `runnel/core/tests/shipped_source_goldens.rs` pins what the loader makes of each published version
  (cursor meaning, primary key, schema and definition digests) in `runnel/core/tests/golden/shipped-sources/`.
  `runnel/core/tests/unit/manifest/corpus.rs` loads every manifest the repository keeps (sources,
  examples, fixtures, documentation blocks). `runnel/core/tests/schema_snapshot.rs` compares every
  schema of `schemas/` with the snapshot of the last release in
  `runnel/core/tests/golden/schema-snapshot/`, and each snapshot with the one before it, and fails on a
  breaking difference (a removed property or enum value, a new required property, a narrowed type or
  bound, a changed default) unless the owner accepted it in the test's `ALLOWED_BREAKING` list. A new
  optional property, a new enum value or a new alternative at the end of a `oneOf` is additive and passes.
  The same test checks that the `min_runnel` of each entry of `sources/index.json` is not older than the
  manifest needs. After a release, snapshot its schemas with the `git show` commands of
  [Snapshot the schemas of the release](docs/operations/release.md#snapshot-the-schemas-of-the-release);
  no build is needed.

## Vocabulary

The [glossary](docs/reference/glossary.md) is a review rule. A change to a schema, a command, a flag, a diagnostic, a file name or a document uses the term the glossary gives for a concept, and none of the terms its last column lists. A reviewer refuses a change that brings one back.

Two tests of the `test` step hold part of the rule:

- `runnel/cli/tests/vocabulary.rs` reads the help of every `runnel` command, the schemas and the registered diagnostics; the `vocabulary` test of `transform/cli`, `enrich/cli` and `runnel/ops` reads the help of its own binary. It fails on a term the glossary bans, and on the name of another tool's manifest format. Runnel is never described as a version, variant, derivative or alternative of another product.
- `runnel/cli/tests/readme_default_quickstart.rs` runs the commands of the README's quickstart as they are written. `runnel/cli/tests/readme_quickstart.rs` does the same for the DuckDB quickstart of [Run locally](docs/operations/run-locally.md), and `runnel/cli/tests/run_locally_guide.rs` and `runnel/ops/tests/run_locally_guide.rs` for its local directory sections. Change a quickstart and its test together.

## Unit tests

Put the file of a new unit test under the crate's `tests/unit/`, at the path of the source file it tests: a test of `src/a/b.rs` goes in `tests/unit/a/b/tests.rs`. Declare it in `src/a/b.rs` with `#[cfg(test)]`, then `#[path = "../../tests/unit/a/b/tests.rs"]`, then `mod tests;`, where the path is relative to the directory of `src/a/b.rs`. A nested `mod` line in the test file needs its own `#[path]`, and its files and fixtures go beside it in the same layout. Do not add a `tests.rs`, a `*_tests.rs` file or a `tests/` directory under `src/`. See [repository layout](docs/architecture/repository-layout.md#unit-tests).

## Pull requests

- Add a line under `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md) for each user-visible change.
- Never commit credentials, tokens or customer data, including in test fixtures.
- Report security problems privately. See [SECURITY.md](SECURITY.md).

## Placeholders

This repository holds the product only. Real accounts, projects, buckets, machine paths and
contacts stay out of tracked files. Use these placeholders in code, fixtures and docs:

| What | Placeholder |
|---|---|
| GCP project ID | `example-project` |
| GCP project number in prose or docs | `PROJECT_NUMBER` |
| GCP project number in a parsed fixture or test | `12345`, never a twelve-digit number |
| Secret Manager reference | `projects/example-project/secrets/<name>/versions/latest`, or `projects/12345/...` where a number is needed |
| Cloud Storage bucket | `example-bucket` |
| Home directory in a command | `$HOME` |
| Maintainer name or email | leave it out |

Email addresses are allowed only on reserved example domains (`example.com`, `example.net`,
`example.org`) and reserved top-level domains (`.invalid`, `.test`). The hygiene test
`runnel/cli/tests/repository_hygiene.rs` enforces these rules, and its allowlist gives a
reason per entry.

## License and sign-off

Runnel is open source under the Apache License, Version 2.0 ([LICENSE](LICENSE)). See also [NOTICE](NOTICE).

Unless you explicitly state otherwise, any contribution you intentionally submit for inclusion in Runnel, as defined in the Apache-2.0 license, is licensed under the Apache License, Version 2.0, without any additional terms or conditions. Inbound licence equals outbound licence.

Certify each contribution with the [Developer Certificate of Origin](https://developercertificate.org/). Add a `Signed-off-by` line with `git commit -s`; the line states that you have the right to submit the change under the project's licences.

Third-party material keeps its own license; see [third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md).
