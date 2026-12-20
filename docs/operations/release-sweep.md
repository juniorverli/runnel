# Release sweep

The sweep is the set of checks that goes beyond a pull request's gate and that a maintainer runs before a release: the tests of every package with all of its features, the suites that need a database server, a broker or a storage emulator, the tests that wait for a lease, and the Linux memory gate. It is the workflow `.github/workflows/full-sweep.yml` (name: Full sweep).

The workflow has not run yet. Everything below describes its text and the Rust tests that hold it (`runnel/cli/tests/workflow_policy.rs`), not an observed run. The durations are not measured.

## Starting it

The sweep starts by hand only: Actions, Full sweep, Run workflow, on the branch or tag to check. It takes no input. No event starts it and no other workflow calls it, the release workflow included: the release workflow requires the Gate workflow, not the sweep (see [Release](release.md)). `workflow_policy.rs` fails when another workflow calls it or when an event other than `workflow_dispatch` starts it.

It reads the repository and writes nothing: the token has `contents: read`, every action is pinned to a commit, and every job has a timeout. Only one sweep runs per ref at a time; a second one waits.

## Jobs

| Job | What it runs | Limit |
|---|---|---|
| `package-tests` | Four parallel shards of `dev/scripts/sweep-package-tests.sh`: each workspace package, one by one, with `cargo test --locked --no-fail-fast -p <package> --all-features`. A package that fails is listed at the end and does not stop the others. | 240 minutes per shard |
| `postgres` | `dev/scripts/test-postgres-local.sh --external` against a `postgres:17-alpine` service container: the source tests, the destination tests, the end-to-end checks of the binary and the Transform and Enrich stages that write a PostgreSQL table. A second PostgreSQL started with `wal_level=logical` runs the logical-replication source test, and a step fails the job when that test is missing from the log. | 60 minutes |
| `mysql` | `dev/scripts/test-mysql-local.sh --external` against a `mysql:8.4` service container: the adapter's source and binlog tests, the destination tests, the end-to-end checks and the operator commands (`serve`, `status`, `history`). | 60 minutes |
| `mssql` | `dev/scripts/test-mssql-local.sh --external` against a SQL Server 2022 service container (the image of the Gate's `mssql` job): the adapter's ignored tests, the 31 destination tests, the end-to-end checks and the operator commands. | 90 minutes |
| `clickhouse` | The one ignored write-mode and recovery test of `runnel-clickhouse` against a `clickhouse/clickhouse-server` service container. | 45 minutes |
| `kafka` | `dev/scripts/test-kafka-local.sh --external` against a Redpanda broker that the job starts with Docker (a service container takes no start arguments). | 45 minutes |
| `full-profile` | The ignored `full_` tests that wait for the 90 second lease of a killed run: the five of the audit regression battery (`dev/scripts/gate.sh battery`), the two streaming kill tests of `streaming_source_run` and the one of the write-mode suite (`full_local_resumes_after_a_crash` of `runnel/cli/tests/write_modes/local.rs`, which runs every pair and format of `local` at once). Each step fails unless the exact number of tests ran (5, 2 and 1). | 90 minutes |
| `emulators` | One job per store: `dev/scripts/test-gcs-emulator.sh`, `test-s3-emulator.sh` and `test-azure-emulator.sh`. Each script starts its pinned emulator image with Podman, runs every ignored emulator test of its store, and removes the container. | 90 minutes each |
| `memory-gate` | The reusable workflow `memory-gate.yml` (the cgroup gate at 512 MiB and 1 GiB), the same one the release workflow calls. Its concurrency group names the calling workflow, so it never cancels the gate that a push to the same ref starts. | 90 minutes |
| `sweep` | The one result: it fails when any job above failed, was cancelled or did not run. | 5 minutes |

Every job except `memory-gate` and `sweep` keeps its logs as a workflow artifact (`sweep-package-tests-<shard>`, `sweep-postgres`, `sweep-mysql`, `sweep-mssql`, `sweep-clickhouse`, `sweep-kafka`, `sweep-full-profile`, `sweep-emulator-<store>`). `memory-gate` keeps its own evidence as the artifact `memory-gate`.

## What a pass shows

- `package-tests`: every package passes its non-ignored tests when built with all of its own features. This differs from the workspace-wide run of the Gate workflow, where Cargo unifies the features of all packages at once. Ignored tests do not run here.
- `postgres`, `mysql`, `mssql`, `clickhouse`, `kafka`: the destination and source suites pass against a real server of that version, started for the job and discarded.
- `full-profile`: a killed run recovers after its lease without losing a committed row, for the batch runs of the audit battery and for a streaming run killed between staging and commit.
- `emulators`: Runnel's commit protocol and conditional writes work against a third-party emulator of the store. A pass says nothing about the real service of Google, Amazon or Microsoft.
- `memory-gate`: the extraction workloads stay under the cgroup limits, judged by the kernel's `memory.peak` and OOM events (see [Memory sizing](memory-sizing.md)).

## Not verified

- No sweep has run. `--all-features` may not compile for a package whose features exclude each other; the first run shows which. The sharding into four jobs and the limits are estimates.
- The emulator scripts use Podman. The hosted runner image is expected to provide it, and rootless memory limits (`--memory 768m`) may be ignored there; neither is confirmed. The step `Require Podman` fails early when Podman is missing.
- The Cloud Storage emulator job of the Gate workflow (`gcs-emulator`) uses a service container with an image digest. The sweep uses the scripts' own image tags instead, so the two do not share a pin.
- The sweep needs enough disk for the test binaries of its shard. `dev/scripts/free-ci-disk.sh` runs first and the profile settings leave out debug information and symbol tables; whether four shards fit has not been observed.

## How a job proves that its tests ran

An ignored test that needs a server returns early or is filtered out by a name that no longer matches, and a green exit code then proves nothing. So every job that runs such tests counts them: `dev/scripts/count-executed-tests.sh LABEL LOG EXPECTED` reads the `test result:` lines of the log and fails when the number of tests that ran differs from `EXPECTED` (`13`: exactly 13; `33+`: at least 33), when a test binary ran none, or when a test skipped itself. The scripts `test-{postgres,mysql,mssql,kafka}-local.sh` run each test alone, by its exact name, and count the runs. The test `every_ignored_server_test_has_a_script` (`runnel/cli/tests/emulator_scripts_count.rs`) reads every `#[ignore]`d server test of the files it lists and fails for one that no script names, so a new test cannot be added and left out.

## Tests that no workflow runs

These tests exist and stay ignored. Each needs something a hosted runner cannot provide, or measures instead of asserting:

| Tests | Why no workflow runs them |
|---|---|
| Databricks (`adapters/databricks/tests/integration.rs`), Snowflake, Redshift (`adapters/{snowflake,redshift}/tests`) | A paid service account and credentials; no emulator exists. |
| BigLake and REST Iceberg catalogs (`adapters/iceberg/tests/{iceberg,rest}_live.rs`), the Pub/Sub events proof (`common/runtime/tests/events_live.rs`), the native Cloud Storage tests (`providers/gcp/gcs/tests/native_gcs_*.rs`, `gcs-client` and `parent_snapshot` tests that name a committed pointer) | A real project, bucket or catalog and credentials; they write to it. `dev/scripts/live-proofs/` and `dev/scripts/cloud-proofs/` hold the by-hand runs. |
| The Postman light-hardening tests of `http_error_conformance` | The Postman CLI, installed from a URL and a digest that the owner approves (`dev/scripts/install-postman-cli.sh`). |
| `pokeapi_live`, `duckdb_pokeapi`, the three quickstart tests (`readme_quickstart`, `readme_default_quickstart`, `run_locally_guide`) | They send requests to the public PokeAPI. That needs no secret, but a third party's availability would decide a pull request. |
| `serve_reports_ready_for_live_postgres`, `status_and_state_work_on_postgres_and_obey_lease`, `history_audit_and_index_work_on_postgres` | They connect as the role `postgres` to the database `postgres`; the hosted service container has `runnel_test`. A second service container with the default role would run them. |
| `a_stage_enriches_into_its_own_mysql_table`, `a_stage_writes_its_own_mysql_table_and_a_replay_adds_no_row` | An empty database of their own, and the stage binaries link DuckDB, which the MySQL job does not install. |
| The `open_*` tests of the audit battery, `collisions::open_a_slow_verification…`, `failures::open_recovery_leaves_no_orphan_in_staging`, the `FINDING` test of `runnel/core/tests/unit/load/tests.rs` | They assert the acceptance criterion of a known open defect and fail today; the change that fixes it removes `#[ignore]`. |
| `open_a_clickhouse_overwrite_deduped_run_keeps_the_row_with_the_highest_cursor` (`adapters/clickhouse/tests/winner_parity.rs`) | It asserts the winner rule of the shared parity fixture on ClickHouse, which ranks the rows of a run by their position and not by their cursor; it fails today (an `open_*` test: the change that fixes it removes `#[ignore]`). |
| `a_block_upload_refuses_to_replace_an_existing_blob` (`emulator_blob.rs`) | Expected to fail on floci-az, which ignores `If-None-Match` on Put Block List; the Azure script skips it by name. |
| The memory and measurement tests (`dev/benchmarks/memory`, `adapters/duckdb/tests/memory.rs`, `local_postgres_json_memory_workload`, `transform/cli/tests/memory.rs`, `history_scaling`, the `strict_json` throughput comparison, the DuckDB repartition qualification of `common/formats`) | They measure or qualify a binary named by path instead of asserting; `memory-gate.yml` runs the cgroup workloads and `dev/scripts/measure-*.sh` the rest. |
| The generators (`diagnostic_registry`, `source_conformance`, the feed writer of `streaming_grpc_run`, the pending list of `repository_hygiene`, the Iceberg fixture writer) | They write a file when run by hand to regenerate it. |
| The child-process test of `runnel/core/tests/unit/secrets/env` | Its parent test starts it with the reserved variables set. |

## Local runs

The same entry points run on a developer machine: `dev/scripts/sweep-package-tests.sh` (optionally with a shard, `2 4`), the `test-*-local.sh` and `test-*-emulator.sh` scripts (with Podman, no `--external`), and `dev/scripts/memory-cgroup-gate.sh`. They need libduckdb 1.5.6, see [CONTRIBUTING](../../CONTRIBUTING.md#duckdb-needs-a-native-library). A full local sweep writes a lot of data to disk.
