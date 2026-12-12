# CI API replay and cloud release smoke

The cloud release smoke writes to GCP, is opt-in, and never runs in CI.

## Local API conformance replay (removed)

The `postman-replay` CI job and `dev/scripts/postman-conformance.sh` were removed on 2026-11-29.
The job required a Fleetio simulation from the former `sources/fleetio/simulations/light-hardening/`
directory. The simulation files had already been removed. The `runnel-ci postman` verifier and the
ignored `postman_*` harnesses of `http_error_conformance` remain in the tree without a caller.
The gate that runs in CI is `dev/scripts/gate.sh`; see [CONTRIBUTING.md](../../CONTRIBUTING.md).

```sh
cargo test --locked -p runnel-ci --features test-fixtures   # evidence and script safety tests
```

The Rust tests also preserve the PostgreSQL script's exact ignored-test selection, passing-test accounting and cleanup. That disposable database gate now runs five correctness tests separately: snapshot/resume, JSON values/rejections, cursor boundaries, JSON budgets and committed-read retry. Adapter memory remains a separate measurement.

The former simulation ran without a Postman login (checked with an empty home
directory; the first start downloads dataset support for about 5 s).

## Cloud release smoke (operator-run, writes to GCP)

`dev/scripts/cloud-release-smoke.sh` exercises the real GCS control store and
BigQuery destination with the debug `runnel` binary and a loopback HTTPS source
(release builds ignore `RUNNEL_TEST_CA_CERT`, so they cannot reach it; a release build trusts a private CA through the Source field `network.extra_ca_file`, see [egress](egress.md#a-private-certificate-authority)).

Target and identity prerequisites are refused with exit 64 before provider writes.
Disposable labels are checked through read-only provider calls; unavailable tools
or a failed Rust helper build exit nonzero before the scenarios:

| Requirement | Why |
| --- | --- |
| `RUNNEL_CLOUD_SMOKE=disposable-gcp-writes` | explicit opt-in |
| `RUNNEL_SMOKE_PROJECT`, `_LOCATION`, `_BUCKET`, `_DATASET` | no default target exists |
| bucket named `runnel-smoke-*`, dataset `runnel_smoke_*` | disposable naming |
| label `runnel-smoke=disposable` on both (checked read-only first) | the operator vouches for the resources |
| `RUNNEL_SMOKE_RESTRICTED_CREDENTIALS` (service-account key without `bigquery.metadataViewer` on the dataset) or `RUNNEL_SMOKE_SKIP_IAM=1` | IAM scenario; skipping is recorded as `skipped`, not `passed` |
| `gcloud`, `bq`, `openssl`, Rust toolchain | Rust helper builds through `dev/scripts/runnel-ci.sh`; `RUNNEL_CI_BIN` can select an already built helper |

`--dry-run` prints the plan after the gates and makes no cloud or CLI call. The
identity running the smoke needs object and table write access on the disposable
resources and `roles/bigquery.jobUser`, plus `roles/bigquery.metadataViewer`.

Scenarios (each recorded in `OUTPUT_DIR/evidence.json`; `complete: true` only if every one passed):

| Scenario | Proves |
| --- | --- |
| `gcs-publish-and-reuse` | a published run is reused for the same `--idempotency-key`; no new source request |
| `gcs-status-after-publication` | `runnel status` reads the published run |
| `gcs-concurrent-conflict` | a second run on a connection with an active run is refused (`connection_active`) |
| `bigquery-publish-and-reuse` | rows land once; reuse adds none |
| `bigquery-foreign-table-refused` | after removing the `runnel-connection` label, a run fails with `RNL-BIGQUERY-TABLE-NOT-OWNED` and rows are unchanged |
| `bigquery-metadata-permission-denied` | a restricted identity fails with `RNL-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED`; the discovered target and owned staging-table identities remain unchanged |

Cleanup runs on exit, success or failure, but only after the preflight verified the
disposable labels of both the bucket and the dataset: a refused target is never
mutated, whatever its name looks like. It touches only resources carrying the run's
random token (`smoke-<12 hex>`): bucket objects with a path component equal to the
token or `<token>-<suffix>`, tables named `smoke_<12 hex>_*`, and attempt tables named
`stage_<32 hex>` whose current `runnel-connection` label matches this control bucket
and either smoke connection (`-bq` or `-iam`). A staging name alone never authorizes
deletion. Discovery uses the operator's credentials, including around the restricted
IAM invocation. A failed list/metadata read or a listing that reaches the CLI's
1,000-table cap makes discovery incomplete and cleanup fails; use a smaller disposable
dataset. Cleanup checks again after deletion and fails if owned tables remain or
their removal cannot be verified. It never deletes the bucket or dataset.
A failed or skipped cleanup is recorded as its own `cleanup`
scenario (`failed` makes the run exit nonzero and names the token to look for;
`skipped` means the targets were never validated and nothing was deleted). Scenarios
that never ran are listed as `not-run`, so a stopped run is never `complete`.

### What is and is not verified

Verified locally (`dev/tools/runnel-ci/tests/script_safety.rs`, with Rust fake `gcloud`, `bq`
and `runnel`): refusal without opt-in or targets, name and identifier checks,
dry-run (in any argument position) makes no call, an unlabelled bucket or an
unlabelled dataset stops the run with zero `run`, `rm`, `update` or `query` calls,
cleanup after a valid preflight deletes only owned objects and tables (including
leftover stages for both smoke connections), foreign stages are preserved, incomplete
discovery and failed or ineffective deletion fail cleanup, and a denied IAM invocation
that creates an owned stage fails its scenario. Evidence reports `complete: false`
with `not-run` scenarios when the run stops early.

**Not executed against GCP:** no disposable project, bucket or dataset has been
authorized. The scenario bodies, the exact `bq`/`gcloud` output parsing, the
`bq update --clear_label` step, concurrency timing (8 s source delay) and the
error-code strings are unvalidated against a provider. The ownership check in
`destinations/bigquery/src/bigquery_planner/table.rs` is not a confirmed bug; it still needs this
live run. Record the first live result in `evidence.json` before treating the
release as provider-validated.

## Host-safe and hosted-only gates

Local Docker, Colima and Lima remain off. `dev/scripts/check-host.sh` runs the Rust tooling tests and strict lint using fake provider commands and bounded loopback processes; it never provisions a container or server. It is also the CI tooling-test entrypoint. Full `cargo test --workspace --locked --features runnel/duckdb`, `dev/scripts/check-features.sh`, corpus fixtures and the Postman replay use host processes, with their documented native dependencies and serialized execution when run in a shared checkout. Ignored provider/database/cgroup checks do not become passes through those commands.

`dev/scripts/test-postgres-local.sh --external` requires both `RUNNEL_TEST_POSTGRES_DISPOSABLE=1` and a decimal `RUNNEL_TEST_POSTGRES_PORT` in 1..65535. The Rust tests fix the host to `127.0.0.1` and use only their disposable `runnel_test` fixture. This mode performs no Docker calls and never starts a server. Do not point it at a non-disposable local database: the tests create/drop fixture tables. No host-native PostgreSQL binary was available in the resumed inventory, so no local server was installed or started. The `postgres` CI job supplies a fresh PostgreSQL 17 service with an automatically assigned port and runs the same exact counted checks through `--external`: five of the PostgreSQL source, then 22 of the PostgreSQL destination adapter and 2 of the binary writing to it, each one ignored test run alone. `--local-podman` starts a disposable `postgres:17` in rootless Podman (512 MiB, a free loopback port, a password generated for the run and passed by name) and runs the destination and binary checks only; it is the way to run them on a developer machine.

After those five correctness checks, `dev/scripts/measure-postgres-hosted.sh` runs the existing sixth memory workload directly at4k/40k rows using one hashed test executable and GNUtime. Its managed-only step receives the same service ID/port and retains raw child RSS, exact Rust workload counters and separately identified service cgroupv2 snapshots under `target/ci/postgres/memory`, including partial failures. The Rust workload checks requested rows/cursor and bounded batches. Service peaks are lifetime high-water marks, limits may be unlimited, and event/OOMKilled interpretation remains a separate artifact review. A successful capture alone establishes no OOM-free result, cgroup limit, constant memory, production minimum, writer-memory or provider qualification.

The no-argument/`--hosted-container` PostgreSQL mode, hosted PostgreSQL capture and `dev/scripts/memory-cgroup-gate.sh` refuse before Docker discovery, build or cleanup unless `dev/scripts/ci-environment.sh` confirms GitHub Actions, Linux, a GitHub-managed runner context and actual Linux kernel. Workflows supply `RUNNEL_RUNNER_ENVIRONMENT` from `runner.environment`. This prevents accidental local invocation; it is not an authentication mechanism or permission to spoof the variables locally. Do not set them to bypass the user's no-VM constraint.

The hosted memory job retains its production toolchain/runtime images, exact workload table, no-swap cgroup setup, 350/700 MiB margins, expected-refusal classification, 4x scaling and independent 512/1024 outcomes. The final step fails if either profile is failed, skipped or cancelled. Runner limits do not replace kernel evidence. Adapter-specific memory and real-provider gates remain separate.

The memory workflow runs on pushes to `main`. The trigger on the qualification branch `fix/manifest-contract-audit` was removed on 2026-11-29, because that branch no longer exists. The PR/manual/weekly triggers stay unchanged. A branch-head run and a PR merge-ref run can both execute; retain their actual revisions separately. A successful push starts neither a guaranteed runner nor a passing gate: qualification requires observing the completed final revision and both kernel-measured profiles.

All hosted jobs have bounded timeouts and Cargo jobs=2, debug/incremental output disabled. They use only contents-read permissions, no provider secrets, cloud smoke, deployments or workspace publishing. `dev/scripts/record-ci-environment.sh` records only checkout revision, toolchain, system and disk metadata. Feature/PostgreSQL/memory artifacts are retained on failure, alongside the existing conformance and sanitized Postman evidence. Native DuckDB remains 1.5.6 with checked Linux amd64/arm64 archives; digests match the official release asset metadata.

These are prepared workflows, not observed hosted results. The maintainer must publish and review the final snapshot and observe its actual jobs before closing release qualification. Host/mocked results and earlier-cycle reports remain attached to their actual source hashes.

Official runner references: [managed Linux/ARM labels](https://docs.github.com/en/actions/how-tos/write-workflows/choose-where-workflows-run/choose-the-runner-for-a-job), [runner.environment](https://docs.github.com/en/actions/reference/workflows-and-actions/contexts), [DuckDB 1.5.6 release](https://github.com/duckdb/duckdb/releases/tag/v1.5.6).

The feature gate checks the cloud-free `local` tree. Source wiring and fake-Cargo checks are not an observed feature-matrix pass; the actual expanded matrix result must be retained after release. Ordinary nonignored partition-routing targets run through the unfiltered workspace job once they are registered; an ignored stand-in/provider qualification still requires its own explicit entrypoint, supplied by a maintainer.

The `gate` job runs the output-format target `cargo test --locked -p runnel-formats --test date_partition_routing` separately, retaining its generated objects and log under `target/ci/date-partition-routing`. Both that target and historical `date_partitioning` fixtures remain ordinary nonignored workspace tests. This separates routing through actual formats from contract-only evidence; it establishes no external-reader partition-pruning or provider guarantee.
