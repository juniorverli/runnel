# Release sweep

The sweep is the set of checks that goes beyond a pull request's gate and that a maintainer runs before a release: the tests of every package with all of its features, the suites that need a database server or a storage emulator, and the Linux memory gate. It is the workflow `.github/workflows/full-sweep.yml` (name: Full sweep).

The workflow has not run yet. Everything below describes its text and the Rust tests that hold it (`runnel/cli/tests/workflow_policy.rs`), not an observed run. The durations are not measured.

## Starting it

The sweep starts by hand only: Actions, Full sweep, Run workflow, on the branch or tag to check. It takes no input. No event starts it and no other workflow calls it, the release workflow included: the release workflow requires the Gate workflow, not the sweep (see [Release](release.md)). `workflow_policy.rs` fails when another workflow calls it or when an event other than `workflow_dispatch` starts it.

It reads the repository and writes nothing: the token has `contents: read`, every action is pinned to a commit, and every job has a timeout. Only one sweep runs per ref at a time; a second one waits.

## Jobs

| Job | What it runs | Limit |
|---|---|---|
| `package-tests` | Four parallel shards of `dev/scripts/sweep-package-tests.sh`: each workspace package, one by one, with `cargo test --locked --no-fail-fast -p <package> --all-features`. A package that fails is listed at the end and does not stop the others. | 240 minutes per shard |
| `postgres` | `dev/scripts/test-postgres-local.sh --external` against a `postgres:17-alpine` service container: the source tests, the destination tests and the end-to-end checks of the binary. | 60 minutes |
| `mysql` | `dev/scripts/test-mysql-local.sh --external` against a `mysql:8.4` service container. | 60 minutes |
| `emulators` | One job per store: `dev/scripts/test-gcs-emulator.sh`, `test-s3-emulator.sh` and `test-azure-emulator.sh`. Each script starts its pinned emulator image with Podman, runs every ignored emulator test of its store, and removes the container. | 90 minutes each |
| `memory-gate` | The reusable workflow `memory-gate.yml` (the cgroup gate at 512 MiB and 1 GiB), the same one the release workflow calls. Its concurrency group names the calling workflow, so it never cancels the gate that a push to the same ref starts. | 90 minutes |
| `sweep` | The one result: it fails when any job above failed, was cancelled or did not run. | 5 minutes |

Every job except `memory-gate` and `sweep` keeps its logs as a workflow artifact (`sweep-package-tests-<shard>`, `sweep-postgres`, `sweep-mysql`, `sweep-emulator-<store>`). `memory-gate` keeps its own evidence as the artifact `memory-gate`.

## What a pass shows

- `package-tests`: every package passes its non-ignored tests when built with all of its own features. This differs from the workspace-wide run of the Gate workflow, where Cargo unifies the features of all packages at once. Ignored tests do not run here.
- `postgres`, `mysql`: the destination and source suites pass against a real server of that version, started for the job and discarded.
- `emulators`: Runnel's commit protocol and conditional writes work against a third-party emulator of the store. A pass says nothing about the real service of Google, Amazon or Microsoft.
- `memory-gate`: the extraction workloads stay under the cgroup limits, judged by the kernel's `memory.peak` and OOM events (see [Memory sizing](memory-sizing.md)).

## Not verified

- No sweep has run. `--all-features` may not compile for a package whose features exclude each other; the first run shows which. The sharding into four jobs and the limits are estimates.
- The emulator scripts use Podman. The hosted runner image is expected to provide it, and rootless memory limits (`--memory 768m`) may be ignored there; neither is confirmed. The step `Require Podman` fails early when Podman is missing.
- The Cloud Storage emulator job of the Gate workflow (`gcs-emulator`) uses a service container with an image digest. The sweep uses the scripts' own image tags instead, so the two do not share a pin.
- The sweep needs enough disk for the test binaries of its shard. `dev/scripts/free-ci-disk.sh` runs first and the profile settings leave out debug information and symbol tables; whether four shards fit has not been observed.

## Local runs

The same entry points run on a developer machine: `dev/scripts/sweep-package-tests.sh` (optionally with a shard, `2 4`), the `test-*-local.sh` and `test-*-emulator.sh` scripts (with Podman, no `--external`), and `dev/scripts/memory-cgroup-gate.sh`. They need libduckdb 1.5.6, see [CONTRIBUTING](../../CONTRIBUTING.md#duckdb-needs-a-native-library). A full local sweep writes a lot of data to disk.
