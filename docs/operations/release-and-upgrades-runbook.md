# Release and upgrades runbook

This page is the checklist of the people who make a release and of dependency upgrades. To move a deployment from one Runnel version to another, read [Upgrading Runnel](upgrading.md).

Capture the source revision, lockfile diff, image digests, workflow run URLs,
job conclusions and any live proof evidence together in the records repository.
A procedure is ready when documented. An execution gate passes when its
evidence exists and the checks below pass.

## Fork release candidate dry run

1. In the approved fork, enable Actions and verify that the workflow can write
   releases and packages and request an OIDC token. Check the fork's GHCR
   namespace and package settings. Start with the hosted memory gate and confirm
   both pinned native image architectures are available.
2. Prepare the candidate following [Release](release.md). Match `X.Y.Z` in
   the workspace version, lockfile and candidate tag, and prepare the changelog
   entry. Check toolchain agreement, Dockerfile pins, workflow policy and the
   release workflow on the candidate revision.
3. Have a maintainer publish `vX.Y.Z-rc.1` in the fork. Record the tag and commit
   SHA. Inspect the verify, require-gate, memory-gate, native build, publish and release jobs.
4. Confirm the release is a prerelease and the runtime and ops image indexes
   each list `linux/amd64` and `linux/arm64`. Verify both digest signatures
   against the fork's release workflow identity and the GitHub OIDC issuer.
   Check provenance, SPDX SBOM, schema assets and measured release numbers.
   Save the digest files and workflow links. Resolve any failure before
   considering promotion from the verified commit.

## Hosted workflows and runner policy

1. Use the maintainer-published branch to dispatch `gate.yml` and
   `supply-chain.yml` at the same revision. Run `ci-platforms.yml` on that
   revision to qualify the platform matrix.
2. Compare the matrix against `RUNNERS` in
   `runnel/cli/tests/workflow_policy.rs`. The current explicit labels are
   `ubuntu-24.04`, `ubuntu-24.04-arm` and `macos-15`, one per distributed
   target. Keep the policy that rejects `-latest`. Windows is not a target:
   the operator platform there is WSL, which the Linux jobs cover.
3. Record a result per job and matrix member, including its runner, revision
   and artifacts. Give each failed or skipped job a line with the cause.
   Link reruns and record the conclusion at the fixed revision.

## Google SDK and Secret Manager 2.0

1. Obtain approval for the live development proof. Inventory the locked
   `google-cloud-*` family and its direct users in the workspace manifest,
   GCS provider manifests, memory benchmark and Runnel Enrich. Record a baseline from
   the current revisions and pins.
2. Update the SDK family and lockfile as a compatible set. Move
   `google-cloud-secretmanager-v1` from the declared 1.10.0 line to the
   approved 2.0 release. Review generated request types, ADC and impersonation,
   retries and error mapping. Exercise the cloud feature profiles and confirm
   the local-only dependency tree remains cloud-free.
3. Compare before and after in an isolated development prefix using the same
   manifest and a numbered secret version. Verify secret resolution and
   permission-denied behavior, GCS write/read and generation preconditions,
   append deduplication and same-key reuse. Capture sanitized evidence and
   remove the isolated resources. Revert the dependency and lockfile changes
   together if the proof regresses.

## DuckDB and Arrow 60

1. Resolve freshness exceptions E1 and E3 and record their disposition before
   changing pins. DataFusion 55.3.0 requires Arrow ^59.2. Select a DataFusion
   and extension set that supports Arrow 60 before upgrading shared Arrow
   and Parquet types.
2. Update DuckDB to the approved 1.20000.x release and align `libduckdb-sys`,
   native runtime archives and their checksums. Review Arrow, Parquet,
   DataFusion and extension versions in the locked dependency tree. Require a
   compatible set across the shared boundaries and investigate any duplicate
   Arrow types before proceeding.
3. Run the transform dependency gate in `dev/scripts/check-transform-tree.sh`
   and qualify the linked DuckDB runtime on the platform matrix. Verify types,
   Parquet round trips, persisted state and append deduplication over the
   baseline fixture. Roll back the Rust crates and matching native library
   together if the gate fails.

## Toolchain, image digests, Actions and cargo-deny

1. In the maintainers' upgrade window, update `rust-toolchain.toml` and its
   matching CI and builder pins together. Review the workspace MSRV separately
   and check toolchain agreement. No workflow builds with the MSRV while it
   equals the pinned toolchain; `toolchain_agreement` fails when they differ.
2. Resolve and review the candidate builder and runtime image indexes for both
   release architectures. Update `deploy/Dockerfile` and matching memory-gate defaults wherever
   they use those images. Follow the digest checks in [Release](release.md).
3. Resolve each approved Actions release tag to its full commit SHA and update
   the SHA and version comment together. Check runner labels and permissions
   against workflow policy.
4. Upgrade the supply-chain workflow from cargo-deny 0.20.2 to a specific
   approved 0.21 release. Review `deny.toml` and run the advisory, license,
   ban and source gates. Evaluate diagnostics before changing
   the policy or exception list. Save the outputs with the upgrade evidence.

## Checked Postman CLI installation

Record an approved release, platform-specific raw binary URL and SHA-256 as
one pin. Supply that URL and digest to the installer. The digest covers the
raw executable bytes. The installer checks them before replacing any existing
binary and defaults to `$HOME/.local/bin`.

```sh
POSTMAN_CLI_URL="$approved_postman_binary_url" \
POSTMAN_CLI_SHA256="$approved_postman_binary_sha256" \
  dev/scripts/install-postman-cli.sh "$HOME/.local/bin"
"$HOME/.local/bin/postman" --version
```

Compare the reported version with the release recorded for the pin.
See [Postman CLI installation](https://learning.postman.com/docs/postman-cli/postman-cli-installation/).
