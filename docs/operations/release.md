# Release

This page holds the release rules of the production image: the procedure, what the workflow proves, how to verify a published image, and the base-image pins.

The workflow is `.github/workflows/release.yml`. Its header records that it has run on GitHub as a dry run and as a tag push (the release candidates, `v0.1.0` and `v0.1.1` were published with it), and version tags exist in git through `v0.1.8`. This page does not say which of them the workflow published: the Actions page of the repository does. Every statement below about what a tag push does describes the workflow text and the Rust tests that hold it (`runnel/cli/tests/release_workflow.rs`); a signed image is one that `cosign verify` accepts, as below.

## Release procedure

1. Move `## [Unreleased]` in `CHANGELOG.md` to `## [X.Y.Z] - YYYY-MM-DD` and leave a new empty `## [Unreleased]` above it. The section must not be empty.
2. Set `version = "X.Y.Z"` (or `"X.Y.Z-rc.N"` for a candidate) in the `[workspace.package]` table of `Cargo.toml`, and let `Cargo.lock` follow. A candidate's section in `CHANGELOG.md` is then `## [X.Y.Z-rc.N]`.
3. Run the toolchain and pin tests: `cargo test -p runnel --test integration -- toolchain_agreement:: dockerfile_pins:: workflow_policy::` and `cargo test -p runnel --test release_workflow`.
4. Optionally run the [release sweep](release-sweep.md) by hand on the commit to tag. The tag workflow does not call it.
5. Start the workflow by hand first (Actions, Release, Run workflow). A manual run is always a dry run, see [Dry run](#dry-run). Then push `vX.Y.Z-rc.1` when you want a candidate first. That run publishes a GitHub pre-release and a signed image tagged `X.Y.Z-rc.1`, and nothing under a floating tag.
6. Push `vX.Y.Z` from the commit that passed the dry run (and the Gate).
7. [Snapshot the schemas of the release](#snapshot-the-schemas-of-the-release) in the first commit after the tag. No build is needed.

A tag is only accepted for a commit on which the Gate workflow already succeeded: the `require-gate` job reads the checks of the tagged commit and fails with a message that names the missing or failed check. Push the tag after the Gate run of that commit on `main` has finished.

A tag that is not `vX.Y.Z` or `vX.Y.Z-rc.N` does not start the workflow. The two tag filters are glob patterns, not regular expressions: `+` repeats the character class before it and `.` is literal. `v0.1.0-rc.1` matches the second filter only. A release candidate is created as a pre-release and is never marked as the latest release.

## Snapshot the schemas of the release

The schemas of `schemas/` are a contract, and `runnel/core/tests/schema_snapshot.rs` compares the working tree with the newest snapshot of a release, and each snapshot with the one before it. A snapshot is a folder `runnel/core/tests/golden/schema-snapshot/X.Y.Z/` that holds every `schemas/*.schema.json` exactly as the tag `vX.Y.Z` published it. It is taken with `git show`, so it needs no build and no test run. After the tag is pushed, in the first commit of the next version:

```bash
rel=X.Y.Z
rev=v$rel   # the tag; before it exists, the release commit on main
dir=runnel/core/tests/golden/schema-snapshot/$rel
mkdir "$dir"
for f in $(git ls-tree --name-only "$rev" schemas/ | grep '\.schema\.json$'); do
  git show "$rev:$f" > "$dir/$(basename "$f")"
done
(cd "$dir" && sha256sum *.schema.json > SHA256SUMS)
printf 'release: %s\ncommit: %s\n' "$rel" "$(git rev-parse "$rev^{commit}")" > "$dir/SOURCE.txt"
```

Then:

- Add a third line to `SOURCE.txt` when the tag did not exist yet (for example `The tag did not exist when this was taken: this is the release commit on main`), and keep the command text of the older folders as the model.
- Move every `UNRELEASED` entry of `ALLOWED_BREAKING` in `schema_snapshot.rs` to `release: "X.Y.Z"`: the break shipped with that release. The list is otherwise left alone.
- Never edit a snapshot folder afterwards: `a_snapshot_is_the_files_its_digests_name` fails when a file is not the one its digest names. A tool that rewrites files across the repository (a rename, a formatter) must skip `runnel/core/tests/golden/schema-snapshot/`.
- A manifest in `sources/index.json` whose `min_runnel` is `X.Y.Z` is checked against `X.Y.Z/runnel-manifest.schema.json` from then on (see [the sources index](../reference/sources/README.md)).

## Dry run

A manual start (`workflow_dispatch`) takes no input and never publishes. It runs `verify` (with the tag the workspace version would get), `require-gate` (which passes without a query, because there is no tag to publish), the memory gate, and the `build` job on both architectures. The images are built without attestations into the runner's local image store (`--load`), so the size reading and the packaging steps run on them as usual. The registry login, the push, the signature, the SBOM and the GitHub release are skipped: the `publish` and `release` jobs run only for a pushed tag. The release archives, their checksums and the binary sizes stay as workflow artifacts (`release-packages-<arch>`, `binary-size-<arch>`).

A dry run proves the build and the packaging. It does not prove the push, the multi-architecture index, the signature or the release step, which only a tag push exercises.

## What each job proves

| Job | Proves |
|---|---|
| `verify` | The tag (the pushed tag, or for a manual run the tag the workspace version would get) equals the workspace `version`, or the tag without its `-rc.N` suffix does. `CHANGELOG.md` has a non-empty section named after the tag (`## [X.Y.Z-rc.N]`) or after the tag without the suffix (`## [X.Y.Z]`); an `-rc` tag may use `## [Unreleased]` instead. `Cargo.lock` resolves with `--locked`. The section becomes the release notes. |
| `require-gate` | For a tag push, the checks `gate`, `feature-matrix`, `postgres`, `mysql`, `mssql` and `repair-emulators` of the Gate workflow (`gate.yml`) concluded `success` on the tagged commit. The job reads them with the workflow token (`checks: read`) and names each check that is missing, still running or not successful. `gcs-emulator` has no `continue-on-error` and fails the Gate workflow when it fails, but it is not in this list and is not read here. A manual dry run passes without a query. |
| `memory-gate` | The hosted cgroup gate at 512 MiB and 1 GiB passes, the same workflow as `.github/workflows/memory-gate.yml` (NFR-9). No image is built before it passes. |
| `build` | The `runtime` and `ops` images build on a native amd64 runner and a native arm64 runner, with no emulation. Each build pushes `<image>:<version>-<arch>` and `<image>:<version>-<arch>-ops` with an SPDX SBOM and provenance (`--sbom=true --provenance=mode=max`). The size of `/usr/local/bin/runnel` is read from the pushed runtime image. |
| `publish` | In the environment `release`. The two per-architecture runtime images are joined into one image index `<image>:<version>`, and the two operator images into `<image>:<version>-ops`. Both index digests are signed keylessly with cosign, and the job fails unless `cosign verify` accepts each signature for this workflow and the GitHub OIDC issuer. The SBOM is extracted and must be non-empty JSON. |
| `release` | In the environment `release`. The GitHub release carries the changelog section, both image digests, the release numbers rendered by `runnel-ci memory-report` (cgroup peaks and binary sizes), the SBOM, the size files, binary tarballs and checksums for both architectures, `LICENSE`, `NOTICE`, `THIRD_PARTY_NOTICES` and the JSON schemas under `schemas/`. An `-rc` tag creates a pre-release. |

`runnel-ci memory-report` measures a file with `fs::metadata`. The `build` job keeps only the byte count, so the `release` job creates an empty file of exactly that size to stand in for the binary. The page shows the real size, and no instruction here relies on that file's content.

The release job's notes are the changelog text. They do not claim anything about the gate beyond the numbers page that is appended to them.

## Verify a published image

The image is `ghcr.io/juniorverli/runnel` in lower case. The release assets name the exact reference with its digest: `image-digest.txt` for the runtime image and `ops-digest.txt` for the operations image.

```
cosign verify ghcr.io/juniorverli/runnel@sha256:<digest> \
  --certificate-identity-regexp '^https://github.com/juniorverli/runnel/.github/workflows/release.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The command needs cosign v2 and no key or secret: the signature is keyless, bound to the workflow identity above. Use the digest, never a tag, when you deploy. [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh) reads the digest of a release tag, runs this check with the same identity and prints the verified reference.

The SBOM of each platform is in the release asset `sbom-<version>.spdx.json`. To read it from the registry instead:

```
docker buildx imagetools inspect ghcr.io/juniorverli/runnel@sha256:<digest> --format '{{ json .SBOM }}'
```

The provenance attestation is read the same way with `--format '{{ json .Provenance }}'`. BuildKit provenance describes how the image was built. This page makes no claim about a SLSA level.

## Decisions

- **Registry.** The workflow pushes to GitHub Container Registry, `ghcr.io/juniorverli/runnel`, with the job's `GITHUB_TOKEN` (`packages: write`). The maintainers chose this registry and image name. To change it, edit the one `REGISTRY` value in `release.yml` and the login step that uses it; the image name is built from that value and `GITHUB_REPOSITORY`.
- **No floating tags.** The workflow never pushes `latest` or any other moving tag. Each image is tagged `<version>` (the index) and `<version>-amd64`, `<version>-arm64`, and is deployed by digest. `release_workflow.rs` fails when the workflow contains the text `:latest`, or a push or an index creation without a version tag.
- **Cosign.** The workflow installs cosign with `go install github.com/sigstore/cosign/v2/cmd/cosign@v2.6.5` (released 2026-08-06), so no third-party action is trusted. The Go module proxy and the checksum database pin the code. Move to a newer v2 release by editing `COSIGN_VERSION`, after the release is at least 14 days old.
- **The `runtime` and `ops` images.** These are the two targets of `deploy/Dockerfile` after its `builder` and `base` stages, and both are released.

## Maintainer actions the workflow cannot do

The repository holds no secret for any step below.

1. Confirm the contact in `SECURITY.md`. The repository has no `.github/CODEOWNERS` yet; add one when there is a team to review.
2. After the first push to GHCR, set the package visibility (public or private) and link the package to the repository in the GitHub package settings. A private package needs a pull credential for every consumer.
3. Run the memory gate once on a hosted runner and read its result, so a failing gate does not first appear on a release tag.
4. Confirm that both base-image digests name image indexes with `linux/amd64` and `linux/arm64` (see the check below). A single-platform digest fails one of the two native builds.
5. In a fork or a new repository that adopts the workflow, run `vX.Y.Z-rc.1` there first: the registry, the package visibility, the environment `release` and the OIDC permission are settings of each repository, and a dry run cannot prove them (see [Dry run](#dry-run)).
6. Pin the BuildKit builder image. The `build` job runs `docker buildx create --driver docker-container`, which pulls `moby/buildkit` by tag. Read its digest and pass it with `--driver-opt image=` once the maintainers have chosen the version.
7. Create the environment `release` (Settings, Environments) and, when a human should approve a release, add a required reviewer to it. The `publish` and `release` jobs name this environment and wait for that approval. The `build` job does not: it pushes the per-architecture images `<version>-amd64`, `<version>-arm64` and their `-ops` tags before the approval, and only the multi-architecture index, the signature and the GitHub release wait for it. Whether `build` should wait too is a maintainer decision.
8. Decide the version policy text (semantic versioning); this page does not state one.

## Base images

NFR-10 requires each release's base images to be pinned by digest. The production `deploy/Dockerfile` has two external base images. Each `FROM` line names the readable tag, then the digest, in the form `name:tag@sha256:<digest>`. Docker builds from the digest; the tag stays readable for people and for Dependabot.

| Stage | Reference | Digest read |
|---|---|---|
| `builder` (the toolchain image, default of `GATE_TOOLCHAIN_IMAGE`) | `rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730` | 2026-11-12 |
| `base` (default of `GATE_RUNTIME_IMAGE`) | `debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc` | 2026-11-12 |

The digests were read from the local image store, which records the digest a tag resolved to when the image was pulled. Both were later read from the registry with `podman manifest inspect docker.io/library/<name>@sha256:<digest>`: each is an OCI image index that lists `linux/amd64` and `linux/arm64`, so the check below passes for both. Repeat it whenever a digest changes.

### Update a base image

1. Read the new digest with `docker buildx imagetools inspect <tag> --format '{{json .Manifest.Digest}}'`.
2. Edit three places for that image: the `FROM` line in `deploy/Dockerfile`, the digest date in this table, and the matching default in `dev/scripts/memory-cgroup-gate.sh`.
3. Run `cargo test -p runnel --test integration dockerfile_pins::`. The test fails when a `FROM` names an external image without a digest, when a digest is not 64 lowercase hex digits, or when the gate defaults differ from the Dockerfile's references.
4. When a tag is raised, change the digest with it; a tag change that keeps the old digest pins the old image.

The test checks the shape of the digest, not its value. It cannot tell whether a digest is correct or still exists in the registry.

### Maintainer check: both architectures

Each digest must name an image index that lists `linux/amd64` and `linux/arm64`. A digest that names a single platform breaks the build for the other architecture. A maintainer checks this before the first release:

```
docker buildx imagetools inspect rust:1.98.1-slim-bookworm
docker buildx imagetools inspect debian:bookworm-slim
```

Inspect the pinned digest itself, for example `docker buildx imagetools inspect rust@sha256:<digest>`, to check the exact artifact rather than whatever the tag points to today. `crane manifest` gives the same answer. The repository's tests do not run this check.

### Known gaps

- The runtime stage installs `ca-certificates`, `passwd` and `tini` with `apt-get` without version pins. A digest fixes the base image only, so two builds from the same digest can install different package versions. Pinning the apt packages is not done yet.
- `dev/scripts/memory-cgroup-gate.sh` uses the two pinned references by default, so the gate measures the image the product ships. Setting `GATE_TOOLCHAIN_IMAGE` or `GATE_RUNTIME_IMAGE` overrides them for that run only. Only `memory-cgroup-gate.sh pull` pulls an image, and the workflow calls it before the cgroup-version check; `run` refuses when the runtime image is missing. The cgroup-version check starts a container from the pinned runtime image.
