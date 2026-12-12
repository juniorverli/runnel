# Release image and release binaries

The [release workflow](../../.github/workflows/release.yml) builds the [product Dockerfile](../../deploy/Dockerfile) on native Linux amd64 and arm64 runners. The default target, `runtime`, starts `runnel` under `tini`. The `ops` target starts `runnel-ops` under the same supervisor.

## Image contents

The [binary list](../../deploy/release-binaries.txt) selects the packages and executables. The builder installs `runnel`, `runnel-ops`, `runnel-transform`, `runnel-enrich` and `runnel-mcp` together in `/usr/local/bin/`. Both images use the pinned Debian base and run as `runnel` (UID and GID 65532). The builder compiles the binaries with the `release` profile (fat LTO, one codegen unit) except `runnel-transform`, which it builds with thin LTO and 16 codegen units: fat LTO over the DataFusion SQL engine ran out of memory on a 16 GB builder. The exception is in [`deploy/build-binaries.sh`](../../deploy/build-binaries.sh).

The builder checks each manifest against the [SHA-256 allowlist](../../sources/image-manifest-allowlist.sha256) before installing it under `/usr/share/runnel/manifests/<name>.yaml`. `runnel connection create --source <name>` copies a shipped manifest into `manifests/<name>/` of the bundle, where a Connection that names the manifest by id finds it. Supply other manifests through the [deployment configuration](runnel-config-outside-image.md).

## Release assets

Each `<binary>-<version>-linux-<arch>.tar.gz` contains the executable extracted from the runtime image, `LICENSE`, `NOTICE` and `THIRD_PARTY_NOTICES`. The release includes a SHA-256 checksum for each archive. The same documents are available as release assets and under `/usr/share/doc/runnel/` in the image. Runnel is licensed under either of Apache-2.0 or MIT, at your option.

See the [release procedure](release.md) for tagging, signatures, digests, SBOMs and provenance.
