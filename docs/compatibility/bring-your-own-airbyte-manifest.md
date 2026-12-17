# Bring your own Airbyte manifest

Obtain a manifest written in Airbyte's declarative format from upstream and save it
locally. Runnel ships no converted manifests. The converted file remains under its
upstream licence, and a person who imports or runs a manifest written by someone else
is responsible for the licence of that manifest.

The importer commands are optional. Build `runnel` with the `airbyte-import` feature,
which the default build leaves out; without it, `runnel manifest import --from airbyte`
and `runnel state import --from airbyte` are refused with `RNL-TYPE-NOT-COMPILED`.
The native `kind: manifest` document is the contract, and a default build reads
Runnel manifests only: a Pipeline whose source manifest file is written in the
declarative format (`type: DeclarativeSource`) is refused before any network call with
the same code, and the message names the import command. A build with the
`airbyte-import` feature adds the two import commands and nothing else: it runs
Runnel manifests only, and refuses such a file with a message that names the import
command. The importer is the only reader of that format, and its result is a Runnel
manifest that every build runs. The build with the feature embeds the declarative
component schema of the pinned release (MIT licence; the notice is in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)) to check what it converts; a build
without it does not. Runnel is not affiliated with or endorsed by Airbyte, and
"Airbyte" is a trademark of its owner.

## Get the importer

No release tarball and no release image carries the importer. The release workflow builds the two
images (`runtime` and `ops` of `deploy/Dockerfile`) and every tarball with the default features, and
`airbyte-import` is not one of them. Build it from a checkout of the release you run (the feature
name is the one in `runnel/cli/Cargo.toml`; it adds to the default features):

```sh
cargo build --release --locked -p runnel --features airbyte-import
```

The binary is `target/release/runnel`. For a container image, name every feature the image needs:
`RUNNEL_FEATURES` replaces the default list (`http,gcs,localfs,secrets,otel-otlp`) instead of adding
to it, so the importer is added to that list:

```sh
docker build -f deploy/Dockerfile --target runtime \
  --build-arg RUNNEL_FEATURES=http,gcs,localfs,secrets,otel-otlp,airbyte-import -t runnel:import .
```

Add the features of any destination you need to the same list ([build features](../operations/build-features.md)).
The conversion is a step you run once per manifest, so the converted file runs on the release image
or the release tarballs: convert with the build above, commit the Runnel manifest and run it with the
default build. Releases do not publish a second image with the importer.

Convert the file to Runnel's native manifest format:

```sh
mkdir -p manifests/example-api
runnel manifest import --from airbyte ./upstream.yaml --out manifests/example-api/manifest.yaml
```

In the `source` block of your Pipeline, set `manifest: example-api` (the folder
name under `manifests/`, beside `pipelines/`) and supply the source `config`
and `secrets`. Name the destination in its `destination` block and select the
streams to read. Then validate the pipeline offline:

```sh
runnel validate --pipeline pipelines/example-pipeline/pipeline.yaml
```

See the [CLI reference](../reference/cli.md#manifest-helpers) for import options.
