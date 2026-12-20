# Minimal deployment example

This example builds the Runnel image and validates a PokeAPI pipeline offline. It needs no cloud access and no credentials.

Build the image from the repository root, which stays the build context:

```sh
docker build --file deploy/Dockerfile --tag runnel:local .
```

Generate a pipelines repository with one PokeAPI pipeline in a scratch directory, then validate it inside the image. `runnel pipeline create` writes the Pipeline document and the manifest from `sources/pokeapi/0.1.0/manifest.yaml`.

The image runs as UID and GID 65532 (`deploy/Dockerfile`), and `mktemp -d` makes a directory that only its owner can write, so the container needs your user to write into the scratch directory: run it with `--user "$(id -u):$(id -g)"`. Without it, the first command is expected to fail with a permission error on `/work`.

```sh
work="$(mktemp -d)"
user="$(id -u):$(id -g)"
docker run --rm --user "$user" --volume "$work:/work" runnel:local pipeline create --pipeline pokemon --source pokeapi --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir /work/pipelines-repo --yes
docker run --rm --user "$user" --volume "$work:/work:ro" runnel:local validate --pipeline /work/pipelines-repo/pipelines/pokemon/pipeline.yaml
```

**Example only, not run.** No run of either Docker command is recorded. The `--user` flag follows from the file modes above. That a UID with no entry in the image's `/etc/passwd` can run the two commands is expected, because they write only under `/work`, and unverified. The same two commands without a container are the native equivalent:

```sh
work="$(mktemp -d)"
cargo run --locked -p runnel -- pipeline create --pipeline pokemon --source pokeapi --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir "$work/pipelines-repo" --yes
cargo run --locked -p runnel -- validate --pipeline "$work/pipelines-repo/pipelines/pokemon/pipeline.yaml"
```

An earlier version of this page reported that the native pair printed a valid configuration with one selected stream; this release did not repeat it.

The generated Pipeline holds a source block and a destination block. The destination block holds the placeholder bucket `example-bucket`. Replace it before any real run. See [`runnel pipeline create`](../../docs/reference/cli.md#runnel-pipeline-create) for every flag.

Cloud infrastructure, identities and schedules are not part of this repository. The [deployment contract](../../docs/operations/deployment-contract.md) states what a deployment must set and what the runtime reads.
