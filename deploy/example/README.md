# Minimal deployment example

This example builds the Runnel image and validates a PokeAPI pipeline offline. It needs no cloud access and no credentials.

Build the image from the repository root, which stays the build context:

```sh
docker build --file deploy/Dockerfile --tag runnel:local .
```

Generate a pipelines repository with one PokeAPI pipeline in a scratch directory, then validate it inside the image. `runnel pipeline create` writes the Pipeline document and the manifest from `sources/pokeapi/0.1.0/manifest.yaml`:

```sh
work="$(mktemp -d)"
docker run --rm --volume "$work:/work" runnel:local pipeline create --pipeline pokemon --source pokeapi --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir /work/pipelines-repo --yes
docker run --rm --volume "$work:/work:ro" runnel:local validate --pipeline /work/pipelines-repo/pipelines/pokemon/pipeline.yaml
```

Neither Docker command was run by the change that rewrote this example, because the machine it was written on had no Docker. The native equivalent was run:

```sh
work="$(mktemp -d)"
cargo run --locked -p runnel -- pipeline create --pipeline pokemon --source pokeapi --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir "$work/pipelines-repo" --yes
cargo run --locked -p runnel -- validate --pipeline "$work/pipelines-repo/pipelines/pokemon/pipeline.yaml"
```

It reports a valid configuration with one selected stream.

The generated Pipeline holds a source block and a destination block. The destination block holds the placeholder bucket `example-bucket`. Replace it before any real run. See [`runnel pipeline create`](../../docs/reference/cli.md#runnel-pipeline-create) for every flag.

Cloud infrastructure, identities and schedules are not part of this repository. The [deployment contract](../../docs/operations/deployment-contract.md) states what a deployment must set and what the runtime reads.
