# Minimal deployment example

This example builds the Runnel image and validates a PokeAPI connection offline. It needs no cloud access and no credentials.

Build the image from the repository root, which stays the build context:

```sh
docker build --file deploy/Dockerfile --tag runnel:local .
```

Generate a connections repository with one PokeAPI connection in a scratch directory, then validate it inside the image. `runnel connection create` writes the Connection document and the manifest from `sources/pokeapi/manifest.yaml`:

```sh
work="$(mktemp -d)"
docker run --rm --volume "$work:/work" runnel:local connection create --connection pokemon --source pokeapi --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir /work/connections-repo --yes
docker run --rm --volume "$work:/work:ro" runnel:local validate --connection /work/connections-repo/connections/pokemon/connection.yaml
```

Neither Docker command was run by the change that rewrote this example, because the machine it was written on had no Docker. The native equivalent was run:

```sh
work="$(mktemp -d)"
cargo run --locked -p runnel -- connection create --connection pokemon --source pokeapi --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir "$work/connections-repo" --yes
cargo run --locked -p runnel -- validate --connection "$work/connections-repo/connections/pokemon/connection.yaml"
```

It reports a valid configuration with one selected stream.

The generated Connection holds a source block and a destination block. The destination block holds the placeholder bucket `example-bucket`. Replace it before any real run. See [`runnel connection create`](../../docs/reference/cli.md#runnel-connection-create) for every flag.

Cloud infrastructure, identities and schedules are not part of this repository. The [deployment contract](../../docs/operations/deployment-contract.md) states what a deployment must set and what the runtime reads.
