<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/runnel-banner-dark.png">
    <img src="docs/assets/runnel-banner-light.png" alt="Runnel" width="640">
  </picture>
</h1>

Runnel is a Rust CLI for extract and load (EL) jobs. Describe an HTTP API’s authentication and pagination in a YAML manifest, then use your scheduler to load the data into a local directory or Google Cloud Storage (GCS). Runnel is open source under the [Apache-2.0](LICENSE) licence.

I built Runnel to make API integrations simple and inexpensive. I wanted to run them as often as practical on machines with little memory and CPU.

If keeping a dedicated integration service running costs too much, you can run Runnel as a Kubernetes Job, on a VM or on Cloud Run. You maintain the manifest and can review changes to it in Git.

## Quickstart

Load the public PokeAPI list of Pokémon, then read back one record. You need no credentials or cloud account.

Each [release](https://github.com/juniorverli/runnel/releases) ([changelog](CHANGELOG.md)) carries Linux binaries for `amd64` and `arm64`: one `.tar.gz` per command with its `.sha256` file, and a signed container image at `ghcr.io/juniorverli/runnel` (see [how to verify it](docs/operations/release.md#verify-a-published-image)). Releases whose version ends in `-rc.N` are marked as pre-releases. The tarballs and the images are the default build: none of them carries the [importer for manifests of other formats](#importing-airbyte-manifests), which you build yourself. Install `runnel` and `runnel-ops` from the tarballs of a release:

```bash
VERSION=0.1.2   # the version of the release you chose
ARCH=amd64      # or arm64
for tool in runnel runnel-ops; do
  file="$tool-$VERSION-linux-$ARCH.tar.gz"
  curl -fsSLO "https://github.com/juniorverli/runnel/releases/download/v$VERSION/$file"
  curl -fsSLO "https://github.com/juniorverli/runnel/releases/download/v$VERSION/$file.sha256"
  sha256sum -c "$file.sha256" && tar -xzf "$file"
done
export PATH="$PWD:$PATH"
```

On another platform, or to add [features](docs/operations/build-features.md), build both commands from source with Rust (`rust-toolchain.toml` pins 1.98.1).

```sh
git clone https://github.com/juniorverli/runnel.git
cd runnel
cargo build --release --locked -p runnel
cargo build --release --locked -p runnel-ops
export PATH="$PWD/target/release:$PATH"
```

### Run it

Steps 1 and 2 work offline. Steps 3 and 4 contact `pokeapi.co`. Each run replaces the full list.

```sh
mkdir -p target/quickstart && cd target/quickstart

# 1. Create a pipeline from the bundled PokeAPI manifest.
runnel pipeline create --pipeline pokeapi-local --source pokeapi \
  --destination local --destination-value path=data --destination-value format=parquet \
  --write-mode overwrite --yes

# 2. Validate the pipeline offline.
runnel validate --pipeline pipelines/pokeapi-local/pipeline.yaml

# 3. Read a sample page and discard it.
runnel dry-run --pipeline pipelines/pokeapi-local/pipeline.yaml

# 4. Load the list.
runnel run --pipeline pipelines/pokeapi-local/pipeline.yaml
```

Look for `Pipeline is valid (1 selected stream(s)).` in step 2 and `Run <id>: succeeded` in step 4.

The [local store](docs/operations/run-locally.md) at `pipelines/pokeapi-local/data` holds Parquet objects, state and run history. Use `runnel-ops` to read the committed data.

```sh
runnel-ops export --pipeline pipelines/pokeapi-local/pipeline.yaml --jsonl --max-records 1
```

For [Bulbasaur](https://pokeapi.co/api/v2/pokemon?limit=1), look for this record in the `_runnel_data_json` field.

```json
{"name":"bulbasaur","url":"https://pokeapi.co/api/v2/pokemon/1/"}
```

## One channel; the rest is optional

![A spring feeds a channel that runs to a lake with a sign. A gate stands on a branch of the channel, a second gate sits by a sign with sound waves, and a blue bird holds a fish on a stone by a pool.](docs/assets/runnel-scene.svg)

`runnel` alone is a complete load: it extracts from the source and lands the data in the destination, as the quickstart above does. [`runnel-transform` and `runnel-enrich`](#companion-tools) are optional companions that read what `runnel` committed. `runnel-transform` transforms the committed rows with SQL, and `runnel-enrich` enriches them, or the rows `runnel-transform` wrote, with billed Vertex AI calls (experimental). Use neither, one or both.

## How it works

The [PokeAPI manifest](sources/pokeapi/manifest.yaml) tells Runnel to take rows from `results` and advance the offset on each page. Here’s the relevant part of the `pokemon` stream.

```yaml
records_path: [results]
pagination:
  type: offset
  page_size: "{{ config.page_size }}"
  offset_param: offset
  limit_param: limit
```

![Runnel extracts records, stages them, checks them and publishes the local result.](docs/assets/run-flow.png)

*A local run with optional quality checks.*

For [local directories and GCS](docs/reference/delivery-guarantees.md#what-a-commit-makes-visible), one write to a commit pointer publishes the data and its state together. If an incremental job stops before that write, readers following the pointer still see the previous commit. The next run resumes from the last committed cursor.

On these destinations, if Runnel loses the acknowledgement and cannot confirm the write, it reports [`commit_outcome_unknown`](docs/reference/delivery-guarantees.md#a-commit-whose-outcome-is-unknown). Check `runnel status` before retrying. [Delivery is at-least-once](docs/reference/delivery-guarantees.md#delivery-is-at-least-once). With `append`, a replay can leave duplicate rows.

## What is supported

<a id="sources"></a>

The default build reads native Runnel manifests only. It includes HTTP, local storage and GCS. Most SQL adapters require [optional features](docs/operations/build-features.md). Use `runnel-transform` to read [files](docs/reference/sources/files.md).

The tree holds eighteen destination types: GCS, local directory, S3, Azure Blob Storage, BigQuery, DuckDB, Iceberg (an option of GCS), PostgreSQL, MySQL, SQL Server, Databricks, ClickHouse, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka and `devnull`. The default build (features `http`, `gcs`, `localfs`, `secrets` and `otel-otlp`) carries a subset of them: GCS, local directory and `devnull`. Each of the others is a Cargo feature you add when you build, so a default build does not write to S3 until you build with the `s3` feature. The [destinations page](docs/reference/destinations/README.md) lists every type with its status and feature name, and [build features](docs/operations/build-features.md) says how to select them.

The [output contract](docs/reference/output-contract.md) gives every table and file row the full record in `_runnel_data_json` alongside `_runnel_*` control columns. [Pub/Sub](docs/reference/destinations/pubsub.md) carries JSON in the message body and control values in attributes. `devnull` discards records.

Compare [sources](docs/reference/sources/README.md) and [destinations](docs/reference/destinations/README.md) by feature, evidence and stability. The evidence is what the tests ran against. **Tested** means tests ran against the real engine or service. **Emulator-tested** means tests ran only against local emulators, as for S3 and Azure Blob Storage. **Stand-ins only** means the tests ran only against recording transports or loopback fakes, as for ClickHouse, Databricks, Redshift, Snowflake, Google Sheets, Pub/Sub and Kafka. The stability is a separate fact: **Experimental** features may change, and a destination with no run against a real service or an emulator in this repository's tests is experimental. `runnel destination list` shows the stability of each destination, and `runnel validate` prints a notice, not a failure, for a Pipeline that uses an experimental one. No experimental destination is in the default build. Check the [delivery guarantees and known gaps](docs/reference/delivery-guarantees.md) for your destination.

## Companion tools

The small channel (Runnel) carries raw data, `runnel-transform` is the floodgate that shapes the flow, and `runnel-enrich` is the blue dipper that picks things out of the stream.

- [`runnel-transform`](docs/operations/transform.md) transforms committed rows with SQL.
- [`runnel-enrich`](docs/operations/enrich.md) enriches rows with billed Vertex AI calls (experimental).
- [`runnel-ops`](docs/reference/cli.md) exports data and maintains the store.
- [`runnel-mcp`](docs/operations/mcp.md) defaults to read-only mode with 21 tools for `runnel` alone and 35 with all companions.

## Importing Airbyte manifests

No release tarball and no release image carries the importer: they are built without the `airbyte-import` feature,, and the release workflow builds none with it. Build `runnel` with the feature from the repository root to convert a [supported subset](docs/compatibility/airbyte-cdk-v7.45.0.md) of Airbyte manifests:

```sh
cargo build --release --locked -p runnel --features airbyte-import
```

The feature adds to the default features, so this build keeps `http`, `gcs`, `localfs`, `secrets` and `otel-otlp`. For a container image, add the feature to the list the Dockerfile builds with, which replaces the default list; the image has the importer and nothing else changes:

```sh
docker build -f deploy/Dockerfile --target runtime \
  --build-arg RUNNEL_FEATURES=http,gcs,localfs,secrets,otel-otlp,airbyte-import -t runnel:import .
```

Convert a manifest with it:

```sh
runnel manifest import --from airbyte airbyte.yaml --out manifest.yaml
```

Runnel runs the converted YAML and does not implement the Airbyte Protocol. Check your manifest’s licence before [converting it](docs/compatibility/bring-your-own-airbyte-manifest.md). The same feature can [import exported state](docs/reference/cli.md#state). Airbyte is a trademark of its owner. Runnel is independent and unaffiliated.

## Documentation and feedback

[Create a connector](docs/operations/connector-from-documentation.md), [schedule a job](docs/operations/orchestrators.md) or [browse the documentation](docs/README.md). [Issues](https://github.com/juniorverli/runnel/issues) are welcome under the [contribution guidelines](CONTRIBUTING.md). [Report vulnerabilities privately](SECURITY.md).

Public history starts with a snapshot of the first release candidate, developed in a private repository. I kept earlier history private because it included internal planning notes and imported third-party connector manifests whose licences do not all allow redistribution. I directed and reviewed extensive work by AI coding agents and checked the results with the test suites, emulator runs and database runs listed in the [changelog](CHANGELOG.md).

[Apache-2.0](LICENSE) · [Third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md)
