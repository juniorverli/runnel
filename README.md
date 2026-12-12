<h1 align="center">Runnel</h1>

Runnel is a Rust CLI for extract and load (EL) jobs. Describe an HTTP API’s authentication and pagination in a YAML manifest, then use your scheduler to load the data into a local directory or Google Cloud Storage (GCS).

I built Runnel to make API integrations simple and inexpensive. I wanted to run them as often as practical on machines with little memory and CPU.

If keeping a dedicated integration service running costs too much, you can run Runnel as a Kubernetes Job, on a VM or on Cloud Run. You maintain the manifest and can review changes to it in Git.

## Quickstart

Load the public PokeAPI list of Pokémon, then read back one record. You need no credentials or cloud account.

[0.1.0-rc.1](CHANGELOG.md) has no published binaries yet. Build both commands from source with Rust (`rust-toolchain.toml` pins 1.98.1).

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

# 1. Create a connection from the bundled PokeAPI manifest.
runnel connection create --connection pokeapi-local --source pokeapi \
  --destination local --destination-value path=data --destination-value format=parquet \
  --write-mode overwrite --yes

# 2. Validate the connection offline.
runnel validate --connection connections/pokeapi-local/connection.yaml

# 3. Read a sample page and discard it.
runnel dry-run --connection connections/pokeapi-local/connection.yaml

# 4. Load the list.
runnel run --connection connections/pokeapi-local/connection.yaml
```

Look for `Connection is valid (1 selected stream(s)).` in step 2 and `Run <id>: succeeded` in step 4.

The [local store](docs/operations/run-locally.md) at `connections/pokeapi-local/data` holds Parquet objects, state and run history. Use `runnel-ops` to read the committed data.

```sh
runnel-ops export --connection connections/pokeapi-local/connection.yaml --jsonl --max-records 1
```

For [Bulbasaur](https://pokeapi.co/api/v2/pokemon?limit=1), look for this record in the `_runnel_data_json` field.

```json
{"name":"bulbasaur","url":"https://pokeapi.co/api/v2/pokemon/1/"}
```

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

The [output contract](docs/reference/output-contract.md) gives every table and file row the full record in `_runnel_data_json` alongside `_runnel_*` control columns. [Pub/Sub](docs/reference/destinations/pubsub.md) carries JSON in the message body and control values in attributes. `devnull` discards records.

Compare [sources](docs/reference/sources/README.md) and [destinations](docs/reference/destinations/README.md) by feature and test coverage. **Tested** means tests ran against the real engine or service. **Emulator-tested** means tests ran only against local emulators, as for S3 and Azure Blob Storage. **Experimental** features may change. Databricks has only offline tests. Check the [delivery guarantees and known gaps](docs/reference/delivery-guarantees.md) for your destination.

## Companion tools

The small channel (Runnel) carries raw data, `runnel-transform` is the floodgate that shapes the flow, and `runnel-enrich` is the blue dipper that picks things out of the stream.

- [`runnel-transform`](docs/operations/transform.md) transforms committed rows with SQL.
- [`runnel-enrich`](docs/operations/enrich.md) enriches rows with billed Vertex AI calls (experimental).
- [`runnel-ops`](docs/reference/cli.md) exports data and maintains the store.
- [`runnel-mcp`](docs/operations/mcp.md) defaults to read-only mode with 20 tools for `runnel` alone and 33 with all companions.

## Importing Airbyte manifests

Build with `cargo build --release --locked -p runnel --features airbyte-import` from the repository root to convert a [supported subset](docs/compatibility/airbyte-cdk-v7.45.0.md) of Airbyte manifests.

```sh
runnel manifest import --from airbyte airbyte.yaml --out manifest.yaml
```

Runnel runs the converted YAML and does not implement the Airbyte Protocol. Check your manifest’s licence before [converting it](docs/compatibility/bring-your-own-airbyte-manifest.md). The same feature can [import exported state](docs/reference/cli.md#state). Airbyte is a trademark of its owner. Runnel is independent and unaffiliated.

## Documentation and feedback

[Create a connector](docs/operations/connector-from-documentation.md), [schedule a job](docs/operations/orchestrators.md) or [browse the documentation](docs/README.md). [Issues](https://github.com/juniorverli/runnel/issues) are welcome under the [contribution guidelines](CONTRIBUTING.md). [Report vulnerabilities privately](SECURITY.md).

Public history starts with a snapshot of the first release candidate, developed in a private repository. I kept earlier history private because it included internal planning notes and imported third-party connector manifests whose licences do not all allow redistribution. I directed and reviewed extensive work by AI coding agents and checked the results with the test suites, emulator runs and database runs listed in the [changelog](CHANGELOG.md).

[Apache-2.0](LICENSE) · [Third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md)
