<p align="center">
  <img src="docs/runnel-banner.png" alt="Runnel" width="560">
</p>

<h1 align="center">Runnel</h1>

<p align="center">
  <b>Declarative extraction from HTTP APIs, SQL databases and files in one Rust binary.</b><br>
  Describe an HTTP API in a YAML manifest (or read PostgreSQL, MySQL, SQL Server, BigQuery, DuckDB, Google Sheets or files), pull it at short intervals or read its stream, land records raw, and publish them through a commit step whose atomicity depends on the destination.
</p>

<p align="center">
  <img alt="Rust" src="https://img.shields.io/badge/rust-1.98.1-b7410e?style=flat-square&logo=rust">
  <img alt="Platforms: Linux amd64 and arm64, macOS from source" src="https://img.shields.io/badge/platforms-linux%20amd64%20%C2%B7%20arm64%20%C2%B7%20macOS%20source-2f7bf5?style=flat-square">
  <img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-3a3a3a?style=flat-square">
  <img alt="Status: release candidate 0.1.0-rc.1" src="https://img.shields.io/badge/status-release%20candidate%200.1.0--rc.1-d69e2e?style=flat-square">
</p>

<p align="center">
  <a href="#how-it-works">How it works</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#what-is-supported">What is supported</a> ·
  <a href="#built-for-agents-mcp">MCP</a> ·
  <a href="#guarantees-and-limits">Limits</a> ·
  <a href="docs/README.md">Documentation</a> ·
  <a href="CHANGELOG.md">Changelog</a> ·
  <a href="https://github.com/juniorverli/runnel/issues">Issues</a>
</p>

Runnel is for data engineers who want to move data out of APIs, databases and files into object stores, databases and warehouses without running a service. You describe a source and a destination in YAML. One binary reads, stages and commits. The state of every stream lives in the destination, so there is nothing else to keep alive. Version 0.1.0-rc.1 is a release candidate.

What makes it different:

- **A manifest, not code.** An HTTP API is a YAML document that one runtime interprets. Runnel never executes custom code from a manifest ([manifest reference](docs/reference/runnel-manifest.md)).
- **State lives in the destination.** On object stores, one conditional write of a commit pointer makes a run's data and its cursor visible together. A run that fails before that write leaves the last committed view in place. Databases commit in their own transactions.
- **It checks before it writes.** `runnel validate` works offline, `runnel dry-run` reads a bounded sample and writes nothing, and every diagnostic code explains itself with `runnel explain`.
- **Pull at short intervals, or stream.** The minimum interval is one second. Where an API offers a stream, a manifest can read it (experimental).
- **Agents can operate it.** `runnel-mcp` is an MCP server with 53 tools, and every command has a JSON output.

## How it works

You write documents, each with `api_version: runnel/v1` and a `kind`. JSON Schemas for them are in [`schemas/`](schemas/README.md), and the [glossary](docs/reference/glossary.md) fixes one term for each concept.

| Document | `kind` | What it holds |
|---|---|---|
| Manifest | `manifest` | One HTTP API: base URL, authentication, streams, pagination, record path, cursor, schemas, and the values it accepts. |
| Connection | `connection` | Links a source to a destination. It selects streams and their `sync_mode` (`full_refresh` or `incremental`), and sets `output`, `limits`, `schedule` and `interval_seconds`. Secrets are references only (`env:NAME` or a Secret Manager path). |
| Destination | `destination` | Where records land and in which format. The connection holds it as a `destination` block. |

A run does this, in order:

```text
source ──read──> runnel ──stage──> _runnel/staging/<connection>/<run>/<attempt>/
                                      │
                      commit: one conditional write of the commit pointer
                                      │
                 committed view of each stream + cursor state become visible
```

1. **Read.** The runtime reads pages within the run's limits (by default 100 requests, 100 pages and 100,000 records) and streams records to the destination writer.
2. **Stage.** The writer stages Avro or Parquet parts, or rows in a staging table. Nothing is visible yet.
3. **Commit.** The commit pointer is updated with a conditional write. Of two runs racing for a connection, one wins and the other is fenced out. If Runnel cannot confirm a commit, it reports `commit_outcome_unknown` and exits with code 3.
4. **Cursor.** The cursor moves in the same commit, so the next run reads from where this one stopped.

![A stream carries ore through six stations: Source, Extract, Stage, Check, Commit, Destination](docs/assets/run-flow.png)

The picture is an illustration of a run; the diagram below is the reference. The diagram shows the order of a run and where a failure leaves the previous commit in place.

```mermaid
flowchart LR
    A[Connection and manifest] --> B[Validate]
    B --> C[Extract pages or batches]
    C --> D[Stage in destination]
    D --> E[Quality and drift checks]
    E --> F[Commit with cursor]
    F --> G[Committed data visible]
    C -. fails .-> H[Previous commit stays]
    D -. fails .-> H
    E -. fails .-> H
    F -. fails .-> H
```

This is the object-store flow (`gcs`, `s3`, `azure_blob`, `local`). SQL destinations stage and commit in their own transactions, and [delivery guarantees](docs/reference/delivery-guarantees.md) lists each one.

**Scheduling.** `runnel run` runs once. Under `runnel serve`, a connection that sets `interval_seconds` pulls again at that interval, down to one second: inside each scheduled request, or on a timer per connection with `--serve-project`. Where the API offers a stream, a manifest stream reads it: server-sent events, long-lived NDJSON, WebSocket, gRPC server streaming, webhooks, or long polling. Records are committed in micro-batches: a batch is committed one commit window after its first record at the latest (default 5 seconds, 1 to 300), plus the destination's commit time. Delivery is at-least-once. An orchestrator can also call `runnel run` and rely on its exit codes (`0` success, `2` refused before start, `3` failed after start, `4` cancelled) and on `--idempotency-key`. See [short intervals and measured cadences](docs/operations/near-real-time.md) and [streaming sources](docs/streaming-sources.md).

## Quickstart

This reads the public PokeAPI into a local directory. It needs Rust (`rust-toolchain.toml` pins 1.98.1) and no cloud account, credential or DuckDB library. The run contacts only `pokeapi.co`.

```sh
git clone https://github.com/juniorverli/runnel.git
cd runnel
cargo build --release --locked -p runnel
export PATH="$PWD/target/release:$PATH"
```

### Run it

```sh
# The commands write a bundle of documents into the current directory.
mkdir -p target/quickstart && cd target/quickstart

# 1. Write the Connection from the PokeAPI manifest that ships inside the binary.
runnel connection create --connection pokeapi-local --source pokeapi \
  --destination local --destination-value path=data --destination-value format=parquet \
  --write-mode overwrite --yes

# 2. Validate offline: no network, nothing written.
runnel validate --connection connections/pokeapi-local/connection.yaml

# 3. Read one sample page and discard it.
runnel dry-run --connection connections/pokeapi-local/connection.yaml

# 4. Extract the list of Pokémon and commit it.
runnel run --connection connections/pokeapi-local/connection.yaml
```

Step 2 prints `Connection is valid (1 selected stream(s)).` Step 3 prints a `Source exercised:` line and ends with `No data persisted.` Step 4 prints `Run <id>: succeeded` on standard output, and one JSON event per line on standard error (`--quiet` hides them). `connections/pokeapi-local/data` holds a Runnel local object store, not plain Parquet files. [Run locally](docs/operations/run-locally.md) shows how to read it back with `runnel-ops export` (build it with `cargo build --release --locked -p runnel-ops`), and how to write a DuckDB file instead.

Once a release is published, the container image is `ghcr.io/juniorverli/runnel`, tagged with the release version (see the Releases page; there is no `latest` tag). It holds `runnel`, `runnel-ops`, `sluice`, `ouzel` and `runnel-mcp`. [Release](docs/operations/release.md#verify-a-published-image) describes the signature check.

### Create a connector

```sh
runnel manifest create --id orders-api --base-url https://api.example.com/v1/ \
  --auth bearer --stream orders=orders --records-path orders=data \
  --documentation https://docs.example.com/orders-api --out manifests/orders-api/manifest.yaml
runnel connection create --connection orders --source orders-api --source-secret api_token=env:ORDERS_API_TOKEN \
  --destination local --destination-value path=data --destination-value format=parquet --stream orders --yes
runnel manifest detect-pagination --connection connections/orders/connection.yaml --stream orders --write
runnel manifest infer-schema --connection connections/orders/connection.yaml --write
runnel validate --connection connections/orders/connection.yaml
```

`manifest create` runs offline and takes no credential value: a credential becomes a secret entry that `connection create` takes as a reference. `--documentation` only records where the API is documented. If the API publishes an OpenAPI 3 document, `runnel manifest import --from openapi` starts from it. In an MCP client the prompt `create_connector` guides an agent through the same steps from documentation you point to ([guide](docs/operations/connector-from-documentation.md)); the server fetches nothing, the agent reads the documentation.

## What is supported

One legend, used on this page and in the type pages:

- **Tested**: run in this repository's tests against the real engine or service.
- **Emulator-tested**: run end to end against a local emulator only.
- **Experimental**: implemented and tested against stand-ins, not proven against the live service. Behaviour and settings may change.

The default `runnel` build enables `http`, `gcs`, `localfs`, `secrets` and `otel-otlp`. Other adapters are opt-in with `cargo build -p runnel --features <name>`, and a type the build lacks fails validation with `RNL-TYPE-NOT-COMPILED` ([build features](docs/operations/build-features.md)).

### Sources

Native sources, built into Runnel. Each name links to its page, which starts with a fact table. [All source types side by side](docs/reference/sources/README.md).

- [`postgres`](docs/reference/sources/postgres.md): tables; Tested; change capture is Experimental.
- [`mysql`](docs/reference/sources/mysql.md): tables; Tested (one live test); change capture is Experimental.
- [`mssql`](docs/reference/sources/mssql.md): tables; Experimental.
- [`bigquery`](docs/reference/sources/bigquery.md): tables; Experimental.
- [`duckdb`](docs/reference/sources/duckdb.md): tables of a DuckDB file; Tested.
- [`sheets`](docs/reference/sources/sheets.md): one tab per stream, read-only; Experimental.
- [`files`](docs/reference/sources/files.md): Parquet, CSV, JSON, JSONL, Avro, ORC and Excel objects, read by `sluice`; Tested.
- [`view`](docs/reference/sources/view.md): another connection's committed view, read by `sluice`; Tested.

APIs through a manifest: any HTTP API is a source (`api`) once a manifest describes it. A manifest stream can also read what an API streams: server-sent events, NDJSON, WebSocket, webhooks or gRPC server streaming (experimental, `incremental` only, at-least-once). To write a first manifest, see [Create a connector](#create-a-connector) and [from documentation](docs/operations/connector-from-documentation.md). See the [`api` source page](docs/reference/sources/api.md), the [manifest reference](docs/reference/runnel-manifest.md), and the [streaming pages](docs/reference/streaming-webhooks.md).

### Destinations

Each name links to its page, which starts with a fact table: write modes, deduplication, formats, how a commit becomes visible, schema drift, repair and what was run against the live service. [All destination types side by side](docs/reference/destinations/README.md). Every table and file destination carries the control columns of the [output contract](docs/reference/output-contract.md).

- [`gcs`](docs/reference/destinations/gcs.md): object store; Tested.
- [`local`](docs/reference/destinations/local.md): local directory; Tested.
- [`s3`](docs/reference/destinations/s3.md): object store; Emulator-tested.
- [`azure_blob`](docs/reference/destinations/azure_blob.md): object store; Emulator-tested.
- [`bigquery`](docs/reference/destinations/bigquery.md): warehouse; Tested.
- [`duckdb`](docs/reference/destinations/duckdb.md): database file; Tested.
- [`postgres`](docs/reference/destinations/postgres.md): database; Tested.
- [`mysql`](docs/reference/destinations/mysql.md): database; Tested.
- [`mssql`](docs/reference/destinations/mssql.md): database; Tested.
- [`databricks`](docs/reference/destinations/databricks.md): warehouse; Experimental.
- [`clickhouse`](docs/reference/destinations/clickhouse.md): database; Experimental.
- [`snowflake`](docs/reference/destinations/snowflake.md): warehouse; Experimental.
- [`redshift`](docs/reference/destinations/redshift.md): warehouse; Experimental.
- [`sheets`](docs/reference/destinations/sheets.md): spreadsheet; Experimental.
- [`pubsub`](docs/reference/destinations/pubsub.md): message topic; Experimental.
- [`devnull`](docs/reference/destinations/devnull.md): discards every record; Tested.

`runnel validate` refuses a pair of sync mode and write mode that a destination does not accept with `RNL-SYNC-DESTINATION-INCOMPATIBLE`. An Iceberg snapshot is an option of `gcs` ([Iceberg](docs/reference/destinations/iceberg.md)).

### Operations

Repair of a stream's history is [`runnel repair`](docs/reference/repair.md). The [quality checks](docs/reference/quality-checks.md) and [schema drift](docs/reference/schema-drift.md) references say what a run checks before it publishes. All three are Experimental; each destination page says whether it supports them.

**Observability.** All five shipped binaries include OpenTelemetry traces, metrics and logs.
Set `OTEL_EXPORTER_OTLP_ENDPOINT` to enable export to a collector. The binaries continue to write
structured events to standard error. See [observability](docs/operations/observability.md).

## Built for agents (MCP)

`runnel-mcp` is a [Model Context Protocol](https://modelcontextprotocol.io) server over stdio. An agent can write a manifest and a connection, validate them, test them against the API, and, if you allow it, run them. It exposes 53 tools that mirror the commands of `runnel`, `sluice`, `ouzel` and `runnel-ops`. A tool whose companion binary or Cargo feature is missing is not listed. It was registered and called from Claude Code and from Codex CLI; the configuration for Antigravity is shown below, not exercised in this repository (see **Clients**).

Guardrails the server enforces ([MCP server](docs/operations/mcp.md) has the full list):

- **Confinement.** `--workdir` is required. Every path a tool receives, and every document a connection links, must be inside it.
- **Read-only by default.** Without `--allow-effects`, only the 33 read and validation tools are offered, and a call to any other tool is refused with `RNL-MCP-EFFECTS-DISABLED`.
- **Mutating tools need an audit log.** `--allow-effects` requires `--audit-log FILE`, which records every call, refused ones included. Tools that delete or reset need a typed `confirm`, and a process allows 10 of them by default.
- **Allow-lists.** `--allow-connection` and `--allow-destination-location` restrict which connections and destinations a tool can touch. Secrets passed with `--secret-env` are masked in everything the server sends.
- **Local only.** The server has no HTTP transport, so remote connector clients cannot reach it. It never searches `PATH` and refuses to start when its companion binaries have another version.

Register it in a client. Build it with `cargo build --release --locked -p runnel-mcp -p runnel`, or, once a release is published, take it from the container image, and keep `runnel-mcp` beside `runnel` of the same version.

```sh
# Claude Code
claude mcp add --transport stdio --scope project runnel -- /path/to/runnel-mcp --workdir /path/to/connections

# Codex
codex mcp add runnel -- /path/to/runnel-mcp --workdir /path/to/connections
```

```json
{
  "mcpServers": {
    "runnel": {
      "command": "/path/to/runnel-mcp",
      "args": ["--workdir", "/path/to/connections"]
    }
  }
}
```

The JSON form goes into `.mcp.json` for Claude Code, and into `~/.gemini/config/mcp_config.json` or `.agents/mcp_config.json` for Antigravity (agent panel, Manage MCP Servers, View raw config). Codex also reads `[mcp_servers.runnel]` with `command` and `args` in `~/.codex/config.toml`.

**Clients.** `runnel-mcp` was registered and called from Claude Code 2.1.337 and from Codex CLI 0.169.0, and both returned tool results. Antigravity: configuration shown, not exercised in this repository. It reads the same standard stdio configuration shown above, so the server is meant to work there, but no run was made.

[MCP server](docs/operations/mcp.md) has the options, the protocol revisions it negotiates, and the table of every tool.

**Without MCP.** An agent can use the CLI the same way. `runnel help --json` emits the command tree, `--json` gives one JSON object on stdout, and exit codes are shared by all four binaries.

```sh
runnel validate --connection connection.yaml --json   # offline: documents, secrets by reference, no network
runnel dry-run --connection connection.yaml --json    # a bounded sample; writes nothing
runnel explain RNL-MANIFEST-INVALID                   # what a diagnostic code means and how to fix it
```

## Companion tools

![The stream is runnel; sluice is a gate with a sorting box on a channel of the lake; ouzel is the bird holding a cut gem; runnel-ops is a net, a rake and a bucket; runnel-mcp is a control panel operated by an AI agent](docs/assets/tool-family.png)

The diagram shows how the binaries relate: `sluice` and `ouzel` read committed data through Runnel and write their own tables, `runnel-ops` maintains committed data, and `runnel-mcp` sits between an agent and the commands.

```mermaid
flowchart LR
    S[Sources] --> R[runnel run or serve]
    R --> D[Destinations]
    D --> P[Runnel ports]
    P --> SL[sluice]
    P --> OZ[ouzel]
    SL --> T[Own output tables]
    OZ --> T
    T --> D
    OPS[runnel-ops] --> D
    AG[Agent] --> MCP[runnel-mcp]
    MCP --> R
```

Two separate binaries, built from this workspace, work on what Runnel committed. The `runnel` binary links neither. They read committed rows through Runnel's ports and write their own output tables with the same commit protocol.

- **Sluice** runs one SQL file per output table on an embedded DataFusion engine, over a connection's committed rows, and commits each output table through `local`, `gcs`, `s3`, `azure_blob`, `duckdb`, `postgres` or `mysql`. See [Sluice](docs/operations/sluice.md).
- **Ouzel** calls a Vertex AI model for each committed row and commits the results through the same destinations. `ouzel plan` prints the calls, the tokens and an upper bound of the cost before anything is paid. Vertex AI is its only provider, it has no serve mode, and it is experimental. See [Ouzel](docs/operations/ouzel.md).

## Guarantees and limits

- **Delivery is at-least-once.** A record can be written more than once. A repeated run with the same `--idempotency-key` returns the outcome of the first. `append_deduped` and `overwrite_deduped` keep one record per primary key in the committed view, and a record without a key value fails the run. Plain `append` keeps repeats ([delivery guarantees](docs/reference/delivery-guarantees.md)).
- **Commit scope differs by destination.** On `gcs`, `s3`, `azure_blob` and `local`, data and cursor become visible together. BigQuery and DuckDB publish their control state after the table change, and Sheets, Pub/Sub and ClickHouse have no multi-statement transaction. The delivery guarantees page says what a reader can see in between.
- **Not proven against live services.** Amazon S3 and Azure Blob Storage ran only against emulators, and so did `runnel repair`, the object-store schema drift tests and the object-store proof scenarios on all three object stores (Cloud Storage, S3 and Azure Blob). The Cloud Storage and BigQuery destinations have a live proof only as operator-run smoke scripts, not in the default test run. Databricks never ran against a workspace. ClickHouse, Snowflake, Redshift, Google Sheets and Pub/Sub, and every Experimental item above, have not run against a live service in this project's tests. `runnel repair` on a table destination ran end to end against DuckDB, PostgreSQL 17 and MySQL 8.4 only; SQL Server is implemented and was never run, and Snowflake and Redshift were exercised only against fakes inside this repository. SQL Server schema drift is not proven, and quality checks have no test of their own on database destinations.
- **Object stores differ.** Garbage collection runs on `gcs` and `local`, and repartition on `gcs` only; on `s3` and `azure_blob` they are refused with `RNL-DESTINATION-OPERATION-UNSUPPORTED`. Raw file landing, layout options, events and Iceberg are `gcs` features. The `local` directory needs one machine, not a network mount, for its compare-and-set.
- **Interrupted attempts leave staged parts.** Recovery does not collect them. `runnel-ops gc` removes them on `gcs` and `local`, and nothing does on `s3` or `azure_blob` ([delivery guarantees](docs/reference/delivery-guarantees.md#limits-of-this-release)).
- **Latency.** Pulls run at an interval of one second or more. Only 30 and 60 second cadences on Cloud Run have been measured. Streaming forms commit micro-batches, not single records.
- **Hosting.** Only Cloud Scheduler calling `runnel serve` on Cloud Run has been measured. The Kubernetes manifests and the other orchestrator examples have never been run ([orchestrators](docs/operations/orchestrators.md)). A non-loopback `runnel serve` needs a token of at least 32 bytes, or its SHA-256 digest ([deployment contract](docs/operations/deployment-contract.md)).
- **Memory.** In one developer-machine measurement the `runnel run` process stayed between 30 and 50 MiB RSS from 1,000 to 1,000,000 flat 200-byte records in `append` Parquet mode. Deduplicating modes hold more ([memory sizing](docs/operations/memory-sizing.md)). The hosted memory gate has produced no figures.
- **Platforms.** Release archives and images target Linux amd64 and arm64, and exist only for published versions. macOS builds from source.

## Importing Airbyte manifests

The importer commands read manifests written in Airbyte's declarative format, and exported Airbyte state, and convert them for use in Runnel. The commands are optional: build with the `airbyte-import` feature (`cargo build -p runnel --features airbyte-import`), which the default build leaves out. The native `kind: manifest` document is the contract. A default build reads Runnel manifests only: a document in the declarative format is refused before any network call with `RNL-TYPE-NOT-COMPILED`, and the message names the import command. A build with the `airbyte-import` feature adds the two import commands and nothing else: it runs Runnel manifests only, as the default build does, and refuses a declarative-format document with a message that names the import command. The importer is the only reader of that format. That build embeds the component schema of the pinned Airbyte CDK release (MIT licence, with its notice in [third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md)) to check what it converts, and converts the declarative format to the subset the [compatibility matrix](docs/compatibility/airbyte-cdk-v7.45.0.md) records. Runnel ships no converted manifest. A person who imports or runs a manifest written by someone else is responsible for the licence of that manifest. [Bring your own Airbyte manifest](docs/compatibility/bring-your-own-airbyte-manifest.md) walks through it.

```sh
runnel manifest import --from airbyte airbyte.yaml --out manifest.yaml
runnel state import --from airbyte --state-file state.json --connection connection.yaml
```

The first command writes a `kind: manifest` document. A field the converter cannot preserve stops the import with `RNL-IMPORT-UNSUPPORTED`, and no file is written. The second command validates an exported state and imports it into a connection. Runnel does not speak the Airbyte Protocol and does not run as an Airbyte connector.

"Airbyte" is a trademark of its owner. Runnel is an independent project and is not affiliated with or endorsed by Airbyte.

## CLI overview

| Command | Purpose |
|---|---|
| `validate` | Check a connection and the documents it links, offline. |
| `discover`, `check` | List the streams a source offers; run the check a manifest declares. |
| `dry-run`, `read` | Read a bounded sample and discard it; print records as JSONL. Neither writes to a destination. |
| `run` | Read the selected streams and commit them to the destination. |
| `serve` | Serve run requests over HTTP, and repeat runs at `interval_seconds`. |
| `status` | Inspect one run through the connection's commit pointer. |
| `state` (`reset`, `import`) | Clear one stream's state, or import a state exported from another format. |
| `source`, `destination`, `connection` | List and describe types; check access to a destination; create a connection or add a Sluice or Ouzel stage. |
| `manifest` (`import`, `infer-schema`, `detect-pagination`) | Draft a manifest from OpenAPI, infer a stream schema, or detect pagination. |
| `inspect`, `explain`, `help`, `completions` | Inspect a document, explain a diagnostic code, print the command tree (`help --json`), print shell completions. |
| `iceberg maintain` | Maintain published Iceberg tables (`iceberg` feature). |

`--json`, `--quiet` and `--log-level` apply to every command. The separate `runnel-ops` binary holds the operator commands `history`, `gc`, `repartition`, `attachments`, `flat-parts` and `export`. The [CLI reference](docs/reference/cli.md) has every flag and the exit codes.

## Documentation

Start at the [documentation index](docs/README.md). The [CLI reference](docs/reference/cli.md), [manifest reference](docs/reference/runnel-manifest.md) and [diagnostic codes](docs/reference/diagnostics.md) are the contracts. [Run locally](docs/operations/run-locally.md), [build features](docs/operations/build-features.md), [orchestrators](docs/operations/orchestrators.md), [Kubernetes](docs/operations/kubernetes.md) and the [roadmap](docs/roadmap.md) cover operation and what is planned. Issues are welcome on [GitHub Issues](https://github.com/juniorverli/runnel/issues); pull requests from outside are not accepted yet, and [CONTRIBUTING.md](CONTRIBUTING.md) states the terms. Participation follows the [code of conduct](CODE_OF_CONDUCT.md), and [`dev/scripts/gate.sh`](dev/scripts/gate.sh) runs the checks CI runs. When you open an issue, include the output of `runnel --version`, the diagnostic code, the command with `--json`, and the documents with every secret removed.

## Security

Report a suspected vulnerability privately through GitHub private vulnerability reporting (the repository's **Security** tab, then **Report a vulnerability**), as [SECURITY.md](SECURITY.md) describes, never in a public issue. A source reaches an API over HTTPS and never follows a redirect on an API request. The egress policy refuses private, loopback, link-local and metadata addresses unless the connection names the host, and no setting turns certificate verification off. A field the manifest marks `secret: true` takes a reference, never a literal value ([egress](docs/operations/egress.md)). `runnel serve` and `sluice serve` speak plain HTTP and rely on the platform in front of them for TLS ([deployment contract](docs/operations/deployment-contract.md)).

## License

Runnel is open source, licensed under the [Apache License, Version 2.0](LICENSE). Copyright 2026 Junior Verli. Unless you explicitly state otherwise, any contribution you intentionally submit for inclusion in Runnel, as defined in the Apache-2.0 license, is licensed under the Apache License, Version 2.0, without any additional terms or conditions.

Third-party material keeps its own license; see [third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md). Product and service names in this repository are trademarks of their owners. They identify the API a manifest reads and imply no affiliation or endorsement.
