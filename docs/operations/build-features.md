# Build features: build only the adapters a deployment uses

The `runnel` binary puts each optional adapter behind a Cargo feature. A default
build (`cargo build -p runnel`) enables HTTP, the GCS and local directory destinations, Secret Manager and the OTLP exporter. BigQuery, PostgreSQL,
Iceberg and DuckDB are opt-in; DuckDB also requires native libduckdb 1.5.6.
A deployment that uses only some adapters can leave the rest out. That gives a
smaller image, less to load at Cloud Run cold start, quicker builds, and no linked
dependencies (or their vulnerabilities) that the deployment never runs.

The default builds of `runnel-transform`, `runnel-enrich`, `runnel-ops` and `runnel-mcp` also include
`otel-otlp`. The standard release archives and container images use these defaults.
When an image build supplies a replacement feature list, include `otel-otlp` to retain
the exporter. `--no-default-features` without `otel` and `otel-otlp` compiles the
telemetry hooks to no-ops.

## Features

| Feature    | Adds                                                                    | Leaves out when off                                    |
| ---------- | ----------------------------------------------------------------------- | ------------------------------------------------------ |
| `gcp` | `secrets` and `cloud-control`: Secret Manager and the GCS control store | Bucket-based cloud inspection/mutation |
| `secrets` | `runnel-secret-manager`: Secret Manager resolution and the cloud secret backend | `sm:` references fail at validation; only `env:` and local-file references resolve |
| `cloud-control` | `runnel-gcs` with `runnel-gcs-client`: the GCS control store that `status`, `state` and `serve` read | Bucket-based inspection and mutation fail closed |
| `local` | HTTP, DuckDB and the local directory destination, without GCP when defaults are disabled | Cloud destinations/control and managed secret rotation |
| `http`     | `runnel-http`, the HTTPS client for declarative API sources              | Declarative API sources fail validation |
| `protobuf` | The `protobuf` response decoder of an HTTP stream: `prost-reflect` in `runnel-core` converts one protobuf message to JSON from a descriptor beside the manifest (enables `http`); no gRPC transport; see [the manifest reference](../reference/runnel-manifest.md#6-decoders-and-typed-bodies) | A stream with `decoder: {type: protobuf}` loads and validates, and a run fails with `RNL-EXECUTION-UNSUPPORTED` |
| `grpc` | The experimental gRPC form of streaming reads: `tonic` in `runnel-http`, and the conversion of `protobuf` (enables `http` and `protobuf`); see [gRPC streaming source](../reference/streaming-grpc.md) | A `streaming.form: grpc` stream loads and validates, and a run fails with `RNL-EXECUTION-UNSUPPORTED` |
| `gcs`      | The GCS destination writer: `runnel-gcs`, `runnel-gcs-client` and `runnel-formats` (Avro and Parquet); it adds cloud control | `type: gcs` destinations |
| `localfs`  | `runnel-local` and `runnel-formats`: the local directory destination, the commit protocol over a directory with no cloud account; see [Run locally](run-locally.md) | `type: local` destinations |
| `bigquery` | `runnel-bigquery`: the BigQuery REST client, planner (`destinations/bigquery/src/bigquery_planner/`), publication, and control records, and the `bigquery` source family (`replication_method: cdc` reads `CHANGES()`) | `type: bigquery` destinations and the `bigquery` source family |
| `duckdb` | `runnel-duckdb`, the local DuckDB destination (native libduckdb 1.5.6), and the `duckdb` source family | `type: duckdb` destinations and the `duckdb` source family |
| `postgres-destination` | `runnel-postgres/destination`, the PostgreSQL destination; separate from `postgres` so that reading from a database does not link a writer; see [PostgreSQL destination](../reference/destinations/postgres.md) | `type: postgres` destinations |
| `azure` | `runnel-azure-blob` and `runnel-azure-blob-client`: the Azure Blob Storage destination and its REST client over `runnel-http` (no Azure SDK), with the object run path of `runnel-runtime` (enables `http`); see [Azure Blob Storage destination](../reference/destinations/azure_blob.md) | `type: azure_blob` destinations |
| `s3` | `runnel-s3` and `runnel-s3-client`: the Amazon S3 destination and its client over `runnel-http`, with AWS Signature Version 4 and the standard credential chain (no AWS SDK), and the object run path of `runnel-runtime` (enables `http`); see [Delivery guarantees](../reference/delivery-guarantees.md#amazon-s3-destination) | `type: s3` destinations |
| `mysql` | `runnel-mysql`: the MySQL 8.4 destination over the MySQL wire protocol, and the `mysql` source family (`replication_method: cdc` reads the binlog); see [MySQL destination](../reference/destinations/mysql.md) | `type: mysql` destinations and the `mysql` source family |
| `mssql` | `runnel-mssql`: the SQL Server destination over TDS, and the `mssql` source family (`replication_method: cdc` reads Change Tracking); see [SQL Server destination](../reference/destinations/mssql.md) | `type: mssql` destinations and the `mssql` source family |
| `databricks` | `runnel-databricks`: the Unity Catalog destination through a SQL warehouse (enables `gcp`); not yet run against a workspace, see [Databricks](../reference/destinations/databricks.md) | `type: databricks` destinations |
| `redshift` | `runnel-redshift`: the Amazon Redshift Data API client, the cursor and receipt control table, and the overwrite and append publication, with requests signed by the S3 client's signer (enables `s3`). Not run against the live service, see [Amazon Redshift](../reference/destinations/redshift.md) | `type: redshift` destinations |
| `snowflake` | `runnel-snowflake`: the Snowflake SQL API v2 client, planner, and the commit control store of the shared protocol. Not run against an account, see [Snowflake](../reference/destinations/snowflake.md) | `type: snowflake` destinations |
| `clickhouse` | `runnel-clickhouse`: the ClickHouse HTTP client, statement generation, and the JSONEachRow record sink with output contract version 2. Not run against a server, see [ClickHouse](../reference/destinations/clickhouse.md) | `type: clickhouse` destinations |
| `pubsub` | `runnel-pubsub`: the Pub/Sub publisher (`topics:publish`) behind the `pubsub` destination (`type: pubsub`, at-least-once; incremental with a declared `control` location); enables the cloud secret backend `secrets`. Not run against the live service, see [Pub/Sub destination](../reference/destinations/pubsub.md) | `type: pubsub` destinations |
| `kafka` | `runnel-kafka`: the Kafka-compatible topic producer (the pure-Rust `rskafka` client, with TLS, SASL and gzip and snappy compression) behind the `kafka` destination (`type: kafka`, at-least-once; incremental with a declared `control` location). Not run against a broker, see [Kafka-compatible topic destination](../reference/destinations/kafka.md) | `type: kafka` destinations |
| `files` | `runnel-files`: the `files` source family, which reads Parquet, CSV, JSON, JSONL, Avro, ORC and Excel (`.xlsx`) objects from `file:///` directories, and from `gs://` prefixes when `gcs` is enabled | Projects selecting the `files` source family |
| `postgres` | `runnel-postgres`, the native PostgreSQL source adapter; its TLS is rustls, so no OpenSSL is linked | Projects selecting the `postgres` source family |
| `postgres-iam` | Adds Google Cloud IAM database authentication to the `postgres` source through Application Default Credentials (`auth: gcp_iam`); opt-in, because the default `postgres` build stays free of cloud credential crates | PostgreSQL users that authenticate with a short-lived IAM token |
| `iceberg-rest` | `runnel-iceberg/publish`, `rest` and `sigv4`: publishes a committed run's snapshot to an Iceberg table on a generic REST catalog (Polaris, Unity Catalog, AWS Glue, Nessie, Lakekeeper and the like), signed or with a bearer or OAuth2 token. It compiles no Google Cloud crate: with `s3` it is the build for a catalog of Amazon, and with `azure` for one of Azure. Experimental for every catalog but the ones [the catalog page](../compatibility/iceberg-destination.md) lists as run against a real service | Iceberg publication after an `s3` or `azure` run with `table: iceberg`, or after a GCS run to a non-BigLake catalog |
| `biglake` | `runnel-iceberg/biglake` on top of `iceberg-rest` (enables `gcs`): the BigLake REST catalog of Google Cloud, with Google's application default credentials as the bearer and Cloud Storage for the table's metadata objects. The Google Cloud code is compiled | Iceberg publication to a BigLake catalog |
| `iceberg` | `iceberg-rest` and `biglake`: every Iceberg catalog. The union is what the `iceberg` feature meant before the split, so an existing build line keeps working | Iceberg publication to any catalog |
| `sheets` | `runnel-sheets`: the read-only Google Sheets source and the `sheets` destination (`type: sheets`; incremental append with a declared `control` location), with the ADC token provider `runnel-gcp-auth` and the cloud secret backend `secrets`; it does **not** add the GCS destination | Projects selecting the Google Sheets source family or the `sheets` destination |
| `view` | `runnel-view`, the source family that reads another pipeline's committed view, in a GCS bucket (`gcs`) or a local directory (`localfs`), and emits the objects its cursor has not consumed; see [runnel-view source](../reference/sources/view.md) | Projects selecting the `view` source family |
| `events` | The Pipeline's `output.events` block: one Pub/Sub event per row a committed GCS run wrote, after the commit (enables `gcs`, `runnel-pubsub` and the core `events` feature); see [destination events](../destination-events.md) | Projects that publish domain events after a run |
| `otel` | OpenTelemetry instrumentation and context propagation | OpenTelemetry instrumentation |
| `otel-otlp` (default) | Enables `otel` and adds OTLP/HTTP export for traces, metrics and logs when a base or signal endpoint is configured. See [observability](observability.md). | The exporter |
| `airbyte-import` | `runnel-airbyte` and the conversion code of `runnel-core`: `runnel manifest import --from airbyte` and `runnel state import --from airbyte`. Not in the default set. Without it a build reads Runnel manifests only, does not embed the pinned component schema, and refuses a document in the declarative format. Runnel is not affiliated with or endorsed by Airbyte; a person who imports or runs a manifest written by someone else is responsible for its licence, see [Bring your own Airbyte manifest](../compatibility/bring-your-own-airbyte-manifest.md) | Both commands are refused with `RNL-TYPE-NOT-COMPILED`. Native `kind: manifest` documents are unaffected. A manifest written in the declarative format that a Pipeline names is refused with the same code. With the feature, the build runs Runnel manifests only as well, and refuses that document with `RNL-MANIFEST-INVALID` and a message that names the import command |

To link the DuckDB tests, install the pinned library with
`dev/scripts/install-libduckdb.sh`. It downloads the v1.5.6 release for the
host (Linux/macOS/Windows, amd64/arm64), verifies GitHub's SHA-256, extracts
it under `target/libduckdb` and prints the `LIBRARY_PATH` and
`LD_LIBRARY_PATH` exports to use for the build and test run.

The default is `default = ["http", "gcs", "localfs", "secrets"]`: the HTTP source, two destinations and the cloud secret backend, which a bucket pipeline commonly needs for `sm:` references. For a build without Secret Manager, use `--no-default-features` and omit `secrets` and features that enable it, including `gcp`, `bigquery` and `sheets`. Runnel ships no manifest overlays, and neither `runnel` nor `runnel-ops` registers any. Add `bigquery`, `postgres` or `iceberg`
to a build that needs them, for example `--features http,gcs,bigquery,postgres,iceberg`.

The dedup spill of `append_deduped` and `overwrite_deduped` is not a Cargo feature: every
build with `gcs` carries it. It uses the system's temporary directory unless the runtime variable
`RUNNEL_DEDUP_SPILL_DIR` names another (see [Dedup spill](memory-sizing.md#resource-controls)
and the [deployment contract](deployment-contract.md#environment-variables)).

The template engine (MiniJinja, behind `runnel-core`'s `template_engine` module) is part of every build,
not a feature: the native grammar alone refuses about one in six of the manifests the 7.45.0 corpus accepts
(measured on the 7.45.0 corpus; that record was removed on 2026-12-05), and the engine reads the rest. A
template outside the engine's supported set is refused at validation with `RNL-TEMPLATE-UNSUPPORTED`.

## Tested profiles

Four feature sets have a name, an exact command and a place in the repository's checks. Use one of them
when you have no reason to pick features one by one.

| Profile | For | Command |
|---|---|---|
| `small` | A small host: the HTTP source and the local directory destination, no Google Cloud crate, no DuckDB | `cargo build --locked -p runnel --no-default-features --features http,localfs` |
| `default` | The release archives: HTTP, the GCS and local directory destinations, Secret Manager and the OTLP exporter | `cargo build --locked -p runnel` |
| `sql` | One SQL destination, PostgreSQL, with the HTTP source | `cargo build --locked -p runnel --no-default-features --features http,postgres-destination` |
| `everything` | Every feature of the package, the experimental destinations included; needs libduckdb 1.5.6 | `cargo build --locked -p runnel --all-features` |

`dev/scripts/check-features.sh` builds, tests and lints the `small`, `default` and `everything` profiles, and
only type-checks and lints the `sql` profile (its feature set is in the matrix; its tests are gated on
`postgres-destination` and run in `everything`, see [What the matrix proves](#what-the-matrix-proves)). To run
`fmt`, `clippy` and the tests of one profile and nothing else, give the local gate its name:

```sh
dev/scripts/gate.sh --profile small
dev/scripts/gate.sh --profile sql clippy
```

`--profile` comes first. Without a step name it runs `fmt`, `clippy` and `test`; with step names it runs
only those, and only those three steps take a profile. `clippy` and `test` run on the `runnel` package with
the features of the profile, not on the whole workspace. Without `--profile` the gate runs as it always did,
and CI never passes the flag. The `everything` profile links DuckDB, so `DUCKDB_LIB_DIR` and the loader path
must name libduckdb 1.5.6; the other three do not link it.

Unverified: the `small` and `default` profiles were added to `check-features.sh` and the gate script
without a run, and no result for either is recorded yet. Run `dev/scripts/gate.sh --profile small` and
`dev/scripts/gate.sh --profile default` before relying on them.

The profiles say nothing about the stability of a destination. `runnel destination list` shows it for
each destination of a build, and the [destination index](../reference/destinations/README.md) shows it next
to the evidence. No experimental destination is in the `default` profile; `everything` compiles all of them.

## The transform block

The `runnel` binary does not transform and has no feature for it: a Pipeline with a `transform` block is
refused with `RNL-TRANSFORM-NOT-IN-RUNNEL` in `validate`, `run` and `serve`, before any request or store access.
The block belongs to Runnel Transform, a separate tool: `runnel-transform run` applies it (see [Runnel Transform](transform.md)). A block that the
core refuses for its own reason (an invalid block, or a source other than `view`) is reported with that code
first. `dev/scripts/check-transform-tree.sh` proves that no `runnel` build lists `runnel-transform`, `runnel-transform-cli` or `datafusion`.

## Source concurrency is not a Cargo feature

`ConcurrencyLevel` is implemented in `runnel-core` and is available in every
build that includes the declarative HTTP source. Its value controls how many
independent selected streams may run at once; the Runnel hard cap is 32. A
config-derived default must declare `max_concurrency`, and the resolved value
must fit under that maximum. Workers share run limits and buffer output so
records and cursor candidates retain manifest order and one publication
boundary.

Concurrent execution currently requires independent streams. With a level above
one, parent-derived partition streams and dynamic schema/property resolution
fail before source or secret effects. Airbyte `stream_groups` and their
`BlockSimultaneousSyncsAction` are rejected during manifest validation with
`RNL-MANIFEST-COMPONENT-UNSUPPORTED`; they are not silently run without their
mutual-exclusion semantics. There is no separate Cargo feature to enable or
disable these rules.

Every build contains `runnel-core`: validation, interpretation and the commit
protocol. The `gcp` feature enables both `secrets` and `cloud-control`.
`bigquery` enables `gcp`, while `gcs` enables `cloud-control`. The default build
includes both cloud capabilities through `gcs` and `secrets`.
Google Cloud service crates are selected by features, sometimes through `runnel-runtime` or another feature. [One crate per Google Cloud service](#one-crate-per-google-cloud-service) lists them.
The explicit local profile is:

```sh
DUCKDB_LIB_DIR=/opt/homebrew/lib DYLD_LIBRARY_PATH=/opt/homebrew/lib \
cargo build --locked -p runnel --no-default-features --features local
cargo tree --locked -p runnel --no-default-features --features local
```

That tree contains no Google Cloud crate (`runnel-gcs`, `runnel-gcs-client`, `runnel-gcp-auth`, `runnel-secret-manager`, `runnel-pubsub`, `runnel-bigquery`, `runnel-sheets`) and no Google Cloud SDK. `local` is an additive
Cargo feature: enabling it together with default features still includes cloud
adapters. Add `postgres` explicitly for the native source family. DuckDB stores
data, cursor state, run receipts and history in its existing database transaction;
there is no generic filesystem replacement for cloud transactions. `status`,
`state reset`, `state import`, `serve` and `runnel-ops history` open the commit
control store through the destination contract for every adapter compiled into
the binary (so a cloud-free `--features local` build runs them against `local`
and `duckdb` pipelines without `cloud-control` or `gcs`).
State import `--dry-run` remains offline.

### Local secret policy

A no-GCP build has no secret backend unless `RUNNEL_LOCAL_SECRETS_FILE` explicitly
selects a local JSON file. Unauthenticated fixtures need no secret file. A build
with `secrets` retains Secret Manager by default; an explicit local file selects only
the local store and never falls back to Secret Manager on an error. The file is
read-only, accepts regular files only, and uses existing reference keys and concrete numeric version pins:

```json
{
  "projects/local/secrets/api-token/versions/latest": {
    "version": "projects/local/secrets/api-token/versions/1",
    "value": "fixture-placeholder"
  }
}
```

Pipeline `secrets` retain their existing syntax. Both the configured
alias and the concrete pin resolve from the same in-memory snapshot, so retries
retain their pin. The file is limited to 1 MiB and 256 entries, with nonempty
UTF-8 values of at most 64 KiB; mismatched/conflicting pins and duplicate JSON keys fail closed. Keep real
secret files outside the repository and restrict their filesystem permissions.
Errors contain no file contents, paths or secret values. Local rotation is
unsupported: the port exposes no writer, and `run` reports
`RNL-SECRET-WRITER-UNAVAILABLE` before destination or source effects. This does not supply AWS managed
secrets, nor an alternative cloud credential mechanism. An `awssm:` reference is refused in every
build. A run missing its local
references reports `RNL-SECRET-BACKEND-UNAVAILABLE` before opening DuckDB;
source operations also return safe secret errors through their existing ports.

### Environment secret references

A reference of the form `env:NAME` reads the process environment variable `NAME`
in every build. `NAME` starts with a letter or underscore and has at most 128
characters, all letters, digits or underscores. The variable must hold a nonempty
value of at most 65,536 bytes; a run whose `env:` reference names no such value
fails preflight with `RNL-SECRET-BACKEND-UNAVAILABLE`.

Each read reports the fixed version `env:NAME@1`, because environment values carry
no version. A change to the variable during one run is not detected, and no
rotation applies to these references. Restart the process with the new value to
rotate it.

## Picking features

Choose `http` plus the destination your pipeline uses:

```sh
# GCS destination only (no BigQuery client or planner)
cargo build --locked --release -p runnel --no-default-features --features http,gcs

# BigQuery destination only (no Avro or Parquet writers)
cargo build --locked --release -p runnel --no-default-features --features http,bigquery

# Default: HTTP, GCS, local directory and Secret Manager
cargo build --locked --release -p runnel

# HTTP, GCS, BigQuery, the PostgreSQL source and Iceberg
cargo build --locked --release -p runnel --no-default-features --features http,gcs,bigquery,postgres,iceberg
```

The `http,gcs` examples omit Secret Manager; add `secrets` if the configuration uses `sm:` references.

A build without `http` rejects declarative API sources. The native PostgreSQL
source requires `postgres` independently, and the PostgreSQL destination requires `postgres-destination`. `status` remains available with DuckDB Connections; bucket-based operations require `cloud-control`. A build without a destination feature rejects
extraction configurations at destination validation.

The `deploy/Dockerfile` uses the Cargo defaults (`http,gcs,localfs,secrets,otel-otlp`) unless the `RUNNEL_FEATURES`
build argument is set. When it is, the image builds with
`--no-default-features --features "$RUNNEL_FEATURES"`:

```sh
docker build -f deploy/Dockerfile --build-arg RUNNEL_FEATURES=http,gcs -t runnel:gcs .
docker build -f deploy/Dockerfile --build-arg RUNNEL_FEATURES=http,bigquery -t runnel:bigquery .
docker build -f deploy/Dockerfile --build-arg RUNNEL_FEATURES=http,gcs,postgres -t runnel:postgres-source .
docker build -f deploy/Dockerfile --build-arg RUNNEL_FEATURES=http,postgres-destination -t runnel:postgres-destination .
docker build -f deploy/Dockerfile --build-arg RUNNEL_FEATURES=http,gcs,bigquery,postgres,iceberg -t runnel:all .
docker build -f deploy/Dockerfile -t runnel .   # default: http,gcs,localfs,secrets,otel-otlp
docker build -f deploy/Dockerfile --build-arg RUNNEL_FEATURES=http,gcs,localfs,secrets,otel-otlp,airbyte-import -t runnel:import .
```

The last line is the importer image: the argument replaces the default list, so it repeats the
defaults and adds `airbyte-import`. The release workflow publishes no image with it, and no
release tarball has it; see [get the importer](../compatibility/bring-your-own-airbyte-manifest.md#get-the-importer).

## What happens when an adapter is missing

A configuration that selects an adapter the build left out fails before any effect,
with the stable code `RNL-TYPE-NOT-COMPILED`. The message names the missing
feature. It is never a panic and never a silent skip.

- A destination left out (`azure_blob`, `bigquery`, `gcs`, `duckdb`, `mssql`, `mysql`, `postgres-destination`, or `s3`) fails validation, in `validate` and
  in every command that loads configuration (`run` reports it under
  `configuration_invalid`, with the diagnostic). The Pipeline reports one
  diagnostic, which names the missing feature.
  Fields that only the missing adapter allows are not reported as unknown.

  ```text
  RNL-TYPE-NOT-COMPILED [destination] Destination type bigquery is not compiled into this build; rebuild with the Cargo feature `bigquery`. at /type
  ```

- `runnel destination describe <id>` answers for a destination type the build left out, reports it
  as not available and names the Cargo feature that compiles it; it prints no `specification`. An
  id the catalog does not hold is refused with `RNL-MANIFEST-NOT-FOUND`.

- Without `http`, every declarative source fails validation the same way, in
  `validate`, `dry-run`, `check`, `run`, and `serve`, before any request,
  secret access, or control-store write:

  ```text
  RNL-TYPE-NOT-COMPILED [source] The api source type is not compiled into this build; rebuild with the Cargo feature `http`.
  ```

- Without `airbyte-import`, `runnel manifest import --from airbyte` and `runnel state import --from airbyte`
  are refused before the input is read, with `RNL-TYPE-NOT-COMPILED` and a message naming the feature.
  `manifest import --from openapi` is not affected. A build without the feature reads Runnel manifests only:
  it refuses a document in the declarative format with the same code, before any network call, and does not
  embed the pinned component schema. A build with the feature runs Runnel manifests only too: the importer
  is the one reader of the declarative format (see [Bring your own Airbyte manifest](../compatibility/bring-your-own-airbyte-manifest.md)).

- `serve` refuses to start. It prints `runnel serve configuration is invalid`
  first, then the diagnostics.
- `run` also checks again, before its first lifecycle log, that the loaded
  configuration's source and destination adapters are compiled in.
- `status` and `state reset` on a run whose control state belongs to a destination
  the build left out (by destination type, or by its terminal-record prefix such
  as `bigquery-commits/`) fail with `RNL-TYPE-NOT-COMPILED` and the same message
  naming the feature, instead of an opaque `RNL-STATUS-UNAVAILABLE`.

The unsupported-destination message (`RNL-DESTINATION-UNSUPPORTED`) lists only the
destinations the build compiles, for example `Destination type must be gcs.` in a
`http,gcs` build. The diagnostic lists only the registered adapters, including DuckDB when enabled.

Only compiled adapters are registered with the core (`register_destinations` in
`runnel/cli/src/main.rs`). An adapter left out is declared to the core as
not compiled, with its feature: a destination through
`runnel_core::destinations::register_not_compiled` (which also takes its
terminal-record prefix), and the declarative source adapter through
`runnel_core::adapters::register_source_not_compiled`. Registering a destination
that was declared not compiled is rejected. The code and message are built in
`runnel_core::adapters`.

## runnel-ops features

`runnel-ops` is the operator binary for `gc`, `history audit`, `history index`, `attachments` and `repartition`. It is a separate package and image target, so `runnel` compiles none of those commands. Its own features select the pieces it needs:

- `gcs` (default): the GCS staging collector, the GCS control store, the attachment inventory and the repartition writers. Commands that require this feature report `RNL-COMMAND-NOT-COMPILED` when it is unavailable.
- `local` (default): local directory cleanup through `gc --files`.
- `http` (with `gcs`, on Unix): the HTTPS source fetch that `attachments sync` needs.
- `duckdb`: the local DuckDB control store that `history audit --pipeline` reads and `history index --pipeline` writes for DuckDB Pipelines. A build without this feature refuses a DuckDB Pipeline with `RNL-TYPE-NOT-COMPILED`.

```sh
cargo build --locked --release -p runnel-ops
cargo build --locked --release -p runnel-ops --no-default-features --features gcs,local,http,duckdb
docker build -f deploy/Dockerfile --target ops --build-arg RUNNEL_OPS_FEATURES=gcs,local,http,duckdb -t runnel-ops:all .
docker build -f deploy/Dockerfile --target ops -t runnel-ops .   # default: gcs,local
```

`RUNNEL_OPS_FEATURES` selects the features of the `ops` image target. When it is empty, the target builds the Cargo defaults (`gcs,local,otel-otlp`). Build the `ops` target by name: a build without `--target` produces the `runtime` image, whose entrypoint is `runnel`.

## Binary size

### Hosted release binaries

The figures below come from the release job of `v0.1.0-rc.1` ([run 49304940475](https://github.com/juniorverli/runnel/actions/runs/49304940475)) and from nothing else: a number measured on another build, machine or commit does not belong here. They are the sizes of the files the release workflow publishes, built with the default features of each binary (`http`, `gcs`, `localfs`, `secrets`, `otel-otlp` for `runnel`; see [Features](#features)). The next release refreshes them from its own job ([Release procedure](release.md)).

Published archives (`.tar.gz`, compressed), as listed on the [release page](https://github.com/juniorverli/runnel/releases/tag/v0.1.0-rc.1):

| Binary | Linux `amd64` bytes | Linux `arm64` bytes |
| --- | ---: | ---: |
| `runnel` | 21,832,452 | 20,175,461 |
| `runnel-transform` | 59,749,018 | 55,968,077 |
| `runnel-enrich` | 24,193,186 | 22,219,691 |
| `runnel-ops` | 20,952,405 | 19,341,280 |
| `runnel-mcp` | 3,759,057 | 3,475,714 |

The binary itself, unpacked: the release job reports the size of the `runnel` executable only (`binary-size-amd64.txt`, `binary-size-arm64.txt`).

| Binary | Linux `amd64` bytes | Linux `arm64` bytes |
| --- | ---: | ---: |
| `runnel` | 55,459,328 | 46,359,712 |

The sizes of the other four executables unpacked are not reported by the job and are not stated. The sections below are measurements of older builds on a different machine and stay as the history they are.

### Measured builds and crate counts (2026-11-19 loading audit)

Measured with `cargo build --release --locked -p runnel --no-default-features --features ...` on commit `784cc2cc` (`aarch64-apple-darwin`, stripped copy):

| Build (`--no-default-features --features ...`) | Stripped bytes | Delta vs `http,gcs` | Crates |
| --- | ---: | ---: | ---: |
| `none` | 14,933,960 | -23,892,952 | 174 |
| `gcs` | 38,607,904 | -219,008 | 345 |
| **`http,gcs` (audit baseline)** | **38,826,912** | **0** | **346** |
| `http,gcs,bigquery` | 39,973,288 | +1,146,376 | 346 |
| `http,gcs,events,iceberg,sheets` | 39,361,400 | +534,488 | 346 |
| `http,gcs,bigquery,sheets,iceberg,events,postgres,view` | 41,643,704 | +2,816,792 | 372 |
| `runnel-transform-cli` (separate transform binary) | 84,020,736 | +45,193,824 | 416 |

Key takeaways from that audit:

- The no-feature core base is `14,933,960` bytes (`174` crates); enabling `http` adds `runnel-http` (`1` crate, `219,008` bytes).
- Enabling `gcs` adds the Google Cloud SDK and Arrow/Parquet/Avro writers (`+171` crates).
- Leaving `bigquery` out of the audit baseline saves `1,146,376` bytes (`3.0%`).
- Subsequent binary-diet changes (`lto = "fat"`, trimmed `parquet`/`zip`/`clap` default features, and Zstd level 1 default Parquet compression) landed on `main` after `784cc2cc`.

### Historical measurements (before cloud-free composition)

Historical measurements, before cloud-free composition. These do not measure the new local profile. Measured with the release profile (`cargo build --locked --release -p runnel ...`).
The release profile now sets `lto = "fat"`, `codegen-units = 1` and `strip = "symbols"`
(workspace `Cargo.toml`), so these rows describe an older build. The release image and the release archives build every binary with that profile except `runnel-transform`, which `deploy/build-binaries.sh` builds with `lto = "thin"` and `codegen-units = 16` (the values of `release-dev`).
These are the file sizes as built at that time, without a separate `strip`. Measured
on aarch64-apple-darwin with Rust 1.98.1:

| Build                                   | Features            | Binary size                  |
| --------------------------------------- | ------------------- | ---------------------------- |
| Before feature split (`68f81cd`, default) | (none existed)      | 38,291,520 bytes (36.5 MiB)  |
| Default / all features                  | `http,gcs,bigquery` | 38,291,216 bytes (36.5 MiB)  |
| GCS deployment                          | `http,gcs`          | 37,365,168 bytes (35.6 MiB)  |
| BigQuery deployment                     | `http,bigquery`     | 23,793,904 bytes (22.7 MiB)  |
| Minimal (no adapter feature)            | none                | 20,059,952 bytes (19.1 MiB)  |

The default build is the same size as before, within a few hundred bytes. Most of the size difference is
the Avro and Parquet writers (`gcs`): a BigQuery-only build is about 38% smaller
than the full build. Leaving out BigQuery saves less, because the GCS control store
already links the Google Cloud HTTP and auth stack. Sizes on the Linux container
target differ in absolute terms. Re-measure there before sizing an image.

## One crate per Google Cloud service

The Google Cloud service adapters are separate crates, and features can enable several of them together.
`runnel-gcs` does not depend on `runnel-bigquery`, `runnel-pubsub` or `runnel-sheets`.
The shared `runnel-runtime` crate composes destination and service adapters for the binaries.

| Crate | Path | Holds | Features that compile it |
|---|---|---|---|
| `runnel-gcp-auth` | `common/gcp-auth` | The ADC token provider and its port, the lazily built blocking runtime, the loopback endpoint check | Cloud features that use ADC, including `secrets`, `cloud-control`, `gcs`, `bigquery`, `sheets` and `postgres-iam` |
| `runnel-gcs-client` | `common/gcs-client` | The Cloud Storage client port and its Google SDK implementation | `cloud-control`, `gcs` |
| `runnel-secret-manager` | `common/secret-manager` | Secret Manager access with version pins, the reference syntax, the credential rotation guard | `secrets` |
| `runnel-pubsub` | `common/pubsub` | The domain-event publisher | `events` |
| `runnel-gcs` | `destinations/gcs` | The GCS destination contract, object store, control store, binary transfer and attachment backup | `cloud-control`, `gcs` |
| `runnel-bigquery` | `destinations/bigquery` | The BigQuery REST client, planner, publication and control records | `bigquery` |
| `runnel-sheets` | `sources/sheets` | The Google Sheets source | `sheets` |
| `runnel-iceberg` (`rest`, `publish` and `sigv4` features) | `destinations/iceberg` | The REST catalog client, the snapshot publication and the SigV4 signer, with no Google Cloud crate | `iceberg-rest` |
| `runnel-iceberg` (`biglake` feature) | `destinations/iceberg` | The BigLake catalog client, with the ADC token and the GCS object store | `biglake` |

The package `runnel-gcp` no longer exists. The events check of a GCS destination's `events` block needs the Pub/Sub topic
rules, which `runnel-gcs` cannot link, so a build with `events` installs them with
`runnel_runtime::events::register_validation()`; a build without `events` refuses the block with
`RNL-DESTINATION-EVENTS-NOT-COMPILED`.

## runnel-transform-cli and runnel-runtime features

`runnel-runtime` holds the CLI plumbing and post-commit publication shared by `runnel` and `runnel-transform-cli`:

- `secrets`: Cloud Secret Manager composition (`dep:runnel-secret-manager`). `gcp` is a
  compatibility alias of it.
- `gcp`: compatibility alias of `secrets`.
- `gcs`: GCS client and dedup staging helpers (`dep:runnel-formats`, `dep:runnel-gcs`, `dep:runnel-gcs-client`, `dep:runnel-gcp-auth`).
- `iceberg-rest`: Iceberg pre-run field IDs and snapshot publication through a REST catalog (`object`, `runnel-iceberg/publish`, `runnel-iceberg/rest`, `runnel-iceberg/sigv4`). No Google Cloud crate.
- `biglake`: the BigLake catalog on top of `iceberg-rest` (`gcs`, `runnel-iceberg/biglake`).
- `iceberg`: `iceberg-rest` and `biglake`.
- `events`: Post-commit domain event publication to Pub/Sub (`gcs`, `dep:runnel-pubsub`, `runnel-core/events`).

`runnel-transform-cli` has an empty default feature list and always enables `gcs`, `localfs`, `derived` and `secrets` in `runnel-runtime`. Post-commit output publication uses the opt-in `events`, `iceberg-rest`, `biglake` and `iceberg` features (the tool always links `gcs`, so `iceberg-rest` alone does not take the Google Cloud crates out of this binary):

```sh
cargo build --locked --release -p runnel-transform-cli
cargo build --locked --release -p runnel-transform-cli --features events,iceberg
```

Release binaries are built with separate `-p` invocations, because one invocation that builds both
merges their features: Cargo unifies features across packages in a single build graph, so enabling
`runnel/iceberg-rest`, `runnel/iceberg` or `runnel/events` in the same command as `-p runnel-transform-cli` turns those features on in
`runnel-runtime` for `runnel-transform` too. Runtime refusal decisions and feature-dependent tests therefore
read `runnel_runtime::EVENTS_COMPILED` and `runnel_runtime::ICEBERG_COMPILED` (on with `iceberg-rest`) rather than the
dependent crate's own `cfg!(feature = ...)`.

An Iceberg publication to a catalog of Amazon or Azure needs no Google Cloud code. `iceberg-rest` is
the feature for it, and `biglake` (or `iceberg`, which is both) adds the Google Cloud crates only when
a BigLake catalog is wanted:

```sh
cargo build --locked --release -p runnel --no-default-features --features s3,iceberg-rest
cargo build --locked --release -p runnel --no-default-features --features azure,iceberg-rest
```

The dependency-tree proof of the first line is written in `dev/scripts/check-features.sh`; it has not
been run yet. A build that names `biglake` or `iceberg` refuses nothing it did before the split.

## Checking supported feature combinations

`dev/scripts/check-features.sh` covers every combination of `http`, `gcs`, and `bigquery`, plus a
PostgreSQL-only build and a combined `http,gcs,bigquery,postgres,iceberg` build. It also checks the cloud-free
`local` profile and rejects GCP dependencies in its
tree. Explicit cloud-control, HTTP + GCP + DuckDB,
DuckDB-only, HTTP + DuckDB, PostgreSQL + DuckDB and HTTP + GCS + BigQuery + PostgreSQL + DuckDB
profiles cover additive composition. Together with each Google Cloud crate, `runnel-iceberg` with and without `biglake`, the `s3` build with `iceberg-rest`, `runnel-duckdb` and
`runnel-core`, this is a supported matrix rather than every possible feature set. Most feature sets are type-checked
and linted only; a few are built, tested and linted (see [What the matrix proves](#what-the-matrix-proves)). The script also proves, from
`cargo tree`, that each build lists only the Google Cloud crates it names: the default build lists
`runnel-gcs` and no `runnel-bigquery`, `runnel-pubsub` or `runnel-sheets`; with `events` it lists `runnel-pubsub`
and still no `runnel-bigquery`; with `s3,iceberg-rest` it lists `runnel-s3` and `runnel-iceberg` and no Google Cloud crate. `dev/scripts/check-transform-tree.sh` proves the same for `runnel-ops`,
`runnel-runtime` and `runnel-transform-cli`.

[CI](../../.github/workflows/gate.yml) calls the script and separately runs
workspace tests/Clippy with DuckDB, the five immutable external manifests and a
reviewed strict smoke baseline. `dev/scripts/install-ci-duckdb.sh` pins the Linux
library archive by version and SHA-256. Local macOS installations can set
`DUCKDB_LIB_DIR=/opt/homebrew/lib` and `DYLD_LIBRARY_PATH=/opt/homebrew/lib` when
that directory contains the matching library. Run the same matrix before merging:

```sh
dev/scripts/check-features.sh
```

The script is split into named groups, and CI runs each group as its own job (see
[Feature groups](#feature-groups)). Without an argument, or with `all`, it runs every group in one
process, which takes hours on a small machine; name the group your change touches instead, for
example `dev/scripts/check-features.sh databases`. `dev/scripts/check-features.sh list` prints the
group names. An unknown name, or a second argument, stops the script with status 2 before any
cargo call.

The script runs every check of the selected groups and does not stop at the first failure. It records each failed
build, test run, lint and tree proof, and ends with a summary that lists them; the exit status is
non-zero when the list is not empty. A failed build of a full profile skips the test run and lint of the same
combination. Two proofs run before any build and stop the script when they fail: every shipped
binary that links rustls prefers the post-quantum group, and the `local` tree names no Google Cloud
crate.

### What the matrix proves

The script makes two kinds of check, and each feature set gets one of them.

- **Type-checked and linted.** `cargo clippy --locked -p <package> --all-targets <features> -- -D warnings`.
  It type-checks every library, binary and test target with those features and denies warnings. It links
  nothing and writes metadata only, so it costs less than a build and a test run (a test run of `runnel` links up
  to 87 test executables). It proves that the code and the tests compile and lint cleanly with that feature
  set. It runs no test.
- **Built, tested and linted (a full profile).** `cargo build`, then `cargo test --no-fail-fast`, then the
  same `clippy` call. A failed build skips the other two steps. A full profile also proves that the package
  builds on its own, without the feature unification of its test and development dependencies.

The full profiles are chosen so that every test that a feature gate turns on or off runs at least once:

| Package | Full profiles | Why |
|---|---|---|
| `runnel` | `--no-default-features --features http,localfs` (the `small` profile); the default features (the `default` profile); `--all-features` (`everything`); `--no-default-features --features gcs`; `--no-default-features --features http,otel` | `--all-features` runs every test gated on a feature being on. The `small` and `default` profiles run the tests that need a destination or a feature to be off (`gcs`, `bigquery`, `postgres-destination`, `mysql`, `s3`, `iceberg-rest`, `otel`, `otel-otlp`, `airbyte-import`). `gcs` alone is the only set with `gcs` and without `http`, so it runs the tests of a build without `http`. `http,otel` is the only set with `otel` and without `otel-otlp`. |
| `runnel-runtime` | `--no-default-features`; `--all-features` | The tests that need `secrets` to be off run with no features; the tests gated on `gcs`, `events` and `airbyte-import` run with all of them. |
| `runnel-core` | no features; `--all-features` | The tests that need `protobuf` or `airbyte-import` to be off run with no features; the `protobuf` and `airbyte-import` targets and the `fuzzing` tests run with all of them. |
| `runnel-transform-cli` | the default features; `--all-features` | The tests that need `events` or `iceberg-rest` to be off run with the defaults; the destination and publication tests run with all features. |
| `runnel-enrich-cli` | the default features; `--all-features` | `drift_events` needs `events`; the destination tests need their features. |
| `runnel-iceberg` | the default features; `--all-features` | `rest_catalog`, `rest_live`, `bearer_hardening` and `iceberg_live` each need `rest`, `publish`, `sigv4` or `biglake`. |
| `runnel-postgres` | the default features; `--all-features` | `destination_db` needs `airbyte-import` and the `destination` feature. |
| `runnel-gcs`, `runnel-bigquery`, `runnel-pubsub`, `runnel-duckdb`, `runnel-mysql` | the default features; `--all-features` | The tests gated on `airbyte-import` (`runnel-gcs`, `runnel-bigquery`: tests inside their test modules; `runnel-duckdb`: `memory`, `repair_resume`, `run`; `runnel-mysql`: `destination`). `runnel-pubsub` has no test gated on its `otel` feature; its all-features run builds it with `otel`. |
| The Google Cloud crates, `runnel-sheets`, `runnel-transform`, `runnel-enrich-engine` | once | They have no feature that gates a test. |

Every other feature set of the matrix (about 51 of about 74, by reading the script) is type-checked and linted
only. That includes the `local` and `sql` profiles, every other combination of `http`, `gcs` and `bigquery`, the
single adapters and the database and DuckDB sets of `runnel`, `runnel-transform-cli` with `events`,
`iceberg-rest` and `iceberg`, and `runnel-runtime` with `gcs`, `localfs` and `iceberg-rest`. A test that no gate
selects runs in the full profiles of its package with the same result it had in these sets; the matrix does not
run it a second time for each set.

Not proved by the matrix: the packages that the script does not name (for example `runnel-ops`, `runnel-formats`,
`runnel-http` and the destination crates other than those above) are tested with `--all-features` by the manual
workflow `full-sweep.yml` and, with the workspace feature set, by the gate job. Their tests that need a feature to
be off (`runnel-ops`: `gc_bounds`, `attachments_exit_codes`, `help` and `repartition_feature_off`) run in
neither. This was already so before the matrix changed.

No feature of a package in the matrix excludes another: no `compile_error!` is in the workspace, and `runnel`
and `runnel-runtime` already ran with `--all-features` in this script. `dev/scripts/sweep-package-tests.sh` (the
manual workflow `full-sweep.yml`) runs `cargo test -p <package> --all-features` for every workspace package. The
`--all-features` runs of `runnel-core`, `runnel-transform-cli`, `runnel-enrich-cli`, `runnel-iceberg`,
`runnel-postgres`, `runnel-gcs`, `runnel-bigquery`, `runnel-pubsub`, `runnel-duckdb` and `runnel-mysql` are new in
this script, and no result of them on the current tree is recorded here (unverified).

**Numbers, estimates from reading the script, not measured.** Before: about 74 feature-set checks (44 on `runnel`),
each a build, a test run and a lint, so about 222 cargo calls (74 builds, 74 test runs, 74 lints). After: 33 full
profiles (33 builds, 33 test runs, 33 lints) and 51 type-checks (51 lints), so about 150 cargo calls (33, 33, 84).
Of the 44 `runnel` sets, 5 are built and tested and 39 are type-checked. The groups `profiles`, `databases`,
`adapters` and `single-adapters` run mostly `runnel` and lose most of their build and test time; `every-feature`
is unchanged; `transform` and `enrich-runtime-core` gain three and two `--all-features` full runs of packages that
link DuckDB and the destination crates. No run of the changed script has been timed.

### Feature groups

| Group | Checks |
|---|---|
| `profiles` | The cloud-free `local` profile, then every combination of `http`, `gcs` and `bigquery`, then the tested profiles `small` (`http,localfs`) and `default` of [Tested profiles](#tested-profiles). Full: `gcs`, `small`, `default`; the rest type-checked. |
| `cloud-crates` | The `view`, `events`, telemetry, Sheets and `protobuf` builds of `runnel`; each Google Cloud crate and `runnel-iceberg`; the `s3` build with `iceberg-rest`; the dependency-tree proofs that a build lists only the Google Cloud crates it names, among them that `s3` with `iceberg-rest` lists none. Full: `http,otel` of `runnel`, the crates (default and, for those with features, all features); the other `runnel` sets are type-checked. |
| `databases` | The PostgreSQL and MySQL builds of `runnel` (source, IAM, destination); `runnel-postgres`; `runnel-mysql`. Full: `runnel-postgres` and `runnel-mysql` (default and all features); the `runnel` sets are type-checked. |
| `adapters` | The all-adapters build, the `gcp` and DuckDB builds of `runnel`, and `runnel-duckdb`. Full: `runnel-duckdb` (default and all features); the `runnel` sets are type-checked. |
| `every-feature` | `runnel --all-features` (full). |
| `single-adapters` | One build each of `clickhouse`, `snowflake`, `redshift`, `pubsub`, `kafka`, `sheets`, `files`, `mssql`, `s3` and `azure`, alone. All type-checked: the group has no full profile and stays so that its name and the workflow stay as they are. |
| `transform` | `runnel-transform`, `runnel-transform-cli` (alone, with `events`, with `iceberg-rest`, with `iceberg`, with `events` and `iceberg`) and `dev/scripts/check-transform-tree.sh`. Full: `runnel-transform`, and `runnel-transform-cli` with the defaults and with all features. |
| `enrich-runtime-core` | `runnel-runtime`, `runnel-enrich-engine`, `runnel-enrich-cli` and `runnel-core` (also with `protobuf`). Full: each with its defaults and, where it has features, with all features; the sets in between are type-checked. |

Every group first states the two proofs that stop the script (the post-quantum preference of each
shipped binary and the cloud-free `local` tree), so a group job does not depend on another. A test of
the repository (`the_groups_together_run_exactly_the_checks_of_the_whole_matrix` in
`dev/tools/runnel-ci/tests/script_safety.rs`) runs every group and `all` against a fake cargo and
fails when a check is left out or runs in two groups.

In CI (`.github/workflows/gate.yml`) the job `feature-group` runs one group per matrix entry, in
parallel, with 60 minutes each and `fail-fast: false`, so one failed group does not hide the others.
The job `feature-matrix` needs `feature-group` and fails unless every group passed, also when a group
failed, was cancelled or did not run. It exists under that exact name because the branch rule of the
public repository requires a check named `feature-matrix`; no other job may take that name.

**Timing, measured and not measured.** One hosted run of the unsplit matrix took about three hours.
Its log gives the start of each section up to `runnel --all-features`, which started 78 minutes after
the run began. From those sections the measured work is: `profiles` about 25 minutes (the cold
`local` build alone took 7), `cloud-crates` about 20, the `runnel` builds of `databases` about 12 and
those of `adapters` about 21. The log used for this page ends at `--all-features`, so there is no
measurement of `every-feature`, `single-adapters`, `transform`, `enrich-runtime-core`, nor of the
crates `runnel-postgres`, `runnel-mysql` and `runnel-duckdb`; the remaining time of the run was about
100 minutes for all of them together. The 60-minute limit is an estimate from that total and from
the fact that each group job starts with an empty build cache and so pays the cold build once. It has
not been observed on a split run. After the first split run, read the duration of each group job and
re-split any group that is near the limit.

Tests that need an adapter compile only with its feature. The missing-feature tests
(`runnel/cli/tests/features.rs` and the `cfg(not(feature = ...))` tests in
`runnel/cli/tests/unit/commands/tests.rs`) compile only into builds that leave the
feature out, and check the diagnostic above. A plain `cargo test` therefore runs
those whose feature the default build leaves out; the full profiles of `runnel` run all of them (the `small`
profile leaves out the most, `gcs` alone is the build without `http`, and `http,otel` is the build with `otel` and
no exporter). A feature set that is only type-checked compiles these tests and does not run them.
