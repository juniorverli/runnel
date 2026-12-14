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
| `grpc` | The experimental gRPC form of streaming reads: `tonic` and `prost-reflect` in `runnel-http` (enables `http`); see [gRPC streaming source](../reference/streaming-grpc.md) | A `streaming.form: grpc` stream loads and validates, and a run fails with `RNL-EXECUTION-UNSUPPORTED` |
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
| `files` | `runnel-files`: the `files` source family, which reads Parquet, CSV, JSON, JSONL, Avro, ORC and Excel (`.xlsx`) objects from `file:///` directories, and from `gs://` prefixes when `gcs` is enabled | Projects selecting the `files` source family |
| `postgres` | `runnel-postgres`, the native PostgreSQL source adapter; its TLS is rustls, so no OpenSSL is linked | Projects selecting the `postgres` source family |
| `postgres-iam` | Adds Google Cloud IAM database authentication to the `postgres` source through Application Default Credentials (`auth: gcp_iam`); opt-in, because the default `postgres` build stays free of cloud credential crates | PostgreSQL users that authenticate with a short-lived IAM token |
| `iceberg` | `runnel-iceberg/biglake`: publishes a committed run's snapshot to an Iceberg table on a BigLake REST catalog (enables `gcs`) | Iceberg publication after a GCS run |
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
```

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
| `runnel-iceberg` (`biglake` feature) | `destinations/iceberg` | The BigLake catalog client, with the ADC token and the GCS object store | `iceberg` |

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
- `iceberg`: Iceberg pre-run field IDs and snapshot publication (`gcs`, `runnel-iceberg/biglake`, `runnel-iceberg/publish`, `runnel-iceberg/rest`).
- `events`: Post-commit domain event publication to Pub/Sub (`gcs`, `dep:runnel-pubsub`, `runnel-core/events`).

`runnel-transform-cli` has an empty default feature list and always enables `gcs`, `localfs`, `derived` and `secrets` in `runnel-runtime`. Post-commit output publication uses the opt-in `events` and `iceberg` features:

```sh
cargo build --locked --release -p runnel-transform-cli
cargo build --locked --release -p runnel-transform-cli --features events,iceberg
```

Release binaries are built with separate `-p` invocations, because one invocation that builds both
merges their features: Cargo unifies features across packages in a single build graph, so enabling
`runnel/iceberg` or `runnel/events` in the same command as `-p runnel-transform-cli` turns those features on in
`runnel-runtime` for `runnel-transform` too. Runtime refusal decisions and feature-dependent tests therefore
read `runnel_runtime::EVENTS_COMPILED` and `runnel_runtime::ICEBERG_COMPILED` rather than the
dependent crate's own `cfg!(feature = ...)`.

## Checking supported feature combinations

`dev/scripts/check-features.sh` builds, tests, and lints (`clippy -D warnings`) the
binary for every combination of `http`, `gcs`, and `bigquery`, plus a
PostgreSQL-only build and a combined `http,gcs,bigquery,postgres,iceberg` build. It also checks the cloud-free
`local` profile and rejects GCP dependencies in its
tree. Explicit cloud-control, HTTP + GCP + DuckDB,
DuckDB-only, HTTP + DuckDB, PostgreSQL + DuckDB and HTTP + GCS + BigQuery + PostgreSQL + DuckDB
profiles cover additive composition. Together with each Google Cloud crate, `runnel-iceberg` with and without `biglake`, `runnel-duckdb` and
`runnel-core`, this is a supported matrix rather than every possible feature set. The script also proves, from
`cargo tree`, that each build lists only the Google Cloud crates it names: the default build lists
`runnel-gcs` and no `runnel-bigquery`, `runnel-pubsub` or `runnel-sheets`; with `events` it lists `runnel-pubsub`
and still no `runnel-bigquery`. `dev/scripts/check-transform-tree.sh` proves the same for `runnel-ops`,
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

The script runs every combination and does not stop at the first failure. It records each failed
build, test run, lint and tree proof, and ends with a summary that lists them; the exit status is
non-zero when the list is not empty. A failed build skips the test run and lint of the same
combination. Two proofs run before any build and stop the script when they fail: every shipped
binary that links rustls prefers the post-quantum group, and the `local` tree names no Google Cloud
crate.

Tests that need an adapter compile only with its feature. The missing-feature tests
(`runnel/cli/tests/features.rs` and the `cfg(not(feature = ...))` tests in
`runnel/cli/tests/unit/commands/tests.rs`) compile only into builds that leave the
feature out, and check the diagnostic above. A plain `cargo test` therefore runs
those whose feature the default build leaves out; the script runs all of them.
