# Roadmap: adapters that are planned and not built

This page lists sources, destinations and provider integrations that Runnel does not have yet. Nothing listed as planned here is compiled into the binary, and no file in `sources/` or `destinations/` stands for it. Everything that merged for 0.1.0-rc.1 is listed in the [changelog](../CHANGELOG.md), not here. The destinations a build can write to are the ones `runnel destination list` shows as available; the source families are in the table of the [README](../README.md#sources).

The names below are connectors that people ask for. An entry moves off this page when its adapter, its tests and its documentation land together.

## Sources

Source adapters exist today for declarative HTTP API manifests, PostgreSQL, MySQL, SQL Server, BigQuery, DuckDB, Google Sheets, multi-format files and a pipeline's committed view.

| Family | Planned sources |
|---|---|
| Relational databases | Oracle, MariaDB ColumnStore, SingleStore, TiDB, YugabyteDB, SQLite, Teradata, Vertica, Exasol |
| Warehouses and query engines | Snowflake, Redshift, Databricks, ClickHouse, Databend, Doris, SelectDB, StarRocks, Firebolt, Trino, Starburst Galaxy, MotherDuck, Yellowbrick, Rockset, Timeplus |
| Document and key-value stores | MongoDB, DynamoDB, Firestore, Cassandra, ScyllaDB, Astra DB, Couchbase, Convex, Redis, SurrealDB, Xata, Elasticsearch, Meilisearch, Typesense |
| Vector stores | pgvector, Pinecone, Qdrant, Milvus, Weaviate, Chroma, Vectara |
| Object storage and files | S3 Data Lake, AWS Data Lake, GCS Data Lake, SFTP JSON. Built, not listed here: the `files` source reads Parquet, CSV, JSON, JSONL, Avro, ORC and Excel under local, Google Cloud Storage, Amazon S3 (and S3-compatible services such as Cloudflare R2) and Azure Blob Storage prefixes ([files source](reference/sources/files.md#object-stores)) |
| Streams and queues | Kafka, Redpanda, Pulsar, Kinesis, Pub/Sub, Amazon SQS, RabbitMQ, MQTT |
| Applications | HubSpot, Customer.io, Keen |

Change data capture (reading a database's log or change history instead of querying it) is built for PostgreSQL (logical replication), MySQL (binlog), SQL Server (Change Tracking) and BigQuery (`CHANGES()`), selected by `replication_method: cdc`. The other relational sources have none. A `kind: cdc_manifest` document that was sketched earlier was removed; the change fields are the `_runnel_cdc_*` fields of the [output contract](reference/output-contract.md#change-capture-fields).

## Destinations

**Available today:** these destination `type` values run in Runnel today: `gcs` (Google Cloud Storage), `local` (local directory), `bigquery` (BigQuery), `duckdb` (DuckDB), [`mssql` (SQL Server)](reference/destinations/mssql.md), [`mysql` (MySQL)](reference/destinations/mysql.md), `azure_blob` (Azure Blob Storage, in a build with the `azure` feature; see [the destination page](reference/destinations/azure_blob.md)), `s3` (Amazon S3, in a build with the `s3` feature; see [Delivery guarantees](reference/delivery-guarantees.md#amazon-s3-destination)), and [`databricks` (Unity Catalog Delta tables written through a SQL warehouse, in a build with the `databricks` feature)](reference/destinations/databricks.md). [`postgres` (PostgreSQL)](reference/destinations/postgres.md), in a build with the `postgres-destination` feature, also runs. `clickhouse`, `snowflake` and `redshift` are built behind their Cargo features and are experimental: none of them has been run against the live service in this project's tests (their pages say what was checked). `sheets` (append or overwrite; incremental append with a declared control location) and `pubsub` (append, at-least-once; incremental with a declared control location) are built behind their features and have not been run against the live service in this project's tests. `devnull` is always compiled. Iceberg tables (`table: iceberg`) and Pub/Sub domain events (`output.events`) are also published only after a `gcs` commit. The waves below are **planned and not built**, except where a row says that a destination is built: no destination writer code exists for the other targets yet. `runnel destination list` remains authoritative for what a build supports.

**Family principle:** Runnel plans to cover destinations with one runtime per family, selected at build time via Cargo features, with every runtime passing through the same staged commit protocol. Destinations without a conditional object write (such as a topic, a spreadsheet, or an HTTP endpoint) need a separate control store before they can use that commit protocol. That store is built for Google Sheets and Pub/Sub (a `control` location), for ClickHouse (its publication markers), and for Snowflake and Redshift (a control table); a new destination of this kind has to bring one of them. Each family documents the strongest delivery guarantee its underlying protocol can uphold: atomic (staged files plus one transactional statement or conditional object write), idempotent upsert by key, or at-least-once append.

**Planned waves** (each row notes what is built and what is missing; Wave 1 builds on crates that already exist for reading or for other purposes). The commit control store that opened Wave 1 is built, so it no longer has a row:

| Wave | Family | Runtime approach & what is missing | Example planned destinations | Expected guarantee |
|---|---|---|---|---|
| **Wave 1** | DuckDB / warehouse | `runnel-duckdb` refuses `md:` paths today; needs run-time extension investigation and remote write path | MotherDuck | Atomic |
| **Wave 1** | File / local | `runnel-local` writes Parquet, Avro, CSV, ORC and JSON Lines; a single JSON array document per file is not written | Local JSON document | Atomic (local rename) |
| **Wave 1** | PostgreSQL wire protocol | `runnel-postgres` writes `type: postgres` today (`COPY` staging, one transaction, the control table in the target schema). Tested in this repository against PostgreSQL 17 only (the test script starts one container); the other servers speak the protocol but are not exercised here | pgvector, YugabyteDB, Xata, Yellowbrick (SQL/DDL) | Atomic |
| **Wave 1** | Document store | No Firestore code exists; needs a Firestore adapter and a control store | Google Firestore | Atomic batch / upsert |
| **Wave 2** (cloud storage expansion) | Object storage | Pure-Rust HTTP PUT/multipart with SigV4. Azure Blob Storage is built as `azure_blob`, see its [destination page](reference/destinations/azure_blob.md). Amazon S3 is built as `s3`, not verified against Amazon | Cloudflare R2 and other S3-compatible stores | Atomic |
| **Wave 2** (cloud storage expansion) | Table format on object storage | `runnel-iceberg` publishes an Iceberg table from an `s3` destination through an Iceberg REST catalog, with Basic or body OAuth2 client authentication and SigV4 signing for the AWS Glue endpoint. Built, experimental: no run against a REST catalog or against Glue yet | S3 Data Lake, AWS Data Lake / S3 Glue (Iceberg REST) | Atomic |
| **Wave 3** (SQL-staged HTTP warehouses) | Warehouse loaded from staged files with one SQL statement | `runnel-http` submitting staged `COPY`/SQL or HTTP bulk loads. Snowflake, Redshift and ClickHouse are built as destinations | Firebolt, Starburst Galaxy, Databend, Doris, SelectDB, Teradata Vantage (Query Service REST), Snowflake Cortex | Atomic (`COPY`/SQL txn); at-least-once append (ClickHouse parts) |
| **Wave 4** (declarative HTTP sink) | Search, document/KV HTTP, HTTP streams, SaaS APIs, HTTP vector stores | One declarative `runnel-http` JSON/NDJSON/multipart batch runtime | Elasticsearch, Typesense, Meilisearch, DynamoDB, Astra DB, SurrealDB, Convex, KVdb, Couchbase (Data API), Amazon SQS, Amazon Kinesis, Timeplus, GlassFlow, HubSpot, Customer.io, Cumul.io, Keen, Pinecone, Qdrant, Weaviate, Milvus, Chroma, Vectara, Ragie, deepset | Idempotent upsert by key or atomic batch where supported; otherwise at-least-once append |
| **Wave 5** (additional SQL wire drivers) | MySQL-compatible wire targets; MySQL and SQL Server are built | Pure-Rust wire drivers over TLS, with bulk loading still planned | TiDB, SingleStore, MariaDB ColumnStore | Atomic / idempotent upsert (at-least-once append for ColumnStore `cpimport`) |

Wave 2 is also what brings AWS support to Runnel as a whole (object storage, control state, credentials, and deployment foundations beyond Google Cloud). The Azure Blob and Amazon S3 destinations are built; the other AWS and Azure foundations are listed under Cloud providers.

**Not planned** (no fitting shared family or requires a proprietary/C driver):

| Destination | Reason not planned |
|---|---|
| Rockset | Cloud service is discontinued. |
| Vector Database (LangChain) | Python meta-wrapper with no single wire protocol; delegates to stores listed in Wave 4. |
| Oracle | Native TNS requires C OCI/ODPI-C libraries rather than pure Rust (viable only if optional ORDS REST is used). |
| Vertica | Bulk loading uses the proprietary VSQL binary TCP protocol rather than HTTP SQL. |
| Teradata Vantage *(conditional)* | Native TD2 TCP protocol is proprietary; viable only in Wave 3 when Query Service REST and `READ_NOS` are enabled. |

**On request** (isolated binary brokers and single-protocol databases deferred to demand rather than grouped into a wave): Kafka, Redpanda (native Kafka wire; Pandaproxy HTTP fits Wave 4), Pulsar, RabbitMQ (AMQP; Management HTTP fits Wave 4), MQTT, Cassandra, ScyllaDB, MongoDB, Redis, Exasol (TLS WebSockets), SFTP-JSON, and standalone SQLite (embedded C library; accessible earlier via DuckDB in Wave 1 if needed).

**Provenance:** each runtime is written from the vendor's own public documentation.

## Cloud providers

Google Cloud, Azure Blob Storage and Amazon S3 have clients in the workspace. The bullets name what is built and what is still planned:

- **AWS**: the S3 object store is built as `s3`, and Amazon Redshift as the `redshift` destination. Secrets Manager references are built as the opt-in `aws-secrets` feature (read-only, never run against the live service). Still planned: rotation of a refresh token on AWS, IAM database authentication, and deployment templates for ECS Fargate and Lambda.
- **Azure**: the Blob object store and its control records are built as `azure_blob`. Still planned: ADLS Gen2, Key Vault references, and a deployment template for Container Apps Jobs.

The Azure Blob and S3 destinations are written against the object-store port in `runnel-object-store`, which the Cloud Storage destination shares. Neither has its own store code. [ADR 50-3](decisions/ADR-50-3-aws-azure-serverless-contracts.md) keeps the execution contract a serverless container target has to meet.

## Other planned work

- **`runnel repair` follow-ups**: `runnel repair` (`plan` with `--count metadata|data|source`, `run` with `--dedup replace|skip_existing|when_changed`, `list`, `abandon`, and matching MCP tools) is stable on the object-store destinations (`gcs`, `local`, `s3`, `azure_blob`; proven on the Cloud Storage, S3 and Azure Blob emulators) and the table destinations `duckdb`, `postgres`, `mysql` and `mssql` (proven against a DuckDB file and PostgreSQL, MySQL and SQL Server containers). It is experimental on `snowflake` and `redshift`, which only in-repository fakes have exercised, and refused on the other destinations with `RNL-REPAIR-DESTINATION-UNSUPPORTED` (see [the repair reference](reference/repair.md) and [the state contract](reference/repair-state.md)). Still planned: proofs of `snowflake` and `redshift` against live services, `repair` metadata on `run.committed` events, `runnel-ops flat-parts --adopt`, overwrite-mode repairs, parallel repair windows, and `runnel serve`-scheduled repairs.
- **Table formats other than Iceberg** (Delta Lake, Paimon) for Runnel Transform outputs.
- **Proofs against live services.** Amazon S3, Azure Blob Storage, ClickHouse, Snowflake, Redshift, Databricks, Google Sheets and Pub/Sub, plus every experimental feature, have not run against the live service. The ignored emulator tests accept loopback endpoints only; a variant that takes a real endpoint and credentials does not exist yet.
- **Memo audio as a step after the metadata commit**, so that a memos stream commits its metadata first and fetches audio from the committed rows.

### Destination support status

The three levels are the ones of the [README legend](../README.md#what-is-supported): Tested, Emulator-tested and Experimental.

- `azure_blob` (feature `azure`): Emulator-tested (floci-az 0.18.0); never run against Microsoft's service
- `bigquery` (feature `bigquery`): Tested; the live proof is an operator-run smoke script, not part of the default test run
- `clickhouse` (feature `clickhouse`): Experimental; full refresh, and incremental `append` with the cursor in the publication markers; not run against a server of the live service
- `databricks` (feature `databricks`): Experimental; never run against a workspace, written against the published API description, opt-in
- `devnull` (always compiled): Tested; discards every record, full refresh only
- `duckdb` (feature `duckdb`): Tested
- `gcs` (feature `gcs`): Tested; the live proof is an operator-run smoke script, and the emulator proof covers the object-store scenarios
- `iceberg` (feature `iceberg`): Tested
- `local` (feature `localfs`): Tested
- `mssql` (feature `mssql`): Tested against a real server, Azure SQL Edge (the SQL Server 2019 engine); SQL Server 2022 and Azure SQL Database not run
- `mysql` (feature `mysql`): Tested against a real MySQL 8.4 server
- `postgres` (feature `postgres-destination`): Tested against a real PostgreSQL 17 server
- `pubsub` (feature `pubsub`): Experimental; at-least-once, full refresh, and incremental with a declared `control` location; not run against the live service
- `redshift` (feature `redshift`): Experimental; full refresh with `overwrite` or `append`, incremental with `append`; not run against the live service
- `s3` (feature `s3`): Emulator-tested (floci AWS 2.6.0); never run against Amazon S3
- `sheets` (feature `sheets`): Experimental; append or overwrite for full refresh, and incremental append with a declared `control` location; not run against the live service
- `snowflake` (feature `snowflake`): Experimental; full refresh and incremental `append` with a control table; not run against a Snowflake account
