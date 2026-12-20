//! Workspace architecture guard: the core stays provider-agnostic and no
//! source file grows into a monolith. Known violations are allowlisted with the unit
//! that removes them. The allowlist is a ratchet: recorded sizes must match exactly,
//! so a file that shrinks must lower its entry and can never grow back.
//!
//! Scope: crate-level dependency edges declared in workspace manifests and non-test
//! source size. Transitive third-party IO pulled in by a dependency's features, and IO
//! written directly in core source, are out of scope here.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const MAX_NON_TEST_LINES: usize = 1_500;

const CORE: &str = "runnel-core";

/// The crates that name no provider: the core, and the contract layer once step 7 of the
/// crate-boundaries plan creates it.
const NEUTRAL_CRATES: &[&str] = &[CORE, "runnel-contract"];

/// Crates that implement external effects. The core may never reach one. `runnel-object-store` is
/// listed here although it performs no I/O itself: it is the commit protocol's object store over the
/// storage client port, which the cloud object destinations share, and it names no provider.
const ADAPTERS: &[&str] = &[
    "runnel-aws-secrets",
    "runnel-azure-blob",
    "runnel-azure-blob-client",
    "runnel-bigquery",
    "runnel-clickhouse",
    "runnel-databricks",
    "runnel-duckdb",
    "runnel-mssql",
    "runnel-formats",
    "runnel-gcp-auth",
    "runnel-gcs",
    "runnel-gcs-client",
    "runnel-http",
    "runnel-iceberg",
    "runnel-kafka",
    "runnel-local",
    "runnel-mysql",
    "runnel-object-store",
    "runnel-postgres",
    "runnel-pubsub",
    "runnel-redshift",
    "runnel-s3",
    "runnel-s3-client",
    "runnel-secret-manager",
    "runnel-sheets",
    "runnel-snowflake",
    "runnel-view",
    "runnel-files",
];

/// The shared runtime library used by both `runnel` and `runnel-transform-cli` (`common/runtime`).
const RUNTIME: &str = "runnel-runtime";

/// operator binary, the `runnel-transform` transform tool (`runnel-transform-cli`) and the `runnel-enrich` enrichment tool
/// (`runnel-enrich-cli`). Nothing may depend on them.
/// operator binary and the `runnel-transform` transform tool (`runnel-transform-cli`). Nothing may depend on them.
/// `runnel-mcp` is the Model Context Protocol server: a binary nothing depends on, which composes
/// no source or destination type itself and runs the `runnel` executable instead.
const COMPOSITION_ROOTS: &[&str] = &[
    "runnel",
    "runnel-ops",
    "runnel-transform-cli",
    "runnel-enrich-cli",
    MCP_SERVER,
];

/// The Model Context Protocol server's package (`runnel/mcp`, binary `runnel-mcp`).
const MCP_SERVER: &str = "runnel-mcp";

/// The workspace crates `runnel-mcp` may depend on: the core, for the document parser and the
/// diagnostic registry, and the shared runtime, for the exit codes. Every command is run through
/// the `runnel` executable, so the server needs no source or destination type and no other tool.
const MCP_SERVER_ALLOWED: &[&str] = &[CORE, RUNTIME];

/// The composition roots that extract and load. They never reach the transform: not under any
/// feature set, and not through a dependency.
const EXTRACT_LOAD_ROOTS: &[&str] = &["runnel", "runnel-ops"];

/// The transform tool's package. Together with [`RUNNEL_TRANSFORM_ENGINES`] it is what the extract-and-load roots
/// never depend on.
const RUNNEL_TRANSFORM_CLI: &str = "runnel-transform-cli";

/// The enrichment tool's package. It is a composition root like [`RUNNEL_TRANSFORM_CLI`].
const RUNNEL_ENRICH_CLI: &str = "runnel-enrich-cli";

/// The enrichment engine's package (library `runnel-enrich`, `enrich/engine`). Like `runnel-transform`, it depends on
/// third-party crates only. It is a transform-class crate for every edge rule: core, adapters and
/// the shared runtime never depend on it, and only [`RUNNEL_ENRICH_CLI`] does.
const RUNNEL_ENRICH_ENGINES: &[&str] = &["runnel-enrich-engine"];

/// The Runnel Enrich crates. `runnel`, `runnel-ops`, `runnel-transform-cli` and `runnel-runtime` never depend on one.
const RUNNEL_ENRICH_CRATES: &[&str] = &["runnel-enrich-cli", "runnel-enrich-engine"];

/// The crates `runnel-enrich-cli` never depends on, under any feature set: the extract-and-load tools,
/// the transform tool and library, and any SQL engine (`datafusion*`).
const RUNNEL_ENRICH_CLI_FORBIDDEN: &[&str] = &[
    "runnel",
    "runnel-ops",
    "runnel-transform",
    "runnel-transform-cli",
];

/// The workspace crates `runnel-enrich-cli` may depend on. `runnel-core` is a recorded exception: the commit
/// and run types live there until the core split moves them into `common`, and then the
/// entry leaves this list. `runnel-http` and `runnel-gcp-auth` are for the Vertex client.
/// `runnel-formats` types each output table's rows (the declared Arrow schema) and `runnel-iceberg`
/// registers the Iceberg table rules the destination documents load with, as `runnel-transform-cli` does.
const RUNNEL_ENRICH_CLI_ALLOWED: &[&str] = &[
    "runnel-enrich-engine",
    "runnel-core",
    "runnel-runtime",
    // The one registration of every destination; nothing else of the crate is named.
    "runnel-destinations",
    "runnel-formats",
    "runnel-iceberg",
    "runnel-files",
    "runnel-gcs",
    "runnel-local",
    "runnel-gcs-client",
    "runnel-gcp-auth",
    "runnel-http",
    // Dev-dependency only: the drift event test sends `taxonomy.proposed` to a loopback Pub/Sub fake.
    "runnel-pubsub",
];

/// The crates `runnel-transform-cli` and `runnel-runtime` never depend on, under any feature set: the
/// extract-and-load package and the Runnel Enrich crates.
const RUNNEL_TRANSFORM_CLI_FORBIDDEN: &[&str] =
    &["runnel", "runnel-enrich-cli", "runnel-enrich-engine"];

/// The crates `runnel-runtime` additionally never depends on, under any feature set: the transform
/// library, its CLI, or the extract-and-load tools.
const RUNTIME_FORBIDDEN: &[&str] = &[
    "runnel",
    "runnel-transform-cli",
    "runnel-transform",
    "runnel-ops",
    "runnel-enrich-cli",
    "runnel-enrich-engine",
];

/// Transport crate allowed on `runnel-transform-cli` and `runnel-runtime` ONLY behind opt-in features
/// (`events` for Pub/Sub, `iceberg-rest`, `biglake` and their union `iceberg` for Iceberg REST and
/// BigLake catalogs, and, on `runnel-runtime`, `aws-secrets` for the `awssm:` secret backend).
const HTTP_CRATE: &str = "runnel-http";

/// Features of `runnel-runtime` permitted to pull [`HTTP_CRATE`].
const HTTP_ALLOWED_FEATURES: &[&str] = &[
    "events",
    "iceberg-rest",
    "biglake",
    "iceberg",
    "aws-secrets",
];

/// Features of `runnel-transform-cli` permitted to pull [`HTTP_CRATE`]: the publication features, and each
/// destination the one registration compiles in on request, whose client speaks HTTP.
const RUNNEL_TRANSFORM_CLI_HTTP_FEATURES: &[&str] = &[
    "events",
    "iceberg-rest",
    "biglake",
    "iceberg",
    "s3",
    "azure",
    "bigquery",
    "databricks",
];

/// The GCS destination. A build that stores to GCS alone contains no BigQuery, Pub/Sub or Sheets code,
/// so the crate never reaches [`GCS_FORBIDDEN`] by construction, through any dependency or feature.
const GCS: &str = "runnel-gcs";

/// The crates the GCS destination never reaches: the BigQuery destination, the domain-event publisher
/// and the Google Sheets source.
const GCS_FORBIDDEN: &[&str] = &["runnel-bigquery", "runnel-pubsub", "runnel-sheets"];

/// The workspace areas a `common/` crate never depends on: shared crates serve every provider, so
/// none of them may name one.
const PROVIDER_AREAS: &[&str] = &["destinations/", "adapters/", "providers/"];

/// The `common/` crates that may name providers: the shared runtime wires the adapters that `runnel`
/// and `runnel-transform-cli` compile in behind its features.
const COMMON_EXEMPT: &[&str] = &[RUNTIME, "runnel-destinations"];

/// The crate that holds the destination runtimes of the object path and the one registration every
/// binary calls (`common/destinations`). Like the shared runtime it names the adapters its features
/// compile in; unlike an adapter it is no destination's contract. Binaries depend on it, adapters
/// and the core never do.
const DESTINATION_RUNTIMES: &[&str] = &["runnel-destinations"];

/// The prefix of the SQL engine's crates. The extract-and-load roots never depend on one.
const SQL_ENGINE_PREFIX: &str = "datafusion";

/// Maintainer tools and benchmarks: not shipped. They may use any crate, but nothing may depend
/// on them.
const TOOLING: &[&str] = &[
    "runnel-ci",
    "runnel-cloud-run-benchmark",
    "runnel-memory-benchmark",
    "runnel-reference-reconcile",
];

/// Test support: libraries that only tests link, through `[dev-dependencies]`. They depend on no
/// workspace crate, and no crate may take one as a normal dependency.
const TEST_SUPPORT: &[&str] = &["runnel-test-fixtures"];

/// Transform crates: the SQL engine and the conversion from raw batches to derived batches
/// . They depend on third-party crates only, never on a workspace crate. Core and
/// adapters never depend on them. Only the `runnel-transform-cli` composition root does, and `runnel` and
/// `runnel-ops` never do.
const RUNNEL_TRANSFORM_ENGINES: &[&str] = &["runnel-transform"];

/// Third-party crates that mean cloud, network, storage, or file-format IO. Maintain
/// this list when adding a dependency to the core or its reachable crates.
const IO_SDK_PREFIXES: &[&str] = &[
    "google-cloud-",
    "google-apis-",
    "gcp_auth",
    "yup-oauth2",
    "aws-",
    "azure_",
    "object_store",
    "reqwest",
    "ureq",
    "hyper",
    "h2",
    "tonic",
    "tokio",
    "tiny_http",
    "rustls",
    "parquet",
    "arrow",
    "apache-avro",
    "postgres",
    "postgres-native-tls",
    "native-tls",
    "openssl",
];

/// Known dependency edges that break the rules, with the unit that removes them (or
/// `permanent:` and the reason).
const ALLOWED_EDGES: &[(&str, &str, &str)] = &[
    (
        "runnel-sheets",
        "runnel-http",
        "permanent: the header migration calls the Sheets API through the shared hardened HTTP client",
    ),
    (
        "runnel-clickhouse",
        "runnel-http",
        "permanent: the ClickHouse client sends its statements through the shared hardened HTTP client",
    ),
    (
        "runnel-snowflake",
        "runnel-http",
        "permanent: the Snowflake SQL API client sends through the shared hardened HTTP client",
    ),
    (
        "runnel-databricks",
        "runnel-formats",
        "permanent: Databricks stages Parquet through the shared bounded writer",
    ),
    (
        "runnel-databricks",
        "runnel-http",
        "permanent: Databricks uses the shared hardened HTTP builder",
    ),
    (
        "runnel-gcs",
        "runnel-object-store",
        "permanent: the Cloud Storage destination runs the shared object store, which is generic over the storage client port",
    ),
    (
        "runnel-gcs-client",
        "runnel-object-store",
        "permanent: the Cloud Storage client implements the storage client port that the shared object store is generic over",
    ),
    (
        "runnel-azure-blob",
        "runnel-object-store",
        "permanent: the Azure Blob Storage destination runs the shared object store over its Blob client",
    ),
    (
        "runnel-azure-blob",
        "runnel-azure-blob-client",
        "permanent: the destination builds the Blob client that its document names",
    ),
    (
        "runnel-azure-blob",
        "runnel-http",
        "permanent: the destination builds the egress and plain-HTTP settings its Blob client runs on, through the shared HTTP builder",
    ),
    (
        "runnel-azure-blob-client",
        "runnel-object-store",
        "permanent: the Blob client implements the storage client port that the shared object store is generic over",
    ),
    (
        "runnel-azure-blob-client",
        "runnel-http",
        "permanent: the Blob client sends its requests through the shared hardened HTTP stack",
    ),
    (
        "runnel-s3",
        "runnel-object-store",
        "permanent: the S3 destination runs the shared object store over its S3 client",
    ),
    (
        "runnel-s3",
        "runnel-s3-client",
        "permanent: the destination builds the S3 client that its document names",
    ),
    (
        "runnel-s3",
        "runnel-http",
        "permanent: the destination builds the egress policy its S3 client runs under, through the shared HTTP builder",
    ),
    (
        "runnel-s3-client",
        "runnel-object-store",
        "permanent: the S3 client implements the storage client port that the shared object store is generic over",
    ),
    (
        "runnel-s3-client",
        "runnel-http",
        "permanent: the S3 client sends its requests through the shared hardened HTTP stack",
    ),
    (
        "runnel-aws-secrets",
        "runnel-s3-client",
        "permanent: the AWS Secrets Manager reader signs its requests with the S3 client's SigV4 signer and credential chain",
    ),
    (
        "runnel-aws-secrets",
        "runnel-http",
        "permanent: the AWS Secrets Manager reader sends its requests through the shared hardened HTTP stack",
    ),
    (
        "runnel-redshift",
        "runnel-s3-client",
        "permanent: the Redshift adapter signs its Data API requests with the S3 client's SigV4 signer and credential chain",
    ),
    (
        "runnel-redshift",
        "runnel-http",
        "permanent: the Redshift adapter sends its Data API requests through the shared hardened HTTP stack",
    ),
    (
        "runnel-bigquery",
        "runnel-http",
        "permanent: the bearer-token clients share the hardened HTTP builder",
    ),
    (
        "runnel-pubsub",
        "runnel-http",
        "permanent: the bearer-token clients share the hardened HTTP builder",
    ),
    (
        "runnel-iceberg",
        "runnel-formats",
        "permanent: publication encodes Iceberg metadata with the Parquet column typing runnel-formats owns",
    ),
    (
        "runnel-iceberg",
        "runnel-http",
        "permanent: the REST catalog client shares the hardened HTTP builder",
    ),
    (
        "runnel-iceberg",
        "runnel-object-store",
        "permanent: behind its object-store feature the catalog client reads table objects through the shared object store, and the Iceberg trait it implements for that store can only be implemented here",
    ),
    (
        "runnel-iceberg",
        "runnel-s3-client",
        "permanent: behind its sigv4 feature the catalog client signs its requests with the S3 client's SigV4 signer and credential chain",
    ),
    (
        "runnel-iceberg",
        "runnel-gcs",
        "permanent: behind its biglake feature the catalog client reads table objects through the GCS object store, and the Iceberg trait it implements for that store can only be implemented here",
    ),
    (
        "runnel-iceberg",
        "runnel-gcs-client",
        "permanent: behind its biglake feature the catalog client names the storage client port that the GCS object store is generic over",
    ),
    (
        "runnel-iceberg",
        "runnel-gcp-auth",
        "permanent: behind its biglake feature the catalog client authenticates with the shared ADC token provider",
    ),
    (
        "runnel-view",
        "runnel-formats",
        "permanent: the runnel-view family decodes committed objects with decode_committed_records",
    ),
    (
        "runnel-postgres",
        "runnel-gcp-auth",
        "opt-in: the gcp-iam feature obtains an Application Default Credentials token for database authentication",
    ),
    (
        "runnel-gcs-client",
        "runnel-gcp-auth",
        "permanent: the storage client builds its blocking runtime with the shared lazy runtime",
    ),
    (
        "runnel-gcs",
        "runnel-gcs-client",
        "permanent: the GCS object store is generic over the storage client port",
    ),
    (
        "runnel-secret-manager",
        "runnel-gcp-auth",
        "permanent: Secret Manager builds its blocking runtime with the shared lazy runtime",
    ),
    (
        "runnel-secret-manager",
        "runnel-gcs-client",
        "permanent: the credential rotation guard claims through the storage client port",
    ),
    (
        "runnel-pubsub",
        "runnel-gcp-auth",
        "permanent: the publisher authenticates with the shared ADC token provider",
    ),
    (
        "runnel-bigquery",
        "runnel-gcp-auth",
        "permanent: the REST client authenticates with the shared ADC token provider",
    ),
    (
        "runnel-bigquery",
        "runnel-gcs",
        "permanent: BigQuery control records live in the GCS control store, and the control bucket is a GCS bucket",
    ),
    (
        "runnel-sheets",
        "runnel-gcp-auth",
        "permanent: the source reads with the shared ADC token provider",
    ),
    (
        "runnel-bigquery",
        "runnel-gcs-client",
        "permanent: the BigQuery runtime opens its control store on the GCS client, as the GCS runtime does",
    ),
    (
        "runnel-databricks",
        "runnel-gcs",
        "permanent: the Databricks runtime keeps its run state in a GCS control bucket and checks the bucket name with the GCS rules",
    ),
    (
        "runnel-databricks",
        "runnel-gcs-client",
        "permanent: the Databricks runtime opens its control store on the GCS client",
    ),
];

/// Adapter-to-adapter edges that exist only in `[dev-dependencies]`: a test builds against another
/// adapter's parts or fixtures, which the product does not link.
const ALLOWED_DEV_EDGES: &[(&str, &str, &str)] = &[
    (
        "runnel-sheets",
        "runnel-local",
        "permanent: the incremental run tests of the Sheets destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "runnel-pubsub",
        "runnel-local",
        "permanent: the incremental run tests of the Pub/Sub destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "runnel-kafka",
        "runnel-local",
        "permanent: the incremental run tests of the Kafka destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "runnel-clickhouse",
        "runnel-local",
        "permanent: the incremental run tests of the ClickHouse destination keep the cursor in a local directory, the control location its document declares, and open it through the shared local object store",
    ),
    (
        "runnel-duckdb",
        "runnel-formats",
        "permanent: the DuckDB tests read old-shaped and new-shaped Parquet files written by the shared sink, to run the SQL of the output contract page",
    ),
    (
        "runnel-s3",
        "runnel-formats",
        "permanent: the S3 emulator tests decode committed parts with the shared format readers",
    ),
    (
        "runnel-azure-blob",
        "runnel-formats",
        "permanent: the Blob emulator tests decode committed parts with the shared format readers",
    ),
    (
        "runnel-gcs",
        "runnel-formats",
        "permanent: the GCS tests encode and decode parts with the shared format writers",
    ),
    (
        "runnel-gcs",
        "runnel-gcp-auth",
        "permanent: the GCS emulator tests share the support file of the GCS client tests, which checks that the endpoint is a loopback address through the shared loopback check",
    ),
    (
        "runnel-postgres",
        "runnel-formats",
        "permanent: the PostgreSQL tests compare committed parts with the shared format readers",
    ),
];

/// Destination providers the core must never name. Adapters register them with
/// the core through the destination contract instead.
const DESTINATION_PROVIDER_NAMES: &[&str] = &["bigquery"];

/// Run, recovery, publication and Iceberg orchestration that the core and the destination
/// adapters own. The CLI calls their run entry points and never these directly. The last six names
/// are the transform key probe and the Iceberg policy. The transform key probe moved to
/// `runnel-transform-cli` with the transform; the guard scans `runnel-cli` only. `KNOWN_EXCEPTIONS` records
/// each remaining count, with step 5 as the step that moves it.
const CLI_FORBIDDEN_ORCHESTRATION: &[&str] = &[
    "reconcile_query_intent",
    "claim_job_id",
    "record_bigquery_query_",
    "recover_expired_run",
    "finish_failed_run",
    "materialize_run_manifest",
    "execute_and_commit_selected_streams",
    "execute_and_publish_selected_streams",
    "execute_or_resume_selected_streams",
    "prior_terminal",
    "ended_by_expiry",
    "declares_iceberg_table",
    "probe_key",
    "for n in 0..=MAX_FAILED_RUNS",
    "TargetKind::Iceberg",
];

/// Oversized files with their exact non-test line count and the unit that splits them.
/// Empty since the last one was split; the mechanism stays so a future
/// exception can be recorded (with its splitting unit) instead of raising the limit.
const SIZE_ALLOWLIST: &[(&str, usize, &str)] = &[];

/// Provider words the core never names outside test code (AD-14 rule 6). A word matches
/// whole tokens: any non-alphanumeric character splits tokens, so `cloud_run` is the phrase
/// `cloud run`. Lines are matched in lowercase.
const CORE_PROVIDER_WORDS: &[&str] = &[
    "bigquery",
    "biglake",
    "gcs",
    "s3",
    "duckdb",
    "postgres",
    "google",
    "vertex",
    "secret manager",
    "secretmanager",
    "cloud run",
    "iceberg",
    "pubsub",
    "pub sub",
];

/// Recorded core provider lines: (file, word, exact line count, unit that removes them).
const CORE_PROVIDER_ALLOWLIST: &[(&str, &str, usize, &str)] = &[
    (
        "runnel/core/src/lib.rs",
        "postgres",
        1,
        "core split: move provider-specific contracts",
    ),
    (
        "runnel/core/src/serve_auth.rs",
        "pub sub",
        1,
        "JWT subject claim matches the provider phrase scanner",
    ),
    (
        "runnel/core/src/commit.rs",
        "gcs",
        4,
        "follow-up: reword comments and re-exports",
    ),
    (
        "runnel/core/src/commit/external.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/commit/pointer.rs",
        "gcs",
        2,
        "permanent: serialized default; doc follow-up",
    ),
    (
        "runnel/core/src/commit/publish.rs",
        "gcs",
        1,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/commit/schema_docs.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/dedup.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/destinations/objects.rs",
        "biglake",
        5,
        "18-6c permanent: document keys",
    ),
    (
        "runnel/core/src/destinations/objects.rs",
        "google",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "runnel/core/src/destinations/objects.rs",
        "iceberg",
        5,
        "18-6c permanent: document keys",
    ),
    (
        "runnel/core/src/destinations/objects.rs",
        "gcs",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "runnel/core/src/destinations/objects.rs",
        "s3",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "runnel/core/src/destinations/table_format.rs",
        "iceberg",
        1,
        "18-6c permanent: document keys",
    ),
    (
        "runnel/core/src/egress.rs",
        "google",
        1,
        "permanent: the cloud metadata host name that no pipeline field may allow",
    ),
    ("runnel/core/src/execution/auth.rs", "s3", 1, "18-2c"),
    (
        "runnel/core/src/execution/auth/jwt.rs",
        "google",
        1,
        "18-2c",
    ),
    (
        "runnel/core/src/execution/auth/oauth.rs",
        "cloud run",
        1,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/execution/auth/sigv4.rs",
        "s3",
        6,
        "permanent: sigv4 refuses service s3",
    ),
    (
        "runnel/core/src/execution/continuation.rs",
        "gcs",
        2,
        "follow-up: reword comment and message",
    ),
    (
        "runnel/core/src/execution/plan.rs",
        "cloud run",
        1,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/execution/ports.rs",
        "gcs",
        1,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/execution/stream_outputs.rs",
        "gcs",
        2,
        "follow-up: reword comment",
    ),
    (
        "runnel/core/src/load.rs",
        "gcs",
        1,
        "follow-up: reword comment",
    ),
    ("runnel/core/src/secrets.rs", "secret manager", 1, "18-2b"),
    (
        "runnel/core/src/transform/stage.rs",
        "gcs",
        1,
        "follow-up: a destination flag for stages replaces the list of types",
    ),
];

/// Owned rules and the one file that defines each. A
/// definition anywhere else fails, and a missing owner fails.
const OWNED_RULES: &[(&str, &str)] = &[
    ("enum WriteMode", "runnel/core/src/commit/pointer.rs"),
    ("enum SourceSyncMode", "runnel/core/src/commit/pointer.rs"),
    (
        "struct MetadataNames",
        "runnel/core/src/mapping/metadata.rs",
    ),
    ("fn sha256_hex", "runnel/core/src/digest.rs"),
    ("fn is_sha256_hex", "runnel/core/src/digest.rs"),
    ("fn pointer_path", "runnel/core/src/commit/pointer.rs"),
    ("fn parse_iso_duration", "runnel/core/src/time.rs"),
    (
        "fn hardened_blocking_builder",
        "common/http/src/hardened.rs",
    ),
    (
        "fn validate_external_record",
        "runnel/core/src/commit/external_record.rs",
    ),
];

/// Second definitions of owned rule names that remain: (pattern, file, exact count, unit).
const OWNED_RULE_LEFTOVERS: &[(&str, &str, usize, &str)] = &[
    (
        "enum WriteMode",
        "adapters/redshift/src/planner.rs",
        1,
        "not a copy: the planner's own four statement shapes; the destination config uses commit::WriteMode",
    ),
    (
        "enum WriteMode",
        "adapters/snowflake/src/planner.rs",
        1,
        "not a copy: the planner's own four statement shapes; the destination config uses commit::WriteMode",
    ),
    (
        "fn pointer_path",
        "runnel/core/src/commit/object_revision/namespace.rs",
        1,
        "follow-up: rename, 18-9c owns pointer_path",
    ),
    (
        "fn sha256_hex",
        "runnel/core/src/execution/auth/sigv4.rs",
        1,
        "follow-up: call digest::sha256_hex, 18-10a owner",
    ),
    (
        "enum WriteMode",
        "providers/gcp/bigquery/src/bigquery_planner/plan.rs",
        1,
        "not a copy: a derived plan mode of five variants; config.rs already reuses commit::WriteMode",
    ),
];

/// Raw `Sha256::digest(` calls per file in non-test source, including provider code.
/// This ratchet stops new raw digests from appearing outside their recorded sites.
const RAW_DIGEST_SITES: &[(&str, usize)] = &[
    ("runnel/core/src/commit/archive.rs", 1),
    ("runnel/core/src/commit/continuation.rs", 1),
    ("runnel/core/src/commit/continuation/maintenance.rs", 2),
    ("runnel/core/src/commit/publish.rs", 1),
    ("runnel/core/src/commit/recovery.rs", 2),
    ("runnel/core/src/commit/repartition/resumable.rs", 2),
    ("runnel/core/src/commit/view_segments.rs", 1),
    ("runnel/core/src/digest.rs", 1),
    ("runnel/core/src/execution/auth/sigv4.rs", 1),
    ("runnel/core/src/execution/cursor.rs", 1),
    ("runnel/core/src/execution/pagination.rs", 1),
    ("runnel/core/src/execution/runner/read_window.rs", 1),
    ("runnel/core/src/template_engine/functions.rs", 4),
    ("adapters/duckdb/src/config.rs", 3),
    ("adapters/duckdb/src/control.rs", 1),
    ("adapters/duckdb/src/receipt.rs", 1),
    ("adapters/mssql/src/control.rs", 1),
    ("adapters/snowflake/src/auth.rs", 1),
    ("runnel/ops/src/commands/attachments.rs", 1),
    ("runnel/ops/src/commands/repartition.rs", 2),
    ("common/runtime/src/progress.rs", 1),
    (
        "providers/gcp/bigquery/src/bigquery_control/publication.rs",
        1,
    ),
    ("providers/gcp/bigquery/src/bigquery_planner/config.rs", 2),
    ("providers/gcp/bigquery/src/bigquery_publication.rs", 1),
    ("providers/gcp/bigquery/src/bigquery_publication/plan.rs", 1),
    ("providers/gcp/bigquery/src/bigquery_rest.rs", 1),
    ("providers/gcp/gcs/src/attachment_backup.rs", 2),
    (
        "providers/gcp/secret-manager/src/secret_manager/rotation.rs",
        1,
    ),
];

/// Destination type names that CLI logic may not spell as string literals.
const CLI_DESTINATION_TYPE_NAMES: &[&str] = &["gcs", "bigquery", "duckdb", "iceberg", "mysql"];

/// Recorded CLI type literals: (file, literal, exact count, unit that removes them).
const CLI_TYPE_LITERAL_ALLOWLIST: &[(&str, &str, usize, &str)] = &[
    (
        "runnel/cli/src/commands/open.rs",
        "bigquery",
        1,
        "follow-up: let a destination type's runtime give the reason it takes no part in a repair",
    ),
    (
        "runnel/cli/src/commands/mod.rs",
        "bigquery",
        1,
        "follow-up: let the destination registry say whether a type keeps its control records in Cloud Storage",
    ),
    (
        "runnel/cli/src/commands/mod.rs",
        "gcs",
        1,
        "follow-up: let the destination registry say whether a type keeps its control records in Cloud Storage",
    ),
];

/// Named constants and quoted literals that have one owner. A definition of one of them outside its owner
/// is a copy, and it fails unless `KNOWN_EXCEPTIONS` records it with the step that removes it. An owner of
/// `None` has no owner yet, so every definition is a copy. A pattern is a whole name (`const NAME`) or a
/// whole quoted literal.
const SINGLE_OWNER_PATTERNS: &[(&str, Option<&str>)] = &[
    (
        "const MAX_OBJECT_BYTES",
        Some("runnel/core/src/commit/port.rs"),
    ),
    (
        "const MAX_OBJECT_RECORDS",
        Some("runnel/core/src/commit/port.rs"),
    ),
    ("const DECODE_MEMORY_BYTES", None),
    (
        "const RAW_ID_COLUMN",
        Some("runnel/core/src/output_contract.rs"),
    ),
    ("const RESERVED_PREFIX", None),
    (
        "\"_runnel_raw_id\"",
        Some("runnel/core/src/output_contract.rs"),
    ),
    ("\"_runnel_\"", Some("runnel/core/src/output_contract.rs")),
    (
        "\"bigquery-commits\"",
        Some("providers/gcp/bigquery/src/bigquery_control/mod.rs"),
    ),
    ("\"duckdb-commits\"", Some("adapters/duckdb/src/lib.rs")),
    (
        "\"postgres-commits\"",
        Some("adapters/postgres/src/destination/config.rs"),
    ),
];

const SINGLE_OWNER_RULE: &str = "single owner";

/// The owner of Runnel's SHA-256 digests. It may start a streaming digest; every other production call of
/// `Sha256::new()` is a recorded site in `KNOWN_EXCEPTIONS`.
const DIGEST_OWNER: &str = "runnel/core/src/digest.rs";

const STREAMING_DIGEST_RULE: &str = "streaming digest";
const NEUTRAL_PROVIDER_RULE: &str = "neutral provider";
const CLI_ORCHESTRATION_RULE: &str = "cli orchestration";
const STREAMING_DIGEST_REASON: &str =
    "a streaming digest outside the owner; digest.rs has only one-shot helpers";
const STREAMING_DIGEST_STEP: &str = "after step 9 (not in the plan)";

/// The recorded exceptions of the rules the crate-boundaries plan added, in one table:
/// (rule, file, pattern, exact count, reason, the step that removes it). A recorded count must match the
/// measured count, so an exception that goes away must also leave this table.
const KNOWN_EXCEPTIONS: &[(&str, &str, &str, usize, &str, &str)] = &[
    (
        SINGLE_OWNER_RULE,
        "adapters/runnel-view/src/lib.rs",
        "const DECODE_MEMORY_BYTES",
        1,
        "same name, other value: 512 MiB here, 128 MiB in the CLI events decode; unifying changes behavior",
        "owner decision",
    ),
    (
        SINGLE_OWNER_RULE,
        "common/runtime/src/events.rs",
        "const DECODE_MEMORY_BYTES",
        1,
        "same name, other value: 128 MiB here, 512 MiB in runnel-view; unifying changes behavior",
        "owner decision",
    ),
    (
        SINGLE_OWNER_RULE,
        "common/runtime/src/composition.rs",
        "\"bigquery-commits\"",
        1,
        "not-compiled declaration: names the prefix when the adapter is absent, so it cannot import it",
        "permanent",
    ),
    (
        SINGLE_OWNER_RULE,
        "common/runtime/src/composition.rs",
        "\"duckdb-commits\"",
        1,
        "not-compiled declaration: names the prefix when the adapter is absent, so it cannot import it",
        "permanent",
    ),
    (
        SINGLE_OWNER_RULE,
        "common/runtime/src/composition.rs",
        "\"postgres-commits\"",
        1,
        "not-compiled declaration: names the prefix when the adapter is absent, so it cannot import it",
        "permanent",
    ),
    (
        SINGLE_OWNER_RULE,
        "runnel/core/src/commit/hidden_area.rs",
        "\"bigquery-commits\"",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        SINGLE_OWNER_RULE,
        "runnel/core/src/commit/hidden_area.rs",
        "\"duckdb-commits\"",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        NEUTRAL_PROVIDER_RULE,
        "runnel/core/src/commit/hidden_area.rs",
        "bigquery",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        NEUTRAL_PROVIDER_RULE,
        "runnel/core/src/commit/hidden_area.rs",
        "duckdb",
        1,
        "reserved logical control root for existing terminal records",
        "44-9",
    ),
    (
        STREAMING_DIGEST_RULE,
        "common/runtime/src/derived/output.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "common/runtime/src/derived/sink.rs",
        "Sha256::new()",
        2,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/clickhouse/src/config.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/clickhouse/src/control.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/redshift/src/planner.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/aws/s3-client/src/client.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/aws/s3-client/src/generation.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/aws/s3-client/src/sigv4.rs",
        "Sha256::new()",
        3,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "runnel/core/src/attachments.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "runnel/core/src/commit/object_revision.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/duckdb/src/staging.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/bigquery/src/bigquery_planner/plan.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/bigquery/src/bigquery_planner/table.rs",
        "Sha256::new()",
        5,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/bigquery/src/bigquery_rest.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/gcs/src/binary_transfer.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "adapters/local/src/lib.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "providers/gcp/gcs-client/src/google.rs",
        "Sha256::new()",
        3,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        STREAMING_DIGEST_RULE,
        "dev/tools/runnel-ci/src/provider_conformance.rs",
        "Sha256::new()",
        1,
        STREAMING_DIGEST_REASON,
        STREAMING_DIGEST_STEP,
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/iceberg_publication/catalog.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/iceberg_publication/maintain.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/iceberg_publication/prerun.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/iceberg_publication/publish.rs",
        "declares_iceberg_table",
        1,
        "the Iceberg publication decides from the destination's Iceberg declaration",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/derived/publication.rs",
        "declares_iceberg_table",
        1,
        "the derived-output publication retries only an output whose destination declares an Iceberg table",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/derived/run_key.rs",
        "ended_by_expiry",
        2,
        "the derived-output key probe moved here from runnel-transform-cli with the stage; it reads the run's terminal state",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/derived/run_key.rs",
        "prior_terminal",
        2,
        "the derived-output key probe asks the store for the prior terminal state of an output run",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/derived/run.rs",
        "probe_key",
        2,
        "the derived-output key probe moved here from runnel-transform-cli with the stage",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/derived/run_key.rs",
        "for n in 0..=MAX_FAILED_RUNS",
        1,
        "the derived-output key probe walks past the failed runs of a window",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/object.rs",
        "declares_iceberg_table",
        1,
        "the object runtime routes a destination that declares an Iceberg table",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/derived/run_key.rs",
        "probe_key",
        1,
        "the runtime owns the derived-output key probe",
        "step 5",
    ),
    (
        CLI_ORCHESTRATION_RULE,
        "common/runtime/src/derived/target.rs",
        "declares_iceberg_table",
        1,
        "the runtime checks the derived target's table declaration",
        "step 5",
    ),
];

/// One hit per streaming digest constructor on the line. A comment line spells nothing.
fn streaming_digest_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    vec!["Sha256::new()"; line.matches("Sha256::new()").count()]
}

/// The recorded exceptions of one rule as ratchet records, keyed by `file (pattern)`.
fn recorded_exceptions(rule: &str) -> Vec<(String, usize, &'static str)> {
    KNOWN_EXCEPTIONS
        .iter()
        .filter(|row| row.0 == rule)
        .map(|(_, file, pattern, count, _, step)| (format!("{file} ({pattern})"), *count, *step))
        .collect()
}

#[derive(Clone)]
struct Member {
    name: String,
    /// The member's path in the workspace manifest, relative to the workspace root.
    path: String,
    dir: PathBuf,
    dependencies: BTreeSet<String>,
    /// Dev-dependencies build with the crate's tests. The transform rules count them.
    dev_dependencies: BTreeSet<String>,
    manifest: String,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("runnel/cli lives two levels below the workspace root")
        .to_path_buf()
}

/// Member paths from `[workspace] members = [...]`, which may span several lines.
fn workspace_member_paths(manifest: &str) -> Vec<String> {
    let start = manifest
        .find("members")
        .expect("workspace members declaration");
    let open = start + manifest[start..].find('[').expect("members list");
    let close = open + manifest[open..].find(']').expect("closed members list");
    manifest[open + 1..close]
        .split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

fn unquote(value: &str) -> &str {
    value
        .split('#')
        .next()
        .unwrap_or("")
        .trim()
        .trim_matches('"')
}

/// Package name and normal/build dependency names (after `package = "..."` renames) of
/// one crate manifest, including `[dependencies.x]` tables and target-specific sections.
fn crate_dependencies(manifest: &str) -> (String, BTreeSet<String>) {
    dependencies_of(manifest, false)
}

/// The dev-dependency names of one manifest, with the same renames and table forms as
/// [`crate_dependencies`].
fn crate_dev_dependencies(manifest: &str) -> BTreeSet<String> {
    dependencies_of(manifest, true).1
}

/// The package name and the names of either the normal and build dependencies (`dev` false) or the
/// dev-dependencies (`dev` true).
fn dependencies_of(manifest: &str, dev: bool) -> (String, BTreeSet<String>) {
    let mut name = None;
    let mut dependencies = BTreeSet::new();
    let mut section = String::new();
    let mut table_dependency: Option<String> = None;
    let selected = |section: &str| {
        section.contains("dev-dependencies") == dev
            && (section.ends_with("dependencies]") || section.ends_with("build-dependencies]"))
    };
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            section = line.to_owned();
            table_dependency = None;
            let inner = line.trim_matches(['[', ']']);
            if let Some((prefix, dependency)) = inner.rsplit_once('.')
                && prefix.ends_with("dependencies")
                && prefix.contains("dev-dependencies") == dev
            {
                table_dependency = Some(dependency.trim_matches('"').to_owned());
                dependencies.insert(dependency.trim_matches('"').to_owned());
            }
            continue;
        }
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if section == "[package]" && key == "name" {
            name = Some(unquote(value).to_owned());
        } else if let Some(dependency) = &table_dependency {
            if key == "package" {
                dependencies.remove(dependency);
                dependencies.insert(unquote(value).to_owned());
                table_dependency = Some(unquote(value).to_owned());
            }
        } else if selected(&section) {
            let renamed = value.split("package").nth(1).and_then(|rest| {
                let rest = rest.trim_start().strip_prefix('=')?;
                rest.split('"').nth(1).map(str::to_owned)
            });
            dependencies
                .insert(renamed.unwrap_or_else(|| key.split('.').next().unwrap().to_owned()));
        }
    }
    (name.expect("package name"), dependencies)
}

fn members() -> Vec<Member> {
    let root = workspace_root();
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    workspace_member_paths(&manifest)
        .into_iter()
        .map(|path| {
            let dir = root.join(&path);
            let manifest = fs::read_to_string(dir.join("Cargo.toml")).unwrap();
            let (name, dependencies) = crate_dependencies(&manifest);
            Member {
                name,
                path,
                dir,
                dependencies,
                dev_dependencies: crate_dev_dependencies(&manifest),
                manifest,
            }
        })
        .collect()
}

fn graph(members: &[Member]) -> BTreeMap<String, BTreeSet<String>> {
    members
        .iter()
        .map(|member| (member.name.clone(), member.dependencies.clone()))
        .collect()
}

/// The graph the transform rules read: normal and dev-dependencies together. A dev-dependency builds with
/// the crate's tests, so it reaches a transform crate as surely as a normal one.
fn transform_graph(members: &[Member]) -> BTreeMap<String, BTreeSet<String>> {
    members
        .iter()
        .map(|member| {
            let all = member
                .dependencies
                .union(&member.dev_dependencies)
                .cloned()
                .collect();
            (member.name.clone(), all)
        })
        .collect()
}

fn allowed_edge(from: &str, to: &str) -> bool {
    ALLOWED_EDGES
        .iter()
        .any(|(allowed_from, allowed_to, _)| *allowed_from == from && *allowed_to == to)
}

fn is_io_sdk(dependency: &str) -> bool {
    IO_SDK_PREFIXES.iter().any(|prefix| {
        dependency == prefix.trim_end_matches(['-', '_'])
            || (prefix.ends_with(['-', '_']) && dependency.starts_with(prefix))
            || dependency
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with(['-', '_']))
    })
}

/// Whether `name` is a library that depends on third-party crates only: a transform crate or an
/// enrichment engine.
fn is_engine(name: &str) -> bool {
    RUNNEL_TRANSFORM_ENGINES.contains(&name) || RUNNEL_ENRICH_ENGINES.contains(&name)
}

/// Edges that break the transform rules, as `from -> to`: core or an adapter depending on a
/// transform or enrichment engine, and an engine depending on any workspace crate.
fn transform_edge_violations(graph: &BTreeMap<String, BTreeSet<String>>) -> Vec<String> {
    let mut violations = Vec::new();
    for (name, dependencies) in graph {
        for dependency in dependencies.iter().filter(|dep| graph.contains_key(*dep)) {
            let core_or_adapter_to_transform =
                (name == CORE || ADAPTERS.contains(&name.as_str())) && is_engine(dependency);
            let transform_to_member = is_engine(name);
            if core_or_adapter_to_transform || transform_to_member {
                violations.push(format!("{name} -> {dependency}"));
            }
        }
    }
    violations
}

/// What one dependency declaration says: whether it is optional, whether it takes the dependency's
/// default features, and which features it names.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DependencySpec {
    optional: bool,
    default_features: bool,
    features: Vec<String>,
}

/// The normal and build dependencies of one manifest with their declarations (`dev` false), or its
/// dev-dependencies (`dev` true): inline tables, plain versions and `[dependencies.name]` tables.
/// Renames (`package = "..."`) key the dependency by its package name.
fn dependency_specs(manifest: &str, dev: bool) -> BTreeMap<String, DependencySpec> {
    let mut specs: BTreeMap<String, DependencySpec> = BTreeMap::new();
    let mut table: Option<String> = None;
    let mut in_dependencies = false;
    let fresh = || DependencySpec {
        optional: false,
        default_features: true,
        features: Vec::new(),
    };
    let apply = |spec: &mut DependencySpec, key: &str, value: &str| match key {
        "optional" => spec.optional = value.trim() == "true",
        "default-features" | "default_features" => spec.default_features = value.trim() != "false",
        "features" => spec.features = quoted_items(value),
        _ => {}
    };
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            let inner = line.trim_matches(['[', ']']);
            table = None;
            in_dependencies = false;
            if let Some((prefix, name)) = inner.rsplit_once('.')
                && prefix.ends_with("dependencies")
                && prefix.contains("dev-dependencies") == dev
            {
                let name = name.trim_matches('"').to_owned();
                specs.entry(name.clone()).or_insert_with(fresh);
                table = Some(name);
            } else if inner.ends_with("dependencies") && inner.contains("dev-dependencies") == dev {
                in_dependencies = true;
            }
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let (key, value) = (key.trim(), value.trim());
        if let Some(name) = &table {
            if key == "package" {
                let renamed = unquote(value).to_owned();
                if let Some(spec) = specs.remove(name) {
                    specs.insert(renamed.clone(), spec);
                }
                table = Some(renamed);
            } else if let Some(spec) = specs.get_mut(name) {
                apply(spec, key, value);
            }
        } else if in_dependencies {
            let mut spec = fresh();
            let name = key.split('.').next().unwrap_or(key).to_owned();
            // `name.workspace = true` and `name = { ... }` carry their fields in the value.
            let fields = value.trim_matches(['{', '}']);
            let mut renamed = None;
            for field in split_top_level(fields) {
                if let Some((field_key, field_value)) = field.split_once('=') {
                    let (field_key, field_value) = (field_key.trim(), field_value.trim());
                    if field_key == "package" {
                        renamed = Some(unquote(field_value).to_owned());
                    }
                    apply(&mut spec, field_key, field_value);
                }
            }
            specs.insert(renamed.unwrap_or(name), spec);
        }
    }
    specs
}

/// The quoted strings of a TOML array text such as `["a", "b"]`.
fn quoted_items(text: &str) -> Vec<String> {
    text.split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

/// Splits an inline table's fields on the commas outside brackets and quotes.
fn split_top_level(text: &str) -> Vec<&str> {
    let (mut parts, mut depth, mut quoted, mut start) = (Vec::new(), 0_i32, false, 0);
    for (index, character) in text.char_indices() {
        match character {
            '"' => quoted = !quoted,
            '[' | '{' if !quoted => depth += 1,
            ']' | '}' if !quoted => depth -= 1,
            ',' if !quoted && depth == 0 => {
                parts.push(&text[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

/// The `[features]` table of a manifest: feature name to its entries. An array may span lines.
fn feature_table(manifest: &str) -> BTreeMap<String, Vec<String>> {
    let mut table = BTreeMap::new();
    let mut in_features = false;
    let mut open: Option<(String, String)> = None;
    for line in manifest.lines().map(str::trim) {
        if let Some((name, text)) = open.as_mut() {
            text.push_str(line);
            if line.contains(']') {
                table.insert(name.clone(), quoted_items(text));
                open = None;
            }
            continue;
        }
        if line.starts_with('[') {
            in_features = line == "[features]";
            continue;
        }
        if !in_features || line.starts_with('#') {
            continue;
        }
        if let Some((name, value)) = line.split_once('=') {
            let (name, value) = (name.trim().to_owned(), value.trim());
            if value.contains(']') {
                table.insert(name, quoted_items(value));
            } else {
                open = Some((name, value.to_owned()));
            }
        }
    }
    table
}

/// The features reachable from `initial` by following entries that name another feature of the
/// same crate. `dep:` entries and cross-crate `crate/feature` (or `crate?/feature`) entries name no
/// local feature and are ignored.
fn feature_closure(table: &BTreeMap<String, Vec<String>>, initial: &[String]) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut stack: Vec<String> = initial.to_vec();
    while let Some(feature) = stack.pop() {
        if !seen.insert(feature.clone()) {
            continue;
        }
        for entry in table.get(&feature).into_iter().flatten() {
            if entry.starts_with("dep:") || entry.contains('/') || entry.contains('?') {
                continue;
            }
            stack.push(entry.clone());
        }
    }
    seen
}

/// The extract-and-load binaries compile every opt-in adapter out by default, and no default
/// feature pulls another adapter's feature. Before this guard, adding `bigquery` to `default`, or
/// `dep:runnel-bigquery` to `gcs`, passed every other architecture test.
#[test]
fn extract_and_load_defaults_keep_opt_in_adapters_off() {
    let members = members();
    let opt_in = [
        "bigquery",
        "databricks",
        "postgres",
        "sheets",
        "pubsub",
        "kafka",
        "duckdb",
        "postgres-destination",
        "mssql",
        "mysql",
        "view",
        "files",
        "events",
        "iceberg",
        "iceberg-rest",
        "biglake",
        "azure",
        "s3",
        "redshift",
        "snowflake",
        "clickhouse",
    ];
    for (name, expected) in [
        (
            "runnel",
            &["gcs", "http", "localfs", "otel-otlp", "secrets"][..],
        ),
        ("runnel-ops", &["gcs", "local", "otel-otlp"][..]),
        ("runnel-transform-cli", &["otel-otlp"][..]),
        ("runnel-enrich-cli", &["otel-otlp"][..]),
        ("runnel-mcp", &["otel-otlp"][..]),
    ] {
        let member = members
            .iter()
            .find(|member| member.name == name)
            .unwrap_or_else(|| panic!("{name} is a workspace member"));
        let table = feature_table(&member.manifest);
        let mut default = table.get("default").cloned().unwrap_or_default();
        default.sort();
        assert_eq!(
            default, expected,
            "{name}: the default build must stay the minimal one; an opt-in adapter belongs behind its feature"
        );
        let closure = feature_closure(&table, &default);
        for feature in opt_in {
            assert!(
                !closure.contains(feature),
                "{name}: the default build reaches `{feature}`, an opt-in adapter"
            );
        }
        for feature in &default {
            let entries = table.get(feature).cloned().unwrap_or_default();
            for off in opt_in {
                assert!(
                    !entries.contains(&off.to_owned()),
                    "{name}: default feature `{feature}` pulls `{off}`"
                );
            }
        }
        if !matches!(name, "runnel" | "runnel-ops") {
            continue;
        }
        let specs = dependency_specs(&member.manifest, false);
        for dependency in [
            "runnel-bigquery",
            "runnel-databricks",
            "runnel-postgres",
            "runnel-sheets",
            "runnel-duckdb",
            "runnel-clickhouse",
            "runnel-mssql",
            "runnel-mysql",
            "runnel-kafka",
            "runnel-view",
            "runnel-local",
            "runnel-gcs",
            "runnel-azure-blob",
            "runnel-s3",
            "runnel-redshift",
            "runnel-http",
            "runnel-formats",
        ] {
            if let Some(spec) = specs.get(dependency) {
                assert!(
                    spec.optional,
                    "{name}: {dependency} must stay optional so a feature selects it"
                );
            }
        }
    }
}

/// Every crate that names `rustls` takes the workspace declaration, which turns on
/// `prefer-post-quantum`, so that every build that links TLS offers the hybrid X25519MLKEM768 key
/// exchange first. `dev/scripts/check-features.sh` proves the same on the resolved tree of each
/// shipped binary.
#[test]
fn rustls_is_declared_once_with_the_post_quantum_preference_and_inherited_everywhere() {
    let root = workspace_root();
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let declaration = manifest
        .lines()
        .find(|line| line.trim_start().starts_with("rustls ="))
        .expect("the workspace declares rustls");
    assert!(
        declaration.contains("prefer-post-quantum"),
        "the workspace rustls must name `prefer-post-quantum`: {declaration}"
    );
    assert!(
        !declaration.contains("default-features = false"),
        "the workspace rustls keeps its default features: {declaration}"
    );
    let mut users = BTreeSet::new();
    for member in members() {
        for line in member.manifest.lines().map(str::trim) {
            let key = line.split(['=', '.', ' ']).next().unwrap_or_default();
            if key != "rustls" {
                continue;
            }
            users.insert(member.name.clone());
            assert!(
                line.contains("workspace = true") || line.contains(".workspace = true"),
                "{}: rustls must be `rustls.workspace = true`, not its own declaration: {line}",
                member.name
            );
            assert!(
                !line.contains("default-features"),
                "{}: rustls may not change its default features: {line}",
                member.name
            );
        }
    }
    // The crates that build a TLS client reach rustls through reqwest, which turns its features
    // off, so each names the workspace declaration itself.
    for required in [
        "runnel-http",
        "runnel-gcp-auth",
        "runnel-postgres",
        "runnel-runtime",
        "runnel",
    ] {
        assert!(users.contains(required), "{required} must name rustls");
    }
    let members = members();
    let runtime = members
        .iter()
        .find(|member| member.name == "runnel-runtime")
        .unwrap();
    let table = feature_table(&runtime.manifest);
    let otlp = table.get("otel-otlp").expect("otel-otlp is a feature");
    for dependency in ["dep:reqwest", "dep:rustls"] {
        assert!(
            otlp.contains(&dependency.to_owned()),
            "otel-otlp must name {dependency}: it is the HTTPS backend of the exporter"
        );
    }
}

/// A Sheets-only build needs the cloud secret backend but not the GCS destination or its control
/// client. Before this guard, `sheets` enabled `gcp`, which pulled both GCS crates.
#[test]
fn sheets_does_not_link_the_gcs_destination() {
    let members = members();
    let member = members
        .iter()
        .find(|member| member.name == "runnel")
        .expect("runnel is a workspace member");
    let table = feature_table(&member.manifest);
    let sheets = table.get("sheets").cloned().expect("sheets is a feature");
    let closure = feature_closure(&table, &sheets);
    for off in ["gcp", "gcs", "bigquery", "iceberg", "events"] {
        assert!(
            !closure.contains(off),
            "sheets reaches `{off}`, which brings the GCS destination or another adapter"
        );
    }
    for feature in ["sheets", "secrets"] {
        let entries = table.get(feature).cloned().unwrap_or_default();
        for dependency in ["dep:runnel-gcs", "dep:runnel-gcs-client"] {
            assert!(
                !entries.contains(&dependency.to_owned()),
                "{feature} names {dependency}; the Sheets source needs neither"
            );
        }
    }
}

/// Every crate the member `root` reaches with all of its features on, following the dependency
/// declarations the way Cargo resolves them.
fn reached_with_features(members: &[Member], root: &str) -> BTreeSet<String> {
    reached_with_features_excluding(members, root, &[])
}

/// Every crate `root` reaches across all non-excluded features (and non-optional dependencies). When
/// `excluded_features` is empty, every optional dependency and declared feature on `root` is enabled;
/// otherwise, excluded top-level features (and `dep:`-gated optional dependencies enabled only by
/// them) stay off while every other feature and implicit optional feature on `root` is enabled.
fn reached_with_features_excluding(
    members: &[Member],
    root: &str,
    excluded_features: &[&str],
) -> BTreeSet<String> {
    struct Walk<'a> {
        members: &'a [Member],
        excluded_features: &'a [&'a str],
        reached: BTreeSet<String>,
        enabled: BTreeSet<(String, String)>,
        active: BTreeSet<String>,
        edges: BTreeSet<(String, String)>,
        weak_features: BTreeSet<(String, String, String)>,
    }
    impl Walk<'_> {
        fn member(&self, name: &str) -> Option<&Member> {
            self.members.iter().find(|member| member.name == name)
        }

        fn activate(&mut self, name: &str, root: bool) {
            if !self.active.insert(name.to_owned()) {
                return;
            }
            let Some(member) = self.member(name) else {
                return;
            };
            let manifest = member.manifest.clone();
            let mut specs = dependency_specs(&manifest, false);
            if root {
                specs.extend(dependency_specs(&manifest, true));
            }
            let table = if root {
                Some(feature_table(&manifest))
            } else {
                None
            };
            let explicit_dep_mentions: BTreeSet<&str> = table
                .iter()
                .flat_map(|t| t.values().flatten())
                .filter_map(|entry| entry.strip_prefix("dep:"))
                .collect();
            for (dependency, spec) in &specs {
                let activate_optional = root
                    && spec.optional
                    && (self.excluded_features.is_empty()
                        || (!explicit_dep_mentions.contains(dependency.as_str())
                            && !self.excluded_features.contains(&dependency.as_str())));
                if !spec.optional || activate_optional {
                    self.edge(name, dependency, spec);
                }
            }
            if let Some(table) = table {
                if !self.excluded_features.contains(&"default") {
                    self.enable(name, "default");
                }
                for feature in table.keys() {
                    if !self.excluded_features.contains(&feature.as_str()) {
                        self.enable(name, feature);
                    }
                }
            }
        }

        fn edge(&mut self, owner: &str, dependency: &str, spec: &DependencySpec) {
            self.edges.insert((owner.to_owned(), dependency.to_owned()));
            self.reached.insert(dependency.to_owned());
            if self.member(dependency).is_none() {
                return;
            }
            self.activate(dependency, false);
            if spec.default_features {
                self.enable(dependency, "default");
            }
            for feature in &spec.features {
                self.enable(dependency, feature);
            }
            let pending: Vec<_> = self
                .weak_features
                .iter()
                .filter(|(from, to, _)| from == owner && to == dependency)
                .cloned()
                .collect();
            for entry in pending {
                self.weak_features.remove(&entry);
                self.enable(dependency, &entry.2);
            }
        }

        fn enable(&mut self, name: &str, feature: &str) {
            if !self.enabled.insert((name.to_owned(), feature.to_owned())) {
                return;
            }
            let Some(member) = self.member(name) else {
                return;
            };
            let manifest = member.manifest.clone();
            let table = feature_table(&manifest);
            let specs = dependency_specs(&manifest, false);
            let entries = table.get(feature).cloned().unwrap_or_else(|| {
                // An optional dependency without a `dep:` mention is its own implicit feature.
                if specs.get(feature).is_some_and(|spec| spec.optional) {
                    vec![format!("dep:{feature}")]
                } else {
                    Vec::new()
                }
            });
            for entry in entries {
                if let Some(dependency) = entry.strip_prefix("dep:") {
                    if let Some(spec) = specs.get(dependency) {
                        self.edge(name, dependency, spec);
                    }
                } else if let Some((dependency, dependency_feature)) = entry.split_once('/') {
                    let weak = dependency.ends_with('?');
                    let dependency = dependency.trim_end_matches('?');
                    if weak
                        && !self
                            .edges
                            .contains(&(name.to_owned(), dependency.to_owned()))
                    {
                        // Cargo's dep?/feature only forwards a feature after this owner enables dep.
                        self.weak_features.insert((
                            name.to_owned(),
                            dependency.to_owned(),
                            dependency_feature.to_owned(),
                        ));
                        continue;
                    }
                    if let Some(spec) = specs.get(dependency) {
                        self.edge(name, dependency, spec);
                        self.enable(dependency, dependency_feature);
                    }
                } else {
                    self.enable(name, &entry);
                }
            }
        }
    }
    let mut walk = Walk {
        members,
        excluded_features,
        reached: BTreeSet::new(),
        enabled: BTreeSet::new(),
        active: BTreeSet::new(),
        edges: BTreeSet::new(),
        weak_features: BTreeSet::new(),
    };
    walk.activate(root, true);
    walk.reached
}

/// What the extract-and-load roots reach that they must not: `runnel-transform`, `runnel-transform-cli`, a Runnel Enrich crate
/// or a DataFusion crate, through any dependency of any feature set. The manifests list every optional dependency,
/// so the closure over them covers every feature set.
fn extract_load_violations(members: &[Member]) -> Vec<String> {
    let graph = transform_graph(members);
    let mut violations = Vec::new();
    for root in EXTRACT_LOAD_ROOTS {
        let mut reached = BTreeSet::new();
        let mut pending = vec![(*root).to_owned()];
        while let Some(current) = pending.pop() {
            for dependency in graph.get(&current).into_iter().flatten() {
                if reached.insert(dependency.clone()) {
                    pending.push(dependency.clone());
                }
            }
        }
        violations.extend(
            reached
                .iter()
                .filter(|name| {
                    RUNNEL_TRANSFORM_ENGINES.contains(&name.as_str())
                        || name.as_str() == RUNNEL_TRANSFORM_CLI
                        || RUNNEL_ENRICH_CRATES.contains(&name.as_str())
                        || name.starts_with(SQL_ENGINE_PREFIX)
                })
                .map(|name| format!("{root} -> {name}")),
        );
    }
    violations
}

/// What `root` reaches that it must not: `forbidden` (and optionally `datafusion*`) under any
/// feature set, and [`HTTP_CRATE`] outside [`HTTP_ALLOWED_FEATURES`].
fn gated_dependency_violations(
    members: &[Member],
    root: &str,
    forbidden: &[&str],
    forbid_sql_engine: bool,
    http_features: &[&str],
) -> Vec<String> {
    let mut violations: Vec<String> = reached_with_features(members, root)
        .into_iter()
        .filter(|name| {
            forbidden.contains(&name.as_str())
                || (forbid_sql_engine && name.starts_with(SQL_ENGINE_PREFIX))
        })
        .map(|name| format!("{root} -> {name}"))
        .collect();
    if reached_with_features_excluding(members, root, http_features).contains(HTTP_CRATE) {
        violations.push(format!("{root} -> {HTTP_CRATE}"));
    }
    violations.sort();
    violations.dedup();
    violations
}

/// What the transform tool reaches that it must not: [`RUNNEL_TRANSFORM_CLI_FORBIDDEN`] under any feature
/// set, or [`HTTP_CRATE`] outside [`HTTP_ALLOWED_FEATURES`].
fn runnel_transform_cli_violations(members: &[Member]) -> Vec<String> {
    gated_dependency_violations(
        members,
        RUNNEL_TRANSFORM_CLI,
        RUNNEL_TRANSFORM_CLI_FORBIDDEN,
        false,
        RUNNEL_TRANSFORM_CLI_HTTP_FEATURES,
    )
}

/// What the enrichment tool reaches that it must not: [`RUNNEL_ENRICH_CLI_FORBIDDEN`] or a SQL engine
/// (`datafusion*`), under any feature set.
fn runnel_enrich_cli_violations(members: &[Member]) -> Vec<String> {
    let mut violations: Vec<String> = reached_with_features(members, RUNNEL_ENRICH_CLI)
        .into_iter()
        .filter(|name| {
            RUNNEL_ENRICH_CLI_FORBIDDEN.contains(&name.as_str())
                || name.starts_with(SQL_ENGINE_PREFIX)
        })
        .map(|name| format!("{RUNNEL_ENRICH_CLI} -> {name}"))
        .collect();
    violations.sort();
    violations
}

/// What the shared runtime reaches that it must not: [`RUNTIME_FORBIDDEN`] or `datafusion*` under
/// any feature set, or [`HTTP_CRATE`] outside [`HTTP_ALLOWED_FEATURES`].
fn runtime_violations(members: &[Member]) -> Vec<String> {
    gated_dependency_violations(
        members,
        RUNTIME,
        RUNTIME_FORBIDDEN,
        true,
        HTTP_ALLOWED_FEATURES,
    )
}

/// Lines of production code: everything except `#[cfg(test)] mod tests` blocks. An
/// out-of-line `mod tests;` removes only its declaration; an inline block is skipped
/// through its matching closing brace.
/// The crates `root` reaches through the normal, build and dev dependencies of the workspace members.
fn reached_through_every_dependency(members: &[Member], root: &str) -> BTreeSet<String> {
    let graph = transform_graph(members);
    let mut reached = BTreeSet::new();
    let mut pending = vec![root.to_owned()];
    while let Some(current) = pending.pop() {
        for dependency in graph.get(&current).into_iter().flatten() {
            if graph.contains_key(dependency) && reached.insert(dependency.clone()) {
                pending.push(dependency.clone());
            }
        }
    }
    reached
}

/// The edges by which the GCS destination reaches a crate of [`GCS_FORBIDDEN`], directly or through
/// a dependency, with the manifests' features all counted as on.
fn gcs_violations(members: &[Member]) -> Vec<String> {
    reached_through_every_dependency(members, GCS)
        .into_iter()
        .filter(|name| GCS_FORBIDDEN.contains(&name.as_str()))
        .map(|name| format!("{GCS} -> {name}"))
        .collect()
}

/// The `common/` crates (except [`COMMON_EXEMPT`]) that depend, in any section, on a crate under a
/// [`PROVIDER_AREAS`] directory.
fn common_violations(members: &[Member]) -> Vec<String> {
    let path_of = |name: &str| {
        members
            .iter()
            .find(|member| member.name == name)
            .map(|member| member.path.as_str())
    };
    let mut violations = Vec::new();
    for member in members.iter().filter(|member| {
        member.path.starts_with("common/") && !COMMON_EXEMPT.contains(&member.name.as_str())
    }) {
        for dependency in member.dependencies.union(&member.dev_dependencies) {
            if path_of(dependency)
                .is_some_and(|path| PROVIDER_AREAS.iter().any(|area| path.starts_with(area)))
            {
                violations.push(format!("{} -> {dependency}", member.name));
            }
        }
    }
    violations
}

fn non_test_lines(source: &str) -> usize {
    non_test_source(source).len()
}

/// The production lines of `source`, as counted by [`non_test_lines`].
fn non_test_source(source: &str) -> Vec<&str> {
    let lines: Vec<&str> = source.lines().collect();
    let mut kept = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let trimmed = lines[index].trim();
        let (attribute_line, item_start) = if let Some(rest) = test_cfg_rest(trimmed) {
            let rest = rest.trim_start();
            if rest.is_empty() {
                let mut next = index + 1;
                while next < lines.len() && lines[next].trim().is_empty() {
                    next += 1;
                }
                if next < lines.len() && lines[next].trim().starts_with("#[path = \"") {
                    next += 1;
                    while next < lines.len() && lines[next].trim().is_empty() {
                        next += 1;
                    }
                }
                (true, next)
            } else {
                (true, index)
            }
        } else {
            (false, index)
        };
        let item = if attribute_line && item_start < lines.len() {
            let raw = lines[item_start].trim_start();
            let raw = test_cfg_rest(raw).unwrap_or(raw).trim_start();
            let raw = raw.strip_prefix("pub ").unwrap_or(raw);
            raw.strip_prefix("mod ").and_then(|rest| {
                let identifier = rest
                    .find(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                    .unwrap_or(rest.len());
                (identifier > 0).then(|| rest[identifier..].trim_start().to_owned())
            })
        } else {
            None
        };
        match item {
            Some(rest) if rest.starts_with(';') => {
                index = item_start + 1;
            }
            Some(rest) if rest.starts_with('{') => {
                let mut depth: i64 = 0;
                let mut line = item_start;
                loop {
                    for character in lines[line].chars() {
                        match character {
                            '{' => depth += 1,
                            '}' => depth -= 1,
                            _ => {}
                        }
                    }
                    line += 1;
                    if depth <= 0 || line >= lines.len() {
                        break;
                    }
                }
                index = line;
            }
            _ => {
                kept.push(lines[index]);
                index += 1;
            }
        }
    }
    kept
}

/// The rest of `line` after a test-only `cfg` attribute: `cfg(test)`, or a conjunction that needs
/// `test` (`cfg(all(test, feature = ...))`), which is only compiled for tests too.
fn test_cfg_rest(line: &str) -> Option<&str> {
    if let Some(rest) = line.strip_prefix("#[cfg(test)]") {
        return Some(rest);
    }
    let rest = line.strip_prefix("#[cfg(all(test")?;
    rest.find(']').map(|end| &rest[end + 1..])
}

/// Explicit paths under `cfg(test)` are test-only source even when their names are descriptive.
fn declared_test_paths(parent: &Path, source: &str) -> Vec<PathBuf> {
    let lines = source.lines().map(str::trim).collect::<Vec<_>>();
    lines
        .windows(3)
        .filter_map(|declaration| {
            if declaration[0] != "#[cfg(test)]"
                || !declaration[2].starts_with("mod ")
                || !declaration[2].ends_with(';')
            {
                return None;
            }
            declaration[1]
                .strip_prefix("#[path = \"")
                .and_then(|path| path.strip_suffix("\"]"))
                .map(|path| parent.join(path))
        })
        .collect()
}

fn declared_test_files(files: &[PathBuf]) -> BTreeSet<PathBuf> {
    files
        .iter()
        .flat_map(|file| {
            declared_test_paths(file.parent().unwrap(), &fs::read_to_string(file).unwrap())
        })
        .collect()
}

fn source_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name != "target") {
                source_files(&path, found);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && path.file_name().is_some_and(|name| name != "tests.rs")
        {
            found.push(path);
        }
    }
}

#[test]
fn every_workspace_member_is_classified() {
    let members = members();
    let names: BTreeSet<_> = members.iter().map(|member| member.name.as_str()).collect();
    for required in std::iter::once(CORE)
        .chain(std::iter::once(RUNTIME))
        .chain(ADAPTERS.iter().copied())
        .chain(COMPOSITION_ROOTS.iter().copied())
        .chain(TOOLING.iter().copied())
        .chain(DESTINATION_RUNTIMES.iter().copied())
        .chain(TEST_SUPPORT.iter().copied())
        .chain(RUNNEL_TRANSFORM_ENGINES.iter().copied())
        .chain(RUNNEL_ENRICH_ENGINES.iter().copied())
    {
        assert!(
            names.contains(required),
            "{required} missing from the workspace graph"
        );
    }
    let unclassified: Vec<_> = names
        .iter()
        .filter(|name| {
            **name != CORE
                && **name != RUNTIME
                && !ADAPTERS.contains(name)
                && !COMPOSITION_ROOTS.contains(name)
                && !TOOLING.contains(name)
                && !DESTINATION_RUNTIMES.contains(name)
                && !TEST_SUPPORT.contains(name)
                && !RUNNEL_TRANSFORM_ENGINES.contains(name)
                && !RUNNEL_ENRICH_ENGINES.contains(name)
        })
        .collect();
    assert!(
        unclassified.is_empty(),
        "classify these workspace members as core, shared runtime, adapter, composition root, tool, test support, runnel-transform engine, or runnel-enrich engine: {unclassified:?}"
    );
    let groups: [(&str, &[&str]); 9] = [
        ("core", &[CORE]),
        ("shared runtime", &[RUNTIME]),
        ("adapter", ADAPTERS),
        ("composition root", COMPOSITION_ROOTS),
        ("tool", TOOLING),
        ("destination runtimes", DESTINATION_RUNTIMES),
        ("test support", TEST_SUPPORT),
        ("runnel-transform engine", RUNNEL_TRANSFORM_ENGINES),
        ("runnel-enrich engine", RUNNEL_ENRICH_ENGINES),
    ];
    let mut category_of = BTreeMap::new();
    for (category, group) in groups {
        for name in group {
            if let Some(previous) = category_of.insert(*name, category) {
                panic!("{name} is classified as both {previous} and {category}");
            }
        }
    }
    for (from, to, reason) in ALLOWED_EDGES {
        assert!(
            !reason.trim().is_empty(),
            "edge {from} -> {to} needs a reason"
        );
    }
    for (path, _, unit) in SIZE_ALLOWLIST {
        assert!(
            !unit.trim().is_empty(),
            "{path} needs the unit that splits it"
        );
    }
}

#[test]
fn the_gcs_destination_never_reaches_bigquery_pubsub_or_sheets() {
    let violations = gcs_violations(&members());
    assert!(
        violations.is_empty(),
        "a GCS-only build must not contain BigQuery, Pub/Sub or Sheets code: {violations:?}"
    );
}

#[test]
fn common_crates_never_depend_on_destinations_or_sources() {
    let violations = common_violations(&members());
    assert!(
        violations.is_empty(),
        "shared crates name no provider; only the shared runtime wires adapters: {violations:?}"
    );
}

#[test]
fn the_gcs_and_common_rules_bite_on_a_direct_a_transitive_and_a_dev_dependency() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let member =
        |name: &str, path: &str, body: &str| fixture_member_at(name, path, &manifest(name, body));
    let pubsub = member(
        "runnel-pubsub",
        "providers/gcp/pubsub",
        "[dependencies]\nserde = \"1\"\n",
    );
    let client = member(
        "runnel-gcs-client",
        "providers/gcp/gcs-client",
        "[dependencies]\nrunnel-pubsub = { path = \"../pubsub\" }\n",
    );
    let clean = member(
        GCS,
        "providers/gcp/gcs",
        "[dependencies]\nrunnel-gcs-client = { path = \"../gcs-client\" }\nserde = \"1\"\n",
    );
    assert!(gcs_violations(&[clean.clone(), pubsub.clone()]).is_empty());
    assert_eq!(
        gcs_violations(&[clean, client, pubsub.clone()]),
        vec!["runnel-gcs -> runnel-pubsub"],
        "a dependency of a dependency is reached"
    );
    let direct = member(
        GCS,
        "providers/gcp/gcs",
        "[dependencies]\nrunnel-bigquery = { path = \"../bigquery\", optional = true }\n",
    );
    let bigquery = member("runnel-bigquery", "providers/gcp/bigquery", "");
    assert_eq!(
        gcs_violations(&[direct, bigquery.clone()]),
        vec!["runnel-gcs -> runnel-bigquery"],
        "an optional dependency counts"
    );
    let dev = member(
        GCS,
        "providers/gcp/gcs",
        "[dev-dependencies]\nrunnel-sheets = { path = \"../../../adapters/sheets\" }\n",
    );
    let sheets = member("runnel-sheets", "adapters/sheets", "");
    assert_eq!(
        gcs_violations(&[dev, sheets.clone()]),
        vec!["runnel-gcs -> runnel-sheets"],
        "a dev-dependency counts"
    );

    let shared = member(
        "runnel-shared",
        "common/shared",
        "[dependencies]\nrunnel-gcs = { path = \"../../providers/gcp/gcs\" }\n\n[dev-dependencies]\nrunnel-sheets = { path = \"../../adapters/sheets\" }\n",
    );
    let gcs = member(GCS, "providers/gcp/gcs", "");
    assert_eq!(
        common_violations(&[shared, gcs.clone(), sheets.clone()]),
        vec![
            "runnel-shared -> runnel-gcs",
            "runnel-shared -> runnel-sheets"
        ]
    );
    let sibling = member(
        "runnel-pubsub",
        "providers/gcp/pubsub",
        "[dependencies]\nrunnel-gcp-auth = { path = \"../gcp-auth\" }\n",
    );
    let auth = member("runnel-gcp-auth", "providers/gcp/gcp-auth", "");
    assert!(common_violations(&[sibling, auth]).is_empty());
    let runtime = member(
        RUNTIME,
        "common/runtime",
        "[dependencies]\nrunnel-gcs = { path = \"../../providers/gcp/gcs\" }\n",
    );
    assert!(
        common_violations(&[runtime, gcs, bigquery]).is_empty(),
        "the shared runtime wires adapters"
    );
}

#[test]
fn core_never_depends_on_an_adapter_or_io_sdk() {
    let graph = graph(&members());
    let mut reached = BTreeSet::new();
    let mut pending = vec![CORE.to_owned()];
    while let Some(current) = pending.pop() {
        for dependency in graph.get(&current).into_iter().flatten() {
            if graph.contains_key(dependency) && reached.insert(dependency.clone()) {
                pending.push(dependency.clone());
            }
        }
    }
    let forbidden: Vec<_> = reached
        .iter()
        .filter(|name| {
            (ADAPTERS.contains(&name.as_str())
                || name.as_str() == RUNTIME
                || COMPOSITION_ROOTS.contains(&name.as_str())
                || TOOLING.contains(&name.as_str()))
                && !allowed_edge(CORE, name)
        })
        .collect();
    assert!(
        forbidden.is_empty(),
        "runnel-core reaches adapter, composition-root or tool crates: {forbidden:?}"
    );
    let sdks: Vec<_> = std::iter::once(CORE.to_owned())
        .chain(reached.iter().cloned())
        .flat_map(|name| {
            graph[&name]
                .iter()
                .filter(|dependency| is_io_sdk(dependency))
                .map(move |dependency| format!("{name} -> {dependency}"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        sdks.is_empty(),
        "runnel-core reaches IO/cloud SDKs: {sdks:?}"
    );
}

#[test]
fn adapters_depend_on_the_core_not_on_each_other() {
    let graph = graph(&members());
    let mut violations = Vec::new();
    for (name, dependencies) in &graph {
        for dependency in dependencies.iter().filter(|dep| graph.contains_key(*dep)) {
            let adapter_to_adapter =
                ADAPTERS.contains(&name.as_str()) && ADAPTERS.contains(&dependency.as_str());
            let core_to_member = name == CORE;
            let to_root_or_tool = COMPOSITION_ROOTS.contains(&dependency.as_str())
                || TOOLING.contains(&dependency.as_str())
                || ((name == CORE || ADAPTERS.contains(&name.as_str()))
                    && dependency.as_str() == RUNTIME);
            if (adapter_to_adapter || core_to_member || to_root_or_tool)
                && !allowed_edge(name, dependency)
            {
                violations.push(format!("{name} -> {dependency}"));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "unrecorded crate edges: {violations:?}"
    );
    for (from, to, reason) in ALLOWED_EDGES {
        assert!(
            graph.get(*from).is_some_and(|deps| deps.contains(*to)),
            "stale allowlisted edge {from} -> {to} ({reason}); remove it"
        );
    }
}

/// The adapter rule reads normal dependencies only, because a dev-dependency does not link into
/// the product. This pins the dev adapter-to-adapter edges separately, so a new one cannot appear
/// without a recorded reason.
#[test]
fn adapter_dev_dependencies_are_recorded_too() {
    let members = members();
    let mut edges = BTreeSet::new();
    for member in &members {
        if !ADAPTERS.contains(&member.name.as_str()) {
            continue;
        }
        for dependency in &member.dev_dependencies {
            if ADAPTERS.contains(&dependency.as_str()) {
                edges.insert((member.name.clone(), dependency.clone()));
            }
        }
    }
    let violations: Vec<String> = edges
        .iter()
        .filter(|(from, to)| {
            !ALLOWED_DEV_EDGES
                .iter()
                .any(|(allowed_from, allowed_to, _)| allowed_from == from && allowed_to == to)
        })
        .map(|(from, to)| format!("{from} -> {to}"))
        .collect();
    assert!(
        violations.is_empty(),
        "unrecorded adapter dev-dependencies: {violations:?}"
    );
    for (from, to, reason) in ALLOWED_DEV_EDGES {
        assert!(
            edges.contains(&((*from).to_owned(), (*to).to_owned())),
            "stale allowlisted dev edge {from} -> {to} ({reason}); remove it"
        );
    }
}

#[test]
fn core_and_adapters_never_depend_on_a_transform_and_transforms_depend_on_no_member() {
    let violations = transform_edge_violations(&transform_graph(&members()));
    assert!(
        violations.is_empty(),
        "transform crates are reached only from composition roots and depend on no workspace crate: {violations:?}"
    );
}

/// `runnel` and `runnel-ops` extract and load: they never depend on `runnel-transform`, `runnel-transform-cli` or a
/// DataFusion crate, under any feature set. The manifests list every optional dependency, so a
/// dependency behind a feature is counted too.
#[test]
fn the_extract_and_load_roots_never_reach_the_transform() {
    let violations = extract_load_violations(&members());
    assert!(
        violations.is_empty(),
        "runnel and runnel-ops never depend on runnel-transform, runnel-transform-cli or datafusion: {violations:?}"
    );
}

/// `runnel-transform-cli` never depends on the `runnel` package, and `runnel-runtime`
/// additionally never depends on `runnel-transform`, `runnel-transform-cli`, or `datafusion*`; either crate may pull
/// `runnel-http` only behind opt-in publication features (`events` for Pub/Sub, `iceberg` for
/// Iceberg REST/BigLake).
#[test]
fn runnel_transform_cli_and_runtime_stay_off_forbidden_crates_and_gate_http_behind_publication_features()
 {
    let members = members();
    let transform_violations = runnel_transform_cli_violations(&members);
    assert!(
        transform_violations.is_empty(),
        "runnel-transform-cli must never depend on runnel, and must gate runnel-http behind events/iceberg: {transform_violations:?}"
    );
    let shared_violations = runtime_violations(&members);
    assert!(
        shared_violations.is_empty(),
        "runnel-runtime must never depend on runnel, runnel-transform, runnel-transform-cli, or datafusion*, and must gate runnel-http behind events/iceberg: {shared_violations:?}"
    );
}

/// `runnel-transform` (the library) is a transform crate with no `runnel-*` dependency of any kind, and
/// `runnel-transform-cli` is the one composition root that depends on it.
#[test]
fn transform_is_a_library_with_no_runnel_dependency_and_runnel_transform_cli_is_its_root() {
    let members = members();
    let member = |name: &str| {
        members
            .iter()
            .find(|member| member.name == name)
            .unwrap_or_else(|| panic!("{name} is a workspace member"))
    };
    let transform = member("runnel-transform");
    assert!(
        RUNNEL_TRANSFORM_ENGINES.contains(&transform.name.as_str()),
        "runnel-transform is classified as a transform crate"
    );
    let runnel_dependencies: Vec<&String> = transform
        .dependencies
        .iter()
        .chain(&transform.dev_dependencies)
        .filter(|dependency| {
            dependency.starts_with("runnel") || dependency.starts_with("runnel-transform")
        })
        .collect();
    assert!(
        runnel_dependencies.is_empty(),
        "runnel-transform has no runnel-* dependency: {runnel_dependencies:?}"
    );
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let workspace_dependencies: Vec<&String> = transform
        .dependencies
        .iter()
        .chain(&transform.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .collect();
    assert!(
        workspace_dependencies.is_empty(),
        "runnel-transform depends on no workspace crate: {workspace_dependencies:?}"
    );
    let root = member(RUNNEL_TRANSFORM_CLI);
    assert!(
        COMPOSITION_ROOTS.contains(&RUNNEL_TRANSFORM_CLI),
        "runnel-transform-cli is a composition root"
    );
    assert!(
        root.dependencies.contains("runnel-transform"),
        "runnel-transform-cli depends on runnel-transform"
    );
    let dependents: Vec<&str> = members
        .iter()
        .filter(|member| member.dependencies.contains("runnel-transform"))
        .map(|member| member.name.as_str())
        .collect();
    assert_eq!(
        dependents,
        [RUNNEL_TRANSFORM_CLI],
        "only runnel-transform-cli depends on runnel-transform"
    );
}

/// `runnel-enrich-engine` (the library `runnel-enrich`) is an enrichment engine with no workspace dependency of any
/// kind, and `runnel-enrich-cli` is the one composition root that depends on it. Nothing else depends on an
/// Runnel Enrich crate.
#[test]
fn runnel_enrich_engine_is_a_library_with_no_workspace_dependency_and_runnel_enrich_cli_is_its_root()
 {
    let members = members();
    let member = |name: &str| {
        members
            .iter()
            .find(|member| member.name == name)
            .unwrap_or_else(|| panic!("{name} is a workspace member"))
    };
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let engine = member("runnel-enrich-engine");
    let workspace_dependencies: Vec<&String> = engine
        .dependencies
        .iter()
        .chain(&engine.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .collect();
    assert!(
        workspace_dependencies.is_empty(),
        "runnel-enrich-engine depends on no workspace crate: {workspace_dependencies:?}"
    );
    assert!(
        COMPOSITION_ROOTS.contains(&RUNNEL_ENRICH_CLI),
        "runnel-enrich-cli is a composition root"
    );
    assert!(
        member(RUNNEL_ENRICH_CLI)
            .dependencies
            .contains("runnel-enrich-engine"),
        "runnel-enrich-cli depends on runnel-enrich-engine"
    );
    let dependents: Vec<&str> = members
        .iter()
        .filter(|member| {
            member.dependencies.contains("runnel-enrich-engine")
                || member.dev_dependencies.contains("runnel-enrich-engine")
        })
        .map(|member| member.name.as_str())
        .collect();
    assert_eq!(
        dependents,
        [RUNNEL_ENRICH_CLI],
        "only runnel-enrich-cli depends on runnel-enrich-engine"
    );
    let on_cli: Vec<&str> = members
        .iter()
        .filter(|member| {
            member.dependencies.contains(RUNNEL_ENRICH_CLI)
                || member.dev_dependencies.contains(RUNNEL_ENRICH_CLI)
        })
        .map(|member| member.name.as_str())
        .collect();
    assert!(
        on_cli.is_empty(),
        "nothing depends on runnel-enrich-cli: {on_cli:?}"
    );
}

/// `runnel-enrich-cli` never reaches the extract-and-load tools, the transform tool or a
/// SQL engine, under any feature set, and its workspace dependencies are the recorded list. The edge
/// to `runnel-core` is the exception that a later change removes.
#[test]
fn runnel_enrich_cli_stays_off_the_other_products_and_depends_only_on_the_recorded_crates() {
    let members = members();
    let violations = runnel_enrich_cli_violations(&members);
    assert!(
        violations.is_empty(),
        "runnel-enrich-cli never depends on runnel, runnel-ops, runnel-transform, runnel-transform-cli or datafusion: {violations:?}"
    );
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let cli = members
        .iter()
        .find(|member| member.name == RUNNEL_ENRICH_CLI)
        .expect("runnel-enrich-cli is a workspace member");
    let unexpected: Vec<&String> = cli
        .dependencies
        .iter()
        .chain(&cli.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .filter(|dependency| !RUNNEL_ENRICH_CLI_ALLOWED.contains(&dependency.as_str()))
        .collect();
    assert!(
        unexpected.is_empty(),
        "record a workspace dependency of runnel-enrich-cli in RUNNEL_ENRICH_CLI_ALLOWED with its reason: {unexpected:?}"
    );
    assert!(
        cli.dependencies.contains(CORE),
        "the edge to runnel-core is the recorded exception until the core split; remove the exception when it goes"
    );
}

/// The MCP server links the core and the shared runtime and enables only telemetry.
/// No workspace crate links the server.
#[test]
fn the_mcp_server_depends_only_on_the_core_and_the_runtime_and_nothing_depends_on_it() {
    let members = members();
    let workspace_names: BTreeSet<&str> =
        members.iter().map(|member| member.name.as_str()).collect();
    let server = members
        .iter()
        .find(|member| member.name == MCP_SERVER)
        .expect("runnel-mcp is a workspace member");
    let unexpected: Vec<&String> = server
        .dependencies
        .iter()
        .chain(&server.dev_dependencies)
        .filter(|dependency| workspace_names.contains(dependency.as_str()))
        .filter(|dependency| !MCP_SERVER_ALLOWED.contains(&dependency.as_str()))
        .collect();
    assert!(
        unexpected.is_empty(),
        "runnel-mcp runs the runnel executable and links no other workspace crate: {unexpected:?}"
    );
    let features = feature_table(&server.manifest);
    assert_eq!(features.len(), 3);
    assert_eq!(features["default"], ["otel-otlp"]);
    assert_eq!(features["otel"], ["runnel-runtime/otel"]);
    assert_eq!(features["otel-otlp"], ["otel", "runnel-runtime/otel-otlp"]);
    assert!(
        server
            .manifest
            .lines()
            .any(|line| line.starts_with("runnel-runtime =")
                && line.contains("default-features = false")),
        "runnel-mcp chooses its runtime features explicitly"
    );
    let dependents: Vec<&str> = members
        .iter()
        .filter(|member| {
            member.dependencies.contains(MCP_SERVER) || member.dev_dependencies.contains(MCP_SERVER)
        })
        .map(|member| member.name.as_str())
        .collect();
    assert!(
        dependents.is_empty(),
        "no workspace crate depends on runnel-mcp: {dependents:?}"
    );
}

fn fixture_member(name: &str, manifest: &str) -> Member {
    fixture_member_at(name, "", manifest)
}

fn fixture_member_at(name: &str, path: &str, manifest: &str) -> Member {
    Member {
        name: name.to_owned(),
        path: path.to_owned(),
        dir: PathBuf::new(),
        dependencies: crate_dependencies(manifest).1,
        dev_dependencies: crate_dev_dependencies(manifest),
        manifest: manifest.to_owned(),
    }
}

#[test]
fn extract_and_load_rule_bites_on_a_direct_a_transitive_and_a_gated_dependency() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let leaf = fixture_member(
        "runnel-cloud",
        &manifest(
            "runnel-cloud",
            "[dependencies]\nrunnel-transform = { path = \"../runnel-transform\" }\n",
        ),
    );
    let clean = fixture_member(
        "runnel",
        &manifest("runnel", "[dependencies]\nserde = \"1\"\n"),
    );
    assert!(extract_load_violations(&[clean]).is_empty());
    let direct = fixture_member(
        "runnel",
        &manifest(
            "runnel",
            "[dependencies]\nrunnel-transform = { path = \"../runnel-transform\", optional = true }\n\n[features]\ntransform = [\"dep:runnel-transform\"]\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[direct]),
        vec!["runnel -> runnel-transform"]
    );
    let transitive = fixture_member(
        "runnel-ops",
        &manifest(
            "runnel-ops",
            "[dependencies]\nrunnel-cloud = { path = \"../runnel-cloud\" }\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[transitive, leaf]),
        vec!["runnel-ops -> runnel-transform"],
        "a dependency of a dependency is reached"
    );
    let engine = fixture_member(
        "runnel",
        &manifest(
            "runnel",
            "[dev-dependencies]\ndatafusion = \"52\"\nrunnel-transform-cli = { path = \"../runnel-transform-cli\" }\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[engine]),
        vec!["runnel -> datafusion", "runnel -> runnel-transform-cli"],
        "a dev-dependency counts, and so do the engine and the tool"
    );
}

#[test]
fn enrich_rules_bite_on_a_forbidden_a_transitive_and_an_engine_edge() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let clean = fixture_member(
        "runnel-enrich-cli",
        &manifest(
            "runnel-enrich-cli",
            "[dependencies]\nrunnel-enrich-engine = { path = \"../engine\" }\nrunnel-core = { path = \"../core\" }\n",
        ),
    );
    assert!(runnel_enrich_cli_violations(&[clean]).is_empty());
    let direct = fixture_member(
        "runnel-enrich-cli",
        &manifest(
            "runnel-enrich-cli",
            "[dependencies]\nrunnel = { path = \"../runnel\" }\nrunnel-transform = { path = \"../runnel-transform\" }\ndatafusion = \"52\"\n",
        ),
    );
    assert_eq!(
        runnel_enrich_cli_violations(&[direct]),
        vec![
            "runnel-enrich-cli -> datafusion",
            "runnel-enrich-cli -> runnel",
            "runnel-enrich-cli -> runnel-transform"
        ]
    );
    let leaf = fixture_member(
        "runnel-cloud",
        &manifest(
            "runnel-cloud",
            "[dependencies]\nrunnel-transform-cli = { path = \"../runnel-transform-cli\" }\n",
        ),
    );
    let transitive = fixture_member(
        "runnel-enrich-cli",
        &manifest(
            "runnel-enrich-cli",
            "[dependencies]\nrunnel-cloud = { path = \"../runnel-cloud\" }\n",
        ),
    );
    assert_eq!(
        runnel_enrich_cli_violations(&[transitive, leaf]),
        vec!["runnel-enrich-cli -> runnel-transform-cli"],
        "a dependency of a dependency is reached"
    );
    // The extract-and-load roots never reach a Runnel Enrich crate.
    let reaches_enrich = fixture_member(
        "runnel",
        &manifest(
            "runnel",
            "[dependencies]\nrunnel-enrich-engine = { path = \"../runnel-enrich\" }\n",
        ),
    );
    assert_eq!(
        extract_load_violations(&[reaches_enrich]),
        vec!["runnel -> runnel-enrich-engine"]
    );
    // An engine may not depend on a workspace crate, and core may not depend on an engine.
    let graph: BTreeMap<String, BTreeSet<String>> = [
        (CORE.to_owned(), ["runnel-enrich-engine".to_owned()].into()),
        ("runnel-enrich-engine".to_owned(), [CORE.to_owned()].into()),
    ]
    .into();
    assert_eq!(
        transform_edge_violations(&graph),
        vec![
            "runnel-core -> runnel-enrich-engine",
            "runnel-enrich-engine -> runnel-core"
        ]
    );
}

#[test]
fn runnel_transform_cli_rule_follows_features_and_default_features() {
    let manifest = |name: &str, body: &str| format!("[package]\nname = \"{name}\"\n\n{body}");
    let gcp = fixture_member(
        "runnel-cloud",
        &manifest(
            "runnel-cloud",
            "[features]\ndefault = [\"bigquery\"]\nbigquery = [\"dep:runnel-http\"]\npubsub = [\"dep:runnel-http\"]\nbiglake = [\"dep:runnel-iceberg\", \"runnel-iceberg/rest\"]\n\n[dependencies]\nrunnel-http = { path = \"../runnel-http\", optional = true }\nrunnel-iceberg = { path = \"../runnel-iceberg\", optional = true }\n",
        ),
    );
    let iceberg = fixture_member(
        "runnel-iceberg",
        &manifest(
            "runnel-iceberg",
            "[features]\ndefault = []\nrest = [\"dep:runnel-http\"]\n\n[dependencies]\nrunnel-http = { path = \"../runnel-http\", optional = true }\n",
        ),
    );
    let http = fixture_member(
        "runnel-http",
        &manifest("runnel-http", "[dependencies]\nurl = \"2\"\n"),
    );
    let cli = |dependency: &str| {
        fixture_member(
            "runnel-transform-cli",
            &manifest(
                "runnel-transform-cli",
                &format!("[dependencies]\nrunnel-cloud = {dependency}\n"),
            ),
        )
    };
    let check = |dependency: &str| {
        runnel_transform_cli_violations(&[
            cli(dependency),
            gcp.clone(),
            iceberg.clone(),
            http.clone(),
        ])
    };
    assert!(
        check("{ path = \"../runnel-cloud\", default-features = false }").is_empty(),
        "default features off and none named: no HTTP stack"
    );
    for (case, dependency) in [
        ("the default features", "{ path = \"../runnel-cloud\" }"),
        (
            "a feature that enables it",
            "{ path = \"../runnel-cloud\", default-features = false, features = [\"pubsub\"] }",
        ),
        (
            "a feature that enables a feature of a dependency",
            "{ path = \"../runnel-cloud\", default-features = false, features = [\"biglake\"] }",
        ),
    ] {
        assert_eq!(
            check(dependency),
            vec!["runnel-transform-cli -> runnel-http"],
            "{case} must be reported"
        );
    }
    let direct = fixture_member(
        "runnel-transform-cli",
        &manifest(
            "runnel-transform-cli",
            "[dev-dependencies]\nrunnel = { path = \"../runnel-cli\" }\n",
        ),
    );
    assert_eq!(
        runnel_transform_cli_violations(&[direct]),
        vec!["runnel-transform-cli -> runnel"]
    );
    let gated_ok = fixture_member(
        "runnel-transform-cli",
        &manifest(
            "runnel-transform-cli",
            "[features]\ndefault = []\nevents = [\"runnel-cloud/pubsub\"]\niceberg = [\"runnel-cloud/biglake\"]\n\n[dependencies]\nrunnel-cloud = { path = \"../runnel-cloud\", default-features = false }\n",
        ),
    );
    assert!(
        runnel_transform_cli_violations(&[gated_ok, gcp.clone(), iceberg.clone(), http.clone()])
            .is_empty(),
        "runnel-http is allowed behind events or iceberg"
    );
    let leaked_feature = fixture_member(
        "runnel-transform-cli",
        &manifest(
            "runnel-transform-cli",
            "[features]\ndefault = []\nextra = [\"runnel-cloud/pubsub\"]\n\n[dependencies]\nrunnel-cloud = { path = \"../runnel-cloud\", default-features = false }\n",
        ),
    );
    assert_eq!(
        runnel_transform_cli_violations(&[
            leaked_feature,
            gcp.clone(),
            iceberg.clone(),
            http.clone()
        ]),
        vec!["runnel-transform-cli -> runnel-http"],
        "runnel-http must not be pulled outside events/iceberg"
    );
    let enrich_behind_events = fixture_member(
        "runnel-transform-cli",
        &manifest(
            "runnel-transform-cli",
            "[features]\ndefault = []\nevents = [\"dep:runnel-enrich-engine\"]\n\n[dependencies]\nrunnel-enrich-engine = { path = \"../runnel-enrich-engine\", optional = true }\n",
        ),
    );
    assert_eq!(
        runnel_transform_cli_violations(&[enrich_behind_events]),
        vec!["runnel-transform-cli -> runnel-enrich-engine"],
        "forbidden crates cannot hide behind events"
    );
    let bad_runtime = fixture_member(
        "runnel-runtime",
        &manifest(
            "runnel-runtime",
            "[features]\ndefault = []\nevents = [\"runnel-cloud/pubsub\"]\n\n[dependencies]\nrunnel-cloud = { path = \"../runnel-cloud\" }\nrunnel-transform = { path = \"../runnel-transform\", optional = true }\ndatafusion = \"52\"\nrunnel-ops = { path = \"../runnel-ops\" }\n",
        ),
    );
    assert_eq!(
        runtime_violations(&[bad_runtime, gcp, iceberg, http]),
        vec![
            "runnel-runtime -> datafusion",
            "runnel-runtime -> runnel-http",
            "runnel-runtime -> runnel-ops",
            "runnel-runtime -> runnel-transform",
        ]
    );
}

#[test]
fn transform_edge_rule_reports_each_forbidden_edge_and_allows_the_composition_root() {
    let set = |names: &[&str]| {
        names
            .iter()
            .map(|name| name.to_string())
            .collect::<BTreeSet<String>>()
    };
    let graph = BTreeMap::from([
        (CORE.to_owned(), set(&["runnel-transform"])),
        ("runnel-http".to_owned(), set(&["runnel-transform"])),
        ("runnel".to_owned(), set(&["runnel-transform"])),
        (
            "runnel-transform".to_owned(),
            set(&["arrow", "runnel-core"]),
        ),
    ]);
    assert_eq!(
        transform_edge_violations(&graph),
        vec![
            "runnel-core -> runnel-transform",
            "runnel-http -> runnel-transform",
            "runnel-transform -> runnel-core",
        ],
        "core and adapters may not depend on a transform, a transform may not depend on a workspace crate, and a composition root may"
    );
}

#[test]
fn transform_edge_rule_counts_dev_dependencies() {
    // A dev-dependency builds with the crate's tests, so core or a transform may not reach the other through one.
    let core = "[package]\nname = \"runnel-core\"\n\n[dev-dependencies]\nrunnel-transform = { path = \"../runnel-transform\" }\n";
    let transform = "[package]\nname = \"runnel-transform\"\n\n[dev-dependencies.runnel-core]\npath = \"../runnel-core\"\n";
    let (core_name, core_dependencies) = crate_dependencies(core);
    let (transform_name, transform_dependencies) = crate_dependencies(transform);
    let fixture = |name: String, dependencies: BTreeSet<String>| Member {
        name,
        path: String::new(),
        dir: PathBuf::new(),
        dependencies,
        dev_dependencies: BTreeSet::new(),
        manifest: String::new(),
    };
    let members = [
        Member {
            dev_dependencies: crate_dev_dependencies(core),
            ..fixture(core_name, core_dependencies)
        },
        Member {
            dev_dependencies: crate_dev_dependencies(transform),
            ..fixture(transform_name, transform_dependencies)
        },
    ];
    assert_eq!(
        transform_edge_violations(&transform_graph(&members)),
        vec![
            "runnel-core -> runnel-transform",
            "runnel-transform -> runnel-core"
        ],
        "a dev-dependency is a dependency for the transform rules"
    );
}

#[test]
fn source_files_stay_within_one_concern() {
    let root = workspace_root();
    let mut files = Vec::new();
    for member in members() {
        for dir in ["src", "benches", "examples"] {
            let path = member.dir.join(dir);
            if path.is_dir() {
                source_files(&path, &mut files);
            }
        }
    }
    let declared_tests = declared_test_files(&files);
    let allowlist: BTreeMap<_, _> = SIZE_ALLOWLIST
        .iter()
        .map(|(path, lines, unit)| (*path, (*lines, *unit)))
        .collect();
    let mut violations = Vec::new();
    let mut seen = BTreeSet::new();
    for file in files {
        if declared_tests.contains(&file) {
            continue;
        }
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let lines = non_test_lines(&fs::read_to_string(&file).unwrap());
        match allowlist.get(relative.as_str()) {
            Some((recorded, unit)) => {
                seen.insert(relative.clone());
                if lines <= MAX_NON_TEST_LINES {
                    violations.push(format!(
                        "{relative}: now {lines} non-test lines; remove its allowlist entry"
                    ));
                } else if lines != *recorded {
                    violations.push(format!(
                        "{relative}: {lines} non-test lines but {recorded} recorded ({unit} splits it); \
                         shrink the entry if it shrank, split the file if it grew"
                    ));
                }
            }
            None if lines > MAX_NON_TEST_LINES => violations.push(format!(
                "{relative}: {lines} non-test lines exceeds {MAX_NON_TEST_LINES}; split it by concern"
            )),
            None => {}
        }
    }
    for path in allowlist.keys() {
        if !seen.contains(*path) {
            violations.push(format!("{path}: allowlisted but missing; remove its entry"));
        }
    }
    assert!(
        violations.is_empty(),
        "file size guard:\n{}",
        violations.join("\n")
    );
}

#[test]
fn line_counting_and_manifest_parsing_handle_supported_forms() {
    assert_eq!(non_test_lines("fn a() {}\nfn b() {}\n"), 2);
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn t() {}\n}\nfn after() {}\n"
        ),
        2,
        "an inline test module is skipped through its closing brace"
    );
    assert_eq!(
        non_test_lines("fn a() {}\n#[cfg(test)]\nmod tests;\nfn b() {}\nfn c() {}\n"),
        3,
        "an out-of-line `mod tests;` removes only its declaration"
    );
    assert_eq!(
        non_test_lines("fn a() {}\n#[cfg(test)] mod tests {\n    fn t() {}\n}\nfn b() {}\n"),
        2,
        "a one-line cfg(test) test module is recognised"
    );
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(all(test, feature = \"gcs\"))]\nmod tests {\n    fn t() {}\n}\nfn b() {}\n"
        ),
        2,
        "a test module gated on test and a feature is recognised"
    );
    assert_eq!(
        non_test_lines("fn a() {}\n#[cfg(test)]\nfn helper() {}\nfn b() {}\n"),
        4,
        "a cfg(test) item that is not the test module is counted"
    );
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(test)]\nmod protocol_write_tests {\n    fn t() {}\n}\nfn b() {}\n"
        ),
        2,
        "named test modules do not count as production orchestration"
    );
    assert_eq!(
        non_test_lines(
            "fn a() {}\n#[cfg(test)]\n#[path = \"feature_tests.rs\"]\nmod feature_tests;\nfn b() {}\n"
        ),
        2,
        "explicitly pathed test declarations do not count as production"
    );
    assert_eq!(
        declared_test_paths(
            Path::new("src"),
            "#[cfg(test)]\n#[path = \"feature_tests.rs\"]\nmod feature_tests;\n#[path = \"production.rs\"]\nmod production;\n"
        ),
        [PathBuf::from("src/feature_tests.rs")],
        "only an explicitly cfg(test) path is test-only"
    );
    let (name, deps) = crate_dependencies(
        "[package]\nname = \"demo\" # comment\n\n[dependencies]\nfoo = \"1\"\nbar.workspace = true\ngcp = { package = \"runnel-cloud\", path = \"x\" }\n\n[dependencies.runnel-http]\npath = \"y\"\n\n[target.'cfg(unix)'.dependencies]\nunixy = \"1\"\n\n[build-dependencies]\nbuildy = \"1\"\n\n[dev-dependencies]\nbaz = \"1\"\n",
    );
    assert_eq!(name, "demo");
    assert_eq!(
        deps,
        BTreeSet::from([
            "bar".to_owned(),
            "buildy".to_owned(),
            "foo".to_owned(),
            "runnel-cloud".to_owned(),
            "runnel-http".to_owned(),
            "unixy".to_owned(),
        ])
    );
    assert_eq!(
        workspace_member_paths("[workspace]\nmembers = [\n  \"a\",\n  \"b/c\",\n]\n"),
        vec!["a".to_owned(), "b/c".to_owned()]
    );
    assert!(is_io_sdk("tokio") && is_io_sdk("google-cloud-storage") && is_io_sdk("aws-sdk-s3"));
    assert!(!is_io_sdk("arrowhead") && !is_io_sdk("serde_json"));
}

fn all_rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            all_rust_files(&path, found);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            found.push(path);
        }
    }
}

#[test]
fn core_source_never_names_a_destination_provider() {
    let root = workspace_root();
    let mut files = Vec::new();
    all_rust_files(&root.join("runnel/core/src"), &mut files);
    assert!(!files.is_empty(), "core sources not found");
    let mut violations = Vec::new();
    let mut measured = BTreeMap::new();
    for file in files {
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        for (number, line) in fs::read_to_string(&file).unwrap().lines().enumerate() {
            // The layout reserves these logical record families for every backend.
            if relative == "runnel/core/src/commit/hidden_area.rs"
                && matches!(line.trim(), "\"bigquery-commits\"," | "\"duckdb-commits\",")
            {
                continue;
            }
            let scrubbed = line.to_ascii_lowercase();
            if DESTINATION_PROVIDER_NAMES
                .iter()
                .any(|name| scrubbed.contains(name))
            {
                *measured.entry(relative.clone()).or_insert(0) += 1;
                violations.push(format!("{relative}:{}: {}", number + 1, line.trim()));
            }
        }
    }
    let recorded = ratchet_records(std::iter::empty());
    let problems = ratchet_problems(&measured, &recorded);
    assert!(
        problems.is_empty(),
        "runnel-core names a destination provider; register it through the destination contract instead:\n{}\n{}",
        problems.join("\n"),
        violations.join("\n")
    );
}

#[test]
fn cli_source_never_orchestrates_runs() {
    let root = workspace_root();
    let mut files = Vec::new();
    source_files(&root.join("runnel/cli/src"), &mut files);
    source_files(&root.join("common/runtime/src"), &mut files);
    assert!(!files.is_empty(), "CLI sources not found");
    let declared_tests = declared_test_files(&files);
    let mut measured: BTreeMap<String, usize> = BTreeMap::new();
    for file in files {
        if declared_tests.contains(&file) {
            continue;
        }
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let source = fs::read_to_string(&file).unwrap();
        for line in non_test_source(&source) {
            for name in CLI_FORBIDDEN_ORCHESTRATION {
                if line.contains(name) {
                    *measured.entry(format!("{relative} ({name})")).or_insert(0) += 1;
                }
            }
        }
    }
    assert_ratchet(
        "the CLI orchestrates runs itself; call the core or adapter run entry point instead, or record the exception in KNOWN_EXCEPTIONS",
        &measured,
        &ratchet_records(recorded_exceptions(CLI_ORCHESTRATION_RULE).into_iter()),
    );
}

/// Retry release is restricted to DuckDB, which owns its own staging, SQL Server, whose run key
/// and receipt decide on the next attempt whether a lost commit landed (its staging is session-local,
/// so the next attempt extracts again under the same run), and resumable
/// maintenance, whose confirmed outputs remain protected by the continuation registry and GC.
/// Unconfirmed maintenance output may be collected and is rewritten on retry.
#[test]
fn retry_release_is_limited_to_protected_staging_owners() {
    let root = workspace_root();
    let mut files = Vec::new();
    for area in [
        "runnel",
        "transform",
        "common",
        "sources",
        "destinations",
        "adapters",
        "providers",
    ] {
        source_files(&root.join(area), &mut files);
    }
    let declared_tests = declared_test_files(&files);
    let callers = files
        .iter()
        .filter(|file| {
            if declared_tests.contains(*file) {
                return false;
            }
            let relative = file
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            !relative.contains("/tests")
                && !relative.ends_with("tests.rs")
                && relative != "runnel/core/src/commit/recovery.rs"
                && relative != "runnel/core/src/commit.rs"
                && non_test_source(&fs::read_to_string(file).unwrap())
                    .iter()
                    .any(|line| line.contains("release_run_for_retry"))
        })
        .map(|file| {
            file.strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        callers,
        BTreeSet::from([
            "runnel/core/src/commit/repartition/resumable.rs".to_owned(),
            "adapters/duckdb/src/run.rs".to_owned(),
            "adapters/mssql/src/run.rs".to_owned(),
        ])
    );
}

/// Production planning, registry lookup and commit projection select registered
/// capabilities. One default stays: the destination type of a plan from the low-level compiler.
#[test]
fn object_storage_runtime_has_no_provider_selection_or_transport_encoding() {
    let root = workspace_root();
    let mut files = Vec::new();
    all_rust_files(&root.join("runnel/core/src"), &mut files);
    // An explicitly pathed cfg(test) module may have a descriptive filename.
    // Its parent declaration, rather than a filename guess, establishes that it is test code.
    let declared_test_files = declared_test_files(&files);
    let mut measured = BTreeMap::new();
    let mut serialized_defaults = 0;
    for file in files {
        if declared_test_files.contains(&file) {
            continue;
        }
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if relative.contains("/tests/") || relative.ends_with("/tests.rs") {
            continue;
        }
        let source = fs::read_to_string(&file).unwrap();
        for line in non_test_source(&source) {
            if relative == "runnel/core/src/commit/pointer.rs" && line.trim() == "\"gcs\".into()" {
                serialized_defaults += 1;
                continue;
            }
            for forbidden in [
                "\"gcs\"",
                "\"duckdb\"",
                "\"bigquery\"",
                "\"gs://",
                "BUILT_IN_DESTINATION",
                "has_no_gcs_bucket",
                "gcs_bucket::",
            ] {
                if line.contains(forbidden) {
                    *measured
                        .entry(format!("{relative} ({forbidden})"))
                        .or_insert(0) += 1;
                }
            }
        }
    }
    assert_eq!(
        serialized_defaults, 1,
        "keep the low-level compiler's destination default explicit"
    );
    assert_ratchet(
        "select storage through adapter contracts; preserve provider encodings in adapters",
        &measured,
        &ratchet_records(std::iter::once((
            "runnel/core/src/transform/stage.rs (\"gcs\")".to_owned(),
            1,
            "follow-up: a destination flag for stages replaces the list of types",
        ))),
    );
}

/// Module declarations of `source`: (name, `#[path]` value, under a test `cfg`).
fn module_declarations(source: &str) -> Vec<(String, Option<String>, bool)> {
    let lines: Vec<&str> = source.lines().map(str::trim).collect();
    let mut found = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let declaration = line
            .strip_prefix("mod ")
            .or_else(|| line.strip_prefix("pub mod "))
            .or_else(|| line.strip_prefix("pub(crate) mod "));
        let Some(name) = declaration.and_then(|rest| rest.strip_suffix(';')) else {
            continue;
        };
        let (mut path, mut gated) = (None, false);
        for attribute in lines[..index]
            .iter()
            .rev()
            .take_while(|line| line.starts_with("#["))
        {
            if let Some(value) = attribute
                .strip_prefix("#[path = \"")
                .and_then(|value| value.strip_suffix("\"]"))
            {
                path = Some(value.to_owned());
            }
            gated |= test_cfg_rest(attribute).is_some();
        }
        found.push((name.trim().to_owned(), path, gated));
    }
    found
}

/// The file that `mod name;` declared in `declaring` loads: its `#[path]`, or `name.rs` /
/// `name/mod.rs` beside the declaring module.
fn module_file(declaring: &Path, name: &str, path: Option<&str>) -> Option<PathBuf> {
    let parent = declaring.parent()?;
    if let Some(path) = path {
        return Some(parent.join(path)).filter(|target| target.is_file());
    }
    let stem = declaring.file_stem()?.to_str()?;
    let base = match stem {
        "mod" | "lib" | "main" => parent.to_path_buf(),
        _ => parent.join(stem),
    };
    [
        base.join(format!("{name}.rs")),
        base.join(name).join("mod.rs"),
    ]
    .into_iter()
    .find(|candidate| candidate.is_file())
}

/// Files that compile only for tests: a module declared under a test `cfg`, and every module
/// declared inside such a file. Unlike [`declared_test_files`], which only follows `#[path]`,
/// this resolves `#[cfg(test)] mod name;` to its file, so new scans skip test modules.
fn test_only_files(files: &[PathBuf]) -> BTreeSet<PathBuf> {
    let mut test_only = BTreeSet::new();
    let mut queue: Vec<(PathBuf, bool)> = files.iter().map(|file| (file.clone(), false)).collect();
    while let Some((file, inherited)) = queue.pop() {
        let source = fs::read_to_string(&file).unwrap();
        for (name, path, gated) in module_declarations(&source) {
            if !(inherited || gated) {
                continue;
            }
            if let Some(target) = module_file(&file, &name, path.as_deref())
                && test_only.insert(target.clone())
            {
                queue.push((target, true));
            }
        }
    }
    test_only
}

fn relative_path(root: &Path, file: &Path) -> String {
    file.strip_prefix(root)
        .unwrap()
        .to_string_lossy()
        .replace('\\', "/")
}

/// Source files of every workspace member.
fn src_files_of_members(_root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for member in members() {
        let src = member.dir.join("src");
        if src.is_dir() {
            source_files(&src, &mut files);
        }
    }
    files
}

/// Hits from `scan` over the non-test lines of `files`, counted per `"{file} ({hit})"`.
/// Test-only files ([`test_only_files`]), `tests/` directories and `tests.rs` are skipped.
fn count_hits(
    root: &Path,
    files: &[PathBuf],
    scan: fn(&str) -> Vec<&'static str>,
) -> BTreeMap<String, usize> {
    let declared_tests = test_only_files(files);
    let mut counts = BTreeMap::new();
    for file in files {
        let relative = relative_path(root, file);
        if declared_tests.contains(file)
            || relative.contains("/tests/")
            || relative.ends_with("/tests.rs")
        {
            continue;
        }
        for line in non_test_source(&fs::read_to_string(file).unwrap()) {
            for hit in scan(line) {
                *counts.entry(format!("{relative} ({hit})")).or_insert(0) += 1;
            }
        }
    }
    counts
}

fn ratchet_records<'a>(
    entries: impl Iterator<Item = (String, usize, &'a str)>,
) -> BTreeMap<String, (usize, &'a str)> {
    entries
        .map(|(key, count, unit)| (key, (count, unit)))
        .collect()
}

/// Disagreements between measured counts and a ratchet: an unrecorded count, a count that
/// changed (raise or lower the entry), and a recorded entry that no longer matches.
fn ratchet_problems(
    measured: &BTreeMap<String, usize>,
    recorded: &BTreeMap<String, (usize, &str)>,
) -> Vec<String> {
    let mut problems = Vec::new();
    for (key, count) in measured {
        match recorded.get(key) {
            None => problems.push(format!(
                "{key}: {count} found and not recorded; fix it or record it with its unit"
            )),
            Some((expected, _)) if expected != count => problems.push(format!(
                "{key}: {count} found but {expected} recorded; update the entry"
            )),
            Some(_) => {}
        }
    }
    for (key, (expected, unit)) in recorded {
        if !measured.contains_key(key) {
            problems.push(format!(
                "{key}: {expected} recorded ({unit}) but none found; remove the entry"
            ));
        }
    }
    problems
}

fn assert_ratchet(
    what: &str,
    measured: &BTreeMap<String, usize>,
    recorded: &BTreeMap<String, (usize, &str)>,
) {
    let problems = ratchet_problems(measured, recorded);
    assert!(problems.is_empty(), "{what}:\n{}", problems.join("\n"));
}

/// The provider words on one line, from [`CORE_PROVIDER_WORDS`].
fn provider_words(line: &str) -> Vec<&'static str> {
    let lowered = line.to_ascii_lowercase();
    let tokens: Vec<&str> = lowered
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|token| !token.is_empty())
        .collect();
    CORE_PROVIDER_WORDS
        .iter()
        .copied()
        .filter(|word| {
            let phrase: Vec<&str> = word.split(' ').collect();
            tokens
                .windows(phrase.len())
                .any(|window| window == phrase.as_slice())
        })
        .collect()
}

/// The owned-rule patterns one line declares. A pattern is a whole name, so `fn sha256_hex`
/// does not match `fn sha256_hex_bytes`.
fn owned_rule_hits(line: &str) -> Vec<&'static str> {
    OWNED_RULES
        .iter()
        .map(|(pattern, _)| *pattern)
        .filter(|&pattern| spells_whole(line, pattern))
        .collect()
}

/// Whether `line` spells `pattern` as a whole name: no identifier character follows the match.
fn spells_whole(line: &str, pattern: &str) -> bool {
    line.match_indices(pattern).any(|(at, _)| {
        !line[at + pattern.len()..]
            .starts_with(|character: char| character.is_ascii_alphanumeric() || character == '_')
    })
}

/// The single-owner patterns one code line spells. A comment line spells nothing.
fn single_owner_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    SINGLE_OWNER_PATTERNS
        .iter()
        .map(|(pattern, _)| *pattern)
        .filter(|&pattern| spells_whole(line, pattern))
        .collect()
}

/// One hit per raw digest call on the line.
fn raw_digest_hits(line: &str) -> Vec<&'static str> {
    vec!["Sha256::digest("; line.matches("Sha256::digest(").count()]
}

/// The destination type names on one code line that appear as whole string literals,
/// except inside a `feature = "..."` attribute.
fn destination_type_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    let mut hits = Vec::new();
    let mut rest = line;
    while let Some(open) = rest.find('"') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('"') else {
            break;
        };
        let literal = &after[..close];
        let before = rest[..open].trim_end();
        if !(before.ends_with("feature =") || before.ends_with("feature=")) {
            hits.extend(
                CLI_DESTINATION_TYPE_NAMES
                    .iter()
                    .copied()
                    .filter(|name| *name == literal),
            );
        }
        rest = &after[close + 1..];
    }
    hits
}

/// The lines of production source (from [`non_test_source`]) that call `process::exit`
/// outside a `fn main` body. Only code counts: text in comments and strings is neither a call
/// nor a brace.
fn process_exit_outside_main(lines: &[&str]) -> Vec<String> {
    let mut violations = Vec::new();
    let mut depth: i64 = 0;
    // Brace depth outside the `fn main` body being read, if one is open.
    let mut main_outer: Option<i64> = None;
    // `fn main(` seen whose body brace has not been read yet.
    let mut main_open = false;
    for line in lines {
        let code = code_only(line);
        if main_outer.is_none() && code.contains("fn main(") {
            main_open = true;
        }
        if code.contains("process::exit") && main_outer.is_none() && !main_open {
            violations.push(line.trim().to_owned());
        }
        for character in code.chars() {
            match character {
                '{' => {
                    if main_open {
                        main_outer = Some(depth);
                        main_open = false;
                    }
                    depth += 1;
                }
                '}' => {
                    depth -= 1;
                    if main_outer == Some(depth) {
                        main_outer = None;
                    }
                }
                ';' => main_open = false,
                _ => {}
            }
        }
    }
    violations
}

/// `line` with string contents, char literals and a trailing `//` comment removed.
fn code_only(line: &str) -> String {
    let chars: Vec<char> = line.chars().collect();
    let mut code = String::new();
    let mut index = 0;
    while index < chars.len() {
        match chars[index] {
            '"' => {
                index += 1;
                while index < chars.len() && chars[index] != '"' {
                    index += if chars[index] == '\\' { 2 } else { 1 };
                }
                code.push_str("\"\"");
            }
            '\'' if chars.get(index + 2) == Some(&'\'') => {
                index += 3;
                continue;
            }
            '/' if chars.get(index + 1) == Some(&'/') => break,
            character => code.push(character),
        }
        index += 1;
    }
    code
}

#[test]
fn owned_rules_have_one_definition() {
    let root = workspace_root();
    let files = src_files_of_members(&root);
    assert!(!files.is_empty(), "member sources not found");
    let mut measured = count_hits(&root, &files, owned_rule_hits);
    let mut problems = Vec::new();
    for (pattern, owner) in OWNED_RULES {
        let key = format!("{owner} ({pattern})");
        let found = measured.remove(&key).unwrap_or(0);
        if found != 1 {
            problems.push(format!(
                "{key}: the owner must define the rule once; found {found} (missing owner or second definition)"
            ));
        }
    }
    problems.extend(ratchet_problems(
        &measured,
        &ratchet_records(
            OWNED_RULE_LEFTOVERS
                .iter()
                .map(|(pattern, file, count, unit)| (format!("{file} ({pattern})"), *count, *unit)),
        ),
    ));
    assert!(
        problems.is_empty(),
        "a second definition of an owned rule; import the owner instead:\n{}",
        problems.join("\n")
    );
}

#[test]
fn named_constants_are_defined_once() {
    let root = workspace_root();
    let files = src_files_of_members(&root);
    assert!(!files.is_empty(), "member sources not found");
    let measured = count_hits(&root, &files, single_owner_hits);
    let owners = SINGLE_OWNER_PATTERNS.iter().filter_map(|(pattern, owner)| {
        owner.map(|owner| (format!("{owner} ({pattern})"), 1, "the one owner"))
    });
    assert_ratchet(
        "a named constant or literal is defined outside its owner; import the owner, or record the copy in KNOWN_EXCEPTIONS with its step",
        &measured,
        &ratchet_records(owners.chain(recorded_exceptions(SINGLE_OWNER_RULE))),
    );
}

/// The `src` directories of [`NEUTRAL_CRATES`]. A crate that is a workspace member is read from
/// its manifest's directory and a missing `src` is an error, so no neutral crate goes unscanned.
/// A crate that is not a member must be in `planned` (it does not exist yet) and is read from its
/// planned directory, which may be missing until the crate is created.
fn neutral_source_dirs(
    root: &Path,
    members: &[(String, PathBuf)],
    neutral: &[&str],
    planned: &[(&str, &str)],
    is_dir: &dyn Fn(&Path) -> bool,
) -> Result<Vec<PathBuf>, Vec<String>> {
    let mut dirs = Vec::new();
    let mut problems = Vec::new();
    for name in neutral {
        if let Some((_, dir)) = members.iter().find(|(member, _)| member == name) {
            let src = dir.join("src");
            if is_dir(&src) {
                dirs.push(src);
            } else {
                problems.push(format!(
                    "neutral crate `{name}` is a workspace member but {} is not a directory; the provider scan would skip it",
                    relative_path(root, &src)
                ));
            }
        } else if let Some((_, planned_dir)) = planned.iter().find(|(planned, _)| planned == name) {
            // Explicit exception: the crate is planned and not created yet.
            let src = root.join(planned_dir).join("src");
            if is_dir(&src) {
                dirs.push(src);
            }
        } else {
            problems.push(format!(
                "NEUTRAL_CRATES names `{name}`, which is neither a workspace member nor in PLANNED_NEUTRAL_CRATES"
            ));
        }
    }
    if problems.is_empty() {
        Ok(dirs)
    } else {
        Err(problems)
    }
}

#[test]
fn neutral_crates_name_no_provider() {
    let root = workspace_root();
    let members: Vec<(String, PathBuf)> = members()
        .into_iter()
        .map(|member| (member.name, member.dir))
        .collect();
    let dirs = neutral_source_dirs(
        &root,
        &members,
        NEUTRAL_CRATES,
        PLANNED_NEUTRAL_CRATES,
        &|path| path.is_dir(),
    )
    .unwrap_or_else(|problems| panic!("neutral crate scan:\n{}", problems.join("\n")));
    let mut files = Vec::new();
    for src in dirs {
        all_rust_files(&src, &mut files);
    }
    assert!(!files.is_empty(), "neutral crate sources not found");
    let measured = count_hits(&root, &files, provider_words);
    assert_ratchet(
        "a neutral crate names a provider outside its allowlist; reword the line, or record the count with its step",
        &measured,
        &ratchet_records(
            CORE_PROVIDER_ALLOWLIST
                .iter()
                .map(|(file, word, count, unit)| (format!("{file} ({word})"), *count, *unit))
                .chain(recorded_exceptions(NEUTRAL_PROVIDER_RULE)),
        ),
    );
}

#[test]
fn streaming_sha256_starts_only_in_the_digest_owner_or_recorded_sites() {
    let root = workspace_root();
    let files = src_files_of_members(&root);
    let mut measured = count_hits(&root, &files, streaming_digest_hits);
    let owner_prefix = format!("{DIGEST_OWNER} (");
    measured.retain(|key, _| !key.starts_with(&owner_prefix));
    assert_ratchet(
        "Sha256::new() outside the digest owner; start the digest through runnel_core::digest, or record the site in KNOWN_EXCEPTIONS",
        &measured,
        &ratchet_records(recorded_exceptions(STREAMING_DIGEST_RULE).into_iter()),
    );
}

#[test]
fn raw_sha256_digests_stay_at_recorded_sites() {
    let root = workspace_root();
    let mut files = Vec::new();
    for area in [
        "runnel",
        "transform",
        "common",
        "sources",
        "destinations",
        "adapters",
        "providers",
    ] {
        source_files(&root.join(area), &mut files);
    }
    let measured = count_hits(&root, &files, raw_digest_hits);
    assert_ratchet(
        "raw Sha256::digest calls outside their recorded sites; use the owner digest helper",
        &measured,
        &ratchet_records(RAW_DIGEST_SITES.iter().map(|(file, count)| {
            (
                format!("{file} (Sha256::digest()"),
                *count,
                "raw digest ratchet",
            )
        })),
    );
}

/// The modules that define the names that carry the product name. A literal there is the
/// definition, not a repeat.
const PRODUCT_NAME_DEFINITIONS: &[&str] = &[
    "runnel/core/src/product.rs",
    "runnel/core/src/product/env.rs",
];

/// The source areas whose product code the count covers.
const PRODUCT_NAME_AREAS: &[&str] = &[
    "runnel/",
    "transform/",
    "enrich/",
    "common/",
    "providers/",
    "adapters/",
];

/// The executables' names, as a whole literal.
const PRODUCT_BINARY_LITERALS: &[&str] = &[
    "runnel",
    "runnel-ops",
    "runnel-mcp",
    "runnel-transform",
    "runnel-enrich",
];

/// The telemetry prefixes that carry the product name: the namespace and each executable's service
/// name.
const PRODUCT_TELEMETRY_SERVICES: &[&str] = &["-ops", "-transform", "-enrich", "-mcp"];

/// The ceiling of each category of literal that spells a name carrying the product name, outside
/// the defining modules, in the non-test source of the product areas: (category, ceiling, what the
/// literals are, and where the name is defined instead). A ceiling only goes down: a literal that
/// is replaced by its constant lowers it, and a new literal does not raise it.
const PRODUCT_NAME_CEILINGS: &[(&str, usize, &str)] = &[
    (
        "env",
        28,
        "an environment variable name (`runnel_core::product::env`); what is left is prose that names a variable, the JSON pointers of enrich, and the variable of the crate that cannot reach runnel-core",
    ),
    (
        "diagnostic",
        47,
        "a message that quotes a diagnostic code, or the prefix of the codes (`runnel_core::product::diagnostic`); a whole code is a literal that the registry names and `diagnostic_registry` checks, so it is not counted",
    ),
    (
        "header",
        0,
        "an HTTP header name (`runnel_core::product::header`)",
    ),
    (
        "uri",
        0,
        "a resource URI (`runnel_core::product::mcp`, `runnel_core::resource_uri!`)",
    ),
    (
        "document",
        12,
        "a document identifier (`runnel_core::product::document`); what is left is messages that quote it",
    ),
    (
        "telemetry",
        180,
        "an instrument, span or service name (`runnel_core::product::telemetry`, `binary`); each is a literal that the telemetry guard reads",
    ),
    (
        "binary",
        0,
        "an executable's name (`runnel_core::product::binary`)",
    ),
    (
        "stored",
        452,
        "a stored name: a column, table, marker, metadata key, hashed identity or schema extension that users' data already holds, and that keeps its own definition beside its code",
    ),
    (
        "prose",
        280,
        "text that says the product's name or a command line: a message, a hint, a description",
    ),
];

/// The string literals of one line, as written between their quotes. Character literals such as
/// `'"'` are skipped, and an unterminated literal runs to the end of the line.
fn string_literals(line: &str) -> Vec<String> {
    let chars: Vec<char> = line.chars().collect();
    let mut found = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        if chars[index] == '"' {
            let mut end = index + 1;
            while end < chars.len() && chars[end] != '"' {
                end += if chars[end] == '\\' { 2 } else { 1 };
            }
            found.push(chars[index + 1..end.min(chars.len())].iter().collect());
            index = end + 1;
        } else if chars[index] == '\'' && chars.get(index + 2) == Some(&'\'') {
            index += 3;
        } else {
            index += 1;
        }
    }
    found
}

/// Whether `literal` is a telemetry name of the product: `runnel.` or the name of an executable,
/// then `.`, then a lowercase letter.
fn is_product_telemetry_name(literal: &str) -> bool {
    let Some(rest) = literal.strip_prefix("runnel") else {
        return false;
    };
    let rest = PRODUCT_TELEMETRY_SERVICES
        .iter()
        .find_map(|service| rest.strip_prefix(service))
        .unwrap_or(rest);
    rest.strip_prefix('.')
        .and_then(|after| after.chars().next())
        .is_some_and(|first| first.is_ascii_lowercase())
}

/// Whether `literal` is one whole diagnostic code: `RNL-`, then groups of capitals and digits joined
/// by hyphens.
fn is_diagnostic_code(literal: &str) -> bool {
    literal.strip_prefix("RNL-").is_some_and(|groups| {
        groups.split('-').all(|group| {
            !group.is_empty()
                && group
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        })
    })
}

/// The category of one string literal, from the first rule that matches; `None` when the literal
/// does not spell a name that carries the product name.
fn product_name_category(literal: &str) -> Option<&'static str> {
    let lowered = literal.to_lowercase();
    if literal.contains("RUNNEL_") {
        Some("env")
    } else if literal.contains("RNL-") {
        (!is_diagnostic_code(literal)).then_some("diagnostic")
    } else if lowered.contains("x-runnel-precision") || lowered.contains("x-runnel-scale") {
        Some("stored")
    } else if lowered.contains("x-runnel-") {
        Some("header")
    } else if literal.contains("runnel://") {
        Some("uri")
    } else if literal.contains("runnel/v1") || literal == "runnel-view" {
        Some("document")
    } else if is_product_telemetry_name(literal) {
        Some("telemetry")
    } else if PRODUCT_BINARY_LITERALS.contains(&literal) {
        Some("binary")
    } else if literal.contains("_runnel") || literal.contains("runnel_") {
        Some("stored")
    } else if lowered.contains("runnel") {
        Some("prose")
    } else {
        None
    }
}

/// The categories of the literals of one line that spell a name carrying the product name. A line
/// that names the table prefix keeps the default prefix with the stored names. Comment lines have
/// none.
fn product_name_hits(line: &str) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    let table_prefix = line.contains("table_prefix") || line.contains("TABLE_PREFIX");
    string_literals(line)
        .iter()
        .filter_map(|literal| product_name_category(literal))
        .map(|category| {
            if table_prefix && matches!(category, "binary" | "prose") {
                "stored"
            } else {
                category
            }
        })
        .collect()
}

/// The literals per category in the product code outside the defining modules. A literal `runnel`
/// in an adapter or provider is the default table prefix, a stored name, and counts as one.
fn product_name_counts(root: &Path) -> BTreeMap<&'static str, usize> {
    let files = src_files_of_members(root);
    assert!(!files.is_empty(), "member sources not found");
    let mut counts: BTreeMap<&'static str, usize> = PRODUCT_NAME_CEILINGS
        .iter()
        .map(|(category, _, _)| (*category, 0))
        .collect();
    for (key, count) in count_hits(root, &files, product_name_hits) {
        let (file, hit) = key.rsplit_once(" (").expect("a key is `file (hit)`");
        let hit = hit.trim_end_matches(')');
        if !PRODUCT_NAME_AREAS.iter().any(|area| file.starts_with(area))
            || PRODUCT_NAME_DEFINITIONS.contains(&file)
        {
            continue;
        }
        let category = if hit == "binary"
            && (file.starts_with("adapters/") || file.starts_with("providers/"))
        {
            "stored"
        } else {
            hit
        };
        *counts
            .get_mut(category)
            .unwrap_or_else(|| panic!("category {category} has no ceiling")) += count;
    }
    counts
}

#[test]
fn product_names_are_defined_once() {
    let counts = product_name_counts(&workspace_root());
    let mut problems = Vec::new();
    for (category, ceiling, what) in PRODUCT_NAME_CEILINGS {
        let found = counts[category];
        if found > *ceiling {
            problems.push(format!(
                "{category}: {found} literals, ceiling {ceiling} ({what}). A name that carries the product name is \
                 defined once, in runnel/core/src/product.rs (and product/env.rs for the variables), and used by path; \
                 do not raise the ceiling"
            ));
        } else if found < *ceiling {
            problems.push(format!(
                "{category}: {found} literals, ceiling {ceiling}: lower PRODUCT_NAME_CEILINGS[{category}] from {ceiling} to {found}"
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "literals that spell a name carrying the product name, outside runnel/core/src/product.rs and product/env.rs:\n{}",
        problems.join("\n")
    );
}

#[test]
fn product_name_scanner_sorts_literals_into_categories() {
    let cases: &[(&str, &[&str])] = &[
        (r#"std::env::var("RUNNEL_QUIET")"#, &["env"]),
        (r#"code: "RNL-LOG-LEVEL-INVALID","#, &[]),
        (
            r#"eprintln!("RNL-COMMAND-MOVED: {name} moved");"#,
            &["diagnostic"],
        ),
        (r#"line.starts_with("RNL-MANIFEST-")"#, &["diagnostic"]),
        (r#"let key = "X-Runnel-Token";"#, &["header"]),
        (r#"property["x-runnel-scale"] = 1;"#, &["stored"]),
        (r#"uri: "runnel://docs/guide","#, &["uri"]),
        (r#"api_version: "runnel/v1","#, &["document"]),
        (
            r#"telemetry::command("runnel-ops.gc", run)"#,
            &["telemetry"],
        ),
        (r#"observed("runnel.run.records")"#, &["telemetry"]),
        (r#"let name = "runnel-transform";"#, &["binary"]),
        (r#"let table = "_runnel_state";"#, &["stored"]),
        (r#"let marker = ".runnel-tmp";"#, &["prose"]),
        (
            r#"Problem::refused("Runnel does not accept this")"#,
            &["prose"],
        ),
        (
            r#"let prefix = table_prefix.unwrap_or("runnel");"#,
            &["stored"],
        ),
        (
            r#"let a = "RUNNEL_LOG_LEVEL"; let b = "RNL-";"#,
            &["env", "diagnostic"],
        ),
        ("// \"RUNNEL_QUIET\" in a comment", &[]),
        (r#"let quote = '"'; let name = "runnel";"#, &["binary"]),
        (r#"let other = "a name without it";"#, &[]),
        (r#"let near = "runnel-opsx.gc";"#, &["prose"]),
    ];
    for (line, expected) in cases {
        assert_eq!(
            product_name_hits(line).as_slice(),
            *expected,
            "the categories of {line}"
        );
    }
    assert_eq!(
        PRODUCT_NAME_CEILINGS
            .iter()
            .map(|(category, _, _)| *category)
            .collect::<BTreeSet<_>>()
            .len(),
        PRODUCT_NAME_CEILINGS.len(),
        "each category has one ceiling"
    );
}

#[test]
fn process_exit_only_inside_main() {
    let root = workspace_root();
    let mut violations = Vec::new();
    for member in members() {
        let mut files = Vec::new();
        for dir in ["src", "benches", "examples"] {
            let path = member.dir.join(dir);
            if path.is_dir() {
                source_files(&path, &mut files);
            }
        }
        let test_only = test_only_files(&files);
        for file in files.iter().filter(|file| !test_only.contains(*file)) {
            let source = fs::read_to_string(file).unwrap();
            for line in process_exit_outside_main(&non_test_source(&source)) {
                violations.push(format!("{}: {line}", relative_path(&root, file)));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "process::exit outside fn main; return an error to main and exit there:\n{}",
        violations.join("\n")
    );
}

#[test]
fn cli_logic_names_no_destination_type() {
    let root = workspace_root();
    let mut files = Vec::new();
    source_files(&root.join("runnel/cli/src"), &mut files);
    assert!(!files.is_empty(), "CLI sources not found");
    files.retain(|file| {
        let relative = relative_path(&root, file);
        relative != "runnel/cli/src/main.rs"
            && relative != "runnel/cli/src/runtimes.rs"
            && !relative.starts_with("runnel/cli/src/runtimes/")
    });
    let measured = count_hits(&root, &files, destination_type_hits);
    assert_ratchet(
        "CLI logic spells a destination type; select it through the runtime registry, or record the count with its unit",
        &measured,
        &ratchet_records(
            CLI_TYPE_LITERAL_ALLOWLIST
                .iter()
                .map(|(file, name, count, unit)| (format!("{file} ({name})"), *count, *unit)),
        ),
    );
}

#[test]
fn provider_scanner_flags_a_provider_word() {
    assert_eq!(
        provider_words("let bucket = gcs_bucket; // Cloud_Run"),
        vec!["gcs", "cloud run"]
    );
    assert!(provider_words("let gcsx = fakes3_text;").is_empty());
}

#[test]
fn owned_rule_scanner_flags_a_second_definition() {
    assert_eq!(
        owned_rule_hits("pub fn sha256_hex(bytes: &[u8]) -> String {"),
        vec!["fn sha256_hex"]
    );
    assert_eq!(
        owned_rule_hits("fn is_sha256_hex(value: &str) -> bool {"),
        vec!["fn is_sha256_hex"]
    );
    assert!(owned_rule_hits("fn sha256_hex_bytes() {}").is_empty());
}

#[test]
fn single_owner_scanner_flags_a_copy_and_skips_comments() {
    assert_eq!(
        single_owner_hits("pub const MAX_OBJECT_BYTES: usize = 1;"),
        vec!["const MAX_OBJECT_BYTES"]
    );
    assert!(
        single_owner_hits("const MAX_OBJECT_BYTES_LIMIT: usize = 1;").is_empty(),
        "a longer name is another name"
    );
    assert_eq!(
        single_owner_hits("const PREFIX: &str = \"bigquery-commits\";"),
        vec!["\"bigquery-commits\""]
    );
    assert!(
        single_owner_hits("/// the \"bigquery-commits\" prefix").is_empty(),
        "a comment spells nothing"
    );
}

#[test]
fn streaming_digest_scanner_counts_each_call() {
    assert_eq!(
        streaming_digest_hits("let mut a = Sha256::new(); let b = sha2::Sha256::new();").len(),
        2
    );
    assert!(streaming_digest_hits("// Sha256::new() starts a stream").is_empty());
}

#[test]
fn raw_digest_scanner_counts_each_call() {
    assert_eq!(
        raw_digest_hits("let d = hex::encode(sha2::Sha256::digest(a)) + &Sha256::digest(b);").len(),
        2
    );
}

#[test]
fn process_exit_scanner_separates_main_from_other_code() {
    let helper = "fn helper() {\n    std::process::exit(3);\n}\n";
    assert_eq!(process_exit_outside_main(&non_test_source(helper)).len(), 1);
    let in_main = "fn main() {\n    std::process::exit(2);\n}\n";
    assert!(process_exit_outside_main(&non_test_source(in_main)).is_empty());
    let in_closure = "fn main() {\n    let stop = || {\n        std::process::exit(4);\n    };\n    stop();\n}\n";
    assert!(process_exit_outside_main(&non_test_source(in_closure)).is_empty());
    let after_main = "fn main() {\n}\nfn after() {\n    process::exit(5);\n}\n";
    assert_eq!(
        process_exit_outside_main(&non_test_source(after_main)).len(),
        1
    );
    let comment = "/// Commands return codes instead of `std::process::exit`.\nfn doc() {}\n";
    assert!(process_exit_outside_main(&non_test_source(comment)).is_empty());
}

#[test]
fn cli_literal_scanner_flags_a_type_name_not_a_feature() {
    assert_eq!(destination_type_hits("let kind = \"gcs\";"), vec!["gcs"]);
    assert!(destination_type_hits("#[cfg(feature = \"gcs\")]").is_empty());
}

#[test]
fn ratchet_scanner_flags_changed_new_and_stale_entries() {
    let measured = BTreeMap::from([("a (gcs)".to_owned(), 2), ("b (s3)".to_owned(), 1)]);
    let recorded = BTreeMap::from([
        ("a (gcs)".to_owned(), (1, "18-x")),
        ("c (iceberg)".to_owned(), (1, "18-y")),
    ]);
    assert_eq!(ratchet_problems(&measured, &recorded).len(), 3);
}

#[test]
fn test_only_scanner_reads_cfg_test_and_path_declarations() {
    let declarations =
        module_declarations("#[cfg(test)]\nmod tests;\n#[path = \"x.rs\"]\nmod x;\nmod plain;\n");
    assert_eq!(
        declarations,
        vec![
            ("tests".to_owned(), None, true),
            ("x".to_owned(), Some("x.rs".to_owned()), false),
            ("plain".to_owned(), None, false),
        ]
    );
}

#[test]
fn weak_dependency_features_do_not_activate_an_optional_dependency() {
    let runtime = fixture_member(
        "runnel-runtime",
        r#"
[package]
name = "runnel-runtime"
[features]
default = []
a_otel = ["runnel-pubsub?/otel"]
events = ["dep:runnel-pubsub"]
[dependencies]
runnel-pubsub = { path = "../runnel-pubsub", optional = true, default-features = false }
"#,
    );
    let publisher = fixture_member(
        "runnel-pubsub",
        r#"
[package]
name = "runnel-pubsub"
[features]
default = []
otel = ["dep:runnel-http"]
[dependencies]
runnel-http = { path = "../runnel-http", optional = true }
"#,
    );
    let members = [runtime.clone(), publisher.clone()];
    let excluded = reached_with_features_excluding(&members, RUNTIME, &["events"]);
    assert!(!excluded.contains("runnel-pubsub"));
    assert!(!excluded.contains(HTTP_CRATE));
    assert!(
        reached_with_features(&members, RUNTIME).contains(HTTP_CRATE),
        "a weak feature applies when its dependency is activated later"
    );
    assert!(
        reached_with_features_excluding(&members, RUNTIME, &["unrelated"]).contains(HTTP_CRATE),
        "a pending weak feature is applied when a later feature activates the dependency"
    );
    let strong = Member {
        manifest: runtime
            .manifest
            .replace("runnel-pubsub?/otel", "runnel-pubsub/otel"),
        ..runtime
    };
    assert!(
        reached_with_features_excluding(&[strong, publisher], RUNTIME, &["events"])
            .contains(HTTP_CRATE),
        "a strong feature reference activates its dependency"
    );
}

// The split of `runnel-core` into a contract and the manifest interpreter.
//
// `runnel-core` holds the manifest interpreter and a contract (commit protocol, destinations,
// execution ports and the run engine, mapping, dedup, documents). Runnel Transform must not compile the
// interpreter, so the plan cuts the crate in two: the contract becomes its own crate and
// `runnel-core` keeps the interpreter. The plan, its cycles (C1 to C11) and its measurements are
// in docs/architecture/ (the core-split notes). Two ratchets keep the cut cheap while it is
// prepared:
//
// 1. `contract_files_reach_the_interpreter_only_at_recorded_sites` lists every module of
//    `runnel/core/src` on one side (SPLIT_CONTRACT or SPLIT_INTERPRETER) and counts the paths a
//    contract file names that resolve into an interpreter module, by (contract module,
//    interpreter module) pair. A count may only go down. The goal is an empty table.
// 2. `transform_chain_names_only_recorded_core_modules` records the `runnel_core::<item>` paths the
//    crates that the Runnel Transform binary links name. A new one fails: Runnel Transform depends on less of the core.
//
// Run both with `cargo test -p runnel --test architecture split`. When a count drops, lower the
// number in CONTRACT_TO_INTERPRETER (or delete the row at 0); when a new row or a higher count
// appears, move the reference to the contract side instead of recording it.

/// Modules of `runnel-core` that move to the contract crate, as `::` paths from the crate root. A
/// module belongs to the longest list entry that is its path or a prefix of it.
const SPLIT_CONTRACT: &[&str] = &[
    "downstream_trigger",
    "hmac_sha2",
    "postgres_contract",
    "security_hardening",
    "serve_auth",
    "serve_contract",
    "adapters",
    "attachments",
    "commit",
    "date_partitioning",
    "dedup",
    "destinations",
    "diagnostic_registry",
    "diagnostics",
    "digest",
    "document",
    "documents",
    "egress",
    "events",
    "execution::bounded_json",
    "execution::continuation",
    "execution::destination_secret",
    "execution::error",
    "execution::execute_commit",
    "execution::execute_commit_entry",
    "execution::execute_repair",
    "execution::request_observer",
    "execution::execute_publish",
    "execution::grpc_port",
    "execution::lease",
    "execution::limits",
    "execution::memory",
    "execution::native_metadata",
    "execution::ports",
    "execution::preparation",
    "execution::profile",
    "execution::response_probe",
    "execution::runner::report",
    "execution::safe_url",
    "execution::schema_observation",
    "execution::secret_class",
    "execution::secret_refs",
    "execution::stream_outputs",
    "expression",
    "file_download",
    "ignored_streams",
    "insecure_http",
    "interval",
    "maintenance",
    "load::object_destination",
    "load::source_family",
    "load::pipeline_document",
    "load::values",
    "mapping",
    "object_failure",
    "output_contract",
    "overlay",
    "partition_retry",
    "product",
    "pycompat",
    "quality",
    "execution::quality_sink",
    "raw_names",
    "run_progress",
    "secret_paths",
    "schema_drift",
    "secrets",
    "source_identity",
    "sources",
    "strict_json",
    "telemetry",
    "template_engine",
    "time",
    "transform",
];

/// Modules of `runnel-core` that stay in the manifest interpreter. `load`, `validation` and
/// `execution::plan` mix both halves today; they count as interpreter until their halves split
/// (steps 3 and 4 of the plan), so the references the run engine and the loaders make into them
/// are the cycles still to break.
const SPLIT_INTERPRETER: &[&str] = &[
    "native_manifest",
    "protobuf",
    "recording",
    "authoring",
    "components",
    "files",
    "execution::auth",
    "execution::budget",
    "execution::compile",
    "execution::compile_async",
    "execution::compile_common",
    "execution::compile_groups",
    "execution::compile_properties",
    "execution::freshness",
    "execution::compile_recovery",
    "execution::compile_router",
    "execution::compile_selection",
    "execution::quality_plan",
    "execution::compile_transformations",
    "execution::concurrency",
    "execution::conditional_get",
    "execution::cursor",
    "execution::cursor_boundary",
    "execution::cursor_meaning",
    "execution::decode",
    "execution::download_origin",
    "execution::extractor",
    "execution::file_stage",
    "execution::hidden_parents",
    "execution::insecure_guard",
    "execution::numeric_identity",
    "execution::pagination",
    "execution::plan",
    "execution::progress_check",
    "execution::repair_defaults",
    "execution::repair_range",
    "execution::request",
    "execution::requester_transport",
    "execution::retry",
    "execution::runner",
    "execution::schema_fixes",
    "execution::source_adapter",
    "execution::source_job",
    "execution::streaming_read",
    "execution::streaming_webhook",
    "execution::sync_token",
    "execution::transform",
    "execution::window_progress",
    "extensions",
    "fuzz_api",
    "load",
    "manifest",
    "partial",
    "runnel_template",
    "stream_refusal",
    "streaming",
    "validation",
];

/// Modules that only declare and re-export (`crate` is `lib.rs`). Neither side owns them; the
/// split replaces them. A path through one is followed to the module that defines the item.
const SPLIT_FACADES: &[&str] = &["crate", "execution"];

/// Paths that contract files name in interpreter modules: (contract module, interpreter module,
/// count). Every row must go to zero before the contract moves to its own crate.
const CONTRACT_TO_INTERPRETER: &[(&str, &str, usize)] = &[
    ("commit", "execution::plan", 2),
    ("commit", "load", 2),
    ("dedup", "execution::plan", 1),
    ("destinations", "load", 1),
    ("execution::continuation", "execution::pagination", 1),
    ("execution::continuation", "execution::plan", 3),
    ("execution::continuation", "execution::request", 1),
    ("execution::execute_commit", "execution::cursor", 3),
    ("execution::execute_commit", "execution::plan", 3),
    ("execution::execute_commit", "execution::runner", 2),
    ("execution::execute_commit_entry", "execution::plan", 1),
    ("execution::execute_repair", "execution::plan", 2),
    ("execution::execute_repair", "execution::repair_range", 2),
    ("execution::execute_publish", "execution::plan", 3),
    ("execution::execute_publish", "execution::runner", 2),
    ("execution::request_observer", "execution::plan", 1),
    ("execution::memory", "execution::plan", 1),
    ("execution::native_metadata", "execution::plan", 2),
    ("execution::ports", "execution::plan", 2),
    ("execution::preparation", "execution::plan", 1),
    ("execution::quality_sink", "execution::plan", 1),
    ("execution::stream_outputs", "execution::cursor", 1),
    ("execution::stream_outputs", "execution::hidden_parents", 1),
    ("execution::stream_outputs", "execution::plan", 7),
    ("interval", "validation", 2),
    ("load::object_destination", "load", 1),
    ("load::source_family", "load", 3),
    // The value check runs on the config a manifest's `config_normalization` leaves.
    ("load::pipeline_document", "load", 2),
    ("sources", "execution::plan", 4),
    ("sources", "execution::runner", 2),
];

/// Members that the Runnel Transform binary links, by path. They may name only the `runnel_core` modules
/// in [`RUNNEL_TRANSFORM_CHAIN_CORE_ITEMS`].
const RUNNEL_TRANSFORM_CHAIN_CRATES: &[&str] = &[
    "transform/cli",
    "adapters/files",
    "adapters/runnel-view",
    "adapters/local",
    "providers/gcp/gcs",
    "common/runtime",
    "common/formats",
    "adapters/iceberg",
];

/// The `runnel_core::<module or item>` paths those members name today.
const RUNNEL_TRANSFORM_CHAIN_CORE_ITEMS: &[&str] = &[
    "runnel_core::CommitGranularity",
    "runnel_core::Diagnostic",
    "runnel_core::LoadPorts",
    "runnel_core::LoadScope",
    "runnel_core::ValidatedConfiguration",
    "runnel_core::ValidationFailure",
    "runnel_core::adapters",
    "runnel_core::attachments",
    "runnel_core::commit",
    "runnel_core::date_partitioning",
    "runnel_core::dedup",
    "runnel_core::destinations",
    "runnel_core::diagnostic",
    "runnel_core::diagnostic_explain_line",
    "runnel_core::diagnostic_hint_lines",
    "runnel_core::diagnostic_registry",
    "runnel_core::diagnostic_stderr_text",
    "runnel_core::documents",
    "runnel_core::digest",
    "runnel_core::downstream_trigger",
    "runnel_core::events",
    "runnel_core::execution",
    "runnel_core::file_download",
    "runnel_core::load_pipeline",
    "runnel_core::load_pipeline_stream",
    "runnel_core::load_pipeline_with_family",
    "runnel_core::load_stage",
    "runnel_core::maintenance",
    "runnel_core::mapping",
    "runnel_core::object_failure",
    "runnel_core::output_contract",
    "runnel_core::parse_strict_json",
    "runnel_core::product",
    "runnel_core::raw_names",
    "runnel_core::read_pipeline_transport",
    "runnel_core::read_stage_limits",
    "runnel_core::secrets",
    "runnel_core::serve_auth",
    "runnel_core::serve_contract",
    "runnel_core::sources",
    "runnel_core::telemetry",
    "runnel_core::time",
    "runnel_core::transform",
];

/// Crates of [`NEUTRAL_CRATES`] that are planned and may have no directory yet: (crate name,
/// source directory from the workspace root). Once the crate is a workspace member its manifest
/// decides the directory, and a missing `src` fails the scan.
const PLANNED_NEUTRAL_CRATES: &[(&str, &str)] = &[("runnel-contract", "common/contract")];

/// The side of the split a module belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SplitSide {
    Contract,
    Interpreter,
}

/// The module lists of one split; the real one is [`SPLIT_LISTS`].
#[derive(Clone, Copy)]
struct SplitLists<'a> {
    contract: &'a [&'a str],
    interpreter: &'a [&'a str],
    facades: &'a [&'a str],
}

const SPLIT_LISTS: SplitLists<'static> = SplitLists {
    contract: SPLIT_CONTRACT,
    interpreter: SPLIT_INTERPRETER,
    facades: SPLIT_FACADES,
};

fn module_is_under(module: &str, prefix: &str) -> bool {
    module == prefix
        || module
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with("::"))
}

impl<'a> SplitLists<'a> {
    /// The side of `module` and the list entry that decided it, or `None` for a facade and for a
    /// module no entry covers (see [`SplitLists::undesignated`]).
    fn designation(&self, module: &str) -> Option<(SplitSide, &'a str)> {
        let best = |list: &[&'a str]| {
            list.iter()
                .copied()
                .filter(|prefix| module_is_under(module, prefix))
                .max_by_key(|prefix| prefix.len())
        };
        match (best(self.contract), best(self.interpreter)) {
            (Some(contract), Some(interpreter)) if contract.len() > interpreter.len() => {
                Some((SplitSide::Contract, contract))
            }
            (_, Some(interpreter)) => Some((SplitSide::Interpreter, interpreter)),
            (Some(contract), None) => Some((SplitSide::Contract, contract)),
            (None, None) => None,
        }
    }

    fn is_facade(&self, module: &str) -> bool {
        self.facades.contains(&module)
    }

    /// Modules that are neither a facade nor covered by a list entry, and list entries that cover
    /// no module.
    fn undesignated(&self, modules: &BTreeSet<String>) -> Vec<String> {
        let mut problems = Vec::new();
        for module in modules {
            if self.designation(module).is_none() && !self.is_facade(module) {
                problems.push(format!(
                    "module `{module}` is on no side of the core split; add it to SPLIT_CONTRACT or SPLIT_INTERPRETER"
                ));
            }
        }
        for entry in self.contract.iter().chain(self.interpreter) {
            if !modules.iter().any(|module| module_is_under(module, entry)) {
                problems.push(format!(
                    "split list entry `{entry}` names no module of runnel-core; remove or rename it"
                ));
            }
        }
        for entry in self.facades {
            if !modules.contains(*entry) {
                problems.push(format!(
                    "split facade `{entry}` names no module of runnel-core; remove or rename it"
                ));
            }
        }
        problems
    }
}

/// A path a source file names, and the line it is on.
#[derive(Clone, Debug)]
struct NamedPath {
    segments: Vec<String>,
    name: String,
    line: usize,
}

/// Every path in the production code of `source`: each leaf of each `use` (with the name it
/// binds, `*` for a glob) and each inline path that starts with one of `inline_roots`.
fn named_paths(source: &str, inline_roots: &[&str]) -> (Vec<NamedPath>, Vec<NamedPath>) {
    let mut text = String::new();
    let mut starts: Vec<(usize, usize)> = Vec::new();
    let line_numbers = {
        let mut starts_of_lines = Vec::new();
        let mut offset = 0;
        for line in source.split_inclusive('\n') {
            starts_of_lines.push(offset);
            offset += line.len();
        }
        starts_of_lines
    };
    for line in non_test_source(source) {
        let offset = line.as_ptr() as usize - source.as_ptr() as usize;
        let number = line_numbers.partition_point(|start| *start <= offset);
        starts.push((text.len(), number));
        text.push_str(&code_only(line));
        text.push('\n');
    }
    let line_at = |position: usize| {
        let index = starts.partition_point(|(start, _)| *start <= position);
        starts
            .get(index.wrapping_sub(1))
            .map_or(0, |(_, line)| *line)
    };
    let chars: Vec<char> = text.chars().collect();
    let positions: Vec<usize> = text.char_indices().map(|(at, _)| at).collect();
    let identifier = |character: char| character.is_ascii_alphanumeric() || character == '_';
    let mut uses = Vec::new();
    let mut blanked: Vec<char> = chars.clone();
    let mut index = 0;
    while index < chars.len() {
        let is_keyword = chars[index..].starts_with(&['u', 's', 'e'])
            && chars.get(index + 3).is_some_and(|c| c.is_whitespace())
            && (index == 0
                || !(identifier(chars[index - 1]) || matches!(chars[index - 1], ':' | '.' | '#')));
        if !is_keyword {
            index += 1;
            continue;
        }
        let mut depth = 0_i32;
        let mut end = index + 3;
        while end < chars.len() {
            match chars[end] {
                '{' => depth += 1,
                '}' => depth -= 1,
                ';' if depth <= 0 => break,
                _ => {}
            }
            end += 1;
        }
        let mut leaves = Vec::new();
        let mut at = index + 3;
        parse_use_tree(&chars[..end.min(chars.len())], &mut at, &[], &mut leaves);
        uses.extend(leaves.into_iter().map(|(segments, name, at)| NamedPath {
            segments,
            name,
            line: line_at(positions[at.saturating_sub(1).min(positions.len() - 1)]),
        }));
        for slot in &mut blanked[index..end.min(chars.len())] {
            *slot = ' ';
        }
        index = end;
    }
    let mut inline = Vec::new();
    let mut index = 0;
    while index < blanked.len() {
        let starts_path = inline_roots.iter().any(|root| {
            let root: Vec<char> = root.chars().collect();
            blanked[index..].starts_with(&root)
                && blanked[index + root.len()..].starts_with(&[':', ':'])
                && (index == 0 || !(identifier(blanked[index - 1]) || blanked[index - 1] == ':'))
        });
        if !starts_path {
            index += 1;
            continue;
        }
        let mut leaves = Vec::new();
        let mut at = index;
        parse_use_tree(&blanked, &mut at, &[], &mut leaves);
        inline.extend(leaves.into_iter().map(|(segments, name, _)| NamedPath {
            segments,
            name,
            line: line_at(positions[index]),
        }));
        index = at.max(index + 1);
    }
    (uses, inline)
}

/// Reads one `use` tree (`a::b::{c, d as e, f::*}`) from `chars[*at..]` below `prefix`, pushing
/// each leaf as its full path and the name it binds. Stops at the first character that is not
/// part of a tree; a path that ends there (for instance before `<` or `(`) is a leaf too.
fn parse_use_tree(
    chars: &[char],
    at: &mut usize,
    prefix: &[String],
    leaves: &mut Vec<(Vec<String>, String, usize)>,
) {
    let identifier = |character: char| character.is_ascii_alphanumeric() || character == '_';
    let skip_space = |at: &mut usize| {
        while chars.get(*at).is_some_and(|c| c.is_whitespace()) {
            *at += 1;
        }
    };
    let mut path = prefix.to_vec();
    loop {
        skip_space(at);
        match chars.get(*at) {
            Some('{') => {
                *at += 1;
                loop {
                    skip_space(at);
                    if chars.get(*at) == Some(&'}') {
                        *at += 1;
                        return;
                    }
                    let before = *at;
                    parse_use_tree(chars, at, &path, leaves);
                    skip_space(at);
                    match chars.get(*at) {
                        Some(',') => *at += 1,
                        Some('}') => {
                            *at += 1;
                            return;
                        }
                        _ => return,
                    }
                    if *at == before {
                        return;
                    }
                }
            }
            Some('*') => {
                *at += 1;
                leaves.push((path, "*".to_owned(), *at));
                return;
            }
            Some(&first) if identifier(first) => {
                let start = *at;
                while chars.get(*at).is_some_and(|c| identifier(*c)) {
                    *at += 1;
                }
                let word: String = chars[start..*at].iter().collect();
                skip_space(at);
                if chars.get(*at..*at + 2) == Some(&['a', 's'])
                    && chars.get(*at + 2).is_some_and(|c| c.is_whitespace())
                {
                    *at += 2;
                    skip_space(at);
                    let alias_start = *at;
                    while chars.get(*at).is_some_and(|c| identifier(*c)) {
                        *at += 1;
                    }
                    let alias: String = chars[alias_start..*at].iter().collect();
                    path.push(word);
                    leaves.push((path, alias, *at));
                    return;
                }
                if chars.get(*at..*at + 2) == Some(&[':', ':']) {
                    path.push(word);
                    *at += 2;
                    continue;
                }
                // `a::b::{self}` binds `b` and names the prefix itself.
                let name = if word == "self" {
                    path.last().cloned().unwrap_or(word)
                } else {
                    path.push(word.clone());
                    word
                };
                leaves.push((path, name, *at));
                return;
            }
            _ => {
                if path.len() > prefix.len() {
                    let name = path.last().cloned().unwrap_or_default();
                    leaves.push((path, name, *at));
                }
                return;
            }
        }
    }
}

/// One module of the crate under analysis: where it lives, the paths it names, and the names its
/// `use` declarations bind.
struct SplitModule {
    file: String,
    uses: Vec<NamedPath>,
    inline: Vec<NamedPath>,
    imports: BTreeMap<String, Vec<String>>,
}

/// The module path of a source file below `src` (`crate` for `lib.rs`), `::` separated.
fn module_path_of(relative: &str) -> String {
    let stem = relative.strip_suffix(".rs").unwrap_or(relative);
    let mut segments: Vec<&str> = stem.split('/').collect();
    if matches!(segments.last(), Some(&"mod")) {
        segments.pop();
    }
    if segments == ["lib"] || segments.is_empty() {
        return "crate".to_owned();
    }
    segments.join("::")
}

/// Analyse the sources of one crate, keyed by module path. `sources` maps a path below `src`
/// (`execution/auth.rs`) to its text.
fn analyse_modules(
    sources: &BTreeMap<String, String>,
    inline_roots: &[&str],
) -> BTreeMap<String, SplitModule> {
    sources
        .iter()
        .map(|(relative, source)| {
            let (uses, inline) = named_paths(source, inline_roots);
            let mut imports = BTreeMap::new();
            for leaf in &uses {
                if leaf.name != "*" && leaf.name != "_" {
                    imports
                        .entry(leaf.name.clone())
                        .or_insert_with(|| leaf.segments.clone());
                }
            }
            (
                module_path_of(relative),
                SplitModule {
                    file: relative.clone(),
                    uses,
                    inline,
                    imports,
                },
            )
        })
        .collect()
}

fn child_module(parent: &str, name: &str) -> String {
    if parent == "crate" {
        name.to_owned()
    } else {
        format!("{parent}::{name}")
    }
}

fn parent_module(module: &str) -> Option<String> {
    if module == "crate" {
        return None;
    }
    Some(
        module
            .rsplit_once("::")
            .map_or("crate", |(parent, _)| parent)
            .to_owned(),
    )
}

/// The module that defines what `path` names when written inside `from`: modules are walked, an
/// imported name is followed to its own path, and anything else is an item the current module
/// defines. A path that leaves the crate resolves to `None`.
fn resolve_module(
    modules: &BTreeMap<String, SplitModule>,
    from: &str,
    path: &[String],
    depth: usize,
) -> Option<String> {
    if depth > 8 {
        return None;
    }
    let first = path.first()?;
    let (mut current, mut rest): (String, &[String]) = match first.as_str() {
        "crate" => ("crate".to_owned(), &path[1..]),
        "self" => (from.to_owned(), &path[1..]),
        "super" => {
            let (mut module, mut rest) = (from.to_owned(), path);
            while rest.first().map(String::as_str) == Some("super") {
                module = parent_module(&module)?;
                rest = &rest[1..];
            }
            (module, rest)
        }
        name if modules.contains_key(&child_module(from, name)) => (from.to_owned(), path),
        name => {
            let target = modules.get(from)?.imports.get(name)?;
            let module = resolve_module(modules, from, target, depth + 1)?;
            (module, &path[1..])
        }
    };
    while let Some(segment) = rest.first() {
        let child = child_module(&current, segment);
        if modules.contains_key(&child) {
            current = child;
            rest = &rest[1..];
            continue;
        }
        if let Some(target) = modules
            .get(&current)
            .and_then(|module| module.imports.get(segment))
            && let Some(module) = resolve_module(modules, &current, target, depth + 1)
        {
            return Some(module);
        }
        break;
    }
    Some(current)
}

/// One reference from a contract module into an interpreter module.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SplitReference {
    from_unit: String,
    to_unit: String,
    file: String,
    line: usize,
    path: String,
}

/// The references that contract modules make into interpreter modules, across `use` leaves and
/// inline `crate::`, `super::` and `self::` paths.
fn contract_interpreter_references(
    modules: &BTreeMap<String, SplitModule>,
    lists: SplitLists,
) -> Vec<SplitReference> {
    let mut found = Vec::new();
    for (module, analysed) in modules {
        let Some((SplitSide::Contract, from_unit)) = lists.designation(module) else {
            continue;
        };
        for named in analysed.uses.iter().chain(&analysed.inline) {
            let Some(target) = resolve_module(modules, module, &named.segments, 0) else {
                continue;
            };
            if let Some((SplitSide::Interpreter, to_unit)) = lists.designation(&target) {
                found.push(SplitReference {
                    from_unit: from_unit.to_owned(),
                    to_unit: to_unit.to_owned(),
                    file: analysed.file.clone(),
                    line: named.line,
                    path: named.segments.join("::"),
                });
            }
        }
    }
    found
}

/// The sites per (contract module, interpreter module) pair.
fn references_by_pair(
    references: &[SplitReference],
) -> BTreeMap<(String, String), Vec<&SplitReference>> {
    let mut pairs: BTreeMap<(String, String), Vec<&SplitReference>> = BTreeMap::new();
    for reference in references {
        pairs
            .entry((reference.from_unit.clone(), reference.to_unit.clone()))
            .or_default()
            .push(reference);
    }
    pairs
}

/// Disagreements between the references found and the recorded table: a pair that grew or is new
/// names its sites, a pair that shrank or vanished says which number to lower.
fn split_reference_problems(
    references: &[SplitReference],
    recorded: &[(&str, &str, usize)],
) -> Vec<String> {
    let pairs = references_by_pair(references);
    let recorded: BTreeMap<(String, String), usize> = recorded
        .iter()
        .map(|(from, to, count)| ((from.to_string(), to.to_string()), *count))
        .collect();
    let mut problems = Vec::new();
    for ((from, to), sites) in &pairs {
        let allowed = recorded
            .get(&(from.clone(), to.clone()))
            .copied()
            .unwrap_or(0);
        if sites.len() > allowed {
            let mut listed: Vec<String> = sites
                .iter()
                .map(|site| format!("  {}:{} names {}", site.file, site.line, site.path))
                .collect();
            listed.sort();
            problems.push(format!(
                "{from} -> {to}: {} found, {allowed} recorded. A contract module may not reach the interpreter: \
                 move the item to a contract module, or find the new reference among:\n{}",
                sites.len(),
                listed.join("\n")
            ));
        }
    }
    for ((from, to), allowed) in &recorded {
        let found = pairs
            .get(&(from.clone(), to.clone()))
            .map_or(0, |sites| sites.len());
        if found < *allowed {
            problems.push(format!(
                "{from} -> {to}: {found} found, {allowed} recorded; the references went down, so lower \
                 the number in CONTRACT_TO_INTERPRETER to {found}{}",
                if found == 0 { " (delete the row)" } else { "" }
            ));
        }
    }
    problems
}

/// The sources of `runnel/core/src` by path below `src`, without test-only files.
fn core_sources(root: &Path) -> BTreeMap<String, String> {
    let src = root.join("runnel/core/src");
    let mut files = Vec::new();
    source_files(&src, &mut files);
    let test_only = test_only_files(&files);
    files
        .into_iter()
        .filter(|file| !test_only.contains(file))
        .map(|file| {
            (
                relative_path(&src, &file),
                fs::read_to_string(&file).unwrap(),
            )
        })
        .collect()
}

#[test]
fn contract_files_reach_the_interpreter_only_at_recorded_sites() {
    let root = workspace_root();
    let sources = core_sources(&root);
    assert!(!sources.is_empty(), "core sources not found");
    let modules = analyse_modules(&sources, &["crate", "super", "self"]);
    let paths: BTreeSet<String> = modules.keys().cloned().collect();
    let undesignated = SPLIT_LISTS.undesignated(&paths);
    assert!(
        undesignated.is_empty(),
        "core split lists:\n{}",
        undesignated.join("\n")
    );
    let references = contract_interpreter_references(&modules, SPLIT_LISTS);
    let problems = split_reference_problems(&references, CONTRACT_TO_INTERPRETER);
    assert!(
        problems.is_empty(),
        "contract files reach into the interpreter (see the core split notes in docs/architecture/):\n{}",
        problems.join("\n")
    );
}

/// The `runnel_core::<module or item>` paths the production code of `files` names, each with the
/// `file:line` sites. `files` pairs a display path with its text.
fn core_items_named(files: &[(String, String)]) -> BTreeMap<String, Vec<String>> {
    let mut items: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (file, source) in files {
        let (uses, inline) = named_paths(source, &["runnel_core"]);
        for named in uses.iter().chain(&inline) {
            if named.segments.first().map(String::as_str) == Some("runnel_core")
                && let Some(second) = named.segments.get(1)
            {
                items
                    .entry(format!("runnel_core::{second}"))
                    .or_default()
                    .push(format!("{file}:{}", named.line));
            }
        }
    }
    items
}

/// A new item names its sites; an item nobody names any more asks for its row to go.
fn core_item_problems(found: &BTreeMap<String, Vec<String>>, recorded: &[&str]) -> Vec<String> {
    let mut problems = Vec::new();
    for (item, sites) in found {
        if !recorded.contains(&item.as_str()) {
            problems.push(format!(
                "{item} is new in the crates the Runnel Transform binary links; they may only name what \
                 RUNNEL_TRANSFORM_CHAIN_CORE_ITEMS records. Named at:\n{}",
                sites
                    .iter()
                    .map(|site| format!("  {site}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
    }
    for item in recorded {
        if !found.contains_key(*item) {
            problems.push(format!(
                "{item} is recorded but no transform-chain crate names it any more; remove it from RUNNEL_TRANSFORM_CHAIN_CORE_ITEMS"
            ));
        }
    }
    problems
}

#[test]
fn transform_chain_names_only_recorded_core_modules() {
    let root = workspace_root();
    let mut files = Vec::new();
    for member in RUNNEL_TRANSFORM_CHAIN_CRATES {
        let src = root.join(member).join("src");
        assert!(src.is_dir(), "{member}/src not found");
        source_files(&src, &mut files);
    }
    let test_only = test_only_files(&files);
    let sources: Vec<(String, String)> = files
        .iter()
        .filter(|file| !test_only.contains(*file))
        .map(|file| {
            (
                relative_path(&root, file),
                fs::read_to_string(file).unwrap(),
            )
        })
        .collect();
    let problems = core_item_problems(
        &core_items_named(&sources),
        RUNNEL_TRANSFORM_CHAIN_CORE_ITEMS,
    );
    assert!(
        problems.is_empty(),
        "the crates the Runnel Transform binary links name a new runnel-core module (see the core split notes in docs/architecture/):\n{}",
        problems.join("\n")
    );
}

fn synthetic_sources(files: &[(&str, &str)]) -> BTreeMap<String, String> {
    files
        .iter()
        .map(|(path, text)| (path.to_string(), text.to_string()))
        .collect()
}

fn synthetic_lists() -> SplitLists<'static> {
    SplitLists {
        contract: &["engine", "engine::ports"],
        interpreter: &["engine::compile", "interp", "load"],
        facades: &["crate"],
    }
}

#[test]
fn split_scanner_counts_each_contract_reference_into_the_interpreter() {
    let sources = synthetic_sources(&[
        (
            "lib.rs",
            "pub use interp::Thing;\npub mod engine;\npub mod interp;\npub mod load;\n",
        ),
        (
            "engine.rs",
            "use crate::interp::{Other, helper as aid};\nuse crate::Thing;\nuse crate::load::*;\n\
             use std::fmt;\nfn run() { crate::interp::go(); }\n// crate::interp::in_a_comment\n\
             const TEXT: &str = \"crate::interp::in_a_string\";\n\
             #[cfg(test)]\nmod tests {\n    use crate::interp::only_in_tests;\n}\n",
        ),
        (
            "engine/ports.rs",
            "use super::compile::Plan;\nuse super::super::interp::Deep;\n",
        ),
        ("engine/compile.rs", "use crate::interp::Fine;\n"),
        ("interp.rs", "use crate::engine::Fine;\n"),
        ("load.rs", "pub fn go() {}\n"),
    ]);
    let modules = analyse_modules(&sources, &["crate", "super", "self"]);
    let references = contract_interpreter_references(&modules, synthetic_lists());
    let found: Vec<(&str, &str, &str, usize)> = references
        .iter()
        .map(|r| {
            (
                r.from_unit.as_str(),
                r.to_unit.as_str(),
                r.file.as_str(),
                r.line,
            )
        })
        .collect();
    assert_eq!(
        found,
        vec![
            ("engine", "interp", "engine.rs", 1),
            ("engine", "interp", "engine.rs", 1),
            ("engine", "interp", "engine.rs", 2),
            ("engine", "load", "engine.rs", 3),
            ("engine", "interp", "engine.rs", 5),
            ("engine::ports", "engine::compile", "engine/ports.rs", 1),
            ("engine::ports", "interp", "engine/ports.rs", 2),
        ],
        "one site per use leaf and inline path; the interpreter's own references, comments, strings \
         and test modules do not count; a re-export of the facade resolves to the defining module"
    );
}

#[test]
fn split_ratchet_fails_on_a_new_reference_and_asks_to_lower_a_dropped_one() {
    let sources = synthetic_sources(&[
        ("lib.rs", "pub mod engine;\npub mod interp;\n"),
        (
            "engine.rs",
            "use crate::interp::Other;\nuse crate::interp::More;\n",
        ),
        ("interp.rs", "pub struct Other;\npub struct More;\n"),
    ]);
    let modules = analyse_modules(&sources, &["crate", "super", "self"]);
    let references = contract_interpreter_references(&modules, synthetic_lists());
    let new_pair = split_reference_problems(&references, &[]);
    assert_eq!(new_pair.len(), 1);
    assert!(
        new_pair[0].contains("engine -> interp: 2 found, 0 recorded")
            && new_pair[0].contains("engine.rs:1")
            && new_pair[0].contains("engine.rs:2"),
        "{new_pair:?}"
    );
    let grown = split_reference_problems(&references, &[("engine", "interp", 1)]);
    assert!(grown[0].contains("2 found, 1 recorded"), "{grown:?}");
    assert!(split_reference_problems(&references, &[("engine", "interp", 2)]).is_empty());
    let dropped = split_reference_problems(&references, &[("engine", "interp", 3)]);
    assert!(
        dropped[0].contains("lower the number in CONTRACT_TO_INTERPRETER to 2"),
        "{dropped:?}"
    );
    let gone = split_reference_problems(&[], &[("engine", "interp", 1)]);
    assert!(gone[0].contains("(delete the row)"), "{gone:?}");
}

#[test]
fn split_lists_pick_the_longest_entry_and_report_modules_on_no_side() {
    let lists = synthetic_lists();
    assert_eq!(
        lists.designation("engine::ports::sink"),
        Some((SplitSide::Contract, "engine::ports"))
    );
    assert_eq!(
        lists.designation("engine::compile::extra"),
        Some((SplitSide::Interpreter, "engine::compile"))
    );
    assert_eq!(
        lists.designation("engine::other"),
        Some((SplitSide::Contract, "engine"))
    );
    assert_eq!(lists.designation("enginex"), None, "a prefix ends at `::`");
    let modules: BTreeSet<String> = ["crate", "engine", "engine::compile", "enginex"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let problems = lists.undesignated(&modules);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`enginex` is on no side"))
    );
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`engine::ports` names no module"))
    );
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`interp` names no module"))
    );
}

#[test]
fn use_trees_expand_groups_aliases_self_and_globs() {
    let (uses, inline) = named_paths(
        "pub(crate) use a::b::{\n    c,\n    d::{e as f, self},\n    g::*,\n};\nuse ::std::fmt;\nlet x = crate::m::T::<u8>::new(1);\n",
        &["crate"],
    );
    let leaves: Vec<(String, String, usize)> = uses
        .iter()
        .map(|named| (named.segments.join("::"), named.name.clone(), named.line))
        .collect();
    assert_eq!(
        leaves,
        vec![
            ("a::b::c".to_owned(), "c".to_owned(), 2),
            ("a::b::d::e".to_owned(), "f".to_owned(), 3),
            ("a::b::d".to_owned(), "d".to_owned(), 3),
            ("a::b::g".to_owned(), "*".to_owned(), 4),
        ],
        "each leaf keeps its own line"
    );
    assert_eq!(inline.len(), 1);
    assert_eq!(inline[0].segments.join("::"), "crate::m::T");
    assert_eq!(inline[0].line, 7);
}

#[test]
fn transform_chain_item_ratchet_fails_on_a_new_module_and_on_a_stale_row() {
    let files = vec![(
        "transform/cli/src/main.rs".to_owned(),
        "use runnel_core::{commit::Pointer, execution::Limits};\nfn f() { runnel_core::mapping::map(); }\n\
         #[cfg(test)]\nmod tests { use runnel_core::secrets::X; }\n"
            .to_owned(),
    )];
    let found = core_items_named(&files);
    assert_eq!(
        found.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "runnel_core::commit",
            "runnel_core::execution",
            "runnel_core::mapping"
        ]
    );
    assert!(
        core_item_problems(
            &found,
            &[
                "runnel_core::commit",
                "runnel_core::execution",
                "runnel_core::mapping"
            ]
        )
        .is_empty()
    );
    let new = core_item_problems(&found, &["runnel_core::commit", "runnel_core::execution"]);
    assert_eq!(new.len(), 1);
    assert!(
        new[0].contains("runnel_core::mapping is new")
            && new[0].contains("transform/cli/src/main.rs:2"),
        "{new:?}"
    );
    let stale = core_item_problems(
        &found,
        &[
            "runnel_core::commit",
            "runnel_core::execution",
            "runnel_core::mapping",
            "runnel_core::gone",
        ],
    );
    assert!(
        stale[0].contains("runnel_core::gone is recorded"),
        "{stale:?}"
    );
}

#[test]
fn neutral_scan_errors_on_a_member_without_sources_and_tolerates_a_planned_crate() {
    let root = Path::new("/ws");
    let members = vec![
        ("runnel-core".to_owned(), root.join("runnel/core")),
        ("hollow".to_owned(), root.join("common/hollow")),
    ];
    let planned = [("runnel-contract", "common/contract")];
    let exists = |path: &Path| path == root.join("runnel/core/src");
    let dirs = neutral_source_dirs(
        root,
        &members,
        &["runnel-core", "runnel-contract"],
        &planned,
        &exists,
    );
    assert_eq!(
        dirs,
        Ok(vec![root.join("runnel/core/src")]),
        "a planned crate with no directory is skipped"
    );
    let created = |path: &Path| path == root.join("common/contract/src");
    assert_eq!(
        neutral_source_dirs(root, &[], &["runnel-contract"], &planned, &created),
        Ok(vec![root.join("common/contract/src")]),
        "the planned directory is scanned as soon as it exists"
    );
    let problems = neutral_source_dirs(root, &members, &["hollow"], &planned, &exists).unwrap_err();
    assert!(
        problems[0].contains("`hollow` is a workspace member")
            && problems[0].contains("common/hollow/src"),
        "{problems:?}"
    );
    let unknown = neutral_source_dirs(root, &members, &["mystery"], &planned, &exists).unwrap_err();
    assert!(
        unknown[0].contains("neither a workspace member nor in PLANNED_NEUTRAL_CRATES"),
        "{unknown:?}"
    );
}

#[test]
fn pipeline_create_has_no_socket_client_or_secret_resolution_path() {
    let root = workspace_root();
    for file in [
        "runnel/cli/src/commands/pipeline.rs",
        "runnel/cli/src/commands/pipeline/create.rs",
        "runnel/cli/src/commands/pipeline/list.rs",
        "runnel/cli/src/commands/pipeline/selection.rs",
        "runnel/cli/src/commands/pipeline/install.rs",
        "runnel/cli/src/commands/pipeline/interactive.rs",
    ] {
        let source = fs::read_to_string(root.join(file)).unwrap();
        for forbidden in [
            "reqwest",
            "runnel_http",
            "runnel_gcs",
            "HttpPort",
            "SecretPort",
            "source_client",
            "discover_catalog",
            "with_ports",
            "with_http_components",
            "TcpStream",
            "TcpListener",
            "UdpSocket",
            "std::net",
            "std::process::Command",
            "composition::secrets",
            "std::env::var",
        ] {
            assert!(
                !source.contains(forbidden),
                "{file} must remain offline: {forbidden}"
            );
        }
    }
}

/// The crates that write rows, files or tables for a destination, or read what they wrote. Each
/// takes the names of the output contract's columns from `runnel_core::output_contract` and never
/// spells one itself, so a column renamed or added is one change in the core.
const CONTRACT_NAME_CRATES: &[&str] = &[
    "adapters/clickhouse",
    "adapters/databricks",
    "adapters/duckdb",
    "adapters/iceberg",
    "adapters/kafka",
    "adapters/local",
    "adapters/mssql",
    "adapters/mysql",
    "adapters/postgres",
    "adapters/redshift",
    "adapters/runnel-view",
    "adapters/snowflake",
    "common/formats",
    "providers/aws/s3",
    "providers/azure/blob",
    "providers/gcp/bigquery",
    "providers/gcp/gcs",
];

/// Every column name the output contract defines or retired, which no destination crate may spell
/// in production code.
fn contract_names() -> Vec<&'static str> {
    use runnel_core::output_contract as contract;
    let mut names = vec![
        contract::PAYLOAD_COLUMN,
        contract::FILES_COLUMN,
        contract::RETIRED_ORDINAL_COLUMN,
        contract::RETIRED_PAYLOAD_COLUMN,
        "_runnel_payload",
    ];
    names.extend(contract::CONTROL_COLUMNS.iter().map(|column| column.name));
    names.extend(contract::FILE_LANDING_COLUMNS);
    names
}

/// The contract column names a production line spells, as a whole identifier. A comment line spells
/// nothing.
fn contract_name_hits(line: &str, names: &[&'static str]) -> Vec<&'static str> {
    if line.trim_start().starts_with("//") {
        return Vec::new();
    }
    let identifier = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let bytes = line.as_bytes();
    names
        .iter()
        .copied()
        .filter(|name| {
            line.match_indices(name).any(|(at, _)| {
                (at == 0 || !identifier(bytes[at - 1]))
                    && bytes
                        .get(at + name.len())
                        .is_none_or(|byte| !identifier(*byte))
            })
        })
        .collect()
}

#[test]
fn destination_crates_spell_no_contract_column_name() {
    let root = workspace_root();
    let names = contract_names();
    let mut found = Vec::new();
    for member in CONTRACT_NAME_CRATES {
        let mut files = Vec::new();
        source_files(&root.join(member).join("src"), &mut files);
        for file in files {
            let source = fs::read_to_string(&file).unwrap();
            for line in non_test_source(&source) {
                for hit in contract_name_hits(line, &names) {
                    found.push(format!(
                        "{} spells {hit}",
                        file.strip_prefix(&root).unwrap().display()
                    ));
                }
            }
        }
    }
    assert!(
        found.is_empty(),
        "take the name from runnel_core::output_contract instead:\n{}",
        found.join("\n")
    );
}

#[test]
fn contract_name_scanner_flags_a_whole_name_in_code_not_in_a_comment() {
    let names = contract_names();
    assert_eq!(
        contract_name_hits("let c = \"_runnel_record_json\";", &names),
        vec!["_runnel_record_json"]
    );
    assert_eq!(
        contract_name_hits("SELECT x AS \"_runnel_raw_id\"", &names),
        vec!["_runnel_raw_id"]
    );
    assert!(contract_name_hits("// _runnel_record_json holds the record", &names).is_empty());
    // A longer identifier that contains a name is another name.
    assert!(contract_name_hits("let c = \"_runnel_record_json_copy\";", &names).is_empty());
    assert!(contract_name_hits("let c = \"my_runnel_raw_id\";", &names).is_empty());
}

/// The destination types the binary registers, as the names `main.rs` gives to the registry: the
/// first argument of the runtime registration and the declarations for unavailable types.
fn registered_destination_types() -> BTreeSet<String> {
    let source =
        fs::read_to_string(workspace_root().join("common/destinations/src/lib.rs")).unwrap();
    let mut found = BTreeSet::new();
    for call in [
        "register_runtime(",
        "register_unavailable(",
        "register_not_compiled(",
        "register_uncompiled_destination(",
    ] {
        for (at, _) in source.match_indices(call) {
            let rest = source[at + call.len()..].trim_start();
            if let Some(rest) = rest.strip_prefix('"')
                && let Some(end) = rest.find('"')
            {
                found.insert(rest[..end].to_owned());
            }
        }
    }
    found
}

/// Where the conformance test of a destination type lives: the tests directory that holds a test
/// named `conforms_to_output_contract`, which must call `conformance::verify`. The object
/// destinations write through the shared Parquet and Avro sink, so one test over that sink serves
/// them, and each of them must use the sink.
const CONFORMANCE_HOMES: &[(&str, &str, &str)] = &[
    ("azure_blob", "common/formats", "providers/azure/blob"),
    ("bigquery", "providers/gcp/bigquery", ""),
    ("clickhouse", "adapters/clickhouse", ""),
    ("databricks", "adapters/databricks", ""),
    ("devnull", "common/destinations", ""),
    ("duckdb", "adapters/duckdb", ""),
    ("gcs", "common/formats", "providers/gcp/gcs"),
    ("kafka", "adapters/kafka", ""),
    ("local", "common/formats", "runnel/cli"),
    ("mssql", "adapters/mssql", ""),
    ("mysql", "adapters/mysql", ""),
    ("postgres", "adapters/postgres", ""),
    ("pubsub", "providers/gcp/pubsub", ""),
    ("redshift", "adapters/redshift", ""),
    ("s3", "common/formats", "providers/aws/s3"),
    ("sheets", "adapters/sheets", ""),
    ("snowflake", "adapters/snowflake", ""),
];

/// The destination types that do not deliver the contract yet, each with the reason. Every other
/// registered destination type has a conformance test, which the test below requires; a type is on
/// this list or has that test, never both and never neither. Removing a type from the list means
/// writing its test.
const EXEMPT_DESTINATIONS: [(&str, &str); 0] = [];

/// The reason a destination type is exempt from the contract, or `None` when it must conform.
fn exemption(destination_type: &str) -> Option<&'static str> {
    EXEMPT_DESTINATIONS
        .iter()
        .find(|(name, _)| *name == destination_type)
        .map(|(_, reason)| *reason)
}

/// Whether the tests of a destination crate hold its conformance test, and every test of that name
/// calls `conformance::verify`, which judges the rows the destination wrote. The name alone does not
/// count: a test that only encodes a row proves nothing about what the runtime emits.
fn has_conformance_test(crate_dir: &str) -> bool {
    let mut files = Vec::new();
    source_files(&workspace_root().join(crate_dir).join("tests"), &mut files);
    let mut found = false;
    for file in &files {
        for body in conformance_test_bodies(&fs::read_to_string(file).unwrap()) {
            if !body.contains("conformance::verify(") {
                return false;
            }
            found = true;
        }
    }
    found
}

/// The text of every function whose name ends in `conforms_to_output_contract`, from its signature
/// to the closing brace at the same indentation. A test function that is not nested in a module
/// ends at a brace in column 0, which rustfmt keeps.
fn conformance_test_bodies(text: &str) -> Vec<String> {
    let mut bodies = Vec::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let trimmed = line.trim_start();
        if !(trimmed.starts_with("fn ") && trimmed.contains("conforms_to_output_contract()")) {
            continue;
        }
        let closing = format!("{}}}", &line[..line.len() - trimmed.len()]);
        let mut body = format!("{line}\n");
        for next in lines.by_ref() {
            body.push_str(next);
            body.push('\n');
            if next == closing {
                break;
            }
        }
        bodies.push(body);
    }
    bodies
}

#[test]
fn the_conformance_test_body_is_read_from_its_own_signature_to_its_closing_brace() {
    let judged = "#[test]\nfn conforms_to_output_contract() {\n    conformance::verify(&facts, &rows).unwrap();\n}\n";
    let bodies = conformance_test_bodies(judged);
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].contains("conformance::verify("));

    // A test that only has the name, and a call in another function, does not count.
    let named = "#[test]\nfn conforms_to_output_contract() {\n    assert!(true);\n}\n\nfn other() {\n    conformance::verify(&a, &b);\n}\n";
    let bodies = conformance_test_bodies(named);
    assert_eq!(bodies.len(), 1);
    assert!(!bodies[0].contains("conformance::verify("));

    // A test nested in a module ends at the brace of its own indentation.
    let nested = "mod unit {\n    #[test]\n    fn parquet_conforms_to_output_contract() {\n        conformance::verify(&facts, &rows).unwrap();\n    }\n    fn other() {}\n}\n";
    let bodies = conformance_test_bodies(nested);
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].contains("conformance::verify("));
    assert!(!bodies[0].contains("other"));
}

#[test]
fn every_registered_destination_type_conforms_to_the_output_contract_or_is_exempt() {
    let registered = registered_destination_types();
    assert!(
        registered.len() >= 10,
        "the scan of the destinations crate found only {registered:?}"
    );
    let mut problems = Vec::new();
    for destination_type in &registered {
        let exemption = exemption(destination_type);
        let home = CONFORMANCE_HOMES
            .iter()
            .find(|(name, _, _)| name == destination_type);
        match (exemption, home) {
            (Some(reason), None) if reason.trim().len() >= 20 => {}
            (Some(_), None) => problems.push(format!("{destination_type}: the reason is empty")),
            (Some(_), Some(_)) => problems.push(format!(
                "{destination_type}: exempt and also has a conformance test; remove the exemption"
            )),
            (None, None) => problems.push(format!(
                "{destination_type}: no conformance test and no exemption"
            )),
            (None, Some((_, tests, writer))) => {
                if !has_conformance_test(tests) {
                    problems.push(format!(
                        "{destination_type}: {tests}/tests has no conforms_to_output_contract test that calls conformance::verify"
                    ));
                }
                if !writer.is_empty() {
                    let manifest =
                        fs::read_to_string(workspace_root().join(writer).join("Cargo.toml"))
                            .unwrap();
                    if !manifest.contains("runnel-formats") {
                        problems.push(format!(
                            "{destination_type}: {writer} does not write through the shared sink"
                        ));
                    }
                }
            }
        }
    }
    for (name, _) in EXEMPT_DESTINATIONS {
        if !registered.contains(name) {
            problems.push(format!(
                "{name}: exempt but not a registered destination type"
            ));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// The destination types that derive the control values of every row and discard the row. They
/// have a conformance test, and their `control_columns` capability is false because no row carries
/// the columns anywhere.
const DISCARDING_DESTINATIONS: [&str; 1] = ["devnull"];

/// The `control_columns` capability of a native run says whether each row carries the `_runnel_*`
/// control columns. A destination type with a conformance test writes them, so the flag must say
/// so, and the flag may be false only for a type that discards its rows.
#[test]
fn the_control_columns_capability_agrees_with_the_conformance_registration() {
    use runnel_core::destinations::{DestinationOperation, capabilities};
    // Registering twice is refused; a registry another test filled is as good.
    let _ = runnel_destinations::register();
    let mut checked = 0;
    let mut problems = Vec::new();
    for (destination_type, _, _) in CONFORMANCE_HOMES {
        // A type this build does not compile has no declaration to read.
        let Some(declared) = capabilities(destination_type, DestinationOperation::NativeRun) else {
            continue;
        };
        checked += 1;
        let writes_columns = !DISCARDING_DESTINATIONS.contains(destination_type);
        if declared.control_columns != writes_columns {
            problems.push(format!(
                "{destination_type}: control_columns is {} but its conformance test says it {}",
                declared.control_columns,
                if writes_columns {
                    "writes the columns"
                } else {
                    "discards its rows"
                }
            ));
        }
    }
    assert!(checked > 0, "no registered destination type is compiled");
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

// ---------------------------------------------------------------------------------------------
// Companion store boundary guard.
//
// Runnel Transform and Runnel Enrich read and write only through Runnel. They may depend on `runnel-core`, on
// `runnel-runtime`, on the crate of their own family and on the adapter crates through their
// registration function alone; they may not name a provider or a store type. Where the code
// still does, the violation is recorded below, counted, with the unit that removes it. Both lists
// are ratchets: a new violation fails the test, and so does an entry that no longer matches, so a
// list can only shrink.
// ---------------------------------------------------------------------------------------------

/// The crates of the two companions: the two binaries and the two libraries.
const COMPANION_CRATES: &[&str] = &[
    "runnel-transform-cli",
    "runnel-enrich-cli",
    "runnel-transform",
    "runnel-enrich-engine",
];

/// The library each companion binary is built on. A companion library depends on no workspace crate.
const COMPANION_FAMILY: &[(&str, &str)] = &[
    ("runnel-transform-cli", "runnel-transform"),
    ("runnel-enrich-cli", "runnel-enrich-engine"),
];

/// The adapter crates a companion may depend on, to call their `register` function and nothing else.
const REGISTRATION_ONLY: &[&str] = &[
    "runnel-azure-blob",
    "runnel-bigquery",
    "runnel-databricks",
    "runnel-destinations",
    "runnel-duckdb",
    "runnel-files",
    "runnel-gcs",
    "runnel-iceberg",
    "runnel-local",
    "runnel-mssql",
    "runnel-mysql",
    "runnel-postgres",
    "runnel-s3",
    "runnel-view",
];

/// The crates whose items a companion may not name, as Rust paths: the adapters (other than their
/// `register` function), the storage clients and the transport and format crates under them.
const COMPANION_PROVIDER_PATHS: &[&str] = &[
    "runnel_azure_blob",
    "runnel_azure_blob_client",
    "runnel_bigquery",
    "runnel_databricks",
    "runnel_destinations",
    "runnel_duckdb",
    "runnel_files",
    "runnel_formats",
    "runnel_gcp_auth",
    "runnel_gcs",
    "runnel_gcs_client",
    "runnel_http",
    "runnel_iceberg",
    "runnel_local",
    "runnel_mssql",
    "runnel_mysql",
    "runnel_object_store",
    "runnel_postgres",
    "runnel_pubsub",
    "runnel_s3",
    "runnel_s3_client",
    "runnel_secret_manager",
    "runnel_view",
];

/// Items of the runtime library that are object-store paths, which companions should stop using directly.
const COMPANION_STORE_ITEMS: &[&str] = &[
    "ProcessStore",
    "runnel_runtime::object",
    "runnel_runtime::process_store",
];

/// Workspace dependencies of a companion crate outside the boundary: `(crate, dependency, reason)`.
/// The third field is why the entry still exists or `permanent:` and the reason.
const COMPANION_DEPENDENCY_RATCHET: &[(&str, &str, &str)] = &[
    (
        "runnel-enrich-cli",
        "runnel-formats",
        "pending: route format writes through runtime",
    ),
    (
        "runnel-enrich-cli",
        "runnel-gcp-auth",
        "permanent: the Vertex client of Runnel Enrich",
    ),
    (
        "runnel-enrich-cli",
        "runnel-gcs-client",
        "permanent: the batch job files are GCS objects Vertex reads",
    ),
    (
        "runnel-enrich-cli",
        "runnel-http",
        "permanent: the Vertex client of Runnel Enrich",
    ),
    (
        "runnel-transform-cli",
        "runnel-formats",
        "pending: route format writes through runtime",
    ),
];

/// Names of a provider or a store in a companion's source: `(file, name, count, reason)`.
const COMPANION_SOURCE_RATCHET: &[(&str, &str, usize, &str)] = &[
    (
        "enrich/cli/src/batch/blobs.rs",
        "runnel_gcs_client",
        1,
        "permanent: the batch job files are GCS objects Vertex reads",
    ),
    (
        "enrich/cli/src/documents.rs",
        "runnel_gcs",
        1,
        "pending: route document stores through runtime",
    ),
    (
        "enrich/cli/src/documents.rs",
        "runnel_local",
        1,
        "pending: route document stores through runtime",
    ),
    (
        "enrich/cli/src/enrich.rs",
        "runnel_formats",
        1,
        "pending: route format writes through runtime",
    ),
    (
        "enrich/cli/src/models.rs",
        "runnel_gcp_auth",
        3,
        "permanent: the Vertex client of Runnel Enrich",
    ),
    (
        "enrich/cli/src/output.rs",
        "runnel_formats",
        1,
        "pending: route format writes through runtime",
    ),
    (
        "enrich/cli/src/output.rs",
        "runnel_runtime::object",
        1,
        "pending: route object writes through runtime",
    ),
    (
        "enrich/cli/src/plan.rs",
        "runnel_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "enrich/cli/src/run.rs",
        "runnel_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "enrich/cli/src/run.rs",
        "runnel_iceberg",
        1,
        "pending: route Iceberg publication through runtime",
    ),
    (
        "enrich/cli/src/taxonomy/candidates.rs",
        "runnel_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "enrich/cli/src/validate.rs",
        "runnel_files",
        2,
        "pending: route file reads through runtime",
    ),
    (
        "enrich/cli/src/vertex.rs",
        "runnel_gcp_auth",
        2,
        "permanent: the Vertex client of Runnel Enrich",
    ),
    (
        "enrich/cli/src/vertex.rs",
        "runnel_http",
        1,
        "permanent: the Vertex client of Runnel Enrich",
    ),
    (
        "enrich/cli/src/vertex/batch.rs",
        "runnel_gcp_auth",
        1,
        "permanent: the Vertex client of Runnel Enrich",
    ),
    (
        "transform/cli/src/command.rs",
        "runnel_iceberg",
        1,
        "pending: route Iceberg publication through runtime",
    ),
    (
        "transform/cli/src/transform/run.rs",
        "runnel_files",
        1,
        "pending: route file reads through runtime",
    ),
    (
        "transform/cli/src/validate.rs",
        "runnel_files",
        2,
        "pending: route file reads through runtime",
    ),
    (
        "transform/cli/src/validate.rs",
        "runnel_formats",
        1,
        "pending: route format writes through runtime",
    ),
    (
        "transform/cli/src/validate.rs",
        "runnel_view",
        1,
        "pending: route view reads through runtime",
    ),
];

fn companion_dependency_violations(members: &[Member]) -> BTreeSet<(String, String)> {
    let workspace: BTreeSet<&str> = members.iter().map(|member| member.name.as_str()).collect();
    let mut found = BTreeSet::new();
    for member in members
        .iter()
        .filter(|m| COMPANION_CRATES.contains(&m.name.as_str()))
    {
        let family = COMPANION_FAMILY
            .iter()
            .find(|(binary, _)| *binary == member.name)
            .map(|(_, library)| *library);
        for dependency in member
            .dependencies
            .iter()
            .filter(|d| workspace.contains(d.as_str()))
        {
            let allowed = dependency == CORE
                || dependency == RUNTIME
                || Some(dependency.as_str()) == family
                || REGISTRATION_ONLY.contains(&dependency.as_str());
            if !allowed {
                found.insert((member.name.clone(), dependency.clone()));
            }
        }
    }
    found
}

/// The provider and store names on one line of a companion's source. A path into an adapter crate
/// is a hit unless it is the crate's `register` function.
fn companion_boundary_hits(line: &str) -> Vec<&'static str> {
    let code = code_only(line);
    let mut hits = Vec::new();
    for name in COMPANION_PROVIDER_PATHS {
        let needle = format!("{name}::");
        let mut from = 0;
        while let Some(at) = code[from..].find(&needle) {
            let start = from + at;
            let after = start + needle.len();
            let boundary = code[..start]
                .chars()
                .next_back()
                .is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
            if boundary && !code[after..].starts_with("register") {
                hits.push(*name);
            }
            from = after;
        }
    }
    for item in COMPANION_STORE_ITEMS {
        let mut from = 0;
        while let Some(at) = code[from..].find(item) {
            let start = from + at;
            let end = start + item.len();
            let before = code[..start].chars().next_back();
            let after = code[end..].chars().next();
            let whole = before.is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
                && after.is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
            if whole {
                hits.push(*item);
            }
            from = end;
        }
    }
    hits
}

fn companion_source_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for crate_dir in [
        "transform/cli",
        "transform/engine",
        "enrich/cli",
        "enrich/engine",
    ] {
        source_files(&root.join(crate_dir).join("src"), &mut files);
    }
    files
}

#[test]
fn companions_depend_only_on_the_core_the_runtime_their_family_and_registrations() {
    let found = companion_dependency_violations(&members());
    let recorded: BTreeSet<(String, String)> = COMPANION_DEPENDENCY_RATCHET
        .iter()
        .map(|(from, to, _)| ((*from).to_owned(), (*to).to_owned()))
        .collect();
    let new: Vec<_> = found.difference(&recorded).collect();
    let stale: Vec<_> = recorded.difference(&found).collect();
    assert!(
        new.is_empty() && stale.is_empty(),
        "companion dependencies outside the boundary of K4. New (remove them): {new:?}. Recorded but gone (remove the entry): {stale:?}"
    );
}

#[test]
fn companion_sources_name_no_provider_or_store_type_beyond_the_recorded_sites() {
    let root = workspace_root();
    let files = companion_source_files(&root);
    assert!(!files.is_empty(), "companion sources not found");
    let measured = count_hits(&root, &files, companion_boundary_hits);
    assert_ratchet(
        "a companion names a provider or a store type; go through the runtime registry, or record the count with its unit",
        &measured,
        &ratchet_records(
            COMPANION_SOURCE_RATCHET
                .iter()
                .map(|(file, name, count, unit)| (format!("{file} ({name})"), *count, *unit)),
        ),
    );
}

#[test]
fn the_companion_boundary_scanner_flags_a_planted_provider_path_and_spares_registration() {
    assert_eq!(
        companion_boundary_hits("let store = runnel_gcs::GcsStore::new();"),
        vec!["runnel_gcs"]
    );
    assert_eq!(
        companion_boundary_hits("use runnel_local::{LocalStore, register_local};"),
        vec!["runnel_local"]
    );
    assert!(companion_boundary_hits("runnel_gcs::register_gcs()?;").is_empty());
    assert!(companion_boundary_hits("// runnel_gcs::GcsStore in a comment").is_empty());
    assert!(companion_boundary_hits("let name = \"runnel_gcs::GcsStore\";").is_empty());
    assert_eq!(
        companion_boundary_hits("enum ProcessStore {}"),
        vec!["ProcessStore"]
    );
    assert!(companion_boundary_hits("struct ProcessStores;").is_empty());
    assert!(companion_boundary_hits("my_runnel_gcs::X").is_empty());
}

#[test]
fn the_companion_dependency_rule_bites_on_a_new_adapter_client_and_spares_the_boundary() {
    let runnel_transform_cli = "[package]\nname = \"runnel-transform-cli\"\n[dependencies]\nrunnel-core = { path = \"x\" }\nrunnel-runtime = { path = \"x\" }\nrunnel-transform = { path = \"x\" }\nrunnel-gcs = { path = \"x\" }\nrunnel-s3-client = { path = \"x\" }\n";
    let members = vec![
        fixture_member("runnel-transform-cli", runnel_transform_cli),
        fixture_member("runnel-core", "[package]\nname = \"runnel-core\"\n"),
        fixture_member("runnel-runtime", "[package]\nname = \"runnel-runtime\"\n"),
        fixture_member(
            "runnel-transform",
            "[package]\nname = \"runnel-transform\"\n",
        ),
        fixture_member("runnel-gcs", "[package]\nname = \"runnel-gcs\"\n"),
        fixture_member(
            "runnel-s3-client",
            "[package]\nname = \"runnel-s3-client\"\n",
        ),
    ];
    assert_eq!(
        companion_dependency_violations(&members),
        BTreeSet::from([(
            "runnel-transform-cli".to_owned(),
            "runnel-s3-client".to_owned()
        )])
    );
}
