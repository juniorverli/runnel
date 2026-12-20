//! The destination runtimes that run through the commit protocol's object path, and the one
//! registration every binary calls.
//!
//! The GCS, local directory, Amazon S3 and Azure Blob Storage runtimes live here, not in their
//! adapter crates: they share the run path of `runnel-runtime`, and that crate reaches the GCS and
//! local adapters, so an adapter holding its runtime would close a dependency cycle. A binary
//! (`runnel`, `runnel-transform`, `runnel-enrich`) calls [`register`] and lists no destination itself.
#[cfg(feature = "azure")]
mod azure;
pub mod devnull;
#[cfg(any(feature = "s3", feature = "azure", feature = "localfs"))]
mod failure;
#[cfg(all(feature = "files", any(feature = "s3", feature = "azure")))]
mod files_stores;
#[cfg(feature = "gcs")]
mod gcs;
#[cfg(feature = "localfs")]
mod local;
#[cfg(feature = "s3")]
mod s3;

#[cfg(feature = "azure")]
pub use azure::AzureBlobRuntime;
#[cfg(feature = "gcs")]
pub use gcs::GcsRuntime;
#[cfg(feature = "localfs")]
pub use local::LocalRuntime;
#[cfg(feature = "s3")]
pub use s3::S3Runtime;

/// Registers every destination of this build, once: the Iceberg table rules and the secret
/// reference syntaxes every build needs, each destination type its features compile in with its
/// contract and its runtime, and every other type as not compiled (naming the feature) or not
/// available in this release. A binary lists no destination itself, so a destination added here
/// reaches `runnel`, `runnel-transform` and `runnel-enrich` together. Idempotent.
///
/// # Errors
/// The stable message of the registration the core rejected.
pub fn register() -> Result<(), &'static str> {
    // The Iceberg table rules validate offline in every build; publishing needs the `iceberg` feature.
    runnel_iceberg::register();
    // The environment syntax in every build, the Secret Manager syntax when the cloud adapter is
    // compiled in (or the local file syntax without it).
    runnel_runtime::composition::register_secret_syntaxes();
    register_object_stores()?;
    #[cfg(feature = "events")]
    runnel_runtime::events::register_validation();
    // The origin of a `runnel-view` source is another pipeline's committed view, read through
    // the store its destination's runtime opens. An opener registered before this one is kept.
    #[cfg(feature = "view")]
    runnel_view::register(std::sync::Arc::new(open_origin))
        .map_err(|_| "runnel-view source registration rejected")?;
    // Parquet, CSV, JSON, JSONL, Avro, ORC and Excel (.xlsx) files under local `file:///`,
    // Cloud Storage (`gs://`), Amazon S3 (`s3://`) or Azure Blob Storage (`az://`) prefixes. A
    // scheme is read only in a build with the feature of its store; the others are refused when
    // the document is loaded.
    #[cfg(feature = "files")]
    runnel_files::register_configured(
        FILES_SCHEMES,
        std::sync::Arc::new(
            |scheme: &str,
             bucket: &str,
             settings: &runnel_files::StoreSettings|
             -> Result<
                Box<dyn runnel_core::sources::SourceObjectStore>,
                runnel_core::execution::ExecutionError,
            > {
                match scheme {
                    "file" => Ok(Box::new(runnel_files::LocalDirectorySourceStore::new())),
                    #[cfg(feature = "cloud-control")]
                    "gs" => Ok(Box::new(runnel_gcs::GcsObjectStore::new(
                        bucket.to_owned(),
                        runnel_gcs_client::GoogleStorageClient::default(),
                    ))),
                    #[cfg(feature = "s3")]
                    "s3" => files_stores::open_s3(bucket, settings),
                    #[cfg(feature = "azure")]
                    "az" => files_stores::open_azure(bucket, settings),
                    _ => {
                        let _ = (bucket, settings);
                        Err(runnel_core::execution::ExecutionError::Configuration)
                    }
                }
            },
        ),
    )
    .map_err(|_| "files source registration rejected")?;
    #[cfg(not(feature = "localfs"))]
    runnel_core::destinations::register_not_compiled("local", "localfs", None)
        .map_err(|_| "local unavailable-adapter registration rejected")?;
    #[cfg(feature = "bigquery")]
    {
        runnel_bigquery::bigquery_control::register()
            .map_err(|_| "BigQuery destination registration rejected")?;
        runnel_bigquery::register_source().map_err(|_| "BigQuery source registration rejected")?;
    }
    #[cfg(not(feature = "bigquery"))]
    runnel_runtime::composition::register_uncompiled_destination("bigquery", "bigquery")
        .map_err(|_| "BigQuery unavailable-adapter registration rejected")?;
    #[cfg(feature = "databricks")]
    runnel_databricks::register().map_err(|_| "Databricks destination registration rejected")?;
    #[cfg(not(feature = "databricks"))]
    runnel_runtime::composition::register_uncompiled_destination("databricks", "databricks")
        .map_err(|_| "Databricks unavailable-adapter registration rejected")?;
    #[cfg(feature = "mssql")]
    {
        runnel_mssql::register().map_err(|_| "SQL Server destination registration rejected")?;
        runnel_mssql::register_source().map_err(|_| "SQL Server source registration rejected")?;
    }
    #[cfg(not(feature = "mssql"))]
    runnel_runtime::composition::register_uncompiled_destination("mssql", "mssql")
        .map_err(|_| "SQL Server unavailable-adapter registration rejected")?;
    #[cfg(feature = "mysql")]
    {
        runnel_mysql::register().map_err(|_| "MySQL destination registration rejected")?;
        runnel_mysql::register_source().map_err(|_| "MySQL source registration rejected")?;
    }
    #[cfg(not(feature = "mysql"))]
    runnel_runtime::composition::register_uncompiled_destination("mysql", "mysql")
        .map_err(|_| "MySQL unavailable-adapter registration rejected")?;
    #[cfg(feature = "duckdb")]
    {
        runnel_duckdb::register().map_err(|_| "DuckDB destination registration rejected")?;
        runnel_duckdb::register_source().map_err(|_| "DuckDB source registration rejected")?;
    }
    #[cfg(not(feature = "duckdb"))]
    runnel_runtime::composition::register_uncompiled_destination("duckdb", "duckdb")
        .map_err(|_| "DuckDB unavailable-adapter registration rejected")?;
    #[cfg(feature = "postgres-destination")]
    runnel_postgres::destination::register_destination()
        .map_err(|_| "PostgreSQL destination registration rejected")?;
    #[cfg(not(feature = "postgres-destination"))]
    runnel_runtime::composition::register_uncompiled_destination(
        "postgres",
        "postgres-destination",
    )
    .map_err(|_| "PostgreSQL destination unavailable-adapter registration rejected")?;
    devnull::register_devnull()?;
    runnel_core::destinations::register_runtime(
        "devnull",
        std::sync::Arc::new(devnull::DevNullRuntime),
    );
    #[cfg(feature = "sheets")]
    runnel_sheets::destination::register_destination()?;
    #[cfg(not(feature = "sheets"))]
    runnel_runtime::composition::register_uncompiled_destination("sheets", "sheets")
        .map_err(|_| "Google Sheets destination unavailable-adapter registration rejected")?;
    #[cfg(feature = "pubsub")]
    runnel_pubsub::destination::register_destination()?;
    #[cfg(not(feature = "pubsub"))]
    runnel_runtime::composition::register_uncompiled_destination("pubsub", "pubsub")
        .map_err(|_| "Pub/Sub destination unavailable-adapter registration rejected")?;
    #[cfg(feature = "kafka")]
    runnel_kafka::register().map_err(|_| "Kafka destination registration rejected")?;
    #[cfg(not(feature = "kafka"))]
    runnel_runtime::composition::register_uncompiled_destination("kafka", "kafka")
        .map_err(|_| "Kafka destination unavailable-adapter registration rejected")?;
    #[cfg(feature = "snowflake")]
    runnel_snowflake::register().map_err(|_| "Snowflake destination registration rejected")?;
    #[cfg(not(feature = "snowflake"))]
    runnel_runtime::composition::register_uncompiled_destination("snowflake", "snowflake")
        .map_err(|_| "Snowflake unavailable-adapter registration rejected")?;
    #[cfg(feature = "clickhouse")]
    runnel_clickhouse::register().map_err(|_| "ClickHouse destination registration rejected")?;
    #[cfg(not(feature = "clickhouse"))]
    runnel_runtime::composition::register_uncompiled_destination("clickhouse", "clickhouse")
        .map_err(|_| "ClickHouse unavailable-adapter registration rejected")?;
    #[cfg(feature = "redshift")]
    runnel_redshift::register().map_err(|_| "Redshift destination registration rejected")?;
    #[cfg(not(feature = "redshift"))]
    runnel_runtime::composition::register_uncompiled_destination("redshift", "redshift")
        .map_err(|_| "Redshift unavailable-adapter registration rejected")?;
    Ok(())
}

/// The URI schemes a `files` source reads in this build: a local directory always, and a store
/// when the feature of its destination is on (`gs` with `cloud-control`, `s3`, and `az` with
/// `azure`).
#[cfg(feature = "files")]
const FILES_SCHEMES: &[&str] = &[
    "file",
    #[cfg(feature = "cloud-control")]
    "gs",
    #[cfg(feature = "s3")]
    "s3",
    #[cfg(feature = "azure")]
    "az",
];

#[cfg(all(test, feature = "files"))]
#[path = "../tests/unit/files_schemes.rs"]
mod files_schemes_tests;

/// Opens the control store of an origin's location through the runtime of its store: a bucket is
/// a Cloud Storage origin, a directory a local one. Read only: a directory that does not exist is
/// refused, not created, and a store this build does not compile in is unsupported.
#[cfg(feature = "view")]
fn open_origin(
    origin: &runnel_view::OriginLocation,
) -> Result<Box<dyn runnel_core::commit::CommitControlPort>, runnel_core::execution::ExecutionError>
{
    use runnel_core::destinations::{StoreAccess, StoreRefusal, StoreRequest};
    use runnel_core::execution::ExecutionError;
    let (destination_type, bucket, prefix) = match origin {
        runnel_view::OriginLocation::Bucket { bucket, prefix } => {
            ("gcs", bucket.as_str(), prefix.as_str())
        }
        runnel_view::OriginLocation::Directory(path) => ("local", path.as_str(), ""),
    };
    let runtime =
        runnel_core::destinations::runtime(destination_type).ok_or(ExecutionError::Unsupported)?;
    // An origin is read with the ambient credentials of its store; it names no secret.
    let secrets = || -> Result<Box<dyn runnel_core::execution::SecretBackend>, &'static str> {
        Err("secret_unavailable")
    };
    match runtime.open_store(StoreRequest {
        destination_bytes: b"{}",
        bucket,
        prefix,
        access: StoreAccess::ExistingOnly,
        secrets: &secrets,
    }) {
        Ok(Some(store)) => Ok(Box::new(store)),
        Ok(None) | Err(StoreRefusal::Failed(_)) => Err(ExecutionError::Configuration),
        Err(StoreRefusal::Unsupported) => Err(ExecutionError::Unsupported),
    }
}

/// Registers each object-store destination this build compiles in, with its contract and its
/// runtime. Idempotent.
///
/// # Errors
/// The stable message of the registration the core rejected.
fn register_object_stores() -> Result<(), &'static str> {
    #[cfg(feature = "gcs")]
    {
        runnel_gcs::register_gcs().map_err(|_| "GCS destination registration rejected")?;
        runnel_core::destinations::register_runtime(
            runnel_gcs::GCS_DESTINATION_TYPE,
            std::sync::Arc::new(GcsRuntime),
        );
    }
    #[cfg(all(feature = "cloud-control", not(feature = "gcs")))]
    runnel_gcs::register_gcs_not_compiled()
        .map_err(|_| "GCS writer unavailable-adapter registration rejected")?;
    #[cfg(not(feature = "cloud-control"))]
    runnel_core::destinations::register_not_compiled("gcs", "gcs", None)
        .map_err(|_| "GCS unavailable-adapter registration rejected")?;
    #[cfg(feature = "localfs")]
    {
        runnel_local::register_local().map_err(|_| "local destination registration rejected")?;
        runnel_core::destinations::register_runtime(
            runnel_local::LOCAL_DESTINATION_TYPE,
            std::sync::Arc::new(LocalRuntime),
        );
    }
    #[cfg(feature = "s3")]
    {
        runnel_s3::register_s3().map_err(|_| "S3 destination registration rejected")?;
        runnel_core::destinations::register_runtime(
            runnel_s3::S3_DESTINATION_TYPE,
            std::sync::Arc::new(S3Runtime),
        );
    }
    #[cfg(not(feature = "s3"))]
    runnel_core::destinations::register_not_compiled("s3", "s3", None)
        .map_err(|_| "S3 unavailable-adapter registration rejected")?;
    #[cfg(feature = "azure")]
    {
        runnel_azure_blob::register_azure_blob()
            .map_err(|_| "Azure Blob Storage destination registration rejected")?;
        runnel_core::destinations::register_runtime(
            runnel_azure_blob::AZURE_BLOB_DESTINATION_TYPE,
            std::sync::Arc::new(AzureBlobRuntime),
        );
    }
    #[cfg(not(feature = "azure"))]
    runnel_core::destinations::register_not_compiled("azure_blob", "azure", None)
        .map_err(|_| "Azure Blob Storage unavailable-adapter registration rejected")?;
    Ok(())
}

#[cfg(all(test, feature = "bigquery"))]
mod tests {
    #[test]
    fn declared_bigquery_commit_prefix_matches_the_adapter() {
        assert_eq!(
            runnel_runtime::composition::BIGQUERY_COMMIT_PREFIX,
            runnel_bigquery::bigquery_control::BIGQUERY_COMMIT_PREFIX
        );
    }
}

#[cfg(all(test, feature = "localfs"))]
mod store_tests {
    use std::time::Duration;

    use runnel_core::commit::CommitControlPort;
    use runnel_core::destinations::{
        DestinationStore, StoreAccess, StoreRefusal, StoreRequest, runtime,
    };

    fn open(path: &str, access: StoreAccess) -> Result<Option<DestinationStore>, StoreRefusal> {
        super::register_object_stores().unwrap();
        let secrets = || -> Result<Box<dyn runnel_core::execution::SecretBackend>, &'static str> {
            Err("secrets_unused")
        };
        runtime("local").unwrap().open_store(StoreRequest {
            destination_bytes: b"{}",
            bucket: path,
            prefix: "",
            access,
            secrets: &secrets,
        })
    }

    #[test]
    fn a_local_store_forwards_control_namespace_and_collection() {
        let root = std::env::temp_dir().join(format!("runnel-store-{}", std::process::id()));
        let timeout = Duration::from_secs(5);
        let path = "runs/pipeline/run.json";
        let mut store = open(root.to_str().unwrap(), StoreAccess::Create)
            .unwrap()
            .unwrap();
        let generation = store.create_immutable(path, vec![1], timeout).unwrap();
        let collects = store.collects_objects();
        let listed = store.list_objects("runs/pipeline/", 1, timeout).unwrap();
        let stale = store.delete_object_generation(path, 0, timeout);
        let deleted = store.delete_object_generation(path, generation, timeout);
        let directory = store.directory().map(std::path::Path::to_path_buf);
        std::fs::remove_dir_all(&root).unwrap();
        assert!(collects);
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].path, path);
        assert_eq!(listed[0].generation, generation);
        assert!(stale.is_err());
        assert!(deleted.unwrap());
        assert_eq!(directory.as_deref(), Some(root.as_path()));
    }

    #[test]
    fn an_existing_only_open_of_a_missing_directory_creates_nothing() {
        let root = std::env::temp_dir().join(format!("runnel-absent-{}", std::process::id()));
        let opened = open(root.to_str().unwrap(), StoreAccess::ExistingOnly);
        assert!(matches!(opened, Ok(None)));
        assert!(!root.exists());
    }
}

/// What a tool that reads and writes beside a run (`runnel-transform`, `runnel-enrich`) gets from each destination
/// kind: an object store opens a store for it, and every other kind refuses it, by its port.
#[cfg(test)]
mod tool_store_tests {
    use runnel_core::destinations::{StoreAccess, StoreRefusal, StoreRequest, runtime};

    /// Whether the kind says it opens a store, and what opening one answers when it says no.
    #[allow(dead_code)]
    fn refuses(kind: &str) -> bool {
        super::register().unwrap();
        let runtime = runtime(kind).expect("the kind has a runtime in this build");
        let secrets = || -> Result<Box<dyn runnel_core::execution::SecretBackend>, &'static str> {
            Err("secrets_unused")
        };
        !runtime.opens_store()
            && matches!(
                runtime.open_store(StoreRequest {
                    destination_bytes: b"{}",
                    bucket: "namespace",
                    prefix: "",
                    access: StoreAccess::ExistingOnly,
                    secrets: &secrets,
                }),
                Err(StoreRefusal::Unsupported)
            )
    }

    #[allow(dead_code)]
    fn opens(kind: &str) -> bool {
        super::register().unwrap();
        runtime(kind).is_some_and(|runtime| runtime.opens_store())
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn a_gcs_destination_opens_a_store_for_a_tool() {
        assert!(opens("gcs"));
    }

    #[cfg(feature = "localfs")]
    #[test]
    fn a_local_destination_opens_a_store_for_a_tool() {
        assert!(opens("local"));
    }

    #[cfg(feature = "s3")]
    #[test]
    fn an_s3_destination_opens_a_store_for_a_tool() {
        assert!(opens("s3"));
    }

    #[cfg(feature = "azure")]
    #[test]
    fn an_azure_blob_destination_opens_a_store_for_a_tool() {
        assert!(opens("azure_blob"));
    }

    #[cfg(feature = "bigquery")]
    #[test]
    fn a_bigquery_destination_refuses_a_tool_a_store() {
        assert!(refuses("bigquery"));
    }

    #[cfg(feature = "databricks")]
    #[test]
    fn a_databricks_destination_refuses_a_tool_a_store() {
        assert!(refuses("databricks"));
    }

    #[cfg(feature = "mssql")]
    #[test]
    fn an_mssql_destination_refuses_a_tool_a_store() {
        assert!(refuses("mssql"));
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn a_mysql_destination_opens_its_control_table_as_a_store() {
        // Its control table is the store of a tool; opening it needs the server, which the
        // adapter's own tests have.
        super::register().unwrap();
        assert!(runtime("mysql").unwrap().opens_store());
    }

    #[cfg(feature = "duckdb")]
    #[test]
    fn a_duckdb_destination_opens_a_store_of_control_records_only() {
        super::register().unwrap();
        let runtime = runtime("duckdb").unwrap();
        assert!(runtime.opens_store());
        let dir = std::env::temp_dir().join(format!("runnel-duckdb-store-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let document = format!(
            "api_version: runnel/v1\nkind: destination\nid: tables\ntype: duckdb\npath: {}\n",
            dir.join("tables.duckdb").display()
        );
        let secrets = || Err("secret_unavailable");
        let store = runtime
            .open_store(StoreRequest {
                destination_bytes: document.as_bytes(),
                bucket: "",
                prefix: "",
                access: StoreAccess::Create,
                secrets: &secrets,
            })
            .map_err(|_| "refused")
            .unwrap()
            .unwrap();
        // The tables are written by the runtime's own run: the store holds no object.
        assert!(!store.holds_objects());
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "postgres-destination")]
    #[test]
    fn a_postgres_destination_opens_its_control_table_as_a_store() {
        // Its control table is the store of a tool; opening it needs the server, which the
        // adapter's own tests have.
        super::register().unwrap();
        assert!(runtime("postgres").unwrap().opens_store());
    }

    /// Snowflake, ClickHouse and Redshift have a runtime exactly when their Cargo feature is compiled
    /// in. A build without the feature registers its kind as not compiled, so `runtime` finds nothing
    /// to ask; a build with the feature registers the runtime that the kind's manifest describes.
    #[test]
    fn snowflake_clickhouse_and_redshift_have_a_runtime_exactly_when_compiled() {
        super::register().unwrap();
        for (kind, compiled) in [
            ("snowflake", cfg!(feature = "snowflake")),
            ("clickhouse", cfg!(feature = "clickhouse")),
            ("redshift", cfg!(feature = "redshift")),
        ] {
            assert_eq!(runtime(kind).is_some(), compiled, "{kind}");
        }
    }
}

#[cfg(all(test, feature = "view", feature = "localfs"))]
mod origin_tests {
    use runnel_core::execution::ExecutionError;
    use runnel_view::OriginLocation;

    #[test]
    fn an_origin_directory_that_does_not_exist_is_refused_and_not_created() {
        super::register().unwrap();
        let root =
            std::env::temp_dir().join(format!("runnel-origin-absent-{}", std::process::id()));
        let opened = super::open_origin(&OriginLocation::Directory(
            root.to_str().unwrap().to_owned(),
        ));
        assert!(matches!(opened, Err(ExecutionError::Configuration)));
        assert!(!root.exists());
    }

    #[test]
    fn an_origin_directory_opens_through_the_local_runtime() {
        super::register().unwrap();
        let root = std::env::temp_dir().join(format!("runnel-origin-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let opened = super::open_origin(&OriginLocation::Directory(
            root.to_str().unwrap().to_owned(),
        ));
        std::fs::remove_dir_all(&root).unwrap();
        assert!(opened.is_ok());
    }
}
