//! The Iceberg REST catalog port: what a publication needs from a catalog, and the failures it
//! can observe. Adapters implement the trait; the publication logic and its tests live with the
//! destination formats and use only this port. Messages carry no request content.
use runnel_core::execution::ExecutionError;
use serde_json::Value;
use std::time::Duration;

/// A catalog failure. It carries no request content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogError {
    Deadline,
    Credentials,
    Transport,
    /// The catalog refused the caller (401 or 403).
    Unauthorized,
    /// The namespace or table does not exist (404).
    NotFound,
    /// The commit's requirements no longer hold (409).
    Conflict,
    /// The response is not the shape the specification defines.
    InvalidResponse,
    /// Any other status: the request may or may not have taken effect.
    Unexpected,
}

/// How an OAuth2 client proves itself at the token endpoint. `Body` puts `client_id` and
/// `client_secret` in the form, which is what the specification's catalog endpoint takes. `Basic`
/// sends them as HTTP Basic authentication and leaves them out of the form, which some identity
/// providers require (the token endpoint of a Databricks workspace is one, from memory, unverified).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientAuth {
    #[default]
    Body,
    Basic,
}

/// The scheme of the object store a table lives in: the destination decides it, and a table's location
/// and every path a publication reads or writes must carry it. `gs://` is Google Cloud Storage,
/// `s3://` is S3 compatible storage (a catalog that names an S3 location `s3a://` is read the same)
/// and `abfss://` is Azure Blob Storage: its "bucket" is the authority
/// `CONTAINER@ACCOUNT.dfs.core.windows.net`, which names the container and the storage account.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LocationScheme {
    #[default]
    Gs,
    S3,
    Abfss,
}

impl LocationScheme {
    /// The scheme a destination type writes its objects with, or `None` for a destination that has
    /// no table location (anything that is not an object store with Iceberg publication).
    pub fn for_destination_type(destination_type: &str) -> Option<Self> {
        match destination_type {
            "gcs" => Some(Self::Gs),
            "s3" => Some(Self::S3),
            "azure_blob" => Some(Self::Abfss),
            _ => None,
        }
    }

    /// The scheme as the runtime writes it into the paths it creates: `gs`, `s3` or `abfss`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Gs => "gs",
            Self::S3 => "s3",
            Self::Abfss => "abfss",
        }
    }

    /// Whether a location written with `scheme` names this store. S3 also accepts `s3a`, the name
    /// Hadoop based catalogs give the same store.
    pub fn accepts(self, scheme: &str) -> bool {
        match self {
            Self::Gs => scheme == "gs",
            Self::S3 => matches!(scheme, "s3" | "s3a"),
            Self::Abfss => scheme == "abfss",
        }
    }

    /// The text before the bucket of a path this runtime creates: `gs://`, `s3://` or `abfss://`.
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Gs => "gs://",
            Self::S3 => "s3://",
            Self::Abfss => "abfss://",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedTable {
    pub metadata_location: String,
    pub metadata: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitOutcome {
    pub metadata_location: String,
}

/// The catalog operations a publication needs.
pub trait IcebergCatalog {
    fn ensure_namespace(&mut self, namespace: &str, timeout: Duration) -> Result<(), CatalogError>;
    fn load_table(
        &mut self,
        namespace: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError>;
    /// Creates the table with its schema and its partition spec, as the catalog's `partition-spec`
    /// takes it: `{"spec-id": 0, "fields": [...]}`.
    fn create_table(
        &mut self,
        namespace: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        timeout: Duration,
    ) -> Result<LoadedTable, CatalogError>;
    fn commit(
        &mut self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
        timeout: Duration,
    ) -> Result<CommitOutcome, CatalogError>;
}

/// Reads back an object of the table's location that a publication wrote earlier, such as the previous
/// snapshot's manifest list. `path` is the object's name inside the table's bucket. The read fails
/// rather than return more than `max_bytes`, and a missing object is an error, because a publication
/// only reads what a catalog snapshot names.
pub trait TableObjectRead {
    fn read_table_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, ExecutionError>;
}

/// The manifest lists and other objects a publication reads back, from the table's own bucket. The
/// shared object store serves every object destination: Cloud Storage, Amazon S3 and Azure Blob Storage differ only in the
/// client under it.
#[cfg(feature = "object-store")]
impl<C: runnel_object_store::StorageClient> TableObjectRead
    for runnel_object_store::ObjectStore<C>
{
    fn read_table_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        self.read_object(path, max_bytes, timeout)
    }
}
