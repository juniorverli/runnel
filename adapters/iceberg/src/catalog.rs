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
