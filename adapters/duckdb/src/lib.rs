//! Native local DuckDB destination support.
//!
//! This optional local adapter validates DuckDB destination settings and stages
//! source pages in DuckDB without retaining the complete extraction in memory.

use duckdb::{Connection, Error};
use std::sync::{Arc, Mutex};

mod apply;
mod columns;
mod config;
mod contract_migration;
mod control;
mod receipt;
mod refusal;
mod resources;
mod run;
mod runtime;
mod sink;
pub mod source;
mod staging;

pub use config::{
    DestinationConfig, DuckDbDestinationContract, LoadedDuckDb, destination_config, register,
    valid_local_database_path,
};
pub use control::DuckDbControlStore;
pub use receipt::{
    DuckDbCommitRecord, DuckDbPublishReceipt, DuckDbTerminalRecords, PublishedStream,
};
pub(crate) use receipt::{object_ref, read_durable_receipt, validate_commit_record};
pub use resources::{EffectiveResources, Resources};
pub use run::{duckdb_run_lease_policy, run_duckdb_with_ports};
pub use runtime::DuckDbRuntime;
pub use sink::{DuckDbRecordSink, RepairCommitFault, StagedRun};
pub use source::{DuckDbSource, register_source};
pub use staging::StagingManifest;

const DESTINATION_TYPE: &str = "duckdb";
const OUTPUT_FORMAT: &str = "duckdb-typed-row-v2";
pub const DUCKDB_COMMIT_PREFIX: &str = "duckdb-commits";
const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "path",
    "table_prefix",
    "write_mode",
    "schema",
    "reject_empty_overwrite",
    "memory_limit_bytes",
    "threads",
    "temp_directory",
    "max_temp_directory_bytes",
];

/// One DuckDB writer connection shared by the run coordinator, control store,
/// and page sink. The mutex serializes effects rather than opening competing
/// writers on the same database file.
pub type SharedConnection = Arc<Mutex<Connection>>;

/// Open a DuckDB database at a caller-selected local path.
///
/// The caller is responsible for validating and resolving the path before
/// invoking this function; errors returned here must never include SQL values.
pub fn open(path: impl AsRef<std::path::Path>) -> Result<Connection, Error> {
    Connection::open(path)
}

/// Open an isolated in-memory DuckDB connection for conformance tests.
pub fn open_in_memory() -> Result<Connection, Error> {
    Connection::open_in_memory()
}

/// DuckDB searches the connection's temporary catalog before its default one,
/// so `main.x` would resolve to a temporary table named `x`. Durable tables are
/// therefore addressed through the default catalog explicitly.
fn durable_schema(connection: &Connection) -> Result<String, Error> {
    let catalog: String =
        connection.query_row("SELECT current_database()", [], |row| row.get(0))?;
    Ok(format!("{}.main", quote_identifier(&catalog)))
}

/// The control objects, with the time each was last written. A row written before the column
/// existed has no time.
fn create_control_objects_sql(durable_schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {durable_schema}.runnel_control_objects (path VARCHAR PRIMARY KEY, generation BIGINT NOT NULL, bytes BLOB NOT NULL); ALTER TABLE {durable_schema}.runnel_control_objects ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ;"
    )
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn duckdb_json_path(path: &[String]) -> Result<String, String> {
    if path.is_empty() || path.iter().any(|part| part.is_empty()) {
        return Err("primary_key_invalid".to_owned());
    }
    let mut result = String::from("$");
    for part in path {
        result.push('.');
        result
            .push_str(&serde_json::to_string(part).map_err(|_| "primary_key_invalid".to_owned())?);
    }
    Ok(result)
}

fn sql_literal(value: &str) -> String {
    value.replace('\'', "''")
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
