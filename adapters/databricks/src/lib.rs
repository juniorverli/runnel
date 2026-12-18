//! Databricks destination: Unity Catalog Delta tables written through the SQL Statement Execution
//! API, with the commit pointer and its records kept in the control bucket.

mod auth;
mod contract_migration;
mod control;
mod planner;
mod publication;
mod receipt;
mod run;
mod runtime;
mod sql_api;
mod staging;

pub use auth::connect;
pub use contract_migration::{COLUMN_MAPPING_REQUIRED, COLUMNS_CONFLICT};
pub use control::{COMMIT_PREFIX, Config, DESTINATION_TYPE, register};
pub use run::{databricks_run_lease_policy, run_databricks};
pub use runtime::DatabricksRuntime;
pub use sql_api::{SqlApi, SqlError};

#[cfg(test)]
#[path = "../tests/unit/mod.rs"]
mod unit;
