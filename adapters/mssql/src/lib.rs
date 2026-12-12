//! SQL Server destination using a fenced publication transaction.
mod cdc;
mod config;
mod control;
mod receipt;
mod refusal;
mod run;
mod runtime;
pub mod source;
mod sql;
mod staging;

pub use config::{DestinationConfig, MssqlDestinationContract, destination_config, register};
pub use run::run;
pub use runtime::MssqlRuntime;
pub use source::{MssqlSource, register_source};
use sql::quote;

const DESTINATION_TYPE: &str = "mssql";
const OUTPUT_FORMAT: &str = "mssql-typed-row-v1";
pub const MSSQL_COMMIT_PREFIX: &str = "mssql-commits";
const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "host",
    "port",
    "database",
    "target_schema",
    "username",
    "password_secret",
    "access_token_secret",
    "ssl_mode",
    "table_prefix",
    "write_mode",
    "schema",
    "reject_empty_overwrite",
];
