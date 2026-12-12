//! MySQL destination using InnoDB and the shared fenced commit protocol.
mod cdc;
mod config;
mod control;
mod receipt;
mod refusal;
mod run;
mod sink;
pub mod source;
mod sql;

pub use config::register;
pub use run::MysqlRuntime;
pub use source::{MysqlSource, register_source};

const DESTINATION_TYPE: &str = "mysql";
pub const COMMIT_PREFIX: &str = "mysql-commits";

use runnel_core::digest::sha256_hex as digest;

#[cfg(test)]
mod tests;
