//! BigQuery-specific schema projection and safe identifier handling. This module
//! was absorbed from the former `runnel-bigquery` crate.
//!
//! The planner deliberately has no cloud client dependency: schema and SQL
//! planning must remain testable without credentials or network access.
//!
//! The planner is split by concern, and every public item is re-exported here
//! at its `runnel_bigquery::bigquery_planner::<name>` path:
//!
//! - `config`: the destination document, its offline validation, write-mode
//!   resolution, and output identities.
//! - `table`: safe identifiers, connection-scoped table and staging names, and
//!   ownership labels.
//! - `schema`: JSON Schema to BigQuery type projection, metadata columns, and
//!   the permanent and staging table definitions.
//! - `record`: source record and metadata mapping to REST row values.
//! - `plan`: transactional write plans, multi-stream transactions, and job IDs.
//! - `dedup`: the deduplication winner rule's SQL.

mod config;
mod dedup;
mod names;
mod plan;
mod record;
mod schema;
mod table;

#[cfg(test)]
#[path = "../tests/unit/bigquery_planner/tests.rs"]
mod tests;

pub use config::{ConfiguredWriteMode, DestinationConfig, StagingMethod};
pub use plan::{
    JOB_ID_CLAIM_SQL, QueryPlan, WriteMode, combine_transaction_plans, plan_write, query_job_id,
};
pub use record::{OutputMetadata, RecordError, map_output_record, map_record};
pub use schema::{
    FieldSchema, ROW_ORDINAL_COLUMN, SchemaError, output_schema, project_schema,
    staging_table_definition,
};
pub use table::{
    CONNECTION_LABEL_KEY, TABLE_ADOPTION_REQUIRED_CODE, TABLE_NOT_OWNED_CODE, TableRef,
    connection_label_value, quote_identifier, scoped_connection_label_value,
};
