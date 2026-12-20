//! The BigQuery destination: REST client, planner, control records and publication. The adapter
//! reads the ADC token provider from `runnel-gcp-auth`, and keeps its control records in the GCS
//! control store of `runnel-gcs`. Construction is lazy and errors never retain provider chains.
//!
//! - `bigquery_planner`: the pure BigQuery planner (identifiers, schema, write SQL)
//!   that tests without a network.
//! - `bigquery_rest`: the BigQuery REST client and its HTTP port.
//! - `bigquery_collector`: bounded record collection for a publication.
//! - `bigquery_publication`: publication orchestration under the run lease.
//! - `bigquery_control`: BigQuery control records in the Runnel commit pointer.
//! - `bigquery_run`: the BigQuery run, from durable-intent recovery through
//!   publication.
mod bigquery_collector;
pub mod bigquery_control;
mod bigquery_load;
pub mod bigquery_planner;
mod bigquery_publication;
mod bigquery_rest;
mod bigquery_run;
mod bigquery_stage;
mod contract_migration;
mod runtime;
pub mod source;
mod source_cdc;
pub use runtime::BigQueryRuntime;
pub use source::{BigQuerySource, register_source};

#[cfg(test)]
#[path = "../../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

pub use bigquery_collector::{
    BigQueryRecordCollector, BigQueryStageLimits, BigQueryStagedRun, BigQueryStreamInput,
};
pub use bigquery_publication::{
    BigQueryCommittedPublicationReceipt, BigQueryPublicationReceipt, BigQueryQueryExecution,
    BigQueryRunIdentity,
};
pub use bigquery_rest::{
    BigQueryApiError, BigQueryHttpMethod, BigQueryHttpPort, BigQueryHttpResponse, BigQueryJobClaim,
    BigQueryJobRecoveryState, BigQueryRestClient, ReqwestBigQueryHttp,
};
pub use bigquery_run::{
    ControlBucketInvalid, bigquery_control_bucket, bigquery_run_lease_policy,
    run_bigquery_with_ports,
};
