//! Ownership inputs and durable receipts for BigQuery publication.

use crate::bigquery_control::{
    BigQueryCommitReceipt, BigQueryIntentReceipt, BigQuerySuccessReceipt,
};
use chrono::{DateTime, Utc};

/// Identity and SQL for one attempt-scoped publication query. The caller must
/// keep the run lease current and pass its latest pointer generation.
pub struct BigQueryQueryExecution<'a> {
    pub connection_id: &'a str,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub fence: u64,
    pub pointer_generation: u64,
    pub now: DateTime<Utc>,
    pub project: &'a str,
    pub dataset: &'a str,
    pub job_id: &'a str,
    pub location: &'a str,
    pub staging_tables: &'a [String],
    pub query: &'a str,
}

/// Stable run ownership inputs captured after the run lease is claimed.
pub struct BigQueryRunIdentity<'a> {
    /// Stable namespace of the control bucket for this deployment.
    pub control_scope: &'a str,
    pub connection_id: &'a str,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub fence: u64,
    pub pointer_generation: u64,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BigQueryPublicationReceipt {
    pub intent: BigQueryIntentReceipt,
    pub success: BigQuerySuccessReceipt,
    pub job_id: String,
    /// Cleanup is best-effort after terminal completion; a true value leaves
    /// an attempt table for later retention cleanup without hiding success.
    pub cleanup_pending: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BigQueryCommittedPublicationReceipt {
    pub publication: BigQueryPublicationReceipt,
    pub commit: BigQueryCommitReceipt,
}
