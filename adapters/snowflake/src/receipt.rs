//! The record of one committed run, written to the control table in the publication transaction.
use crate::control::{
    SNOWFLAKE_COMMIT_PREFIX as COMMIT_PREFIX, SNOWFLAKE_DESTINATION_TYPE as DESTINATION_TYPE,
};
use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CommitControlPort, CommitError, ExpiredRun, ExternalCommittedOutput, ExternalRecordFacts,
    ExternalRecordRules, ExternalRecovery, ExternalRunExtras, ManifestInputs, ObjectRef,
    RunManifest, TerminalRecordReader, TerminalRunStatus, external_run_manifest,
    validate_external_record,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};

#[derive(Serialize, Deserialize)]
pub(crate) struct Receipt {
    /// Shared execution-budget observations; receipts from older builds have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_estimate: Option<runnel_core::execution::MemoryMetrics>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations:
        BTreeMap<String, runnel_core::execution::SourceSchemaObservation>,
    pub schema_version: u32,
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub manifest_inputs: ManifestInputs,
    pub cursor_boundaries: BTreeMap<String, String>,
    pub resolved_secret_versions: BTreeMap<String, String>,
    pub outputs: Vec<ExternalCommittedOutput>,
    pub total_records: u64,
    /// The run's checkpointed stream left windows for the next run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub partition_states_evicted: usize,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

impl Receipt {
    pub fn path(&self) -> String {
        format!(
            "{COMMIT_PREFIX}/{}/{}/{}.json",
            self.connection_id, self.run_id, self.attempt_id
        )
    }

    fn facts(&self) -> ExternalRecordFacts<'_> {
        ExternalRecordFacts {
            schema_version: self.schema_version,
            connection_id: &self.connection_id,
            run_id: &self.run_id,
            attempt_id: &self.attempt_id,
            created_at: self.created_at,
            finished_at: self.finished_at,
            manifest_inputs: &self.manifest_inputs,
            cursor_boundaries: &self.cursor_boundaries,
            resolved_secret_versions: &self.resolved_secret_versions,
            outputs: &self.outputs,
            source_schema_observations: &self.source_schema_observations,
            total_records: self.total_records,
        }
    }
}

pub(crate) struct TerminalRecords;

impl TerminalRecordReader for TerminalRecords {
    fn record_prefix(&self) -> &'static str {
        COMMIT_PREFIX
    }

    fn run_manifest(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection: &str,
        run: &str,
    ) -> Result<RunManifest, CommitError> {
        let record: Receipt =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        let facts = record.facts();
        validate_external_record(
            &facts,
            reference,
            connection,
            run,
            &ExternalRecordRules {
                destination_type: DESTINATION_TYPE,
                record_prefix: COMMIT_PREFIX,
                require_nonzero_generation: true,
                require_empty_bucket: true,
                check_full_refresh_modes: true,
                target_ok: |target| {
                    target.project == DESTINATION_TYPE
                        && !target.dataset.is_empty()
                        && !target.table.is_empty()
                },
            },
        )?;
        Ok(external_run_manifest(
            &facts,
            ExternalRunExtras {
                memory_estimate: record.memory_estimate,
                destination_buffer_peak_bytes: None,
                windows_remaining: record.windows_remaining,
                partition_states_evicted: record.partition_states_evicted,
            },
        ))
    }

    fn run_status(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection: &str,
        run: &str,
    ) -> Result<TerminalRunStatus, CommitError> {
        Ok(self
            .run_manifest(reference, bytes, connection, run)?
            .external_terminal_status(DESTINATION_TYPE))
    }

    fn recover_expired(
        &self,
        _: &mut dyn CommitControlPort,
        _: &str,
        _: &ExpiredRun<'_>,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<ExternalRecovery, CommitError> {
        // The receipt and the pointer commit in one transaction, so a receipt exists exactly when
        // the pointer moved: a run still active under an expired lease never committed.
        Ok(ExternalRecovery::NotApplicable)
    }
}
