//! Durable terminal receipts and their validation.
use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CommitControlPort, CommitError, CursorCheckpoint, ExpiredRun, ExternalCommittedOutput,
    ExternalRecordFacts, ExternalRecordRules, ExternalRecovery, ExternalRunExtras,
    ExternalTableRef, ManifestInputs, ObjectRef, RunManifest, SourceSyncMode, TerminalRecordReader,
    TerminalRunStatus, external_run_manifest, valid_digest, validate_external_record,
};
use runnel_core::digest::sha256_hex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{DESTINATION_TYPE, MSSQL_COMMIT_PREFIX};

/// Immutable local proof that a SQL Server transaction published one complete
/// source run. Its control-object reference is made reachable by the shared
/// connection pointer in the same database transaction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MssqlCommitRecord {
    /// Shared execution-budget observations; receipts from older builds have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_estimate: Option<runnel_core::execution::MemoryMetrics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_buffer_peak_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations:
        BTreeMap<String, runnel_core::execution::SourceSchemaObservation>,
    pub schema_version: u32,
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub destination_identity: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub manifest_inputs: ManifestInputs,
    pub cursor_boundaries: BTreeMap<String, String>,
    pub resolved_secret_versions: BTreeMap<String, String>,
    pub outputs: Vec<ExternalCommittedOutput>,
    pub cursor_states: BTreeMap<String, CursorCheckpoint>,
    pub total_records: u64,
    /// The run's checkpointed stream left windows for the next run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero_evictions")]
    pub partition_states_evicted: usize,
}

pub struct MssqlTerminalRecords;

impl TerminalRecordReader for MssqlTerminalRecords {
    fn record_prefix(&self) -> &'static str {
        MSSQL_COMMIT_PREFIX
    }

    fn run_manifest(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection_id: &str,
        run_id: &str,
    ) -> Result<RunManifest, CommitError> {
        let record: MssqlCommitRecord =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        validate_commit_record(&record, reference, connection_id, run_id)?;
        Ok(external_run_manifest(
            &record_facts(&record),
            record_extras(&record),
        ))
    }

    fn run_status(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection_id: &str,
        run_id: &str,
    ) -> Result<TerminalRunStatus, CommitError> {
        let record: MssqlCommitRecord =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        validate_commit_record(&record, reference, connection_id, run_id)?;
        Ok(
            external_run_manifest(&record_facts(&record), record_extras(&record))
                .external_terminal_status(DESTINATION_TYPE),
        )
    }

    fn recover_expired(
        &self,
        store: &mut dyn CommitControlPort,
        connection_id: &str,
        expired: &ExpiredRun<'_>,
        _now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<ExternalRecovery, CommitError> {
        use runnel_core::commit::{CommitPointer, check_pointer_object, pointer_path};
        let current = store
            .read(&pointer_path(connection_id), timeout)?
            .ok_or(CommitError::ConcurrentModification)?;
        check_pointer_object(&current)?;
        let pointer: CommitPointer =
            serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
        if !pointer.has_valid_schema_version() {
            return Err(CommitError::InvalidPointer);
        }
        if !expired.is_observed(current.generation, pointer.active_run.as_ref()) {
            return Err(CommitError::ConcurrentModification);
        }
        // A committed receipt cannot coexist with an active lease for that attempt.
        Ok(ExternalRecovery::NotApplicable)
    }
}

/// Validate a SQL Server terminal record: the rules every external table destination
/// shares, then this adapter's own digest and cursor-state checks.
pub(crate) fn validate_commit_record(
    record: &MssqlCommitRecord,
    reference: &ObjectRef,
    connection_id: &str,
    run_id: &str,
) -> Result<(), CommitError> {
    validate_external_record(
        &record_facts(record),
        reference,
        connection_id,
        run_id,
        &MSSQL_RECORD_RULES,
    )?;
    if !valid_digest(&record.destination_identity)
        || record.cursor_states.iter().any(|(stream, checkpoint)| {
            !record
                .manifest_inputs
                .selected_stream_names
                .contains(stream)
                || checkpoint.sync_mode != SourceSyncMode::Incremental
                || !record.outputs.iter().any(|output| {
                    output.stream == *stream && output.source_mode == SourceSyncMode::Incremental
                })
        })
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(())
}

const MSSQL_RECORD_RULES: ExternalRecordRules<'static> = ExternalRecordRules {
    destination_type: DESTINATION_TYPE,
    record_prefix: MSSQL_COMMIT_PREFIX,
    require_nonzero_generation: true,
    require_empty_bucket: true,
    check_full_refresh_modes: true,
    target_ok: local_target,
};

/// SQL Server output references name a database, schema and table.
fn local_target(target: &ExternalTableRef) -> bool {
    !target.project.is_empty() && !target.dataset.is_empty() && !target.table.is_empty()
}

fn record_facts(record: &MssqlCommitRecord) -> ExternalRecordFacts<'_> {
    ExternalRecordFacts {
        schema_version: record.schema_version,
        connection_id: &record.connection_id,
        run_id: &record.run_id,
        attempt_id: &record.attempt_id,
        created_at: record.created_at,
        finished_at: record.finished_at,
        manifest_inputs: &record.manifest_inputs,
        cursor_boundaries: &record.cursor_boundaries,
        resolved_secret_versions: &record.resolved_secret_versions,
        outputs: &record.outputs,
        source_schema_observations: &record.source_schema_observations,
        total_records: record.total_records,
    }
}

fn record_extras(record: &MssqlCommitRecord) -> ExternalRunExtras {
    ExternalRunExtras {
        memory_estimate: record.memory_estimate,
        destination_buffer_peak_bytes: record.destination_buffer_peak_bytes,
        windows_remaining: record.windows_remaining,
        partition_states_evicted: record.partition_states_evicted,
    }
}

pub(crate) fn object_ref(
    path: &str,
    generation: u64,
    bytes: &[u8],
) -> Result<ObjectRef, CommitError> {
    let record: MssqlCommitRecord =
        serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
    Ok(ObjectRef {
        path: path.to_owned(),
        generation,
        sha256: sha256_hex(bytes),
        bytes: bytes.len() as u64,
        records: record.total_records,
    })
}

fn is_zero_evictions(value: &usize) -> bool {
    *value == 0
}
