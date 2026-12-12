//! Durable terminal receipts and their validation.
use chrono::{DateTime, Utc};
#[cfg(test)]
use runnel_core::commit::TerminalStatus;
use runnel_core::commit::{
    CommitControlPort, CommitError, CommitPointer, CursorCheckpoint, ExpiredRun,
    ExternalCommittedOutput, ExternalRecordFacts, ExternalRecordRules, ExternalRecovery,
    ExternalRunExtras, ExternalTableRef, ManifestInputs, ObjectRef, RunManifest, SourceSyncMode,
    TerminalRecordReader, TerminalRunStatus, external_run_manifest, valid_digest,
    validate_external_record,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use crate::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedStream {
    pub stream: String,
    pub table: String,
    pub records: u64,
}

/// Immutable local proof that a DuckDB transaction published one complete
/// source run. Its control-object reference is made reachable by the shared
/// connection pointer after the database transaction commits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DuckDbCommitRecord {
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DuckDbPublishReceipt {
    pub outputs: Vec<PublishedStream>,
    pub terminal_record: ObjectRef,
    pub record: DuckDbCommitRecord,
}

pub(crate) fn read_durable_receipt(
    control: &mut impl CommitControlPort,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    timeout: std::time::Duration,
) -> Result<Option<DuckDbPublishReceipt>, CommitError> {
    let path = format!("{DUCKDB_COMMIT_PREFIX}/{connection_id}/{run_id}/{attempt_id}.json");
    let Some(object) = control.read(&path, timeout)? else {
        return Ok(None);
    };
    if object.generation == 0 {
        return Err(CommitError::InvalidManifest);
    }
    let reference = object_ref(&path, object.generation, &object.bytes)?;
    let record: DuckDbCommitRecord =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidManifest)?;
    validate_commit_record(&record, &reference, connection_id, run_id)?;
    if record.attempt_id != attempt_id {
        return Err(CommitError::InvalidManifest);
    }
    let outputs = record
        .outputs
        .iter()
        .map(|output| PublishedStream {
            stream: output.stream.clone(),
            table: output.target.table.clone(),
            records: output.records,
        })
        .collect();
    Ok(Some(DuckDbPublishReceipt {
        outputs,
        terminal_record: reference,
        record,
    }))
}

pub struct DuckDbTerminalRecords;

impl TerminalRecordReader for DuckDbTerminalRecords {
    fn record_prefix(&self) -> &'static str {
        DUCKDB_COMMIT_PREFIX
    }

    fn run_manifest(
        &self,
        reference: &ObjectRef,
        bytes: &[u8],
        connection_id: &str,
        run_id: &str,
    ) -> Result<RunManifest, CommitError> {
        let record: DuckDbCommitRecord =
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
        let record: DuckDbCommitRecord =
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
        let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
        self.recover_expired_with_history(
            store,
            connection_id,
            expired,
            _now,
            timeout,
            &mut history,
        )
        .map_err(runnel_core::commit::history_compatibility_error)
    }

    fn recover_expired_with_history(
        &self,
        store: &mut dyn CommitControlPort,
        connection_id: &str,
        expired: &ExpiredRun<'_>,
        _now: DateTime<Utc>,
        timeout: std::time::Duration,
        history: &mut runnel_core::commit::HistoryReadContext<'_>,
    ) -> Result<ExternalRecovery, CommitError> {
        let pointer_path = runnel_core::commit::pointer_path(connection_id);
        let current = history
            .complete(store.read(&pointer_path, history.timeout(timeout)?))?
            .ok_or(CommitError::ConcurrentModification)?;
        runnel_core::commit::check_pointer_object(&current)?;
        let pointer: CommitPointer =
            serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
        if !pointer.has_valid_schema_version()
            || !expired.is_observed(current.generation, pointer.active_run.as_ref())
        {
            return Err(CommitError::ConcurrentModification);
        }

        let record_path = format!(
            "{DUCKDB_COMMIT_PREFIX}/{connection_id}/{}/{}.json",
            expired.active.run_id, expired.active.attempt_id
        );
        let Some(object) = history.complete(store.read(&record_path, history.timeout(timeout)?))?
        else {
            return Ok(ExternalRecovery::NotApplicable);
        };
        if object.generation == 0 {
            return Err(CommitError::InvalidManifest);
        }
        let reference = object_ref(&record_path, object.generation, &object.bytes)?;
        let record: DuckDbCommitRecord =
            serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidManifest)?;
        validate_commit_record(&record, &reference, connection_id, &expired.active.run_id)?;
        if record.attempt_id != expired.active.attempt_id
            || record.manifest_inputs != expired.active.manifest_inputs
            || record.cursor_boundaries != expired.active.cursor_boundaries
            || record.resolved_secret_versions != expired.active.resolved_secret_versions
        {
            return Err(CommitError::InvalidManifest);
        }
        let cursor_states = record.cursor_states.clone();
        match runnel_core::commit::compare_and_swap_external_publication_with_history(
            store,
            &pointer_path,
            pointer,
            current.generation,
            &expired.active.run_id,
            &expired.active.attempt_id,
            &expired.active.owner,
            expired.active.fence,
            &record.outputs,
            &cursor_states,
            &reference,
            timeout,
            history,
        )? {
            Some(_) => Ok(ExternalRecovery::Committed),
            None => Err(CommitError::ConcurrentModification),
        }
    }
}

/// Validate a DuckDB terminal record: the rules every external table destination
/// shares, then this adapter's own digest and cursor-state checks.
pub(crate) fn validate_commit_record(
    record: &DuckDbCommitRecord,
    reference: &ObjectRef,
    connection_id: &str,
    run_id: &str,
) -> Result<(), CommitError> {
    validate_external_record(
        &record_facts(record),
        reference,
        connection_id,
        run_id,
        &DUCKDB_RECORD_RULES,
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

const DUCKDB_RECORD_RULES: ExternalRecordRules<'static> = ExternalRecordRules {
    destination_type: DESTINATION_TYPE,
    record_prefix: DUCKDB_COMMIT_PREFIX,
    require_nonzero_generation: true,
    require_empty_bucket: true,
    check_full_refresh_modes: true,
    target_ok: local_target,
};

/// DuckDB tables live in the local project only.
fn local_target(target: &ExternalTableRef) -> bool {
    target.project == "local" && !target.dataset.is_empty() && !target.table.is_empty()
}

fn record_facts(record: &DuckDbCommitRecord) -> ExternalRecordFacts<'_> {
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

fn record_extras(record: &DuckDbCommitRecord) -> ExternalRunExtras {
    ExternalRunExtras {
        memory_estimate: record.memory_estimate,
        destination_buffer_peak_bytes: None,
        windows_remaining: record.windows_remaining,
        partition_states_evicted: record.partition_states_evicted,
    }
}

pub(crate) fn object_ref(
    path: &str,
    generation: u64,
    bytes: &[u8],
) -> Result<ObjectRef, CommitError> {
    let record: DuckDbCommitRecord =
        serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
    Ok(ObjectRef {
        path: path.to_owned(),
        generation,
        sha256: hex::encode(Sha256::digest(bytes)),
        bytes: bytes.len() as u64,
        records: record.total_records,
    })
}

fn is_zero_evictions(value: &usize) -> bool {
    *value == 0
}

#[cfg(test)]
#[path = "../tests/unit/receipt/history_bounds.rs"]
mod history_bounds;

#[cfg(test)]
#[path = "../tests/unit/receipt/metrics.rs"]
mod metrics;

#[cfg(test)]
#[path = "../tests/unit/receipt/validator_pins.rs"]
mod validator_pins;
