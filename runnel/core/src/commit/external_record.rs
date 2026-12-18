//! The terminal-record rules every external table destination shares, and the
//! Run record and run status projected from a validated record. An adapter
//! keeps its persisted record type and its own checks, and runs them after
//! [`validate_external_record`] succeeds.
use super::{
    CommitError, ExternalCommittedOutput, ExternalTableRef, ManifestCounts, ManifestInputs,
    ObjectRef, POINTER_SCHEMA_VERSION, RunManifest, SourceSyncMode, TerminalRunStatus,
    TerminalStatus, WriteMode, manifest_inputs_complete, secret_versions_are_safe, valid_digest,
    valid_identity, valid_segment, valid_stream_key,
};
use crate::execution::{MemoryMetrics, SourceSchemaObservation};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};

/// The facts a destination's persisted terminal record carries, borrowed from it.
pub struct ExternalRecordFacts<'a> {
    pub schema_version: u32,
    pub pipeline_id: &'a str,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub manifest_inputs: &'a ManifestInputs,
    pub cursor_boundaries: &'a BTreeMap<String, String>,
    pub resolved_secret_versions: &'a BTreeMap<String, String>,
    pub outputs: &'a [ExternalCommittedOutput],
    pub source_schema_observations: &'a BTreeMap<String, SourceSchemaObservation>,
    pub total_records: u64,
}

/// What differs between destinations: the destination type, the record location,
/// and the rules that only some destinations enforce.
pub struct ExternalRecordRules<'a> {
    pub destination_type: &'a str,
    /// The expected record path is `<record_prefix>/<pipeline>/<run>/<attempt>.json`.
    pub record_prefix: &'a str,
    pub require_nonzero_generation: bool,
    pub require_empty_bucket: bool,
    pub check_full_refresh_modes: bool,
    pub target_ok: fn(&ExternalTableRef) -> bool,
}

/// Run facts that only the destination's record can supply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalRunExtras {
    pub memory_estimate: Option<MemoryMetrics>,
    pub destination_buffer_peak_bytes: Option<u64>,
    pub windows_remaining: bool,
    pub partition_states_evicted: usize,
}

/// Validate the checks every external table destination shares. The adapter
/// runs its own checks after this one succeeds.
///
/// # Errors
/// Returns `InvalidManifest` when the record does not match the expected
/// pipeline, run, or reference, or when a shared rule fails.
pub fn validate_external_record(
    facts: &ExternalRecordFacts<'_>,
    reference: &ObjectRef,
    pipeline_id: &str,
    run_id: &str,
    rules: &ExternalRecordRules<'_>,
) -> Result<(), CommitError> {
    let inputs = facts.manifest_inputs;
    let selected = &inputs.selected_stream_names;
    let path = format!(
        "{}/{pipeline_id}/{run_id}/{}.json",
        rules.record_prefix, facts.attempt_id
    );
    let records = facts
        .outputs
        .iter()
        .try_fold(0_u64, |total, output| total.checked_add(output.records))
        .ok_or(CommitError::InvalidManifest)?;
    let unique: BTreeSet<&str> = facts
        .outputs
        .iter()
        .map(|output| output.stream.as_str())
        .collect();
    if facts.schema_version != POINTER_SCHEMA_VERSION
        || facts.pipeline_id != pipeline_id
        || facts.run_id != run_id
        || !valid_segment(facts.attempt_id)
        || reference.path != path
        || (rules.require_nonzero_generation && reference.generation == 0)
        || reference.records != facts.total_records
        || facts.created_at > facts.finished_at
        || inputs.destination_type != rules.destination_type
        || (rules.require_empty_bucket && !inputs.destination_bucket.is_empty())
        || facts
            .source_schema_observations
            .iter()
            .any(|(key, value)| !selected.contains(key) || !value.is_valid())
        || !manifest_inputs_complete(inputs)
        || !secret_versions_are_safe(facts.resolved_secret_versions)
        || facts.outputs.len() != inputs.selected_streams
        || unique.len() != facts.outputs.len()
        || records != facts.total_records
        || facts
            .outputs
            .iter()
            .any(|output| output_violates(output, selected, rules))
        || facts
            .cursor_boundaries
            .iter()
            .any(|(stream, digest)| !selected.contains(stream) || !valid_digest(digest))
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(())
}

fn output_violates(
    output: &ExternalCommittedOutput,
    selected: &[String],
    rules: &ExternalRecordRules<'_>,
) -> bool {
    let mode_ok = match output.source_mode {
        SourceSyncMode::Incremental => {
            matches!(output.mode, WriteMode::Append | WriteMode::AppendDeduped)
        }
        SourceSyncMode::FullRefresh => {
            !rules.check_full_refresh_modes
                || matches!(
                    output.mode,
                    WriteMode::Append | WriteMode::Overwrite | WriteMode::OverwriteDeduped
                )
        }
    };
    !selected.contains(&output.stream)
        || !valid_stream_key(&output.stream)
        || !valid_identity(&output.identity)
        || !(rules.target_ok)(&output.target)
        || !mode_ok
}

/// The run record of a succeeded external run, projected from a validated record.
pub fn external_run_manifest(
    facts: &ExternalRecordFacts<'_>,
    extras: ExternalRunExtras,
) -> RunManifest {
    RunManifest {
        source_schema_observations: facts.source_schema_observations.clone(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: facts.pipeline_id.to_owned(),
        run_id: facts.run_id.to_owned(),
        attempt_id: facts.attempt_id.to_owned(),
        status: TerminalStatus::Succeeded,
        created_at: facts.created_at,
        finished_at: facts.finished_at,
        configuration: facts.manifest_inputs.clone(),
        counts: ManifestCounts {
            records: facts.total_records,
            output_objects: 0,
            output_tables: facts.outputs.len(),
        },
        outputs: Vec::new(),
        external_outputs: facts.outputs.to_vec(),
        cursor_boundaries: facts.cursor_boundaries.clone(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        destination_buffer_peak_bytes: extras.destination_buffer_peak_bytes,
        memory_estimate: extras.memory_estimate,
        continuation: BTreeMap::new(),
        ended_by_expiry: false,
        windows_remaining: extras.windows_remaining,
        partition_states_evicted: extras.partition_states_evicted,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        run_progress: None,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    }
}

impl RunManifest {
    /// The status of a succeeded external run: no destination bucket, the given
    /// destination type, and the manifest's memory estimate.
    pub fn external_terminal_status(&self, destination_type: &str) -> TerminalRunStatus {
        TerminalRunStatus {
            status: TerminalStatus::Succeeded,
            attempt_id: self.attempt_id.clone(),
            created_at: self.created_at,
            finished_at: self.finished_at,
            destination_bucket: String::new(),
            destination_type: destination_type.to_owned(),
            runtime_execution_id: self.configuration.runtime_execution_id.clone(),
            safe_error_code: None,
            http_error: None,
            memory_estimate: self.memory_estimate,
            run_progress: None,
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/external_record/tests.rs"]
mod tests;
