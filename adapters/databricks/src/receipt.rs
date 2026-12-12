//! The run receipt, the intent a publication starts from, and the terminal reader that lets the
//! core read a finished run. Every object here is written by create-only or compare-and-swap.

use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, CursorCheckpoint, ExpiredRun,
    ExternalCommittedOutput, ExternalRecordFacts, ExternalRecordRules, ExternalRecovery,
    ExternalRunExtras, ExternalTableRef, ManifestInputs, ObjectRef, RunManifest,
    TerminalRecordReader, TerminalRunStatus, WriteMode, check_pointer_object,
    compare_and_swap_external_publication, external_evolution_proof, external_run_manifest,
    pointer_path, validate_external_record,
};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{MemoryMetrics, SourceSchemaObservation};
use serde::{Serialize, de::DeserializeOwned};

use crate::control::{COMMIT_PREFIX, DESTINATION_TYPE};
use crate::planner;

/// The timeout of one control-store call.
pub(crate) const IO: Duration = Duration::from_secs(10);
/// The largest intent or receipt object the destination reads or writes.
const MAX_OBJECT: usize = 8 * 1024 * 1024;

/// The terminal record of one attempt: everything the pointer needs to publish the run.
#[derive(Clone, Serialize, serde::Deserialize)]
pub(crate) struct Receipt {
    pub schema_version: u32,
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub inputs: ManifestInputs,
    pub boundaries: BTreeMap<String, String>,
    pub pins: BTreeMap<String, String>,
    pub observations: BTreeMap<String, SourceSchemaObservation>,
    pub cursor_states: BTreeMap<String, CursorCheckpoint>,
    pub outputs: Vec<ExternalCommittedOutput>,
    pub total_records: u64,
    pub memory: MemoryMetrics,
}

impl Receipt {
    fn facts(&self) -> ExternalRecordFacts<'_> {
        ExternalRecordFacts {
            schema_version: self.schema_version,
            connection_id: &self.connection_id,
            run_id: &self.run_id,
            attempt_id: &self.attempt_id,
            created_at: self.created_at,
            finished_at: self.finished_at,
            manifest_inputs: &self.inputs,
            cursor_boundaries: &self.boundaries,
            resolved_secret_versions: &self.pins,
            source_schema_observations: &self.observations,
            total_records: self.total_records,
            outputs: &self.outputs,
        }
    }

    pub(crate) fn manifest(&self) -> RunManifest {
        external_run_manifest(
            &self.facts(),
            ExternalRunExtras {
                memory_estimate: Some(self.memory),
                destination_buffer_peak_bytes: None,
                windows_remaining: false,
                partition_states_evicted: 0,
            },
        )
    }

    fn validate(
        &self,
        reference: &ObjectRef,
        connection: &str,
        run: &str,
    ) -> Result<(), CommitError> {
        validate_external_record(
            &self.facts(),
            reference,
            connection,
            run,
            &ExternalRecordRules {
                destination_type: DESTINATION_TYPE,
                record_prefix: COMMIT_PREFIX,
                require_nonzero_generation: true,
                // The staging bucket holds the staged objects of every run, so it is not empty.
                require_empty_bucket: false,
                check_full_refresh_modes: true,
                target_ok,
            },
        )
    }
}

/// A target is usable when its three parts are valid identifiers.
fn target_ok(target: &ExternalTableRef) -> bool {
    planner::qualified(&[
        target.project.as_str(),
        target.dataset.as_str(),
        target.table.as_str(),
    ])
    .is_ok()
}

/// The immutable intent of one attempt: written before the publication, read by a recovery.
pub(crate) fn intent_path(connection: &str, run: &str, attempt: &str) -> String {
    format!("databricks-intents/{connection}/{run}/{attempt}.json")
}

/// The terminal record of one attempt, at the path the pointer names.
pub(crate) fn terminal_path(connection: &str, run: &str, attempt: &str) -> String {
    format!("{COMMIT_PREFIX}/{connection}/{run}/{attempt}.json")
}

/// Read a JSON control object with its generation. A missing object is `None`.
pub(crate) fn read<T: DeserializeOwned>(
    store: &mut dyn CommitControlPort,
    path: &str,
) -> Result<Option<(u64, T)>, CommitError> {
    let Some(object) = store.read(path, IO)? else {
        return Ok(None);
    };
    if object.generation == 0 || object.bytes.len() > MAX_OBJECT {
        return Err(CommitError::InvalidManifest);
    }
    let value = serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidManifest)?;
    Ok(Some((object.generation, value)))
}

/// Write a JSON control object. `None` creates it; `Some(generation)` replaces that exact version.
/// The result is the new generation, or `None` when the expected version no longer matches.
pub(crate) fn cas<T: Serialize>(
    store: &mut dyn CommitControlPort,
    path: &str,
    version: Option<u64>,
    value: &T,
) -> Result<Option<u64>, CommitError> {
    let bytes = serde_json::to_vec(value).map_err(|_| CommitError::InvalidManifest)?;
    if bytes.len() > MAX_OBJECT {
        return Err(CommitError::InvalidManifest);
    }
    match store.compare_and_swap(path, version, bytes, IO)? {
        CasResult::Written { generation } => Ok(Some(generation)),
        CasResult::Conflict => Ok(None),
    }
}

/// Check the append identity rules against the pointer, and attach the continuation proof where
/// an evolved identity continues an existing view.
pub(crate) fn additive(
    store: &mut dyn CommitControlPort,
    connection: &str,
    pointer: &CommitPointer,
    outputs: &mut [ExternalCommittedOutput],
) -> Result<(), CommitError> {
    for output in outputs {
        if !matches!(output.mode, WriteMode::Append | WriteMode::AppendDeduped) {
            continue;
        }
        if let Some(previous) = pointer.external_streams.get(&output.stream) {
            if previous.target != output.target {
                return Err(CommitError::AppendIdentityMismatch);
            }
            if previous.identity != output.identity {
                output.evolution = external_evolution_proof(
                    store,
                    connection,
                    &previous.identity,
                    &output.identity,
                    IO,
                )?;
                if output.evolution.is_none() {
                    return Err(CommitError::AppendIdentityMismatch);
                }
            }
        }
        if pointer
            .streams
            .get(&output.stream)
            .is_some_and(|previous| previous.identity != output.identity)
        {
            return Err(CommitError::AppendIdentityMismatch);
        }
    }
    Ok(())
}

/// Publish a finished attempt: write its terminal record, then move the pointer to it. A retry
/// finds the record already there and the pointer already naming it, so it changes nothing.
pub(crate) fn finish(
    store: &mut dyn CommitControlPort,
    receipt: &Receipt,
) -> Result<RunManifest, CommitError> {
    let path = terminal_path(&receipt.connection_id, &receipt.run_id, &receipt.attempt_id);
    let bytes = serde_json::to_vec(receipt).map_err(|_| CommitError::InvalidManifest)?;
    let generation = match store.compare_and_swap(&path, None, bytes.clone(), IO)? {
        CasResult::Written { generation } => generation,
        CasResult::Conflict => {
            let existing = store.read(&path, IO)?.ok_or(CommitError::InvalidManifest)?;
            if existing.bytes != bytes {
                return Err(CommitError::InvalidManifest);
            }
            existing.generation
        }
    };
    let reference = ObjectRef {
        path: path.clone(),
        generation,
        sha256: sha256_hex(&bytes),
        bytes: bytes.len() as u64,
        records: receipt.total_records,
    };
    receipt.validate(&reference, &receipt.connection_id, &receipt.run_id)?;
    let pointer = pointer_path(&receipt.connection_id);
    for _ in 0..3 {
        let current = store.read(&pointer, IO)?.ok_or(CommitError::FencedOwner)?;
        check_pointer_object(&current)?;
        let known: CommitPointer =
            serde_json::from_slice(&current.bytes).map_err(|_| CommitError::InvalidPointer)?;
        if known
            .terminal_outcomes
            .iter()
            .any(|outcome| outcome.path == path)
        {
            return Ok(receipt.manifest());
        }
        let active = known
            .active_run
            .as_ref()
            .filter(|active| {
                active.run_id == receipt.run_id
                    && active.attempt_id == receipt.attempt_id
                    && active.manifest_inputs == receipt.inputs
                    && active.cursor_boundaries == receipt.boundaries
                    && active.resolved_secret_versions == receipt.pins
            })
            .ok_or(CommitError::FencedOwner)?;
        let (owner, fence) = (active.owner.clone(), active.fence);
        let mut outputs = receipt.outputs.clone();
        additive(store, &receipt.connection_id, &known, &mut outputs)?;
        if compare_and_swap_external_publication(
            store,
            &pointer,
            known,
            current.generation,
            &receipt.run_id,
            &receipt.attempt_id,
            &owner,
            fence,
            &outputs,
            &receipt.cursor_states,
            &reference,
            IO,
        )?
        .is_some()
        {
            return Ok(receipt.manifest());
        }
    }
    Err(CommitError::ConcurrentModification)
}

/// Projects this destination's terminal records for the core's expired-run recovery.
pub(crate) struct TerminalReader;

impl TerminalRecordReader for TerminalReader {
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
        let receipt: Receipt =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        receipt.validate(reference, connection, run)?;
        Ok(receipt.manifest())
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

    /// An expired run whose intent exists may have published. Its outcome is reconciled by the
    /// next run's recovery, so the core must not terminalize it here.
    fn recover_expired(
        &self,
        store: &mut dyn CommitControlPort,
        connection: &str,
        expired: &ExpiredRun<'_>,
        _now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<ExternalRecovery, CommitError> {
        let pointer_object = store
            .read(&pointer_path(connection), timeout)?
            .ok_or(CommitError::ConcurrentModification)?;
        let pointer: CommitPointer = serde_json::from_slice(&pointer_object.bytes)
            .map_err(|_| CommitError::InvalidPointer)?;
        if !expired.is_observed(pointer_object.generation, pointer.active_run.as_ref()) {
            return Err(CommitError::ConcurrentModification);
        }
        let path = intent_path(
            connection,
            &expired.active.run_id,
            &expired.active.attempt_id,
        );
        if store.read(&path, timeout)?.is_some() {
            Ok(ExternalRecovery::ReconciliationRequired)
        } else {
            Ok(ExternalRecovery::NotApplicable)
        }
    }
}
