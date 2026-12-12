//! BigQuery control records and flows, persisted in the GCS control store.
//!
//! The core owns the commit pointer and its fencing; this adapter owns the
//! BigQuery query intent, provider evidence, and terminal commit records, and
//! publishes committed tables through the core's external-publication CAS.
//! Record paths:
//! `connections/<connection_id>/bigquery/<run_id>/<attempt_id>/{query-intent,query-succeeded,query-failed}.json`
//! and `bigquery-commits/<connection_id>/<run_id>/<attempt_id>.json`.
use chrono::{DateTime, Utc};
use runnel_core::commit::{
    ActiveRun, CURSOR_STATE_SCHEMA_VERSION, CommitControlPort, CommitError, CommitPointer,
    CursorCheckpoint, EvolutionProof, ExternalCommittedOutput, ExternalStreamView,
    ExternalTableRef, MAX_CURSOR_STATE_BYTES, MAX_POINTER_BYTES, ManifestInputs, SourceSyncMode,
    WriteMode, check_pointer_object, external_evolution_proof, valid_digest, valid_identity,
    valid_segment, valid_stream_key,
};
use runnel_core::mapping::OutputIdentity;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

mod contract;
mod publication;

pub use contract::{
    BigQueryDestinationContract, check_destination_document, destination_config,
    preflight_bigquery_destination, preflight_destination_permissions, register,
};
pub use publication::{
    BigQueryTerminalRecords, commit_bigquery_query_success, pending_bigquery_recovery,
    pending_bigquery_recovery_with_history, recover_bigquery_query_success,
};

/// Destination type of the BigQuery adapter in configuration and manifests.
pub const BIGQUERY_DESTINATION_TYPE: &str = "bigquery";

/// First path segment of BigQuery terminal commit records.
pub const BIGQUERY_COMMIT_PREFIX: &str = "bigquery-commits";

/// Validated reference to a permanent BigQuery table.
pub type BigQueryTableRef = ExternalTableRef;

/// Committed BigQuery table view of a stream in the connection pointer.
pub type BigQueryStreamView = ExternalStreamView;

/// One table published by a BigQuery terminal commit record.
pub type BigQueryCommittedOutput = ExternalCommittedOutput;

/// Immutable intent written to the GCS control store before a remote
/// BigQuery query is submitted. It contains no SQL or row data, only the query
/// digest and stable provider job identity needed to reconcile a retry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BigQueryQueryIntent {
    pub schema_version: u32,
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub job_id: String,
    pub query_sha256: String,
    /// Cursor candidates captured before BigQuery submission so a later
    /// recovery worker can advance state after confirming the same job.
    /// Values stay in the private control store and are never copied to logs
    /// or user-facing manifests.
    #[serde(default)]
    pub proposed_cursor_states: BTreeMap<String, CursorCheckpoint>,
    /// Selected BigQuery outputs captured before query submission so recovery
    /// can publish the exact table identities without replaying the source.
    #[serde(default)]
    pub proposed_streams: BTreeMap<String, BigQueryStreamCommit>,
    /// Provider project and location the job was submitted to, so recovery
    /// reconciles and claims the job where it actually lives even if the
    /// destination configuration changed. Absent in older intents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    pub created_at: DateTime<Utc>,
}

pub const BIGQUERY_QUERY_INTENT_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BigQueryIntentReceipt {
    pub path: String,
    pub generation: u64,
    pub intent: BigQueryQueryIntent,
}

/// Immutable evidence that BigQuery reported the query job done successfully.
/// A separate object lets a later state publisher distinguish a lost cursor
/// CAS from a job that never committed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BigQueryQuerySuccess {
    pub schema_version: u32,
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub job_id: String,
    pub query_sha256: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BigQueryQueryFailureReason {
    JobFailed,
    NotFound,
}

/// Immutable provider-side negative evidence needed before expiry recovery
/// may fail a run that already has a durable BigQuery query intent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BigQueryQueryFailure {
    pub schema_version: u32,
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub job_id: String,
    pub query_sha256: String,
    pub reason: BigQueryQueryFailureReason,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BigQuerySuccessReceipt {
    pub path: String,
    pub generation: u64,
    pub success: BigQueryQuerySuccess,
}

/// An expired active run with a durable BigQuery intent awaiting provider-side
/// reconciliation. The pointer generation is retained for the subsequent CAS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingBigQueryRecovery {
    pub pointer_generation: u64,
    pub active_run: ActiveRun,
    pub intent: BigQueryQueryIntent,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BigQueryStreamCommit {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_schema_observation: Option<runnel_core::execution::SourceSchemaObservation>,
    pub identity: OutputIdentity,
    pub target: BigQueryTableRef,
    pub mode: WriteMode,
    pub source_mode: SourceSyncMode,
    pub records: u64,
    /// The run read the windows it could hold of this checkpointed stream and left the rest
    /// for the next run. Informational: older readers ignore it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero_evictions")]
    pub partition_states_evicted: usize,
}

/// Immutable terminal record for BigQuery publication. It describes external
/// tables directly and never uses `ObjectRef` for destination data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BigQueryCommitRecord {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations:
        BTreeMap<String, runnel_core::execution::SourceSchemaObservation>,
    pub schema_version: u32,
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub job_id: String,
    pub query_sha256: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub manifest_inputs: ManifestInputs,
    pub cursor_boundaries: BTreeMap<String, String>,
    pub resolved_secret_versions: BTreeMap<String, String>,
    pub outputs: Vec<BigQueryCommittedOutput>,
    pub total_records: u64,
    /// A stream of the run left windows for the next run (see `BigQueryStreamCommit`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero_evictions")]
    pub partition_states_evicted: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BigQueryCommitReceipt {
    pub pointer_generation: u64,
    pub pointer_path: String,
    pub record_path: String,
}

/// The evolution proof that the committed view of `stream` may continue under `identity`.
/// `None` when the view already holds `identity`, when the stream has no view, or when the core
/// cannot show the change additive from the recorded schema documents. Derived from the pointer
/// and those documents and never stored, so a recovered publication derives the proof its run
/// provisioned the table with.
pub(crate) fn stream_evolution_proof<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    pointer: &CommitPointer,
    stream: &str,
    identity: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<Option<EvolutionProof>, CommitError> {
    let Some(view) = pointer.external_streams.get(stream) else {
        return Ok(None);
    };
    if view.identity == *identity {
        return Ok(None);
    }
    external_evolution_proof(store, connection_id, &view.identity, identity, timeout)
}

/// Resolve the committed BigQuery table for a stream without treating it as a
/// GCS object or performing provider calls.
pub fn resolve_bigquery_stream_view<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    stream: &str,
    timeout: std::time::Duration,
) -> Result<Option<BigQueryStreamView>, CommitError> {
    if !valid_segment(connection_id) || !valid_stream_key(stream) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let path = runnel_core::commit::pointer_path(connection_id);
    let Some(object) = store.read(&path, timeout)? else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    let pointer: CommitPointer =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    let Some(view) = pointer.external_streams.get(stream) else {
        return Ok(None);
    };
    if !valid_identity(&view.identity) || !valid_bigquery_table_ref(&view.target) {
        return Err(CommitError::InvalidPointer);
    }
    Ok(Some(view.clone()))
}

/// Record the query identity before submitting a BigQuery job, with no cursor
/// candidates or output targets.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
#[cfg(test)]
pub fn record_bigquery_query_intent<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    expected_generation: u64,
    now: DateTime<Utc>,
    job_id: &str,
    query_sha256: &str,
    timeout: std::time::Duration,
) -> Result<BigQueryIntentReceipt, CommitError> {
    record_bigquery_query_intent_with_cursor_states(
        store,
        connection_id,
        run_id,
        attempt_id,
        owner,
        fence,
        expected_generation,
        now,
        job_id,
        query_sha256,
        BTreeMap::new(),
        timeout,
    )
}

/// Record the query identity and proposed cursor checkpoints before submitting
/// a BigQuery job. A recovery worker may publish these checkpoints only after
/// reading matching terminal-success evidence for the same intent.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub fn record_bigquery_query_intent_with_cursor_states<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    expected_generation: u64,
    now: DateTime<Utc>,
    job_id: &str,
    query_sha256: &str,
    proposed_cursor_states: BTreeMap<String, CursorCheckpoint>,
    timeout: std::time::Duration,
) -> Result<BigQueryIntentReceipt, CommitError> {
    record_bigquery_query_intent_with_publication(
        store,
        connection_id,
        run_id,
        attempt_id,
        owner,
        fence,
        expected_generation,
        now,
        job_id,
        query_sha256,
        proposed_cursor_states,
        BTreeMap::new(),
        timeout,
    )
}

/// Record query identity, cursor candidates, and output targets before the
/// remote mutation. This complete descriptor supports crash recovery without
/// replaying source requests or guessing which target tables were committed.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub fn record_bigquery_query_intent_with_publication<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    expected_generation: u64,
    now: DateTime<Utc>,
    job_id: &str,
    query_sha256: &str,
    proposed_cursor_states: BTreeMap<String, CursorCheckpoint>,
    proposed_streams: BTreeMap<String, BigQueryStreamCommit>,
    timeout: std::time::Duration,
) -> Result<BigQueryIntentReceipt, CommitError> {
    record_bigquery_query_intent_for_job(
        store,
        connection_id,
        run_id,
        attempt_id,
        owner,
        fence,
        expected_generation,
        now,
        job_id,
        query_sha256,
        proposed_cursor_states,
        proposed_streams,
        None,
        timeout,
    )
}

/// Like [`record_bigquery_query_intent_with_publication`], additionally
/// persisting the provider `(project_id, location)` the job is submitted to.
#[allow(clippy::too_many_arguments)]
pub fn record_bigquery_query_intent_for_job<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    expected_generation: u64,
    now: DateTime<Utc>,
    job_id: &str,
    query_sha256: &str,
    proposed_cursor_states: BTreeMap<String, CursorCheckpoint>,
    proposed_streams: BTreeMap<String, BigQueryStreamCommit>,
    provider: Option<(&str, &str)>,
    timeout: std::time::Duration,
) -> Result<BigQueryIntentReceipt, CommitError> {
    if provider.is_some_and(|(project, location)| {
        !valid_provider_component(project) || !valid_provider_component(location)
    }) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if !valid_segment(connection_id)
        || !valid_segment(run_id)
        || !valid_segment(attempt_id)
        || !valid_segment(owner)
        || !valid_segment(job_id)
        || query_sha256.len() != 64
        || !query_sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let pointer_object = store
        .read(&runnel_core::commit::pointer_path(connection_id), timeout)?
        .ok_or(CommitError::FencedOwner)?;
    if pointer_object.generation != expected_generation
        || pointer_object.bytes.len() > MAX_POINTER_BYTES
    {
        return Err(CommitError::ConcurrentModification);
    }
    let pointer: CommitPointer =
        serde_json::from_slice(&pointer_object.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if !pointer.has_valid_schema_version() {
        return Err(CommitError::InvalidPointer);
    }
    let active = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if active.run_id != run_id
        || active.attempt_id != attempt_id
        || active.owner != owner
        || active.fence != fence
    {
        return Err(CommitError::FencedOwner);
    }
    if active.lease_deadline <= now {
        return Err(CommitError::LeaseExpired);
    }
    if proposed_streams.iter().any(|(stream, publication)| {
        !valid_stream_key(stream)
            || !active
                .manifest_inputs
                .selected_stream_names
                .contains(stream)
            || publication
                .source_schema_observation
                .is_some_and(|value| !value.is_valid())
            || !valid_identity(&publication.identity)
            || !valid_bigquery_table_ref(&publication.target)
            || (publication.mode == WriteMode::AppendDeduped
                && !matches!(
                    publication.source_mode,
                    SourceSyncMode::FullRefresh | SourceSyncMode::Incremental
                ))
            || (publication.source_mode == SourceSyncMode::Incremental
                && !matches!(
                    publication.mode,
                    WriteMode::Append | WriteMode::AppendDeduped
                ))
    }) || (!proposed_streams.is_empty()
        && (active.manifest_inputs.destination_type != BIGQUERY_DESTINATION_TYPE
            || proposed_streams.len() != active.manifest_inputs.selected_streams))
        || proposed_cursor_states.iter().any(|(stream, checkpoint)| {
            stream.is_empty()
                || stream.len() > 512
                || !active
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
                || checkpoint.schema_version != CURSOR_STATE_SCHEMA_VERSION
                || checkpoint.sync_mode != SourceSyncMode::Incremental
                || checkpoint.identity.manifest_version.is_empty()
                || checkpoint.identity.manifest_version.len() > 128
                || !valid_digest(&checkpoint.identity.manifest_sha256)
                || !valid_digest(&checkpoint.identity.cursor_definition_sha256)
                || (!proposed_streams.is_empty()
                    && proposed_streams.get(stream).is_none_or(|publication| {
                        publication.source_mode != SourceSyncMode::Incremental
                    }))
                || serde_json::to_vec(&checkpoint.value)
                    .map_or(true, |bytes| bytes.len() > MAX_CURSOR_STATE_BYTES)
        })
        || serde_json::to_vec(&proposed_cursor_states)
            .map_or(true, |bytes| bytes.len() > MAX_CURSOR_STATE_BYTES)
        || proposed_streams.iter().any(|(stream, publication)| {
            publication.source_mode == SourceSyncMode::Incremental
                && publication.records > 0
                && !proposed_cursor_states.contains_key(stream)
        })
        || serde_json::to_vec(&proposed_streams)
            .map_or(true, |bytes| bytes.len() > MAX_CURSOR_STATE_BYTES)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let intent = BigQueryQueryIntent {
        schema_version: BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
        connection_id: connection_id.to_owned(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        job_id: job_id.to_owned(),
        query_sha256: query_sha256.to_owned(),
        proposed_cursor_states,
        proposed_streams,
        project_id: provider.map(|(project, _)| project.to_owned()),
        location: provider.map(|(_, location)| location.to_owned()),
        created_at: now,
    };
    let bytes = serde_json::to_vec(&intent).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_CURSOR_STATE_BYTES {
        return Err(CommitError::CursorStateTooLarge);
    }
    let path =
        format!("connections/{connection_id}/bigquery/{run_id}/{attempt_id}/query-intent.json");
    match store.create_immutable(&path, bytes.clone(), timeout) {
        Ok(generation) => Ok(BigQueryIntentReceipt {
            path,
            generation,
            intent,
        }),
        Err(_) => {
            let existing = store
                .read(&path, timeout)?
                .ok_or(CommitError::StoreFailure)?;
            let existing_intent: BigQueryQueryIntent =
                serde_json::from_slice(&existing.bytes).map_err(|_| CommitError::InvalidPointer)?;
            if existing_intent.schema_version == intent.schema_version
                && existing_intent.connection_id == intent.connection_id
                && existing_intent.run_id == intent.run_id
                && existing_intent.attempt_id == intent.attempt_id
                && existing_intent.job_id == intent.job_id
                && existing_intent.query_sha256 == intent.query_sha256
                && existing_intent.proposed_cursor_states == intent.proposed_cursor_states
                && existing_intent.proposed_streams == intent.proposed_streams
                && existing_intent.project_id == intent.project_id
                && existing_intent.location == intent.location
            {
                Ok(BigQueryIntentReceipt {
                    path,
                    generation: existing.generation,
                    intent: existing_intent,
                })
            } else {
                Err(CommitError::ConcurrentModification)
            }
        }
    }
}

/// Read and validate the immutable BigQuery query intent for one attempt.
pub fn read_bigquery_query_intent<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    timeout: std::time::Duration,
) -> Result<Option<BigQueryQueryIntent>, CommitError> {
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    read_bigquery_query_intent_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        &mut history,
    )
    .map_err(runnel_core::commit::history_compatibility_error)
}

pub fn read_bigquery_query_intent_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<Option<BigQueryQueryIntent>, CommitError> {
    history.check()?;
    if !valid_segment(connection_id) || !valid_segment(run_id) || !valid_segment(attempt_id) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let path =
        format!("connections/{connection_id}/bigquery/{run_id}/{attempt_id}/query-intent.json");
    let Some(object) = history.complete(store.read(&path, history.timeout(timeout)?))? else {
        return Ok(None);
    };
    if object.generation == 0 || object.bytes.len() > MAX_CURSOR_STATE_BYTES {
        return Err(CommitError::InvalidPointer);
    }
    let intent: BigQueryQueryIntent =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if intent.schema_version != BIGQUERY_QUERY_INTENT_SCHEMA_VERSION
        || intent.connection_id != connection_id
        || intent.run_id != run_id
        || intent.attempt_id != attempt_id
        || !valid_segment(&intent.job_id)
        || intent
            .project_id
            .as_deref()
            .is_some_and(|value| !valid_provider_component(value))
        || intent
            .location
            .as_deref()
            .is_some_and(|value| !valid_provider_component(value))
        || intent.query_sha256.len() != 64
        || !intent
            .query_sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || serde_json::to_vec(&intent.proposed_cursor_states)
            .map_or(true, |bytes| bytes.len() > MAX_CURSOR_STATE_BYTES)
        || intent
            .proposed_cursor_states
            .iter()
            .any(|(stream, checkpoint)| {
                stream.is_empty()
                    || stream.len() > 512
                    || checkpoint.schema_version != CURSOR_STATE_SCHEMA_VERSION
                    || checkpoint.sync_mode != SourceSyncMode::Incremental
                    || checkpoint.identity.manifest_version.is_empty()
                    || checkpoint.identity.manifest_version.len() > 128
                    || !valid_digest(&checkpoint.identity.manifest_sha256)
                    || !valid_digest(&checkpoint.identity.cursor_definition_sha256)
                    || serde_json::to_vec(&checkpoint.value)
                        .map_or(true, |bytes| bytes.len() > MAX_CURSOR_STATE_BYTES)
            })
        || intent.proposed_streams.iter().any(|(stream, publication)| {
            !valid_stream_key(stream)
                || publication
                    .source_schema_observation
                    .is_some_and(|value| !value.is_valid())
                || !valid_identity(&publication.identity)
                || !valid_bigquery_table_ref(&publication.target)
                || (publication.source_mode == SourceSyncMode::Incremental
                    && !matches!(
                        publication.mode,
                        WriteMode::Append | WriteMode::AppendDeduped
                    ))
                || (publication.source_mode == SourceSyncMode::Incremental
                    && publication.records > 0
                    && !intent.proposed_cursor_states.contains_key(stream))
        })
        || (!intent.proposed_streams.is_empty()
            && intent.proposed_cursor_states.keys().any(|stream| {
                intent
                    .proposed_streams
                    .get(stream)
                    .is_none_or(|publication| {
                        publication.source_mode != SourceSyncMode::Incremental
                    })
            }))
        || serde_json::to_vec(&intent.proposed_streams)
            .map_or(true, |bytes| bytes.len() > MAX_CURSOR_STATE_BYTES)
        || (!intent.proposed_streams.is_empty()
            && intent.proposed_streams.iter().any(|(stream, publication)| {
                !valid_stream_key(stream)
                    || publication
                        .source_schema_observation
                        .is_some_and(|value| !value.is_valid())
                    || !valid_identity(&publication.identity)
                    || !valid_bigquery_table_ref(&publication.target)
                    || (publication.source_mode == SourceSyncMode::Incremental
                        && !matches!(
                            publication.mode,
                            WriteMode::Append | WriteMode::AppendDeduped
                        ))
                    || (publication.source_mode == SourceSyncMode::Incremental
                        && publication.records > 0
                        && !intent.proposed_cursor_states.contains_key(stream))
            }))
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(Some(intent))
}

/// Persist terminal-success evidence only when it matches the immutable query
/// intent already recorded for this attempt. Retrying the same result is safe.
pub fn record_bigquery_query_success<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    job_id: &str,
    query_sha256: &str,
    timeout: std::time::Duration,
) -> Result<BigQuerySuccessReceipt, CommitError> {
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    record_bigquery_query_success_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        job_id,
        query_sha256,
        timeout,
        &mut history,
    )
    .map_err(runnel_core::commit::history_compatibility_error)
}

#[allow(clippy::too_many_arguments)]
pub fn record_bigquery_query_success_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    job_id: &str,
    query_sha256: &str,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<BigQuerySuccessReceipt, CommitError> {
    history.check()?;
    let intent = read_bigquery_query_intent_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    .ok_or(CommitError::InvalidPreparedOutput)?;
    if intent.job_id != job_id || intent.query_sha256 != query_sha256 {
        return Err(CommitError::ConcurrentModification);
    }
    if read_bigquery_query_failure_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    .is_some()
    {
        return Err(CommitError::ConcurrentModification);
    }
    let success = BigQueryQuerySuccess {
        schema_version: BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
        connection_id: connection_id.to_owned(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        job_id: job_id.to_owned(),
        query_sha256: query_sha256.to_owned(),
    };
    let bytes = serde_json::to_vec(&success).map_err(|_| CommitError::InvalidPointer)?;
    let path =
        format!("connections/{connection_id}/bigquery/{run_id}/{attempt_id}/query-succeeded.json");
    match history.complete(store.create_immutable(&path, bytes.clone(), history.timeout(timeout)?))
    {
        Ok(generation) => Ok(BigQuerySuccessReceipt {
            path,
            generation,
            success,
        }),
        Err(_) => {
            let existing = history
                .complete(store.read(&path, history.timeout(timeout)?))?
                .ok_or_else(|| {
                    CommitError::HistoryRead(
                        history.diagnostic(runnel_core::commit::HistoryReadFailure::StorageFailed),
                    )
                })?;
            let existing_success: BigQueryQuerySuccess =
                serde_json::from_slice(&existing.bytes).map_err(|_| CommitError::InvalidPointer)?;
            if existing_success == success {
                Ok(BigQuerySuccessReceipt {
                    path,
                    generation: existing.generation,
                    success: existing_success,
                })
            } else {
                Err(CommitError::ConcurrentModification)
            }
        }
    }
}

pub fn read_bigquery_query_success_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<Option<BigQueryQuerySuccess>, CommitError> {
    history.check()?;
    let Some(intent) = read_bigquery_query_intent_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    else {
        return Ok(None);
    };
    if read_bigquery_query_failure_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    .is_some()
    {
        return Ok(None);
    }
    let path =
        format!("connections/{connection_id}/bigquery/{run_id}/{attempt_id}/query-succeeded.json");
    let Some(object) = history.complete(store.read(&path, history.timeout(timeout)?))? else {
        return Ok(None);
    };
    if object.generation == 0 || object.bytes.len() > MAX_CURSOR_STATE_BYTES {
        return Err(CommitError::InvalidPointer);
    }
    let success: BigQueryQuerySuccess =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if success.schema_version != BIGQUERY_QUERY_INTENT_SCHEMA_VERSION
        || success.connection_id != connection_id
        || success.run_id != run_id
        || success.attempt_id != attempt_id
        || success.job_id != intent.job_id
        || success.query_sha256 != intent.query_sha256
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(Some(success))
}

#[allow(clippy::too_many_arguments)]
pub fn record_bigquery_query_failure_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    job_id: &str,
    query_sha256: &str,
    reason: BigQueryQueryFailureReason,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<BigQueryQueryFailure, CommitError> {
    history.check()?;
    let intent = read_bigquery_query_intent_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    .ok_or(CommitError::InvalidPreparedOutput)?;
    if intent.job_id != job_id || intent.query_sha256 != query_sha256 {
        return Err(CommitError::ConcurrentModification);
    }
    if read_bigquery_query_success_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    .is_some()
    {
        return Err(CommitError::ConcurrentModification);
    }
    let failure = BigQueryQueryFailure {
        schema_version: BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
        connection_id: connection_id.to_owned(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        job_id: job_id.to_owned(),
        query_sha256: query_sha256.to_owned(),
        reason,
    };
    let bytes = serde_json::to_vec(&failure).map_err(|_| CommitError::InvalidPointer)?;
    let path =
        format!("connections/{connection_id}/bigquery/{run_id}/{attempt_id}/query-failed.json");
    match history.complete(store.create_immutable(&path, bytes, history.timeout(timeout)?)) {
        Ok(_) => Ok(failure),
        Err(_) => {
            let existing = history
                .complete(store.read(&path, history.timeout(timeout)?))?
                .ok_or_else(|| {
                    CommitError::HistoryRead(
                        history.diagnostic(runnel_core::commit::HistoryReadFailure::StorageFailed),
                    )
                })?;
            let existing_failure: BigQueryQueryFailure =
                serde_json::from_slice(&existing.bytes).map_err(|_| CommitError::InvalidPointer)?;
            if existing_failure == failure {
                Ok(existing_failure)
            } else {
                Err(CommitError::ConcurrentModification)
            }
        }
    }
}

pub fn read_bigquery_query_failure_with_history<S: CommitControlPort + ?Sized>(
    store: &mut S,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    timeout: std::time::Duration,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<Option<BigQueryQueryFailure>, CommitError> {
    history.check()?;
    let Some(intent) = read_bigquery_query_intent_with_history(
        store,
        connection_id,
        run_id,
        attempt_id,
        timeout,
        history,
    )?
    else {
        return Ok(None);
    };
    let path =
        format!("connections/{connection_id}/bigquery/{run_id}/{attempt_id}/query-failed.json");
    let Some(object) = history.complete(store.read(&path, history.timeout(timeout)?))? else {
        return Ok(None);
    };
    let success_path =
        format!("connections/{connection_id}/bigquery/{run_id}/{attempt_id}/query-succeeded.json");
    if history
        .complete(store.read(&success_path, history.timeout(timeout)?))?
        .is_some()
    {
        return Err(CommitError::InvalidPointer);
    }
    if object.generation == 0 || object.bytes.len() > MAX_CURSOR_STATE_BYTES {
        return Err(CommitError::InvalidPointer);
    }
    let failure: BigQueryQueryFailure =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidPointer)?;
    if failure.schema_version != BIGQUERY_QUERY_INTENT_SCHEMA_VERSION
        || failure.connection_id != connection_id
        || failure.run_id != run_id
        || failure.attempt_id != attempt_id
        || failure.job_id != intent.job_id
        || failure.query_sha256 != intent.query_sha256
    {
        return Err(CommitError::InvalidPointer);
    }
    Ok(Some(failure))
}

pub(crate) fn valid_bigquery_table_ref(reference: &BigQueryTableRef) -> bool {
    !reference.project.is_empty()
        && reference.project.len() <= 63
        && reference.project.as_bytes()[0].is_ascii_lowercase()
        && reference
            .project
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !reference.project.ends_with('-')
        && valid_bigquery_identifier(&reference.dataset)
        && valid_bigquery_identifier(&reference.table)
}

pub(crate) fn valid_provider_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

fn valid_bigquery_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_control/tests.rs"]
mod tests;

fn is_zero_evictions(value: &usize) -> bool {
    *value == 0
}
