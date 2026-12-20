//! Terminal records and their projections: the run record and run status.
use super::external::{known_destination, known_terminal_refs, terminal_record_reader};
use super::pointer::read_pointer;
use super::repartition::paths;
use super::validation::{output_is_attempt_scoped, output_is_scoped_to};
use super::{
    CommitControlPort, CommitError, CommitPointer, CommittedRun, ExternalCommittedOutput,
    MAX_POINTER_BYTES, ManifestInputs, ObjectRef, POINTER_SCHEMA_VERSION, PreparedCommitRecord,
    TerminalOutcome, TerminalStatus, archive, check_pointer_object, decode_pointer,
    manifest_inputs_complete, read_verified_record, secret_versions_are_safe, valid_digest,
    valid_identity, valid_segment,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// This API returns a complete materialized manifest. Larger maintenance views remain
/// readable through the bounded stream-view visitor and inspectable through run status.
/// Refuse instead of allocating an unbounded manifest or returning a partial inventory.
pub(crate) const MAX_MAINTENANCE_MANIFEST_OBJECTS: usize = 20_000;
const MAX_MAINTENANCE_OUTPUT_JSON_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunManifest {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations: BTreeMap<String, crate::execution::SourceSchemaObservation>,
    pub schema_version: u32,
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub status: TerminalStatus,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub configuration: ManifestInputs,
    pub counts: ManifestCounts,
    pub outputs: Vec<ManifestOutput>,
    /// Tables committed by an external table destination.
    #[serde(default)]
    pub external_outputs: Vec<ExternalCommittedOutput>,
    pub cursor_boundaries: BTreeMap<String, String>,
    pub safe_error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_error: Option<crate::execution::SourceHttpDiagnostic>,
    /// Where a deduplicating finish failed, and of what kind. Absent unless that finish failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_failure: Option<crate::execution::ExecutionFailure>,
    /// Optional structured step-level failure metadata (`25-2`), omitted when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_failure: Option<PersistedStepFailure>,
    /// Optional transport identifier (for example `"http"`), omitted when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_kind: Option<String>,
    /// Optional run-wide retained-format-buffer estimate. Older runs have no measurement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_buffer_peak_bytes: Option<u64>,
    /// What the run's shared memory budget saw: estimated retained bytes, never RSS. Absent for
    /// runs recorded before it existed and for failed runs, which record their cause code only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_estimate: Option<crate::execution::MemoryMetrics>,
    /// What each stream's full-refresh continuation did in this run (`resume_full_refresh`):
    /// whether it continued a saved generation, and the pages it carried. Absent when the
    /// pipeline did not opt in and for failed runs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub continuation: BTreeMap<String, super::ContinuationSummary>,
    /// The run's attempt was ended by recovery when its lease expired, and the same run ID
    /// runs again as a new attempt (see [`super::ended_by_expiry`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ended_by_expiry: bool,
    /// A checkpointed stream of this succeeded run read the windows it could hold and left
    /// the rest: the backfill continues with the next run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero_evictions")]
    pub partition_states_evicted: usize,
    /// Objects the run published at its checkpoints (`commit_granularity: window`), oldest
    /// first, apart from `outputs` (the final commit's): with them the manifests list every
    /// object a run made visible, a failed run's included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoint_outputs: Vec<ManifestOutput>,
    /// A deduplicated view this run appended to instead of merging (`compact_every_runs`): it
    /// holds repeated keys until a later run merges it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dedup_deltas: bool,
    /// Whether the run moved anything: `progress: false` and, for each incremental stream that did
    /// not, why. Absent for a record written before it existed, and for a destination whose record
    /// does not carry it: that means unknown, never "no progress". An idle run stores no record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_progress: Option<crate::run_progress::RunProgress>,
    /// Set when the run found nothing new and stored no record (see
    /// `docs/architecture/idle-run-note.md`). In memory only: never serialized or read, so no
    /// stored manifest carries it.
    #[serde(skip)]
    pub idle: Option<IdleRun>,
    /// Per-output publication warnings collected during retry paths. In memory only.
    #[serde(skip)]
    pub publication_warnings: Vec<String>,
    /// What each stream's `partition_retry` did in this run, by stream key. In memory only: the
    /// run result reports it, and no stored manifest carries it.
    #[serde(skip)]
    pub partition_retries: BTreeMap<String, crate::partition_retry::PartitionRetryReport>,
    /// Why a repair run ended before the end of its range without failing, when it did. In memory
    /// only: the repair command reports it, and no stored manifest carries it.
    #[serde(skip)]
    pub repair_stop: Option<crate::execution::RepairStop>,
}

/// Persisted step-level failure metadata recorded on terminal `RunManifest` values when available.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedStepFailure {
    pub step: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostic_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_changes: Vec<crate::schema_drift::DriftDiagnostic>,
}

/// What an idle run knows and did besides extracting nothing. In memory only.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IdleRun {
    /// The newest run the pointer's inline history records, the run whose commit the pointer still
    /// shows. `None` when the inline history is empty. Post-commit publications compare it with
    /// what they last published to tell whether anything is pending.
    pub newest_committed_run: Option<String>,
    /// Table-format snapshots the run published for earlier commits that were still pending.
    pub table_snapshots: usize,
    /// Events the run published for earlier commits that were still pending.
    pub events_published: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestCounts {
    pub records: u64,
    pub output_objects: usize,
    #[serde(default)]
    pub output_tables: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestOutput {
    pub stream: String,
    pub uri: String,
    pub generation: u64,
    pub sha256: String,
    pub bytes: u64,
    pub records: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunInspection {
    Pending {
        attempt_id: String,
        lease_deadline: DateTime<Utc>,
        runtime_execution_id: Option<String>,
    },
    Terminal(Box<TerminalRunStatus>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalRunStatus {
    pub status: TerminalStatus,
    pub attempt_id: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub destination_bucket: String,
    pub destination_type: String,
    pub runtime_execution_id: Option<String>,
    pub safe_error_code: Option<String>,
    pub http_error: Option<crate::execution::SourceHttpDiagnostic>,
    /// The run's memory estimate when its record carries one (see [`RunManifest`]).
    pub memory_estimate: Option<crate::execution::MemoryMetrics>,
    /// Whether the run moved anything, when its record carries it; `None` is unknown, not `false`.
    pub run_progress: Option<crate::run_progress::RunProgress>,
}

/// Read the deterministic manifest projection for a pointer-reachable terminal run.
/// This is read-only; the pointer is the only source of reachability.
pub fn read_run_manifest(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    timeout: std::time::Duration,
) -> Result<RunManifest, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    read_run_manifest_with_history(store, pipeline_id, run_id, timeout, &mut history)
        .map_err(super::history_read::compatibility_error)
}

/// Share one history deadline and cancellation signal with nested lookups.
pub fn read_run_manifest_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<RunManifest, CommitError> {
    history.check()?;
    if !valid_segment(pipeline_id) || !valid_segment(run_id) {
        return Err(CommitError::InvalidManifest);
    }
    let pointer = history.complete(read_pointer(store, pipeline_id, history.timeout(timeout)?))?;
    history.check()?;
    known_terminal_refs(&pointer.terminal_outcomes)?;
    let reference = &super::find_run_terminal_outcome_with_history(
        store,
        pipeline_id,
        &pointer,
        run_id,
        timeout,
        history,
    )?
    .ok_or(CommitError::InvalidManifest)?;
    let bytes = history.complete(read_verified_record(
        store,
        reference,
        history.timeout(timeout)?,
    ))?;
    history.check()?;
    let mut manifest = if let Some(reader) = terminal_record_reader(&reference.path) {
        history.complete(reader.run_manifest(reference, &bytes, pipeline_id, run_id))?
    } else if paths::is_maintenance_path(&reference.path) {
        let record = super::decode_repartition_record(reference, &bytes)?;
        if record.pipeline_id != pipeline_id || record.run_id != run_id {
            return Err(CommitError::InvalidManifest);
        }
        let mut outputs = Vec::new();
        let mut output_bytes = 0usize;
        super::repartition::visit_repartition_outputs(
            store,
            &record,
            timeout,
            history,
            |store, objects, history| {
                for object in objects {
                    if outputs.len() >= MAX_MAINTENANCE_MANIFEST_OBJECTS {
                        return Err(CommitError::InvalidManifest);
                    }
                    let output = ManifestOutput {
                        stream: record.stream.clone(),
                        uri: object_uri(&record.manifest_inputs, &object.path)?,
                        generation: object.generation,
                        sha256: object.sha256.clone(),
                        bytes: object.bytes,
                        records: object.records,
                    };
                    // Account for JSON escaping as well as owned strings before retention.
                    let encoded =
                        serde_json::to_vec(&output).map_err(|_| CommitError::InvalidManifest)?;
                    output_bytes = output_bytes
                        .checked_add(encoded.len())
                        .filter(|bytes| *bytes <= MAX_MAINTENANCE_OUTPUT_JSON_BYTES)
                        .ok_or(CommitError::InvalidManifest)?;
                    history.complete(super::moved_parts::verify_recorded_output(
                        store,
                        pipeline_id,
                        object,
                        history.timeout(timeout)?,
                    ))?;
                    outputs.push(output);
                }
                Ok(false)
            },
        )?;
        RunManifest {
            source_schema_observations: BTreeMap::new(),
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: record.pipeline_id,
            run_id: record.run_id,
            attempt_id: record.attempt_id,
            status: TerminalStatus::Succeeded,
            created_at: record.created_at,
            finished_at: record.finished_at,
            configuration: record.manifest_inputs,
            counts: ManifestCounts {
                records: reference.records,
                output_objects: outputs.len(),
                output_tables: 0,
            },
            outputs,
            external_outputs: Vec::new(),
            cursor_boundaries: BTreeMap::new(),
            safe_error_code: None,
            http_error: None,
            execution_failure: None,
            destination_buffer_peak_bytes: None,
            memory_estimate: None,
            continuation: BTreeMap::new(),
            ended_by_expiry: false,
            windows_remaining: false,
            partition_states_evicted: 0,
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
    } else if reference.path.starts_with("commits/") {
        let record: PreparedCommitRecord =
            serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidManifest)?;
        if record.schema_version != POINTER_SCHEMA_VERSION
            || record.pipeline_id != pipeline_id
            || record.run_id != run_id
            || reference.path
                != format!("commits/{pipeline_id}/{run_id}/{}.json", record.attempt_id)
            || record.created_at.is_none()
            || record.finished_at.is_none()
            || !valid_buffer_peak(record.destination_buffer_peak_bytes)
            || record.created_at > record.finished_at
            || record.streams.len() != record.manifest_inputs.selected_streams
            || !manifest_inputs_complete(&record.manifest_inputs)
            || !carried_is_valid(&record)
            || !continuation_is_valid(&record)
            || record.cursor_boundaries.iter().any(|(stream, digest)| {
                !record
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
                    || !valid_digest(digest)
            })
        {
            return Err(CommitError::InvalidManifest);
        }
        let record_streams: std::collections::BTreeSet<_> = record
            .streams
            .iter()
            .map(|stream| stream.stream.as_str())
            .collect();
        let selected_streams: std::collections::BTreeSet<_> = record
            .manifest_inputs
            .selected_stream_names
            .iter()
            .map(String::as_str)
            .collect();
        if record_streams.len() != record.streams.len() || record_streams != selected_streams {
            return Err(CommitError::InvalidManifest);
        }
        let mut outputs = Vec::new();
        let mut records = 0_u64;
        let batch_size = store.output_verification_batch_size().clamp(1, 8);
        let mut verify_batch = Vec::with_capacity(batch_size);
        for stream in &record.streams {
            if stream.pipeline_id != pipeline_id
                || stream.run_id != run_id
                || stream.attempt_id != record.attempt_id
                || !valid_identity(&stream.identity)
                || !record
                    .manifest_inputs
                    .selected_stream_names
                    .contains(&stream.stream)
            {
                return Err(CommitError::InvalidManifest);
            }
            for object in &stream.objects {
                if !output_is_scoped_to(
                    &object.path,
                    pipeline_id,
                    run_id,
                    &record.attempt_id,
                    carried_scopes(&record, &stream.stream),
                ) || object.generation == 0
                    || !valid_digest(&object.sha256)
                {
                    return Err(CommitError::InvalidManifest);
                }
                verify_batch.push(object.clone());
                if verify_batch.len() == batch_size {
                    history.complete(super::moved_parts::verify_recorded_outputs(
                        store,
                        pipeline_id,
                        &verify_batch,
                        history.timeout(timeout)?,
                    ))?;
                    history.check()?;
                    verify_batch.clear();
                }
                records = records
                    .checked_add(object.records)
                    .ok_or(CommitError::InvalidManifest)?;
                outputs.push(ManifestOutput {
                    stream: stream.stream.clone(),
                    uri: object_uri(&record.manifest_inputs, &object.path)?,
                    generation: object.generation,
                    sha256: object.sha256.clone(),
                    bytes: object.bytes,
                    records: object.records,
                });
            }
            if !stream.kept_objects.is_empty() {
                if stream.source_mode != super::SourceSyncMode::Incremental
                    || stream.mode != super::WriteMode::AppendDeduped
                    || stream.dedup_delta
                {
                    return Err(CommitError::InvalidManifest);
                }
                for object in &stream.kept_objects {
                    super::view::validate_visible_ref(object, pipeline_id)
                        .map_err(|_| CommitError::InvalidManifest)?;
                }
            }
        }
        if !verify_batch.is_empty() {
            history.complete(super::moved_parts::verify_recorded_outputs(
                store,
                pipeline_id,
                &verify_batch,
                history.timeout(timeout)?,
            ))?;
            history.check()?;
        }
        if reference.records != records {
            return Err(CommitError::InvalidManifest);
        }
        let windows_remaining = record.streams.iter().any(|stream| stream.windows_remaining);
        let partition_states_evicted = record.streams.iter().fold(0usize, |total, stream| {
            total.saturating_add(stream.partition_states_evicted)
        });
        let dedup_deltas = record.streams.iter().any(|stream| stream.dedup_delta);
        RunManifest {
            source_schema_observations: record
                .streams
                .iter()
                .filter_map(|stream| {
                    stream
                        .source_schema_observation
                        .map(|value| (stream.stream.clone(), value))
                })
                .collect(),
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: record.pipeline_id,
            run_id: record.run_id,
            attempt_id: record.attempt_id,
            status: TerminalStatus::Succeeded,
            created_at: record.created_at.ok_or(CommitError::InvalidManifest)?,
            finished_at: record.finished_at.ok_or(CommitError::InvalidManifest)?,
            configuration: record.manifest_inputs,
            counts: ManifestCounts {
                records,
                output_objects: outputs.len(),
                output_tables: 0,
            },
            outputs,
            external_outputs: Vec::new(),
            cursor_boundaries: record.cursor_boundaries,
            safe_error_code: None,
            http_error: None,
            execution_failure: None,
            destination_buffer_peak_bytes: record.destination_buffer_peak_bytes,
            memory_estimate: record.memory_estimate,
            continuation: record.continuation,
            ended_by_expiry: false,
            windows_remaining,
            partition_states_evicted,
            checkpoint_outputs: Vec::new(),
            dedup_deltas,
            run_progress: record.run_progress,
            idle: None,
            publication_warnings: Vec::new(),
            partition_retries: Default::default(),
            repair_stop: None,
            step_failure: None,
            transport_kind: None,
        }
    } else {
        let record: TerminalOutcome =
            serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidManifest)?;
        if record.schema_version != POINTER_SCHEMA_VERSION
            || record.pipeline_id != pipeline_id
            || record.run_id != run_id
            || reference.path
                != format!("outcomes/{pipeline_id}/{run_id}/{}.json", record.attempt_id)
            || !matches!(
                record.status,
                TerminalStatus::Failed | TerminalStatus::Cancelled
            )
            || record.created_at.is_none()
            || record
                .created_at
                .is_some_and(|created| created > record.finished_at)
            || !manifest_inputs_complete(&record.manifest_inputs)
            || record.cursor_boundaries.iter().any(|(stream, digest)| {
                !record
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
                    || !valid_digest(digest)
            })
            || record
                .safe_error_code
                .as_deref()
                .is_some_and(|code| !super::recovery::valid_terminal_error_code(code))
            || !record.source_schema_observations_are_valid()
            || !record.http_error_is_valid()
            || !record.execution_failure_is_valid()
        {
            return Err(CommitError::InvalidManifest);
        }
        RunManifest {
            source_schema_observations: record.source_schema_observations,
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: record.pipeline_id,
            run_id: record.run_id,
            attempt_id: record.attempt_id,
            status: record.status,
            created_at: record.created_at.ok_or(CommitError::InvalidManifest)?,
            finished_at: record.finished_at,
            configuration: record.manifest_inputs,
            counts: ManifestCounts::default(),
            outputs: Vec::new(),
            external_outputs: Vec::new(),
            cursor_boundaries: record.cursor_boundaries,
            safe_error_code: record.safe_error_code,
            http_error: record.http_error,
            execution_failure: record.execution_failure,
            ended_by_expiry: record.ended_by_expiry,
            windows_remaining: false,
            partition_states_evicted: 0,
            destination_buffer_peak_bytes: None,
            memory_estimate: None,
            continuation: BTreeMap::new(),
            checkpoint_outputs: Vec::new(),
            dedup_deltas: false,
            run_progress: None,
            idle: None,
            publication_warnings: Vec::new(),
            partition_retries: Default::default(),
            repair_stop: None,
            step_failure: record.step_failure,
            transport_kind: None,
        }
    };
    // Maintenance never publishes extraction checkpoints. Its complete output inventory
    // is the dedicated terminal record; do not append or materialize extraction history.
    if terminal_record_reader(&reference.path).is_none()
        && !paths::is_maintenance_path(&reference.path)
    {
        let (outputs, observations) =
            checkpoint_outputs(store, pipeline_id, &pointer, &manifest, timeout, history)?;
        manifest.checkpoint_outputs = outputs;
        // Successful final records carry the full extraction snapshot. A failed run
        // retains only the latest successfully published checkpoint for each stream.
        for (stream, value) in observations {
            manifest
                .source_schema_observations
                .entry(stream)
                .or_insert(value);
        }
    }
    history.check()?;
    Ok(manifest)
}

/// The earlier attempts `record` was authorized to carry staged objects from for `stream`.
fn carried_scopes<'a>(record: &'a PreparedCommitRecord, stream: &str) -> &'a [super::AttemptScope] {
    record.carried.get(stream).map_or(&[], Vec::as_slice)
}

/// Whether the record's carried scopes name its own streams, boundedly and safely.
fn carried_is_valid(record: &PreparedCommitRecord) -> bool {
    record.carried.iter().all(|(stream, scopes)| {
        record
            .manifest_inputs
            .selected_stream_names
            .contains(stream)
            && (1..=super::MAX_CONTINUATION_ATTEMPTS).contains(&scopes.len())
            && scopes
                .iter()
                .all(|scope| valid_segment(&scope.run_id) && valid_segment(&scope.attempt_id))
    })
}

/// Whether the record's continuation summaries name its own streams and could have been recorded.
fn continuation_is_valid(record: &PreparedCommitRecord) -> bool {
    record.continuation.iter().all(|(stream, summary)| {
        record
            .manifest_inputs
            .selected_stream_names
            .contains(stream)
            && summary.is_valid()
    })
}

pub(super) fn valid_buffer_peak(peak: Option<u64>) -> bool {
    // Diagnostic metadata is bounded independently of platform usize width. The
    // 256 MiB admission maximum leaves ample room for codec/footer/slice overshoot.
    peak.is_none_or(|bytes| bytes > 0 && bytes <= (1_u64 << 40))
}

/// The objects `manifest`'s attempt published at its checkpoints: the history entries of that
/// run and attempt without a prepared record (the final commit's carry one). While a run holds
/// the lease no other run commits, so its entries are one contiguous block: the history is
/// read newest first (inline, then archived) and the walk stops once past that block.
type CheckpointProjection = (
    Vec<ManifestOutput>,
    BTreeMap<String, crate::execution::SourceSchemaObservation>,
);

fn checkpoint_outputs(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    pointer: &CommitPointer,
    manifest: &RunManifest,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<CheckpointProjection, CommitError> {
    let mut found = Vec::new();
    // Newest first; true once the run's block is behind.
    let scan = |entries: &[CommittedRun], found: &mut Vec<CommittedRun>| {
        for entry in entries.iter().rev() {
            if entry.run_id == manifest.run_id && entry.attempt_id == manifest.attempt_id {
                found.push(entry.clone());
            } else if !found.is_empty() {
                return true;
            }
        }
        false
    };
    if !scan(&pointer.history, &mut found) {
        archive::walk_with_history(
            store,
            pipeline_id,
            pointer.archive_head.as_ref(),
            timeout,
            history,
            |segment| Ok(scan(&segment.history, &mut found).then_some(())),
        )?;
    }
    let mut observations = BTreeMap::new();
    for entry in &found {
        if !manifest
            .configuration
            .selected_stream_names
            .contains(&entry.stream)
        {
            return Err(CommitError::InvalidManifest);
        }
        if let Some(value) = entry.source_schema_observation {
            observations.entry(entry.stream.clone()).or_insert(value);
        }
    }
    let mut outputs = Vec::new();
    for entry in found
        .iter()
        .rev()
        .filter(|entry| entry.prepared_record.is_none())
    {
        for object in &entry.objects {
            if !output_is_attempt_scoped(
                &object.path,
                pipeline_id,
                &manifest.run_id,
                &manifest.attempt_id,
            ) {
                return Err(CommitError::InvalidManifest);
            }
            outputs.push(ManifestOutput {
                stream: entry.stream.clone(),
                uri: object_uri(&manifest.configuration, &object.path)?,
                generation: object.generation,
                sha256: object.sha256.clone(),
                bytes: object.bytes,
                records: object.records,
            });
        }
    }
    Ok((outputs, observations))
}

/// Stable control-object path of a materialized run record.
pub fn run_manifest_path(pipeline_id: &str, run_id: &str) -> String {
    format!("runs/{pipeline_id}/{run_id}.json")
}

fn object_uri(inputs: &ManifestInputs, path: &str) -> Result<String, CommitError> {
    crate::destinations::object_uri(&inputs.destination_type, &inputs.destination_bucket, path)
        .ok_or(CommitError::InvalidManifest)
}

/// Materialize the deterministic manifest for a pointer-reachable terminal run.
/// The pointer is the only source of reachability; no prefix listing is used.
pub fn materialize_run_manifest(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    timeout: std::time::Duration,
) -> Result<RunManifest, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    materialize_run_manifest_with_history(store, pipeline_id, run_id, timeout, &mut history)
        .map_err(super::history_read::compatibility_error)
}

/// Share one history deadline and cancellation signal with nested lookups.
pub fn materialize_run_manifest_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<RunManifest, CommitError> {
    history.check()?;
    let manifest = read_run_manifest_with_history(store, pipeline_id, run_id, timeout, history)?;
    let manifest_bytes = serde_json::to_vec(&manifest).map_err(|_| CommitError::InvalidManifest)?;
    // Every control read, including lost-ack reconciliation, has this cap. Never
    // create a projection that the same protocol cannot read back on a retry.
    if manifest_bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::InvalidManifest);
    }
    let path = run_manifest_path(pipeline_id, run_id);
    match history.complete(store.create_immutable(
        &path,
        manifest_bytes.clone(),
        history.timeout(timeout)?,
    )) {
        Ok(_) => Ok(manifest),
        Err(_) => match history.complete(store.read(&path, history.timeout(timeout)?))? {
            Some(existing) if existing.generation > 0 && existing.bytes == manifest_bytes => {
                Ok(manifest)
            }
            // The one manifest a later outcome replaces: an attempt whose lease expired (its
            // instance stopped), followed by a new attempt of the same run.
            Some(existing)
                if existing.generation > 0
                    && serde_json::from_slice::<RunManifest>(&existing.bytes).is_ok_and(
                        |previous| {
                            super::ended_by_expiry(&previous)
                                && previous.attempt_id != manifest.attempt_id
                                // Only a later outcome replaces it, never an older one.
                                && manifest.finished_at >= previous.finished_at
                        },
                    ) =>
            {
                match history.complete(store.compare_and_swap(
                    &path,
                    Some(existing.generation),
                    manifest_bytes.clone(),
                    history.timeout(timeout)?,
                ))? {
                    super::CasResult::Written { .. } => Ok(manifest),
                    super::CasResult::Conflict => {
                        match history.complete(store.read(&path, history.timeout(timeout)?))? {
                            Some(current) if current.bytes == manifest_bytes => Ok(manifest),
                            _ => Err(CommitError::ManifestIntegrity),
                        }
                    }
                }
            }
            Some(_) => Err(CommitError::ManifestIntegrity),
            None => history.complete(Err(CommitError::StoreFailure)),
        },
    }
}

/// Inspect one logical run using its pipeline pointer without recovery or writes.
pub fn inspect_run_status(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    timeout: std::time::Duration,
) -> Result<Option<RunInspection>, CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    inspect_run_status_with_history(store, pipeline_id, run_id, timeout, &mut history)
        .map_err(super::history_read::compatibility_error)
}

/// Share one history deadline and cancellation signal with nested lookups.
pub fn inspect_run_status_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    timeout: std::time::Duration,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Option<RunInspection>, CommitError> {
    history.check()?;
    if !valid_segment(pipeline_id) || !valid_segment(run_id) {
        return Err(CommitError::InvalidManifest);
    }
    let pointer_path = super::pointer_path(pipeline_id);
    let Some(pointer_object) =
        history.complete(store.read(&pointer_path, history.timeout(timeout)?))?
    else {
        return Ok(None);
    };
    check_pointer_object(&pointer_object)?;
    history.check()?;
    let pointer = decode_pointer(&pointer_object.bytes)?;
    known_terminal_refs(&pointer.terminal_outcomes)?;
    if let Some(active) = pointer
        .active_run
        .as_ref()
        .filter(|active| active.run_id == run_id)
    {
        known_destination(&active.manifest_inputs.destination_type)?;
        if !valid_segment(&active.attempt_id)
            || !valid_segment(&active.owner)
            || active.fence == 0
            || active.created_at.is_none()
            || active
                .created_at
                .is_some_and(|created| created > active.lease_deadline)
            || !manifest_inputs_complete(&active.manifest_inputs)
            || active.cursor_boundaries.iter().any(|(stream, digest)| {
                !active
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
                    || !valid_digest(digest)
            })
            || !secret_versions_are_safe(&active.resolved_secret_versions)
        {
            return Err(CommitError::InvalidPointer);
        }
        return Ok(Some(RunInspection::Pending {
            attempt_id: active.attempt_id.clone(),
            lease_deadline: active.lease_deadline,
            runtime_execution_id: active.manifest_inputs.runtime_execution_id.clone(),
        }));
    }
    let terminal_reference = super::find_run_terminal_outcome_with_history(
        store,
        pipeline_id,
        &pointer,
        run_id,
        timeout,
        history,
    )?;
    let Some(reference) = terminal_reference else {
        return Ok(None);
    };
    if reference.generation == 0
        || !valid_digest(&reference.sha256)
        || reference.bytes == 0
        || reference.bytes > MAX_POINTER_BYTES as u64
    {
        return Err(CommitError::InvalidManifest);
    }
    let bytes = history.complete(read_verified_record(
        store,
        &reference,
        history.timeout(timeout)?,
    ))?;
    history.check()?;
    history
        .complete(terminal_run_status(&reference, &bytes, pipeline_id, run_id))
        .map(Box::new)
        .map(RunInspection::Terminal)
        .map(Some)
}

pub(super) fn terminal_run_status(
    reference: &ObjectRef,
    bytes: &[u8],
    pipeline_id: &str,
    run_id: &str,
) -> Result<TerminalRunStatus, CommitError> {
    if let Some(reader) = terminal_record_reader(&reference.path) {
        reader.run_status(reference, bytes, pipeline_id, run_id)
    } else if paths::is_maintenance_path(&reference.path) {
        let record = super::decode_repartition_record(reference, bytes)?;
        if record.pipeline_id != pipeline_id || record.run_id != run_id {
            return Err(CommitError::InvalidManifest);
        }
        Ok(TerminalRunStatus {
            status: TerminalStatus::Succeeded,
            attempt_id: record.attempt_id,
            created_at: record.created_at,
            finished_at: record.finished_at,
            destination_bucket: record.manifest_inputs.destination_bucket,
            destination_type: record.manifest_inputs.destination_type,
            runtime_execution_id: record.manifest_inputs.runtime_execution_id,
            safe_error_code: None,
            http_error: None,
            memory_estimate: None,
            run_progress: None,
        })
    } else if reference.path.starts_with("commits/") {
        let record: PreparedCommitRecord =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        if record.schema_version != POINTER_SCHEMA_VERSION
            || record.pipeline_id != pipeline_id
            || record.run_id != run_id
            || reference.path
                != format!("commits/{pipeline_id}/{run_id}/{}.json", record.attempt_id)
            || !valid_segment(&record.attempt_id)
            || record.created_at.is_none()
            || record.finished_at.is_none()
            || !valid_buffer_peak(record.destination_buffer_peak_bytes)
            || record.created_at > record.finished_at
            || record.streams.len() != record.manifest_inputs.selected_streams
            || !manifest_inputs_complete(&record.manifest_inputs)
            || !carried_is_valid(&record)
            || !continuation_is_valid(&record)
            || record.cursor_boundaries.iter().any(|(stream, digest)| {
                !record
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
                    || !valid_digest(digest)
            })
        {
            return Err(CommitError::InvalidManifest);
        }
        let record_streams: std::collections::BTreeSet<_> = record
            .streams
            .iter()
            .map(|stream| stream.stream.as_str())
            .collect();
        let selected_streams: std::collections::BTreeSet<_> = record
            .manifest_inputs
            .selected_stream_names
            .iter()
            .map(String::as_str)
            .collect();
        if record_streams.len() != record.streams.len() || record_streams != selected_streams {
            return Err(CommitError::InvalidManifest);
        }
        let mut records = 0_u64;
        for stream in &record.streams {
            if stream.pipeline_id != pipeline_id
                || stream.run_id != run_id
                || stream.attempt_id != record.attempt_id
                || !valid_identity(&stream.identity)
                || !record
                    .manifest_inputs
                    .selected_stream_names
                    .contains(&stream.stream)
            {
                return Err(CommitError::InvalidManifest);
            }
            for object in &stream.objects {
                if !output_is_scoped_to(
                    &object.path,
                    pipeline_id,
                    run_id,
                    &record.attempt_id,
                    carried_scopes(&record, &stream.stream),
                ) || object.generation == 0
                    || !valid_digest(&object.sha256)
                {
                    return Err(CommitError::InvalidManifest);
                }
                records = records
                    .checked_add(object.records)
                    .ok_or(CommitError::InvalidManifest)?;
            }
        }
        if reference.records != records {
            return Err(CommitError::InvalidManifest);
        }
        Ok(TerminalRunStatus {
            status: TerminalStatus::Succeeded,
            attempt_id: record.attempt_id,
            created_at: record.created_at.ok_or(CommitError::InvalidManifest)?,
            finished_at: record.finished_at.ok_or(CommitError::InvalidManifest)?,
            destination_bucket: record.manifest_inputs.destination_bucket,
            destination_type: record.manifest_inputs.destination_type,
            runtime_execution_id: record.manifest_inputs.runtime_execution_id,
            safe_error_code: None,
            http_error: None,
            memory_estimate: record.memory_estimate,
            run_progress: record.run_progress,
        })
    } else {
        let record: TerminalOutcome =
            serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
        if record.schema_version != POINTER_SCHEMA_VERSION
            || record.pipeline_id != pipeline_id
            || record.run_id != run_id
            || reference.path
                != format!("outcomes/{pipeline_id}/{run_id}/{}.json", record.attempt_id)
            || !valid_segment(&record.attempt_id)
            || !matches!(
                record.status,
                TerminalStatus::Failed | TerminalStatus::Cancelled
            )
            || record.created_at.is_none()
            || record
                .created_at
                .is_some_and(|created| created > record.finished_at)
            || !manifest_inputs_complete(&record.manifest_inputs)
            || record.cursor_boundaries.iter().any(|(stream, digest)| {
                !record
                    .manifest_inputs
                    .selected_stream_names
                    .contains(stream)
                    || !valid_digest(digest)
            })
            || record
                .safe_error_code
                .as_deref()
                .is_some_and(|code| !super::recovery::valid_terminal_error_code(code))
            || !secret_versions_are_safe(&record.resolved_secret_versions)
            || !record.source_schema_observations_are_valid()
            || !record.http_error_is_valid()
        {
            return Err(CommitError::InvalidManifest);
        }
        Ok(TerminalRunStatus {
            status: record.status,
            attempt_id: record.attempt_id,
            created_at: record.created_at.ok_or(CommitError::InvalidManifest)?,
            finished_at: record.finished_at,
            destination_bucket: record.manifest_inputs.destination_bucket,
            destination_type: record.manifest_inputs.destination_type,
            runtime_execution_id: record.manifest_inputs.runtime_execution_id,
            safe_error_code: record.safe_error_code,
            http_error: record.http_error,
            memory_estimate: None,
            run_progress: None,
        })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/run_manifest/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/run_manifest/http_error_tests.rs"]
mod http_error_tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/run_manifest/clock_step_back_tests.rs"]
mod clock_step_back_tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/run_manifest/maintenance_tests.rs"]
mod maintenance_tests;

/// Reads `pipeline_id`'s pointer and, if a prior run committed, returns an in-memory idle
/// manifest anchored at its newest inline committed run without modifying control state.
pub fn read_idle_manifest(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    configuration: ManifestInputs,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<Option<RunManifest>, CommitError> {
    let Some(stored) = store.read(&super::pointer_path(pipeline_id), timeout)? else {
        return Ok(None);
    };
    check_pointer_object(&stored)?;
    let pointer = decode_pointer(&stored.bytes)?;
    let newest_committed_run = pointer.history.last().map(|entry| entry.run_id.clone());
    Ok(Some(RunManifest {
        source_schema_observations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: pipeline_id.to_owned(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        status: TerminalStatus::Succeeded,
        created_at: now,
        finished_at: now,
        configuration,
        counts: ManifestCounts::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: BTreeMap::new(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: BTreeMap::new(),
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        run_progress: None,
        idle: Some(IdleRun {
            newest_committed_run,
            ..IdleRun::default()
        }),
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    }))
}

fn is_zero_evictions(value: &usize) -> bool {
    *value == 0
}
