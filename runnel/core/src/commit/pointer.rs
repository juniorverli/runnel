//! Commit-pointer schema: the one mutable pointer per pipeline, the
//! run, stream, cursor, and audit entries it holds, and the immutable
//! prepared-commit and terminal-outcome records it references.
use super::{ArchiveRef, CommitControlPort, CommitError, VersionedObject, decode_pointer};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const POINTER_SCHEMA_VERSION: u32 = 1;
pub const MAX_POINTER_BYTES: usize = 1_048_576;
pub const CURSOR_STATE_SCHEMA_VERSION: u32 = 2;
/// Per-partition cursor maps are a versioned extension of scalar checkpoints.
pub const PARTITIONED_CURSOR_STATE_SCHEMA_VERSION: u32 = 3;
pub const LEGACY_CURSOR_STATE_SCHEMA_VERSION: u32 = 1;
pub const MAX_CURSOR_STATE_BYTES: usize = 65_536;
pub const MAX_SELECTED_STREAMS: usize = 256;
/// Longest control-store path segment, such as a pipeline or run ID.
pub const MAX_CONTROL_SEGMENT_BYTES: usize = 128;
pub const MANIFEST_INPUTS_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitPointer {
    pub schema_version: u32,
    /// Immutable data namespace for a separately composed data/control store.
    /// Present only at schema6; absent legacy pointers retain their exact bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_namespace: Option<String>,
    #[serde(default)]
    pub streams: BTreeMap<String, StreamView>,
    /// Streams published to an external table destination: first-class
    /// outputs, never GCS objects. Written as `external_streams`; pointers
    /// the previous release wrote under its old key still read.
    #[serde(default)]
    pub external_streams: BTreeMap<String, ExternalStreamView>,
    #[serde(default)]
    pub history: Vec<CommittedRun>,
    #[serde(default)]
    pub cursor_states: BTreeMap<String, CursorCheckpoint>,
    #[serde(default)]
    pub fencing_epoch: u64,
    /// Published control-column generations and the latest fenced allocation per stream.
    /// Absent for output that did not opt into record metadata.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata_generations: BTreeMap<String, super::metadata::RecordGeneration>,
    #[serde(default)]
    pub active_run: Option<ActiveRun>,
    #[serde(default)]
    pub terminal_outcomes: Vec<ObjectRef>,
    #[serde(default)]
    pub state_reset_audits: Vec<StateResetAudit>,
    /// Newest segment of entries archived out of the three lists above.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_head: Option<ArchiveRef>,
    /// Streams with a live full-refresh continuation (`resume_full_refresh`), by stream key. The
    /// entry is removed by the commit that publishes the stream. Present only at pointer
    /// version [`POINTER_SCHEMA_VERSION_CONTINUATIONS`](super::POINTER_SCHEMA_VERSION_CONTINUATIONS).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub continuations: BTreeMap<String, super::ContinuationRef>,
    /// The run index over the archive chain (`run_index`): which segments hold the outcomes of a
    /// run ID. Present only at pointer version
    /// [`POINTER_SCHEMA_VERSION_RUN_INDEX`](super::POINTER_SCHEMA_VERSION_RUN_INDEX).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_index: Option<super::RunIndexRef>,
    /// The repairs of the pipeline (`runnel repair`): named ranges of one stream behind the live
    /// cursor, with their own progress. Present, from the first repair claim on, only at pointer
    /// version [`POINTER_SCHEMA_VERSION_REPAIRS`](super::POINTER_SCHEMA_VERSION_REPAIRS); it
    /// stays when the last entry leaves, because it holds the counter that keeps IDs unique.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repairs: Option<super::Repairs>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveRun {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations: BTreeMap<String, crate::execution::SourceSchemaObservation>,
    pub run_id: String,
    pub attempt_id: String,
    pub owner: String,
    pub fence: u64,
    pub lease_deadline: DateTime<Utc>,
    #[serde(default)]
    pub created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub manifest_inputs: ManifestInputs,
    #[serde(default)]
    pub cursor_boundaries: BTreeMap<String, String>,
    #[serde(default)]
    pub resolved_secret_versions: BTreeMap<String, String>,
    /// The repair whose run holds the lease, when this is a repair run. Present only at pointer
    /// version [`POINTER_SCHEMA_VERSION_REPAIRS`](super::POINTER_SCHEMA_VERSION_REPAIRS).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_id: Option<String>,
}

/// Safe, immutable metadata captured when a logical run is claimed. All
/// configuration values are digests; source and destination adapter IDs are
/// explicit safe identifiers, and destination location is a bucket name only.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestInputs {
    pub schema_version: u32,
    pub source_sha256: String,
    pub source_semantic_sha256: String,
    pub pipeline_sha256: String,
    pub pipeline_semantic_sha256: String,
    pub destination_sha256: String,
    pub destination_semantic_sha256: String,
    /// The source-family adapter that interpreted the source document.
    /// Missing on legacy records, which predate source adapter selection.
    #[serde(default)]
    pub source_type: Option<String>,
    #[serde(default = "default_destination_type")]
    pub destination_type: String,
    pub destination_bucket: String,
    pub selected_streams: usize,
    pub selected_stream_names: Vec<String>,
    /// The runtime's execution identity for the run, when it has one.
    #[serde(default)]
    pub runtime_execution_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceSyncMode {
    FullRefresh,
    Incremental,
}

impl SourceSyncMode {
    pub const ALL: [Self; 2] = [Self::FullRefresh, Self::Incremental];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullRefresh => "full_refresh",
            Self::Incremental => "incremental",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|mode| mode.as_str() == text)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorStateKind {
    #[default]
    Datetime,
    Incrementing,
    SyncToken,
}

/// What a stored cursor value means, and what the run that wrote it knew of the definition.
///
/// Only the meaning of the stored cursor value blocks a resume: `cursor_definition_sha256`, and
/// the `cursor_meaning` it digests (built by `execution::cursor_meaning` from the stream's native
/// manifest settings). `manifest_version` and `manifest_sha256` are recorded for `runnel status`
/// and for the `runnel_stream_definition_changed` event; they never decide a resume, so editing
/// authentication, headers, pagination, retries, windows or a version string never stops a run.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CursorIdentity {
    /// Informational. Recorded, shown, never compared for a resume.
    pub manifest_version: String,
    /// Informational digest of the stream's whole resolved definition.
    pub manifest_sha256: String,
    /// Digest of `cursor_meaning` (bound to the pipeline's source identity label, when it has one).
    pub cursor_definition_sha256: String,
    /// The canonical cursor meaning behind the digest, so a refusal can say what changed and a
    /// compatible change (a new value format that still reads the stored value) can continue.
    /// Absent on state written before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_meaning: Option<serde_json::Value>,
    /// A digest of an earlier form that this definition is the same cursor as: the one-time
    /// acceptance of state written by 0.1.5 and earlier (see `state_identity_legacy`). Never
    /// stored: the next commit writes the current form only.
    #[serde(skip)]
    pub accepts: Option<String>,
}

impl CursorIdentity {
    /// The same cursor meaning: equal digests, an accepted earlier digest, or two meanings that
    /// differ only in the format of the stored value (whether the stored value still reads under
    /// the new format is checked before the run starts).
    pub fn same_cursor(&self, other: &Self) -> bool {
        if self.cursor_definition_sha256 == other.cursor_definition_sha256 {
            return true;
        }
        if self.accepts.as_deref() == Some(other.cursor_definition_sha256.as_str())
            || other.accepts.as_deref() == Some(self.cursor_definition_sha256.as_str())
        {
            return true;
        }
        match (&self.cursor_meaning, &other.cursor_meaning) {
            (Some(left), Some(right)) => super::identity_change::format_only(left, right),
            _ => false,
        }
    }
}

/// Identities are equal when they mean the same cursor; the manifest digest and version are
/// informational and take no part.
impl PartialEq for CursorIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.same_cursor(other)
    }
}

impl Eq for CursorIdentity {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorCheckpoint {
    pub schema_version: u32,
    /// Missing on v1 checkpoints; those states were datetime cursors.
    #[serde(default)]
    pub kind: CursorStateKind,
    pub identity: CursorIdentity,
    pub sync_mode: SourceSyncMode,
    pub value: serde_json::Value,
    /// Complete counts of previously committed records at `value`, keyed by
    /// their source-record digest. Old checkpoints omit this replay metadata.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub boundary_records: BTreeMap<String, u32>,
    /// The validators of the response whose records this checkpoint commits, for a stream that
    /// asks for conditional requests (`conditional_get`). Absent in every checkpoint written
    /// before the field existed, and in the checkpoint of every other stream; both read as `None`
    /// and a checkpoint without validators is written as it always was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_validators: Option<HttpValidators>,
    /// The checkpoint this one replaced when the meaning of the stream's cursor changed (its
    /// field, kind, value format, scope, `start_offset` or partitions), so the earlier position
    /// stays recoverable. One slot: the next change of the cursor replaces it, and an ordinary run
    /// keeps it as it is (`carry_previous_cursor`). Absent in every checkpoint written before the
    /// slot existed and in a stream whose cursor never changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<PreviousCursor>,
}

/// A checkpoint a change of the cursor replaced: its kind, the identity it was written under and
/// its value. `value` is `null` when keeping it would have taken the checkpoint past
/// [`MAX_CURSOR_STATE_BYTES`]; the identity then still says which cursor it belonged to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviousCursor {
    #[serde(default)]
    pub kind: CursorStateKind,
    pub identity: CursorIdentity,
    pub value: serde_json::Value,
}

/// What a server said about the response a stream last committed: its `ETag` and its
/// `Last-Modified`, as the headers carried them, and the digest of the URL they were sent for.
/// The next request of the stream sends them back as `If-None-Match` and `If-Modified-Since`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpValidators {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<String>,
    /// SHA-256, in lower-case hex, of the URL of the request that got the response. Validators
    /// are sent only to the URL they came from, so a changed configuration value never gets a
    /// `304` that belongs to another URL.
    pub url_sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamView {
    /// The identity every object of this view was written under, until a publication adopts
    /// a successor (see `previous_identities`). Readers interpret the view with it.
    pub identity: OutputIdentity,
    /// The newest objects, inline. Older ones live in `segments`.
    pub objects: Vec<ObjectRef>,
    /// Immutable segments holding the view's older objects, oldest first; see `view_segments`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segments: Vec<super::ViewSegmentRef>,
    /// Set by an operator state reset of this stream. The next append may continue the view
    /// under another identity, only when `reset_adoption_allowed` proves the columns unchanged.
    /// The next publication of the stream clears it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub identity_reset: bool,
    /// Identities this view held before a state reset let a publication adopt a successor,
    /// oldest first. The objects committed under them stay in `objects` and `segments`
    /// unchanged; the view does not tag objects with an identity, so this list is the audit trail.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous_identities: Vec<OutputIdentity>,
}

/// Plain-string location of a table published by an external destination.
/// The core stores and compares it but never interprets it; the destination
/// adapter validates it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalTableRef {
    pub project: String,
    pub dataset: String,
    pub table: String,
}

/// Committed view of a stream whose rows live in an external table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalStreamView {
    pub identity: OutputIdentity,
    pub target: ExternalTableRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectRef {
    pub path: String,
    pub generation: u64,
    pub sha256: String,
    pub bytes: u64,
    pub records: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedRun {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_schema_observation: Option<crate::execution::SourceSchemaObservation>,
    pub run_id: String,
    pub attempt_id: String,
    pub stream: String,
    pub mode: WriteMode,
    pub source_mode: SourceSyncMode,
    pub objects: Vec<ObjectRef>,
    pub prepared_record: Option<ObjectRef>,
    /// The repair that committed this entry. Archived entries keep it. Present only at pointer
    /// version [`POINTER_SCHEMA_VERSION_REPAIRS`](super::POINTER_SCHEMA_VERSION_REPAIRS).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateResetAudit {
    pub schema_version: u32,
    pub pipeline_id: String,
    pub stream_key: String,
    pub reset_id: String,
    pub reset_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    Append,
    Overwrite,
    /// Prepared objects already contain the complete merged logical table.
    AppendDeduped,
    /// Prepared objects contain the refreshed, deduplicated logical table.
    OverwriteDeduped,
}

impl WriteMode {
    pub const ALL: [Self; 4] = [
        Self::Append,
        Self::Overwrite,
        Self::AppendDeduped,
        Self::OverwriteDeduped,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Overwrite => "overwrite",
            Self::AppendDeduped => "append_deduped",
            Self::OverwriteDeduped => "overwrite_deduped",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|mode| mode.as_str() == text)
    }

    pub fn is_deduplicated(self) -> bool {
        matches!(self, Self::AppendDeduped | Self::OverwriteDeduped)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedStream {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_schema_observation: Option<crate::execution::SourceSchemaObservation>,
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub stream: String,
    pub identity: OutputIdentity,
    pub mode: WriteMode,
    pub source_mode: SourceSyncMode,
    pub cursor_checkpoint: Option<CursorCheckpoint>,
    pub expected_pointer_generation: Option<u64>,
    pub objects: Vec<ObjectRef>,
    /// The view's identity this append continues under `identity`, when the destination
    /// schema only added optional columns ([`super::evolution_allowed`] checked it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evolves_from: Option<OutputIdentity>,
    /// The run read the windows it could hold of this checkpointed stream and left the rest
    /// for the next run. Informational: older readers ignore it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero_evictions")]
    pub partition_states_evicted: usize,
    /// An `append_deduped` stream between merges (`compact_every_runs`): its rows were
    /// appended, so the view holds a key once per such run until the next merge.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dedup_delta: bool,
    /// Previous view objects kept by reference in an incremental `append_deduped` merge;
    /// `objects` holds only the objects this run staged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kept_objects: Vec<ObjectRef>,
}

/// Immutable description of every selected stream in one atomic publication.
/// Cursor values are intentionally removed before this record is serialized;
/// they are visible only through the pointer CAS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedCommitRecord {
    pub schema_version: u32,
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub streams: Vec<PreparedStream>,
    pub resolved_secret_versions: BTreeMap<String, String>,
    #[serde(default)]
    pub created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub manifest_inputs: ManifestInputs,
    #[serde(default)]
    pub cursor_boundaries: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_buffer_peak_bytes: Option<u64>,
    /// The run's memory estimate (see `RunManifest::memory_estimate`); old records have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_estimate: Option<crate::execution::MemoryMetrics>,
    /// Per stream, the earlier attempts whose staged objects this publication was authorized to
    /// carry (a full-refresh continuation). Absent when every object is this attempt's.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub carried: BTreeMap<String, Vec<super::AttemptScope>>,
    /// Per stream, what its continuation did in this run; present only for a run that opted in.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub continuation: BTreeMap<String, super::ContinuationSummary>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalStatus {
    Succeeded,
    Failed,
    Cancelled,
}

/// Safe terminal projection used by the pointer authority before the
/// user-facing manifest is materialized.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalOutcome {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations: BTreeMap<String, crate::execution::SourceSchemaObservation>,
    pub schema_version: u32,
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub status: TerminalStatus,
    pub finished_at: DateTime<Utc>,
    #[serde(default)]
    pub created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub manifest_inputs: ManifestInputs,
    #[serde(default)]
    pub cursor_boundaries: BTreeMap<String, String>,
    pub safe_error_code: Option<String>,
    /// Bounded source HTTP failure evidence; absent in legacy outcomes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_error: Option<crate::execution::SourceHttpDiagnostic>,
    /// The step of a deduplicating finish that failed, with its kind; absent in legacy outcomes
    /// and in every other outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_failure: Option<crate::execution::ExecutionFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_failure: Option<super::PersistedStepFailure>,
    pub resolved_secret_versions: BTreeMap<String, String>,
    /// Recovery ended this attempt because its lease expired (its instance stopped before
    /// the run ended), on a destination that may run the same run ID again. Absent (false)
    /// in every other outcome, so older readers see an ordinary `execution_failed`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub ended_by_expiry: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// The finish time a terminal record stores: `now`, but never before the run's `created_at`.
///
/// Every terminal record is read back only when `created_at <= finished_at`. A wall clock that
/// steps backward during a run (an NTP correction, a VM migration) would otherwise store a
/// record that every later read rejects, blocking the run's status, its recovery, and a retry.
/// Every path that ends a run takes its finish time from here.
pub fn terminal_finished_at(
    created_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> DateTime<Utc> {
    created_at.map_or(now, |created| now.max(created))
}

impl ActiveRun {
    /// A deadline at the creation time is the durable abandonment fence.
    pub(crate) fn lease_expired(&self, now: DateTime<Utc>) -> bool {
        self.lease_deadline <= now
            || self
                .created_at
                .is_some_and(|created| self.lease_deadline <= created)
    }

    pub fn source_schema_observations_are_valid(&self) -> bool {
        self.source_schema_observations.iter().all(|(key, value)| {
            self.manifest_inputs.selected_stream_names.contains(key) && value.is_valid()
        })
    }
}

impl TerminalOutcome {
    pub(crate) fn source_schema_observations_are_valid(&self) -> bool {
        self.source_schema_observations.iter().all(|(key, value)| {
            self.manifest_inputs.selected_stream_names.contains(key) && value.is_valid()
        })
    }

    pub(crate) fn http_error_is_valid(&self) -> bool {
        self.http_error.as_ref().is_none_or(|error| {
            self.status == TerminalStatus::Failed
                && self.safe_error_code.as_deref() == Some("execution_failed")
                && !self.ended_by_expiry
                && error.is_valid()
        })
    }

    /// A failure step belongs only to a failed run that stopped with `execution_failed`.
    pub(crate) fn execution_failure_is_valid(&self) -> bool {
        self.execution_failure.is_none_or(|_| {
            self.status == TerminalStatus::Failed
                && self.safe_error_code.as_deref() == Some("execution_failed")
                && !self.ended_by_expiry
                && self.http_error.is_none()
        })
    }
}

pub(crate) fn default_destination_type() -> String {
    "gcs".into()
}

impl CommitPointer {
    pub fn empty() -> Self {
        Self {
            schema_version: POINTER_SCHEMA_VERSION,
            ..Self::default()
        }
    }
}

pub(crate) fn read_pointer(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    timeout: std::time::Duration,
) -> Result<CommitPointer, CommitError> {
    let object = store
        .read(&pointer_path(pipeline_id), timeout)?
        .ok_or(CommitError::InvalidPointer)?;
    parse_pointer_object(&object)
}

/// `pipelines/{pipeline_id}/commit-pointer.json`. No validation of the id.
pub fn pointer_path(pipeline_id: &str) -> String {
    format!("pipelines/{pipeline_id}/commit-pointer.json")
}

/// True for any path ending in `/commit-pointer.json`.
pub fn is_pointer_path(path: &str) -> bool {
    path.ends_with("/commit-pointer.json")
}

/// Nonzero generation and `len <= MAX_POINTER_BYTES`.
pub fn pointer_bytes_ok(generation: u64, len: usize) -> bool {
    generation != 0 && len <= MAX_POINTER_BYTES
}

/// `InvalidPointer` unless `pointer_bytes_ok`.
pub fn check_pointer_object(object: &VersionedObject) -> Result<(), CommitError> {
    if pointer_bytes_ok(object.generation, object.bytes.len()) {
        Ok(())
    } else {
        Err(CommitError::InvalidPointer)
    }
}

/// `check_pointer_object`, then `decode_pointer` (archive-aware).
pub fn parse_pointer_object(object: &VersionedObject) -> Result<CommitPointer, CommitError> {
    check_pointer_object(object)?;
    decode_pointer(&object.bytes)
}

fn is_zero_evictions(value: &usize) -> bool {
    *value == 0
}

#[cfg(test)]
#[path = "../../tests/unit/commit/pointer/tests.rs"]
mod tests;
