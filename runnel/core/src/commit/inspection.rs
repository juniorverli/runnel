//! Read-only views of a pipeline's control store: the committed state of each stream
//! ([`inspect_pipeline_state`]) and the most recent runs ([`list_recent_runs`]).
//!
//! Both read the commit pointer and, only when the pointer's inline window is not enough, the
//! archive chain behind it, under one [`HistoryReadContext`] deadline. Neither writes, claims a
//! lease or recovers a run; the pointer stays the only source of reachability.
//!
//! Cursor values are state, not telemetry: they appear only in the value these functions return,
//! and [`StateView::redact_cursor_values`] removes them before a caller shows the view to anyone
//! who is not the operator of the pipeline.
use super::{
    ActiveRun, CommitControlPort, CommitError, CommitPointer, CursorCheckpoint, CursorStateKind,
    HistoryReadContext, MAX_POINTER_BYTES, ObjectRef, TerminalStatus, archive,
    check_pointer_object, decode_pointer, pointer_path, read_verified_record, stream_label,
    valid_digest, valid_segment,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// The most runs one [`list_recent_runs`] call returns.
pub const MAX_RECENT_RUNS: usize = 100;

/// What the run that holds the lease is, as the pointer records it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ActiveRunSummary {
    pub run_id: String,
    pub attempt_id: String,
    pub started_at: Option<DateTime<Utc>>,
    pub lease_deadline: DateTime<Utc>,
    /// The repair this run belongs to, when it is a repair run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair_id: Option<String>,
}

impl ActiveRunSummary {
    fn of(active: &ActiveRun) -> Self {
        Self {
            run_id: active.run_id.clone(),
            attempt_id: active.attempt_id.clone(),
            started_at: active.created_at,
            lease_deadline: active.lease_deadline,
            repair_id: active.repair_id.clone(),
        }
    }
}

/// The committed cursor of one stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CursorSummary {
    /// `datetime`, `incrementing` or `sync_token`.
    pub kind: &'static str,
    /// `full_refresh` or `incremental`: the mode of the run that saved the cursor.
    pub sync_mode: &'static str,
    /// The version of the manifest the cursor was saved under.
    pub manifest_version: String,
    /// The number of partition cursors, when the value holds one cursor per partition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partitions: Option<usize>,
    /// The cursor value; `None` after [`StateView::redact_cursor_values`].
    pub value: Option<serde_json::Value>,
    /// The value was removed by [`StateView::redact_cursor_values`].
    pub redacted: bool,
    /// The first characters of the digest of the cursor definition the cursor was saved under.
    pub definition: String,
    /// The cursor this one replaced when a change to the cursor made the stream continue or
    /// restart; absent when no such change has happened.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous: Option<PreviousCursorSummary>,
}

/// The cursor a changed cursor replaced, kept in the stream's state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PreviousCursorSummary {
    /// `datetime`, `incrementing` or `sync_token`.
    pub kind: &'static str,
    /// The version of the manifest the earlier cursor was saved under.
    pub manifest_version: String,
    /// The first characters of the digest of the cursor definition it was saved under.
    pub definition: String,
    /// The number of partition cursors, when the value holds one cursor per partition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partitions: Option<usize>,
    /// The earlier value; `None` after [`StateView::redact_cursor_values`], or when it was too
    /// large to keep (see `value_kept`).
    pub value: Option<serde_json::Value>,
    /// The value was removed by [`StateView::redact_cursor_values`].
    pub redacted: bool,
    /// The state kept the value; `false` when it was too large and only the identity remains.
    pub value_kept: bool,
}

fn kind_name(kind: CursorStateKind) -> &'static str {
    match kind {
        CursorStateKind::Datetime => "datetime",
        CursorStateKind::Incrementing => "incrementing",
        CursorStateKind::SyncToken => "sync_token",
    }
}

fn short_digest(digest: &str) -> String {
    digest.chars().take(12).collect()
}

impl CursorSummary {
    fn of(checkpoint: &CursorCheckpoint) -> Self {
        Self {
            kind: kind_name(checkpoint.kind),
            sync_mode: checkpoint.sync_mode.as_str(),
            manifest_version: checkpoint.identity.manifest_version.clone(),
            partitions: checkpoint.value.as_object().map(serde_json::Map::len),
            value: Some(checkpoint.value.clone()),
            redacted: false,
            definition: short_digest(&checkpoint.identity.cursor_definition_sha256),
            previous: checkpoint
                .previous
                .as_ref()
                .map(|previous| PreviousCursorSummary {
                    kind: kind_name(previous.kind),
                    manifest_version: previous.identity.manifest_version.clone(),
                    definition: short_digest(&previous.identity.cursor_definition_sha256),
                    partitions: previous.value.as_object().map(serde_json::Map::len),
                    value: (!previous.value.is_null()).then(|| previous.value.clone()),
                    redacted: false,
                    value_kept: !previous.value.is_null(),
                }),
        }
    }
}

/// The identity a stream's committed view was written under, and where the view lives.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OutputSummary {
    /// Digest of the output schema: the schema version of the committed view.
    pub schema: String,
    /// Digest of the output format.
    pub format: String,
    /// How many earlier identities the view held before a state reset let a publication adopt this one.
    pub previous_identities: usize,
    /// A state reset released the identity; the next publication may adopt a successor.
    pub identity_reset: bool,
    /// `project.dataset.table` of a stream published to an external table; absent for object views.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
}

/// The newest committed run that wrote a stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LastCommit {
    pub run_id: String,
    pub attempt_id: String,
    pub write_mode: &'static str,
    pub source_mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair_id: Option<String>,
}

/// The committed state of one stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StreamState {
    /// The key the pointer stores the stream under.
    pub stream_key: String,
    /// The name an operator types: the stream's name, or `namespace/name`.
    pub stream: String,
    pub output: Option<OutputSummary>,
    pub cursor: Option<CursorSummary>,
    pub last_commit: Option<LastCommit>,
}

/// The committed state of every stream of a pipeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StateView {
    pub pipeline_id: String,
    pub pointer_generation: u64,
    pub pointer_schema_version: u32,
    pub active_run: Option<ActiveRunSummary>,
    pub streams: Vec<StreamState>,
}

impl StateView {
    /// Remove every cursor value, keeping its kind, mode and partition count.
    pub fn redact_cursor_values(&mut self) {
        for cursor in self
            .streams
            .iter_mut()
            .filter_map(|stream| stream.cursor.as_mut())
        {
            cursor.value = None;
            cursor.redacted = true;
            if let Some(previous) = cursor.previous.as_mut() {
                previous.value = None;
                previous.redacted = true;
            }
        }
    }
}

/// One finished attempt of a run, from its terminal record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RunSummary {
    pub run_id: String,
    pub attempt_id: String,
    /// `succeeded`, `failed` or `cancelled`.
    pub state: &'static str,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    /// Records the run committed; 0 for a run that did not commit.
    pub rows: u64,
    /// The stable outcome code of a run that did not succeed.
    pub error_code: Option<String>,
}

/// The newest runs of a pipeline, newest first.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RunList {
    pub pipeline_id: String,
    pub pointer_generation: u64,
    pub active_run: Option<ActiveRunSummary>,
    pub runs: Vec<RunSummary>,
    /// Older runs exist than the limit let this list hold.
    pub more: bool,
}

fn read_checked_pointer(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: std::time::Duration,
    history: &HistoryReadContext<'_>,
) -> Result<Option<(u64, CommitPointer)>, CommitError> {
    history.check()?;
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let Some(object) =
        history.complete(store.read(&pointer_path(pipeline_id), history.timeout(timeout)?))?
    else {
        return Ok(None);
    };
    check_pointer_object(&object)?;
    history.check()?;
    let pointer = decode_pointer(&object.bytes)?;
    Ok(Some((object.generation, pointer)))
}

const fn terminal_state(status: TerminalStatus) -> &'static str {
    match status {
        TerminalStatus::Succeeded => "succeeded",
        TerminalStatus::Failed => "failed",
        TerminalStatus::Cancelled => "cancelled",
    }
}

/// The committed state of every stream of `pipeline_id`, or `None` when it has no pointer.
///
/// A stream appears when the pointer holds its view, its external table or its cursor. Its last
/// committed run is found in the pointer's inline history, then in the archive chain, which is
/// read only for a stream the inline history does not name.
///
/// # Errors
/// `InvalidPointer` for a pointer or archive segment this build cannot read, the store's error for
/// a read that failed, and the history deadline or cancellation errors of `history`.
pub fn inspect_pipeline_state(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<StateView>, CommitError> {
    let Some((generation, pointer)) = read_checked_pointer(store, pipeline_id, timeout, history)?
    else {
        return Ok(None);
    };
    let keys: BTreeSet<&String> = pointer
        .streams
        .keys()
        .chain(pointer.external_streams.keys())
        .chain(pointer.cursor_states.keys())
        .collect();

    let mut last: BTreeMap<String, LastCommit> = BTreeMap::new();
    let mut missing: BTreeSet<&str> = keys.iter().map(|key| key.as_str()).collect();
    let summarize = |entry: &super::CommittedRun| LastCommit {
        run_id: entry.run_id.clone(),
        attempt_id: entry.attempt_id.clone(),
        write_mode: entry.mode.as_str(),
        source_mode: entry.source_mode.as_str(),
        repair_id: entry.repair_id.clone(),
    };
    for entry in pointer.history.iter().rev() {
        if missing.remove(entry.stream.as_str()) {
            last.insert(entry.stream.clone(), summarize(entry));
        }
    }
    if !missing.is_empty() && pointer.archive_head.is_some() {
        archive::walk_with_history(
            store,
            pipeline_id,
            pointer.archive_head.as_ref(),
            timeout,
            history,
            |segment| {
                for entry in segment.history.iter().rev() {
                    if missing.remove(entry.stream.as_str()) {
                        last.insert(entry.stream.clone(), summarize(entry));
                    }
                }
                Ok(missing.is_empty().then_some(()))
            },
        )?;
    }

    let streams = keys
        .into_iter()
        .map(|key| {
            let output = match (pointer.streams.get(key), pointer.external_streams.get(key)) {
                (Some(view), _) => Some(OutputSummary {
                    schema: view.identity.schema.clone(),
                    format: view.identity.format.clone(),
                    previous_identities: view.previous_identities.len(),
                    identity_reset: view.identity_reset,
                    table: None,
                }),
                (None, Some(view)) => Some(OutputSummary {
                    schema: view.identity.schema.clone(),
                    format: view.identity.format.clone(),
                    previous_identities: 0,
                    identity_reset: false,
                    table: Some(format!(
                        "{}.{}.{}",
                        view.target.project, view.target.dataset, view.target.table
                    )),
                }),
                (None, None) => None,
            };
            StreamState {
                stream_key: key.clone(),
                stream: stream_label(key),
                output,
                cursor: pointer.cursor_states.get(key).map(CursorSummary::of),
                last_commit: last.remove(key),
            }
        })
        .collect();
    Ok(Some(StateView {
        pipeline_id: pipeline_id.to_owned(),
        pointer_generation: generation,
        pointer_schema_version: pointer.schema_version,
        active_run: pointer.active_run.as_ref().map(ActiveRunSummary::of),
        streams,
    }))
}

/// The newest `limit` finished runs of `pipeline_id`, newest first, or `None` when it has no
/// pointer. `limit` is held to `1..=`[`MAX_RECENT_RUNS`]. Each run is one terminal record, so a
/// run ID that ran twice (a lease expired, then a new attempt) appears once per attempt.
///
/// Rows come from the pointer's own reference to the terminal record, which the commit checked
/// against the sum of the run's outputs; start, finish and outcome come from the record itself,
/// read and verified like a status lookup. The archive chain is read only when the inline window
/// holds fewer than `limit` runs.
///
/// # Errors
/// As [`inspect_pipeline_state`], and `InvalidManifest` for a terminal record that does not verify.
pub fn list_recent_runs(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    limit: usize,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<RunList>, CommitError> {
    let limit = limit.clamp(1, MAX_RECENT_RUNS);
    let Some((generation, pointer)) = read_checked_pointer(store, pipeline_id, timeout, history)?
    else {
        return Ok(None);
    };
    super::external::known_terminal_refs(&pointer.terminal_outcomes)?;
    // One more than asked for tells whether older runs exist.
    let wanted = limit + 1;
    let mut references: Vec<ObjectRef> = pointer
        .terminal_outcomes
        .iter()
        .rev()
        .take(wanted)
        .cloned()
        .collect();
    if references.len() < wanted && pointer.archive_head.is_some() {
        archive::walk_with_history(
            store,
            pipeline_id,
            pointer.archive_head.as_ref(),
            timeout,
            history,
            |segment| {
                super::external::known_terminal_refs(&segment.terminal_outcomes)?;
                for reference in segment.terminal_outcomes.iter().rev() {
                    if references.len() >= wanted {
                        break;
                    }
                    references.push(reference.clone());
                }
                Ok((references.len() >= wanted).then_some(()))
            },
        )?;
    }
    let more = references.len() > limit;
    references.truncate(limit);

    let mut runs = Vec::with_capacity(references.len());
    for reference in &references {
        let parts: Vec<&str> = reference.path.split('/').collect();
        let [_, record_pipeline, run_id, _] = parts[..] else {
            return Err(CommitError::InvalidManifest);
        };
        if record_pipeline != pipeline_id
            || !valid_segment(run_id)
            || reference.generation == 0
            || !valid_digest(&reference.sha256)
            || reference.bytes == 0
            || reference.bytes > MAX_POINTER_BYTES as u64
        {
            return Err(CommitError::InvalidManifest);
        }
        let bytes = history.complete(read_verified_record(
            store,
            reference,
            history.timeout(timeout)?,
        ))?;
        history.check()?;
        let status = history.complete(super::run_manifest::terminal_run_status(
            reference,
            &bytes,
            pipeline_id,
            run_id,
        ))?;
        runs.push(RunSummary {
            run_id: run_id.to_owned(),
            attempt_id: status.attempt_id,
            state: terminal_state(status.status),
            started_at: status.created_at,
            finished_at: status.finished_at,
            rows: reference.records,
            error_code: status.safe_error_code,
        });
    }
    Ok(Some(RunList {
        pipeline_id: pipeline_id.to_owned(),
        pointer_generation: generation,
        active_run: pointer.active_run.as_ref().map(ActiveRunSummary::of),
        runs,
        more,
    }))
}

/// When a stream last made progress: the newest run that committed it, and when that run finished.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StreamProgressAt {
    /// The name an operator types: the stream's name, or `namespace/name`.
    pub stream: String,
    /// The newest run whose commit wrote the stream: records, a cursor that moved, or its first
    /// view. A run that found nothing new commits nothing and is never named. Absent for a stream
    /// no run has committed.
    pub last_progress_run_id: Option<String>,
    /// When that run finished. Absent when its record is no longer readable (past the archive of
    /// runs this build reads) or the stream has no commit.
    pub last_progress_at: Option<DateTime<Utc>>,
}

/// The last time each stream of `pipeline_id` made progress, or `None` when it has no pointer.
/// `runs` are runs already read ([`list_recent_runs`]): a run named there costs no further read;
/// any other costs one read of its record, whose failure leaves `last_progress_at` empty.
///
/// # Errors
/// As [`inspect_pipeline_state`].
pub fn last_progress_by_stream(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
    runs: &[RunSummary],
) -> Result<Option<Vec<StreamProgressAt>>, CommitError> {
    let Some(state) = inspect_pipeline_state(&mut *store, pipeline_id, timeout, history)? else {
        return Ok(None);
    };
    let mut streams = Vec::with_capacity(state.streams.len());
    for StreamState {
        stream,
        last_commit,
        ..
    } in state.streams
    {
        let run_id = last_commit.map(|commit| commit.run_id);
        let finished_at = run_id.as_deref().and_then(|run_id| {
            runs.iter()
                .find(|run| run.run_id == run_id)
                .map(|run| run.finished_at)
                .or_else(|| {
                    super::run_manifest::read_run_manifest_with_history(
                        &mut *store,
                        pipeline_id,
                        run_id,
                        timeout,
                        &mut *history,
                    )
                    .ok()
                    .map(|manifest| manifest.finished_at)
                })
        });
        streams.push(StreamProgressAt {
            stream,
            last_progress_run_id: run_id,
            last_progress_at: finished_at,
        });
    }
    Ok(Some(streams))
}

#[cfg(test)]
#[path = "../../tests/unit/commit/inspection/tests.rs"]
mod tests;
