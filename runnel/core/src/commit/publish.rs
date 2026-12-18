//! GCS publication: prepared commit records and the pointer transitions
//! that make staged stream objects visible in one CAS.
use super::object_revision::decode_pointer_for_write;
use super::publish_idle::{idle_manifest, idle_release, release_idle};
use super::schema_docs::{continues, mark_evolutions};
use super::validation::output_is_scoped_to;
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, CommittedRun, MAX_POINTER_BYTES,
    MAX_SELECTED_STREAMS, ObjectRef, POINTER_SCHEMA_VERSION, PreparedCommitRecord, PreparedStream,
    SourceSyncMode, StreamView, VersionedObject, WriteMode, archive, check_pointer_object,
    pointer_path, valid_identity, valid_segment,
};
use chrono::{DateTime, Utc};
use sha2::Digest;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitReceipt {
    pub pointer_generation: u64,
    pub pointer_path: String,
    /// The prepared record's path. An idle release writes none, so this names the record a
    /// commit would have written.
    pub prepared_path: String,
    /// The run was idle: it changed nothing, so it released its lease and wrote no record.
    /// Carries the run's in-memory manifest, which is never stored. `None` for a commit.
    pub idle: Option<Box<super::RunManifest>>,
}

/// Persist an immutable prepared record, then publish the resulting one-stream view.
/// A CAS conflict leaves every staged data object unreachable from the old pointer.
pub fn commit_full_refresh(
    store: &mut impl CommitControlPort,
    prepared: PreparedStream,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<CommitReceipt, CommitError> {
    if prepared.source_mode != SourceSyncMode::FullRefresh {
        return Err(CommitError::FullRefreshOnly);
    }
    commit_selected_streams(store, vec![prepared], owner, fence, now, timeout)
}

pub fn commit_incremental(
    store: &mut impl CommitControlPort,
    prepared: PreparedStream,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<CommitReceipt, CommitError> {
    if prepared.source_mode != SourceSyncMode::Incremental {
        return Err(CommitError::InvalidPreparedOutput);
    }
    commit_selected_streams(store, vec![prepared], owner, fence, now, timeout)
}

/// Publish all selected stream transitions by changing the pipeline pointer
/// once. Every stream is validated and applied to a private candidate first;
/// a failure before the final CAS leaves the previous pointer authoritative.
pub fn commit_selected_streams(
    store: &mut impl CommitControlPort,
    prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
) -> Result<CommitReceipt, CommitError> {
    commit_selected_streams_cancellable(store, prepared, owner, fence, now, timeout, || false)
}

pub fn commit_selected_streams_cancellable(
    store: &mut impl CommitControlPort,
    prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: impl FnMut() -> bool,
) -> Result<CommitReceipt, CommitError> {
    commit_selected_streams_supervised(
        store,
        prepared,
        owner,
        fence,
        &|| now,
        timeout,
        is_cancelled,
    )
}

/// [`commit_selected_streams_cancellable`] with a live clock: before each staged object is
/// verified, and before the writes that follow, the store supervises the run lease (a
/// `DestinationRunControl` renews it when due) and bounds the effect by it, so verifying a
/// large output cannot outlast the lease. A renewal moves the pointer; the publication's CAS
/// then conflicts once and rebases onto it, still under this run's owner and fence (repeating
/// its archive and view-segment writes there). The clock must be live: the fixed clock of
/// [`commit_selected_streams_cancellable`] never makes a renewal due.
pub fn commit_selected_streams_supervised(
    store: &mut impl CommitControlPort,
    prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: impl FnMut() -> bool,
) -> Result<CommitReceipt, CommitError> {
    commit_selected_streams_supervised_with_buffer_peak(
        store,
        prepared,
        owner,
        fence,
        clock,
        timeout,
        is_cancelled,
        None,
    )
}

/// [`commit_selected_streams_supervised_with_buffer_peak`] that also records the run's memory
/// estimate in the prepared record, and so in the manifest and the status.
#[allow(clippy::too_many_arguments)]
pub fn commit_selected_streams_supervised_with_metrics(
    store: &mut impl CommitControlPort,
    prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: impl FnMut() -> bool,
    destination_buffer_peak_bytes: Option<u64>,
    memory_estimate: Option<crate::execution::MemoryMetrics>,
    continuation: BTreeMap<String, super::ContinuationSummary>,
) -> Result<CommitReceipt, CommitError> {
    commit_prepared(
        store,
        prepared,
        owner,
        fence,
        clock,
        timeout,
        is_cancelled,
        destination_buffer_peak_bytes,
        memory_estimate,
        continuation,
        None,
        false,
    )
}

/// [`commit_selected_streams_supervised_with_metrics`], except that an idle run releases its
/// lease instead of committing. A run is idle when every stream staged nothing and applying its
/// transitions would change nothing in the pointer but the entries that record the run itself,
/// and it carried no continuation (see `docs/architecture/idle-run-note.md`). The release writes
/// the observed pointer without its active run, in one fenced CAS, and no record; the receipt's
/// `idle` then carries the run's in-memory manifest. Any other run commits exactly as the
/// function above does.
#[allow(clippy::too_many_arguments)]
pub fn commit_selected_streams_or_release_idle(
    store: &mut impl CommitControlPort,
    prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: impl FnMut() -> bool,
    destination_buffer_peak_bytes: Option<u64>,
    memory_estimate: Option<crate::execution::MemoryMetrics>,
    continuation: BTreeMap<String, super::ContinuationSummary>,
) -> Result<CommitReceipt, CommitError> {
    commit_prepared(
        store,
        prepared,
        owner,
        fence,
        clock,
        timeout,
        is_cancelled,
        destination_buffer_peak_bytes,
        memory_estimate,
        continuation,
        None,
        true,
    )
}

/// [`commit_selected_streams_or_release_idle`] (when `allow_idle`) or
/// [`commit_selected_streams_supervised_with_metrics`] (when not) that also stores the run's
/// progress assessment in the prepared record, and so in the run record: `run_progress` (see
/// [`crate::run_progress`]). An idle run stores no record; the receipt's in-memory manifest
/// carries it instead.
#[allow(clippy::too_many_arguments)]
pub fn commit_selected_streams_with_progress(
    store: &mut impl CommitControlPort,
    prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: impl FnMut() -> bool,
    destination_buffer_peak_bytes: Option<u64>,
    memory_estimate: Option<crate::execution::MemoryMetrics>,
    continuation: BTreeMap<String, super::ContinuationSummary>,
    run_progress: Option<crate::run_progress::RunProgress>,
    allow_idle: bool,
) -> Result<CommitReceipt, CommitError> {
    commit_prepared(
        store,
        prepared,
        owner,
        fence,
        clock,
        timeout,
        is_cancelled,
        destination_buffer_peak_bytes,
        memory_estimate,
        continuation,
        run_progress,
        allow_idle,
    )
}

/// Publish with an optional run-wide retained-format-buffer peak. Absent metadata
/// keeps prepared bytes unchanged; it is never copied into each stream.
#[allow(clippy::too_many_arguments)]
pub fn commit_selected_streams_supervised_with_buffer_peak(
    store: &mut impl CommitControlPort,
    prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: impl FnMut() -> bool,
    destination_buffer_peak_bytes: Option<u64>,
) -> Result<CommitReceipt, CommitError> {
    commit_prepared(
        store,
        prepared,
        owner,
        fence,
        clock,
        timeout,
        is_cancelled,
        destination_buffer_peak_bytes,
        None,
        BTreeMap::new(),
        None,
        false,
    )
}

/// An object read is idempotent. Retry only an indeterminate store failure;
/// integrity, fencing and all other errors fail immediately. Every attempt is
/// independently bounded by the live lease and observes cancellation.
fn verify_staged_output(
    store: &mut impl CommitControlPort,
    objects: &[ObjectRef],
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: std::time::Duration,
    is_cancelled: &mut impl FnMut() -> bool,
) -> Result<(), CommitError> {
    const MAX_ATTEMPTS: usize = 3;
    for attempt in 0..MAX_ATTEMPTS {
        if is_cancelled() {
            return Err(CommitError::Cancelled);
        }
        let bounded = store.supervise_lease(clock(), timeout)?;
        match store.verify_outputs(objects, bounded) {
            Err(CommitError::StoreFailure) if attempt + 1 < MAX_ATTEMPTS => continue,
            result => return result,
        }
    }
    unreachable!("bounded loop always returns on its last attempt")
}

#[allow(clippy::too_many_arguments)]
fn commit_prepared(
    store: &mut impl CommitControlPort,
    mut prepared: Vec<PreparedStream>,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    timeout: std::time::Duration,
    mut is_cancelled: impl FnMut() -> bool,
    destination_buffer_peak_bytes: Option<u64>,
    memory_estimate: Option<crate::execution::MemoryMetrics>,
    continuation: BTreeMap<String, super::ContinuationSummary>,
    run_progress: Option<crate::run_progress::RunProgress>,
    allow_idle: bool,
) -> Result<CommitReceipt, CommitError> {
    if !super::run_manifest::valid_buffer_peak(destination_buffer_peak_bytes) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let now = clock();
    let first = prepared
        .first()
        .cloned()
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let first = &first;
    if prepared.len() > MAX_SELECTED_STREAMS {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if !valid_segment(&first.pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    if prepared.iter().any(|stream| {
        stream.pipeline_id != first.pipeline_id
            || stream.run_id != first.run_id
            || stream.attempt_id != first.attempt_id
            || stream.expected_pointer_generation != first.expected_pointer_generation
    }) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let mut keys = std::collections::BTreeSet::new();
    if prepared
        .iter()
        .any(|stream| !keys.insert(stream.stream.clone()))
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let pointer_path = pointer_path(&first.pipeline_id);
    let prepared_path = format!(
        "commits/{}/{}/{}.json",
        first.pipeline_id, first.run_id, first.attempt_id
    );
    let observed = store.read(&pointer_path, timeout)?;
    let (mut candidate, generation) = match observed {
        Some(value) => {
            check_pointer_object(&value)?;
            let pointer = decode_pointer_for_write(&value.bytes, store)?;
            (pointer, Some(value.generation))
        }
        None => (CommitPointer::empty(), None),
    };
    super::object_revision::check_pointer_namespace(&candidate, store.object_namespace())?;
    if generation != first.expected_pointer_generation {
        return Err(CommitError::ConcurrentModification);
    }
    // The views this commit builds on: a rebase must find them unchanged.
    let based_on = prepared
        .iter()
        .map(|stream| candidate.streams.get(&stream.stream).cloned())
        .collect::<Vec<_>>();
    let active = candidate
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if active.run_id != first.run_id
        || active.attempt_id != first.attempt_id
        || active.owner != owner
        || active.fence != fence
    {
        return Err(CommitError::FencedOwner);
    }
    if active.lease_expired(now) {
        return Err(CommitError::LeaseExpired);
    }
    // A stream that continues an earlier extraction publishes that attempt's confirmed objects
    // too: only exactly those, in order, before its own.
    let mut carried = std::collections::BTreeMap::new();
    for stream in &prepared {
        let scopes =
            super::continuation::verify_publication(store, &candidate, stream, clock, timeout)?;
        if !scopes.is_empty() {
            carried.insert(stream.stream.clone(), scopes);
        }
    }
    // Verify every staged output before creating a terminal record or making
    // the new logical table visible through the pointer CAS. Verification in
    // manifest materialization is useful for reads, but is too late to protect
    // the publication boundary.
    let batch_size = store.output_verification_batch_size().clamp(1, 8);
    let mut batch = Vec::with_capacity(batch_size);
    for object in prepared.iter().flat_map(|stream| &stream.objects) {
        batch.push(object.clone());
        if batch.len() == batch_size {
            verify_staged_output(store, &batch, clock, timeout, &mut is_cancelled)?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        verify_staged_output(store, &batch, clock, timeout, &mut is_cancelled)?;
    }
    if is_cancelled() {
        return Err(CommitError::Cancelled);
    }
    // Verification may have taken a while: the writes below are bounded by the lease as it is
    // now (renewed if due), and the rebase reads the clock as it is now.
    let now = clock();
    let timeout = store.supervise_lease(now, timeout)?;
    // The writes below (the prepared record, the archive, the view segments and the pointer, with
    // the reads that settle each) are several calls. They end together by the lease the run holds
    // now, not each by a timeout of its own.
    let lease_remaining = store.lease_remaining(now);
    let mut guarded = super::UntilDeadline::within_or_unbounded(&mut *store, lease_remaining);
    let store = &mut guarded;
    mark_evolutions(store, &candidate, &mut prepared, timeout)?;
    let observed = candidate.clone();
    for stream in &prepared {
        candidate = match stream.source_mode {
            SourceSyncMode::FullRefresh => candidate.prepare_full_refresh(stream.clone())?,
            SourceSyncMode::Incremental => {
                let current_view = resolve_kept_view(store, &candidate, stream, timeout)?;
                candidate.prepare_incremental_with_view(stream.clone(), current_view.as_deref())?
            }
        };
    }
    for stream in &prepared {
        super::begin_next_metadata_unit(&mut candidate, &stream.run_id, &stream.stream, now);
    }
    if allow_idle
        && let Some(released) =
            idle_release(&observed, &candidate, &prepared, &carried, &continuation)
    {
        let mut manifest = idle_manifest(&observed, &prepared, now)?;
        manifest.run_progress = run_progress;
        return release_idle(
            store,
            &pointer_path,
            generation,
            released,
            first,
            owner,
            fence,
            now,
            timeout,
            &mut is_cancelled,
        )
        .map(|pointer_generation| CommitReceipt {
            pointer_generation,
            pointer_path,
            prepared_path,
            idle: Some(Box::new(manifest)),
        });
    }
    let created_at = candidate.active_run.as_ref().and_then(|run| run.created_at);
    let mut record = PreparedCommitRecord {
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: first.pipeline_id.clone(),
        run_id: first.run_id.clone(),
        attempt_id: first.attempt_id.clone(),
        streams: prepared.clone(),
        resolved_secret_versions: candidate
            .active_run
            .as_ref()
            .ok_or(CommitError::FencedOwner)?
            .resolved_secret_versions
            .clone(),
        created_at,
        finished_at: Some(super::terminal_finished_at(created_at, now)),
        manifest_inputs: candidate
            .active_run
            .as_ref()
            .map(|run| run.manifest_inputs.clone())
            .unwrap_or_default(),
        cursor_boundaries: candidate
            .active_run
            .as_ref()
            .map(|run| run.cursor_boundaries.clone())
            .unwrap_or_default(),
        destination_buffer_peak_bytes,
        memory_estimate,
        carried,
        continuation,
        run_progress,
    };
    candidate.active_run = None;
    for stream in &mut record.streams {
        stream.cursor_checkpoint = None;
    }
    let record_bytes =
        serde_json::to_vec(&record).map_err(|_| CommitError::InvalidPreparedOutput)?;
    let records = prepared
        .iter()
        .flat_map(|p| &p.objects)
        .try_fold(0_u64, |sum, object| sum.checked_add(object.records))
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let reference = ObjectRef {
        path: prepared_path.clone(),
        generation: u64::MAX,
        sha256: "0".repeat(64),
        bytes: record_bytes.len() as u64,
        records,
    };
    for entry in candidate.history.iter_mut().rev().take(prepared.len()) {
        entry.prepared_record = Some(reference.clone());
    }
    candidate.terminal_outcomes.push(reference.clone());
    if archive::bounded_pointer_len(&candidate)? > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    let record_generation =
        match store.create_immutable(&prepared_path, record_bytes.clone(), timeout) {
            Ok(generation) => generation,
            Err(_) => match store.read(&prepared_path, timeout)? {
                Some(existing) if existing.bytes == record_bytes && existing.generation > 0 => {
                    existing.generation
                }
                _ => return Err(CommitError::StoreFailure),
            },
        };
    let reference = ObjectRef {
        path: prepared_path.clone(),
        generation: record_generation,
        sha256: hex::encode(sha2::Sha256::digest(&record_bytes)),
        bytes: record_bytes.len() as u64,
        records,
    };
    for entry in candidate.history.iter_mut().rev().take(prepared.len()) {
        entry.prepared_record = Some(reference.clone());
    }
    if let Some(outcome) = candidate.terminal_outcomes.last_mut() {
        *outcome = reference.clone();
    }
    // Archive first: only what archiving leaves too large moves into view segments.
    archive::archive_overflow(store, &first.pipeline_id, &mut candidate, timeout)?;
    super::view_segments::segment_stream_views(store, &first.pipeline_id, &mut candidate, timeout)?;
    let pointer_bytes = serde_json::to_vec(&candidate).map_err(|_| CommitError::InvalidPointer)?;
    if pointer_bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    if is_cancelled() {
        return Err(CommitError::Cancelled);
    }
    match store.compare_and_swap(&pointer_path, generation, pointer_bytes.clone(), timeout) {
        Ok(CasResult::Written { generation }) => Ok(CommitReceipt {
            pointer_generation: generation,
            pointer_path,
            prepared_path,
            idle: None,
        }),
        write @ (Ok(CasResult::Conflict) | Err(_)) => {
            let current = read_after_pointer_write(store, &pointer_path, timeout, write)?;
            if let Some(current) = current {
                if current.bytes == pointer_bytes {
                    return Ok(CommitReceipt {
                        pointer_generation: current.generation,
                        pointer_path,
                        prepared_path,
                        idle: None,
                    });
                }
                if current.generation != generation.unwrap_or(0) {
                    return rebase_selected_pointer(
                        store,
                        &pointer_path,
                        current,
                        &prepared,
                        &based_on,
                        owner,
                        fence,
                        now,
                        &reference,
                        &prepared_path,
                        timeout,
                        &mut is_cancelled,
                    );
                }
                if is_cancelled() {
                    return Err(CommitError::Cancelled);
                }
                match store.compare_and_swap(
                    &pointer_path,
                    generation,
                    pointer_bytes.clone(),
                    timeout,
                ) {
                    Ok(CasResult::Written { generation }) => Ok(CommitReceipt {
                        pointer_generation: generation,
                        pointer_path,
                        prepared_path,
                        idle: None,
                    }),
                    write @ (Ok(CasResult::Conflict) | Err(_)) => {
                        let latest =
                            read_after_pointer_write(store, &pointer_path, timeout, write)?
                                .ok_or(CommitError::StoreFailure)?;
                        if latest.bytes == pointer_bytes {
                            return Ok(CommitReceipt {
                                pointer_generation: latest.generation,
                                pointer_path,
                                prepared_path,
                                idle: None,
                            });
                        }
                        if write.is_err() && Some(latest.generation) == generation {
                            return Err(CommitError::PointerWriteNotApplied);
                        }
                        rebase_selected_pointer(
                            store,
                            &pointer_path,
                            latest,
                            &prepared,
                            &based_on,
                            owner,
                            fence,
                            now,
                            &reference,
                            &prepared_path,
                            timeout,
                            &mut is_cancelled,
                        )
                    }
                }
            } else {
                Err(CommitError::ConcurrentModification)
            }
        }
    }
}

/// Read back a pointer after an unsuccessful response to a conditional write.
pub(super) fn read_after_pointer_write(
    store: &mut impl CommitControlPort,
    pointer_path: &str,
    timeout: std::time::Duration,
    write: Result<CasResult, CommitError>,
) -> Result<Option<VersionedObject>, CommitError> {
    store.read(pointer_path, timeout).map_err(|error| {
        if write.is_err() {
            CommitError::OutcomeUnknown
        } else {
            error
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn rebase_selected_pointer(
    store: &mut impl CommitControlPort,
    pointer_path: &str,
    observed: VersionedObject,
    prepared: &[PreparedStream],
    based_on: &[Option<StreamView>],
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    reference: &ObjectRef,
    prepared_path: &str,
    timeout: std::time::Duration,
    is_cancelled: &mut impl FnMut() -> bool,
) -> Result<CommitReceipt, CommitError> {
    check_pointer_object(&observed)?;
    let first = prepared.first().ok_or(CommitError::InvalidPreparedOutput)?;
    super::conflict::note(&first.pipeline_id, super::ConflictStage::PublishRebase);
    let mut pointer = decode_pointer_for_write(&observed.bytes, store)?;
    let active = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if active.run_id != first.run_id
        || active.attempt_id != first.attempt_id
        || active.owner != owner
        || active.fence != fence
    {
        return Err(CommitError::FencedOwner);
    }
    if active.lease_expired(now) {
        return Err(CommitError::LeaseExpired);
    }
    // Only this run's own writes (lease renewals, secret pins, append checkpoints) may have
    // moved the pointer; a stream view that changed otherwise (a deduplicated or overwritten
    // view merged from the old one) would be overwritten with a stale result.
    if prepared.iter().zip(based_on).any(|(stream, view)| {
        stream.mode != WriteMode::Append && pointer.streams.get(&stream.stream) != view.as_ref()
    }) {
        return Err(CommitError::ConcurrentModification);
    }
    for stream in prepared {
        pointer = match stream.source_mode {
            SourceSyncMode::FullRefresh => pointer.prepare_full_refresh(stream.clone())?,
            SourceSyncMode::Incremental => {
                let current_view = resolve_kept_view(store, &pointer, stream, timeout)?;
                pointer.prepare_incremental_with_view(stream.clone(), current_view.as_deref())?
            }
        };
    }
    for stream in prepared {
        super::begin_next_metadata_unit(&mut pointer, &stream.run_id, &stream.stream, now);
    }
    for entry in pointer.history.iter_mut().rev().take(prepared.len()) {
        entry.prepared_record = Some(reference.clone());
    }
    pointer.terminal_outcomes.push(reference.clone());
    pointer.active_run = None;
    archive::archive_overflow(store, &first.pipeline_id, &mut pointer, timeout)?;
    super::view_segments::segment_stream_views(store, &first.pipeline_id, &mut pointer, timeout)?;
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    if is_cancelled() {
        return Err(CommitError::Cancelled);
    }
    match store.compare_and_swap(
        pointer_path,
        Some(observed.generation),
        bytes.clone(),
        timeout,
    ) {
        Ok(CasResult::Written { generation }) => Ok(CommitReceipt {
            pointer_generation: generation,
            pointer_path: pointer_path.into(),
            prepared_path: prepared_path.into(),
            idle: None,
        }),
        write @ (Ok(CasResult::Conflict) | Err(_)) => {
            let current = read_after_pointer_write(store, pointer_path, timeout, write)?
                .ok_or(CommitError::StoreFailure)?;
            if current.bytes == bytes {
                return Ok(CommitReceipt {
                    pointer_generation: current.generation,
                    pointer_path: pointer_path.into(),
                    prepared_path: prepared_path.into(),
                    idle: None,
                });
            }
            if current.generation != observed.generation {
                return Err(CommitError::ConcurrentModification);
            }
            if is_cancelled() {
                return Err(CommitError::Cancelled);
            }
            match store.compare_and_swap(
                pointer_path,
                Some(observed.generation),
                bytes.clone(),
                timeout,
            ) {
                Ok(CasResult::Written { generation }) => Ok(CommitReceipt {
                    pointer_generation: generation,
                    pointer_path: pointer_path.into(),
                    prepared_path: prepared_path.into(),
                    idle: None,
                }),
                write @ (Ok(CasResult::Conflict) | Err(_)) => {
                    let current = read_after_pointer_write(store, pointer_path, timeout, write)?
                        .ok_or(CommitError::StoreFailure)?;
                    if current.bytes == bytes {
                        Ok(CommitReceipt {
                            pointer_generation: current.generation,
                            pointer_path: pointer_path.into(),
                            prepared_path: prepared_path.into(),
                            idle: None,
                        })
                    } else if write.is_err() && current.generation == observed.generation {
                        Err(CommitError::PointerWriteNotApplied)
                    } else {
                        Err(CommitError::ConcurrentModification)
                    }
                }
            }
        }
    }
}

impl CommitPointer {
    /// Apply the one-stream full-refresh transition before a conditional pointer write.
    pub fn prepare_full_refresh(&self, prepared: PreparedStream) -> Result<Self, CommitError> {
        self.validate_prepared(&prepared)?;
        // A repair run only appends, window by window (R1 and R2 of the repair state contract).
        if prepared.source_mode != SourceSyncMode::FullRefresh
            || prepared.cursor_checkpoint.is_some()
            || self.repair_run_active()
        {
            return Err(CommitError::InvalidPreparedOutput);
        }

        let mut next = self.clone();
        super::mark_metadata_published(&mut next, &prepared.run_id, [prepared.stream.as_str()])?;
        let carried = carried_identities(self, &prepared);
        // An append keeps the earlier view, its segments included; every other mode replaces it.
        let (visible_objects, segments) = match (prepared.mode, self.streams.get(&prepared.stream))
        {
            (WriteMode::Append, Some(previous)) => {
                if !continues(&previous.identity, &prepared) {
                    return Err(CommitError::AppendIdentityMismatch);
                }
                let mut refs = previous.objects.clone();
                refs.extend(prepared.objects.iter().cloned());
                (refs, previous.segments.clone())
            }
            (WriteMode::AppendDeduped, Some(previous)) => {
                if !continues(&previous.identity, &prepared) {
                    return Err(CommitError::AppendIdentityMismatch);
                }
                (prepared.objects.clone(), Vec::new())
            }
            (WriteMode::Append, None)
            | (WriteMode::AppendDeduped, None)
            | (WriteMode::Overwrite | WriteMode::OverwriteDeduped, _) => {
                (prepared.objects.clone(), Vec::new())
            }
        };
        next.streams.insert(
            prepared.stream.clone(),
            StreamView {
                identity: prepared.identity,
                objects: visible_objects,
                segments,
                identity_reset: false,
                previous_identities: carried,
            },
        );
        if matches!(
            prepared.mode,
            WriteMode::Overwrite | WriteMode::OverwriteDeduped
        ) {
            next.cursor_states.remove(&prepared.stream);
        }
        // The publication supersedes the generation a continuation was keeping.
        next.drop_continuation(&prepared.stream);
        next.history.push(CommittedRun {
            repair_id: None,
            source_schema_observation: prepared.source_schema_observation,
            run_id: prepared.run_id,
            attempt_id: prepared.attempt_id,
            stream: prepared.stream,
            mode: prepared.mode,
            source_mode: prepared.source_mode,
            objects: prepared.objects,
            prepared_record: None,
        });
        if archive::bounded_pointer_len(&next)? > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        Ok(next)
    }

    pub fn prepare_incremental(&self, prepared: PreparedStream) -> Result<Self, CommitError> {
        self.prepare_incremental_with_view(prepared, None)
    }

    /// Apply one incremental transition, using `current_view` (including view segments) when
    /// validating kept references from an incremental `append_deduped` merge.
    pub(super) fn prepare_incremental_with_view(
        &self,
        prepared: PreparedStream,
        current_view: Option<&[ObjectRef]>,
    ) -> Result<Self, CommitError> {
        // The run's own terminal commit adds no row and no cursor to a repair: its rows commit one
        // window at a time through `prepare_repair_window`, in the swap that records the progress.
        if self.repair_run_active()
            && (!prepared.objects.is_empty() || prepared.cursor_checkpoint.is_some())
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        self.prepare_incremental_inner(prepared, current_view, false)
    }

    /// The view append of one repair window: the rows join the stream's view and the history, and
    /// the live cursor stays as it is (R1). The entry's progress is applied by the caller in the
    /// same transition. For an `append_deduped` stream the prepared objects are the merge of the
    /// view and the window, and they replace the view, as an `append_deduped` run's do.
    pub(super) fn prepare_repair_window(
        &self,
        prepared: PreparedStream,
    ) -> Result<Self, CommitError> {
        if !self.repair_run_active()
            || !matches!(prepared.mode, WriteMode::Append | WriteMode::AppendDeduped)
            || !prepared.kept_objects.is_empty()
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        self.prepare_incremental_inner(prepared, None, true)
    }

    /// The view swap of one repair window that replaces a period (`--dedup replace`): the view
    /// becomes `kept` (the objects of the committed view the window leaves as they are, by
    /// reference and in view order) followed by the window's own objects. The objects the swap
    /// leaves out are the ones the period superseded; the caller deletes them after the swap lands.
    /// The history records the window's objects, as every window's. The live cursor stays (R1).
    pub(super) fn prepare_repair_replacement(
        &self,
        mut prepared: PreparedStream,
        kept: &[ObjectRef],
    ) -> Result<Self, CommitError> {
        if !self.repair_run_active()
            || prepared.mode != WriteMode::Append
            || !prepared.kept_objects.is_empty()
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        for object in kept {
            super::view::validate_visible_ref(object, &prepared.pipeline_id)
                .map_err(|_| CommitError::InvalidPreparedOutput)?;
        }
        let stream = prepared.stream.clone();
        // The view is replaced by the window's objects, then the kept ones are put in front.
        prepared.mode = WriteMode::AppendDeduped;
        let mut next = self.prepare_incremental_inner(prepared, None, true)?;
        let view = next
            .streams
            .get_mut(&stream)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let mut objects = kept.to_vec();
        objects.append(&mut view.objects);
        view.objects = objects;
        view.segments = Vec::new();
        if archive::bounded_pointer_len(&next)? > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        Ok(next)
    }

    fn prepare_incremental_inner(
        &self,
        prepared: PreparedStream,
        current_view: Option<&[ObjectRef]>,
        repair_window: bool,
    ) -> Result<Self, CommitError> {
        self.validate_prepared_with_view(&prepared, current_view)?;
        if prepared.source_mode != SourceSyncMode::Incremental {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if !matches!(prepared.mode, WriteMode::Append | WriteMode::AppendDeduped) {
            return Err(CommitError::IncrementalRequiresAppend);
        }
        if repair_window {
            if prepared.cursor_checkpoint.is_some() {
                return Err(CommitError::InvalidPreparedOutput);
            }
        } else if prepared.objects.iter().any(|object| object.records > 0)
            && prepared.cursor_checkpoint.is_none()
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if let Some(checkpoint) = &prepared.cursor_checkpoint {
            // A checkpoint of another cursor identity or kind replaces the stored one: the run
            // decided to continue from the stored value or to start again before it read
            // anything (`ExecutionPlan::continue_from`), and it holds the pipeline's lease, so no
            // other writer moved the stored state in between. The rows stay: the view only grows.
            super::cursor_state::validate_checkpoint(checkpoint)?;
        }

        let mut next = self.clone();
        super::mark_metadata_published(&mut next, &prepared.run_id, [prepared.stream.as_str()])?;
        let new_records = prepared
            .objects
            .iter()
            .try_fold(0u64, |sum, object| sum.checked_add(object.records))
            .ok_or(CommitError::InvalidPreparedOutput)?;
        super::advance_metadata_ordinal(
            &mut next,
            &prepared.run_id,
            &prepared.stream,
            new_records,
        )?;
        let carried = carried_identities(self, &prepared);
        let (visible_objects, segments) = match self.streams.get(&prepared.stream) {
            Some(previous) => {
                if !continues(&previous.identity, &prepared) {
                    return Err(CommitError::AppendIdentityMismatch);
                }
                if prepared.mode == WriteMode::AppendDeduped {
                    if prepared.kept_objects.is_empty() {
                        (prepared.objects.clone(), Vec::new())
                    } else if let Some(full_view) = current_view
                        && prepared.kept_objects == full_view
                    {
                        let mut refs = previous.objects.clone();
                        refs.extend(prepared.objects.iter().cloned());
                        (refs, previous.segments.clone())
                    } else if current_view.is_none()
                        && previous.segments.is_empty()
                        && prepared.kept_objects == previous.objects
                    {
                        let mut refs = previous.objects.clone();
                        refs.extend(prepared.objects.iter().cloned());
                        (refs, Vec::new())
                    } else {
                        let mut refs = prepared.kept_objects.clone();
                        refs.extend(prepared.objects.iter().cloned());
                        (refs, Vec::new())
                    }
                } else {
                    let mut refs = previous.objects.clone();
                    refs.extend(prepared.objects.iter().cloned());
                    (refs, previous.segments.clone())
                }
            }
            None => (prepared.objects.clone(), Vec::new()),
        };
        next.streams.insert(
            prepared.stream.clone(),
            StreamView {
                identity: prepared.identity,
                objects: visible_objects,
                segments,
                identity_reset: false,
                previous_identities: carried,
            },
        );
        if let Some(checkpoint) = &prepared.cursor_checkpoint {
            // A change of the cursor keeps the checkpoint it replaces in the new one's `previous`
            // slot; an ordinary run keeps the slot as it is.
            let replaced = super::carry_previous_cursor(
                self.cursor_states.get(&prepared.stream),
                checkpoint.clone(),
            );
            next.cursor_states.insert(prepared.stream.clone(), replaced);
        }
        next.history.push(CommittedRun {
            repair_id: self
                .active_run
                .as_ref()
                .and_then(|run| run.repair_id.clone()),
            source_schema_observation: prepared.source_schema_observation,
            run_id: prepared.run_id,
            attempt_id: prepared.attempt_id,
            stream: prepared.stream,
            mode: prepared.mode,
            source_mode: prepared.source_mode,
            objects: prepared.objects,
            prepared_record: None,
        });
        if archive::bounded_pointer_len(&next)? > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        Ok(next)
    }

    fn validate_prepared(&self, prepared: &PreparedStream) -> Result<(), CommitError> {
        self.validate_prepared_with_view(prepared, None)
    }

    fn validate_prepared_with_view(
        &self,
        prepared: &PreparedStream,
        current_view: Option<&[ObjectRef]>,
    ) -> Result<(), CommitError> {
        if !self.has_valid_schema_version() {
            return Err(CommitError::InvalidPointer);
        }
        if !valid_segment(&prepared.run_id)
            || !valid_segment(&prepared.attempt_id)
            || prepared.stream.is_empty()
            || prepared.stream.len() > 512
            || prepared
                .source_schema_observation
                .is_some_and(|value| !value.is_valid())
            || !valid_identity(&prepared.identity)
            || prepared.objects.iter().any(|object| {
                object.path.is_empty()
                    || !output_is_scoped_to(
                        &object.path,
                        &prepared.pipeline_id,
                        &prepared.run_id,
                        &prepared.attempt_id,
                        // The attempts a live continuation of this stream registered; the commit
                        // proves the objects against its record before it gets here.
                        self.continuations
                            .get(&prepared.stream)
                            .map_or(&[][..], |entry| &entry.attempts),
                    )
                    || object.generation == 0
                    || object.sha256.len() != 64
                    || !object.sha256.bytes().all(|b| b.is_ascii_hexdigit())
            })
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let staged_records = prepared
            .objects
            .iter()
            .try_fold(0_u64, |sum, object| sum.checked_add(object.records))
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if !prepared.kept_objects.is_empty() {
            if prepared.source_mode != SourceSyncMode::Incremental
                || prepared.mode != WriteMode::AppendDeduped
                || prepared.dedup_delta
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            for object in &prepared.kept_objects {
                super::view::validate_visible_ref(object, &prepared.pipeline_id)
                    .map_err(|_| CommitError::InvalidPreparedOutput)?;
            }
            prepared
                .kept_objects
                .iter()
                .try_fold(staged_records, |sum, object| {
                    sum.checked_add(object.records)
                })
                .ok_or(CommitError::InvalidPreparedOutput)?;
            let view = self
                .streams
                .get(&prepared.stream)
                .ok_or(CommitError::InvalidPreparedOutput)?;
            let view_objects = match current_view {
                Some(objects) => objects,
                None if view.segments.is_empty() => view.objects.as_slice(),
                None => return Err(CommitError::InvalidPreparedOutput),
            };
            if !kept_objects_are_view_subsequence(&prepared.kept_objects, view_objects) {
                return Err(CommitError::InvalidPreparedOutput);
            }
        }
        Ok(())
    }
}

fn kept_objects_are_view_subsequence(kept: &[ObjectRef], view: &[ObjectRef]) -> bool {
    let mut view_iter = view.iter();
    for item in kept {
        if !view_iter.any(|candidate| candidate == item) {
            return false;
        }
    }
    true
}

fn resolve_kept_view(
    store: &mut impl CommitControlPort,
    pointer: &CommitPointer,
    stream: &PreparedStream,
    timeout: std::time::Duration,
) -> Result<Option<Vec<ObjectRef>>, CommitError> {
    if stream.kept_objects.is_empty() {
        return Ok(None);
    }
    let view = pointer
        .streams
        .get(&stream.stream)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    if view.segments.is_empty() {
        return Ok(Some(view.objects.clone()));
    }
    super::view_objects(store, &stream.pipeline_id, &stream.stream, view, timeout).map(Some)
}

/// The identities a stream's view keeps when `prepared` appends under its own identity: the
/// view's recorded history, plus the view's identity when a state reset released it and this
/// publication moves to another one. A publication that replaces the view keeps none.
fn carried_identities(
    pointer: &CommitPointer,
    prepared: &PreparedStream,
) -> Vec<crate::mapping::OutputIdentity> {
    let Some(previous) = pointer
        .streams
        .get(&prepared.stream)
        .filter(|_| matches!(prepared.mode, WriteMode::Append | WriteMode::AppendDeduped))
    else {
        return Vec::new();
    };
    let mut carried = previous.previous_identities.clone();
    if previous.identity_reset && previous.identity != prepared.identity {
        carried.push(previous.identity.clone());
    }
    carried
}

#[cfg(test)]
#[path = "../../tests/unit/commit/publish/tests.rs"]
mod tests;
