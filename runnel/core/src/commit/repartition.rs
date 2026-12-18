//! Fenced maintenance of an existing object view. No source cursor is advanced.
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, HistoryReadContext,
    MAX_POINTER_BYTES, ManifestInputs, ObjectRef, PreparedCommitRecord, StreamView, archive,
};
use crate::digest::sha256_hex;
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};

pub const POINTER_SCHEMA_VERSION_MAINTENANCE: u32 = 7;
pub const POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE: u32 = 8;

/// A compact, exact snapshot of a segmented source view and its checked totals.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepartitionSnapshot {
    pub view: StreamView,
    pub objects: u64,
    pub bytes: u64,
    pub records: u64,
    pub max_object_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepartitionPlan {
    pub version: u32,
    pub pipeline_id: String,
    pub stream: String,
    pub source_semantic_sha256: String,
    pub pipeline_semantic_sha256: String,
    pub target_destination_semantic_sha256: String,
    pub target_destination_type: String,
    pub target_bucket: String,
    pub target_prefix: String,
    pub expected_mode: super::WriteMode,
    pub source_identity: OutputIdentity,
    pub target_identity: OutputIdentity,
    pub source_objects: Vec<ObjectRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<RepartitionSnapshot>,
    pub view_sha256: String,
    pub checkpoint_sha256: String,
    pub metadata_sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepartitionRecord {
    pub version: u32,
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub plan_sha256: String,
    pub source_semantic_sha256: String,
    pub pipeline_semantic_sha256: String,
    pub stream: String,
    pub target_identity: OutputIdentity,
    pub expected_mode: super::WriteMode,
    pub outputs: Vec<ObjectRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub output_segments: Vec<super::ViewSegmentRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attempts: Vec<super::AttemptScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_records: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_sha256: Option<String>,
    pub created_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub manifest_inputs: ManifestInputs,
}

fn digest<T: Serialize>(value: &T) -> Result<String, CommitError> {
    let bytes = serde_json::to_vec(value).map_err(|_| CommitError::InvalidPreparedOutput)?;
    Ok(sha256_hex(bytes))
}

fn remaining(
    started: Instant,
    budget: Duration,
    per_effect: Duration,
) -> Result<Duration, CommitError> {
    let left = budget
        .checked_sub(started.elapsed())
        .ok_or(CommitError::Cancelled)?;
    if left.is_zero() || per_effect.is_zero() {
        return Err(CommitError::Cancelled);
    }
    Ok(left.min(per_effect))
}

fn check_cancel(cancel: &dyn crate::execution::CancellationPort) -> Result<(), CommitError> {
    if cancel.is_cancelled() {
        Err(CommitError::Cancelled)
    } else {
        Ok(())
    }
}

pub fn repartition_plan_digest(plan: &RepartitionPlan) -> Result<String, CommitError> {
    plan.validate()?;
    digest(plan)
}

impl RepartitionPlan {
    pub fn validate(&self) -> Result<(), CommitError> {
        if self.version != 2
            || !super::valid_segment(&self.pipeline_id)
            || !super::valid_stream_key(&self.stream)
            || ![
                &self.source_semantic_sha256,
                &self.pipeline_semantic_sha256,
                &self.target_destination_semantic_sha256,
                &self.view_sha256,
                &self.checkpoint_sha256,
                &self.metadata_sha256,
            ]
            .into_iter()
            .all(|v| super::valid_digest(v))
            || !super::valid_identity(&self.source_identity)
            || !super::valid_identity(&self.target_identity)
            || self.source_identity.format != self.target_identity.format
            || !matches!(
                self.expected_mode,
                super::WriteMode::Append | super::WriteMode::Overwrite
            )
            || !super::valid_segment(&self.target_destination_type)
            || !crate::destinations::storage_contract(&self.target_destination_type)
                .is_some_and(|contract| contract.valid_data_storage(&self.target_bucket))
            || self.target_prefix.len() > 1024
            || self.target_prefix.starts_with('/')
            || self.target_prefix.ends_with('/')
            || self.target_prefix.split('/').any(|p| p == "." || p == "..")
            || !self.source_objects.is_empty()
            || self
                .snapshot
                .as_ref()
                .is_none_or(|s| s.objects == 0 || s.view.identity != self.source_identity)
            || serde_json::to_vec(self).map_or(true, |v| v.len() > MAX_POINTER_BYTES)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(())
    }

    pub fn source_object_count(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |s| s.objects)
    }

    pub fn source_byte_count(&self) -> Option<u64> {
        self.snapshot.as_ref().map(|s| s.bytes)
    }

    pub fn source_record_count(&self) -> Option<u64> {
        self.snapshot.as_ref().map(|s| s.records)
    }

    pub fn max_source_object_bytes(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |s| s.max_object_bytes)
    }
}

/// Read the pointer and recover its active run, if any, before a maintenance claim. The clock
/// is sampled after the read, and each effect takes its timeout from `next_timeout` just before
/// it runs, so the callers' clock and budget accounting does not change.
pub(super) fn recover_if_active<S: CommitControlPort>(
    store: &mut S,
    pipeline_id: &str,
    policy: super::LeasePolicy,
    clock: &dyn Fn() -> DateTime<Utc>,
    next_timeout: &mut dyn FnMut() -> Result<Duration, CommitError>,
) -> Result<(), CommitError> {
    // Idle recovery materializes the previous run, including unrelated streams.
    // Only an active attempt needs recovery; the subsequent claim remains fenced.
    let (_, pointer) = read_pointer(store, pipeline_id, next_timeout()?)?;
    if pointer.active_run.is_some() {
        super::recover_expired_run(
            store,
            pipeline_id,
            policy.expired_before(clock()),
            next_timeout()?,
        )?;
    }
    Ok(())
}

/// Claim a maintenance run, then build the lease supervision for the fresh attempt.
#[allow(clippy::too_many_arguments)]
pub(super) fn claim_maintenance_run<'a, S: CommitControlPort>(
    store: &'a mut S,
    plan: &'a RepartitionPlan,
    run_id: &'a str,
    attempt_id: &'a str,
    owner: &'a str,
    started: DateTime<Utc>,
    policy: super::LeasePolicy,
    timeout: Duration,
    manifest_inputs: ManifestInputs,
) -> Result<crate::execution::DestinationRunControl<'a, S>, CommitError> {
    let (generation, fence) = super::claim_run_with_manifest_inputs(
        store,
        &plan.pipeline_id,
        run_id,
        attempt_id,
        owner,
        started,
        policy,
        timeout,
        manifest_inputs,
    )?;
    crate::execution::DestinationRunControl::for_claim(
        store,
        &plan.pipeline_id,
        run_id,
        attempt_id,
        owner,
        fence,
        generation,
        started,
        policy,
    )
}

fn read_pointer(
    store: &mut impl CommitControlPort,
    pipeline: &str,
    timeout: Duration,
) -> Result<(u64, CommitPointer), CommitError> {
    let current = store
        .read(&super::pointer_path(pipeline), timeout)?
        .ok_or(CommitError::InvalidPointer)?;
    super::check_pointer_object(&current)?;
    let pointer = super::object_revision::decode_pointer_for_write(&current.bytes, store)?;
    Ok((current.generation, pointer))
}

fn evidence(
    pointer: &CommitPointer,
    stream: &str,
) -> Result<(String, String, String), CommitError> {
    Ok((
        digest(&pointer.streams.get(stream))?,
        digest(&pointer.cursor_states.get(stream))?,
        digest(&pointer.metadata_generations.get(stream))?,
    ))
}

pub(in crate::commit) mod paths;
mod provenance;
use provenance::{ProducerProofSession, verify_producer_batch};
pub use provenance::{
    RepartitionCursor, next_repartition_batch, next_repartition_input, plan_repartition_segmented,
};
pub(super) use provenance::{indexed_repartition_batch, source_segment_ends};

#[allow(clippy::too_many_arguments)]
pub fn validate_repartition_claim(
    store: &mut impl CommitControlPort,
    plan: &RepartitionPlan,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    cancel: &dyn crate::execution::CancellationPort,
    timeout: Duration,
) -> Result<(u64, CommitPointer), CommitError> {
    let started = Instant::now();
    plan.validate()?;
    let (generation, pointer) = provenance::validate_snapshot_claim(
        store,
        plan,
        run_id,
        attempt_id,
        owner,
        fence,
        now,
        cancel,
        remaining(started, timeout, timeout)?,
    )?;
    let mut history = HistoryReadContext::new(remaining(started, timeout, timeout)?, Some(cancel));
    let view = pointer
        .streams
        .get(&plan.stream)
        .ok_or(CommitError::ConcurrentModification)?;
    let snapshot = plan
        .snapshot
        .as_ref()
        .ok_or(CommitError::InvalidPreparedOutput)?;
    if view != &snapshot.view {
        return Err(CommitError::ConcurrentModification);
    }
    let mut index = 0u64;
    let mut cursor = RepartitionCursor::new(plan)?;
    let mut proof = ProducerProofSession::default();
    let mut bytes = 0u64;
    let mut records = 0u64;
    let mut nonempty_inputs = 0u64;
    let output_capacity = super::continuation::maintenance_output_capacity(&plan.pipeline_id)?;
    let mut max_object_bytes = 0u64;
    while index < snapshot.objects {
        let batch = cursor.next_batch(store, history.timeout(timeout)?)?;
        if batch.is_empty() {
            return Err(CommitError::InvalidPointer);
        }
        for object in &batch {
            bytes = bytes
                .checked_add(object.bytes)
                .ok_or(CommitError::InvalidPointer)?;
            records = records
                .checked_add(object.records)
                .ok_or(CommitError::InvalidPointer)?;
            if object.records > 0 {
                nonempty_inputs = nonempty_inputs
                    .checked_add(1)
                    .ok_or(CommitError::InvalidPointer)?;
                if nonempty_inputs > output_capacity {
                    return Err(CommitError::PointerTooLarge);
                }
            }
            max_object_bytes = max_object_bytes.max(object.bytes);
            index = index.checked_add(1).ok_or(CommitError::InvalidPointer)?;
        }
        verify_producer_batch(
            store,
            &pointer,
            plan,
            &batch,
            timeout,
            &mut history,
            &mut proof,
        )?;
    }
    if index != snapshot.objects
        || bytes != snapshot.bytes
        || records != snapshot.records
        || max_object_bytes != snapshot.max_object_bytes
    {
        return Err(CommitError::InvalidPointer);
    }
    check_cancel(cancel)?;
    Ok((generation, pointer))
}

pub fn decode_repartition_record(
    reference: &ObjectRef,
    bytes: &[u8],
) -> Result<RepartitionRecord, CommitError> {
    let record: RepartitionRecord =
        serde_json::from_slice(bytes).map_err(|_| CommitError::InvalidManifest)?;
    if record.version != 2
        || !super::valid_segment(&record.pipeline_id)
        || !super::valid_segment(&record.run_id)
        || !super::valid_segment(&record.attempt_id)
        || !super::valid_stream_key(&record.stream)
        || reference.path
            != paths::maintenance_record_path(
                &record.pipeline_id,
                &record.run_id,
                &record.attempt_id,
            )
        || !super::valid_digest(&record.plan_sha256)
        || !super::valid_digest(&record.source_semantic_sha256)
        || !super::valid_digest(&record.pipeline_semantic_sha256)
        || !super::valid_identity(&record.target_identity)
        || !matches!(
            record.expected_mode,
            super::WriteMode::Append | super::WriteMode::Overwrite
        )
        || record.created_at > record.finished_at
        || !super::manifest_inputs_complete(&record.manifest_inputs)
        || !record.outputs.is_empty()
        || record.output_records != Some(reference.records)
        || record
            .binding_sha256
            .as_ref()
            .is_none_or(|binding| !super::valid_digest(binding))
        || record.attempts.is_empty()
        || record.attempts.len() > super::MAX_CONTINUATION_ATTEMPTS
        || record
            .attempts
            .iter()
            .any(|a| a.run_id != record.run_id || !super::valid_segment(&a.attempt_id))
        || record
            .attempts
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != record.attempts.len()
        || record.output_segments.iter().any(|s| s.objects == 0)
        || record
            .output_segments
            .iter()
            .map(|s| &s.path)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != record.output_segments.len()
        || record
            .attempts
            .last()
            .is_none_or(|a| a.attempt_id != record.attempt_id)
        || record.manifest_inputs.source_semantic_sha256 != record.source_semantic_sha256
        || record.manifest_inputs.pipeline_semantic_sha256 != record.pipeline_semantic_sha256
        || record.manifest_inputs.selected_stream_names != [record.stream.clone()]
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(record)
}

/// Recover a successful lost acknowledgement, including after history archival.
pub fn repartition_completed_resumable(
    store: &mut impl CommitControlPort,
    plan: &RepartitionPlan,
    run_id: &str,
    binding_sha256: &str,
    timeout: Duration,
) -> Result<bool, CommitError> {
    if !super::valid_digest(binding_sha256) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    repartition_completed_bound(store, plan, run_id, binding_sha256, timeout)
}

fn repartition_completed_bound(
    store: &mut impl CommitControlPort,
    plan: &RepartitionPlan,
    run_id: &str,
    binding: &str,
    timeout: Duration,
) -> Result<bool, CommitError> {
    plan.validate()?;
    let mut history = HistoryReadContext::new(timeout, None);
    let (_, pointer) = history.complete(read_pointer(
        store,
        &plan.pipeline_id,
        history.timeout(timeout)?,
    ))?;
    let Some(reference) = super::find_run_terminal_outcome_with_history(
        store,
        &plan.pipeline_id,
        &pointer,
        run_id,
        timeout,
        &mut history,
    )?
    else {
        return Ok(false);
    };
    if !paths::is_maintenance_path(&reference.path) {
        if super::recovery::retriable_after_expiry_with_history(
            store,
            &plan.pipeline_id,
            &pointer,
            run_id,
            &reference,
            timeout,
            &mut history,
        )? {
            return Ok(false);
        }
        return Err(CommitError::RunAlreadyTerminal);
    }
    let bytes = history.complete(super::read_verified_record(
        store,
        &reference,
        history.timeout(timeout)?,
    ))?;
    let record = decode_repartition_record(&reference, &bytes)?;
    if record.plan_sha256 != repartition_plan_digest(plan)?
        || record.binding_sha256.as_deref() != Some(binding)
    {
        return Err(CommitError::RunAlreadyTerminal);
    }
    Ok(true)
}

/// Visit and validate the complete replacement inventory without collecting it.
pub(super) fn visit_repartition_outputs<S: CommitControlPort + ?Sized>(
    store: &mut S,
    record: &RepartitionRecord,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    mut visit: impl FnMut(
        &mut S,
        &[ObjectRef],
        &mut HistoryReadContext<'_>,
    ) -> Result<bool, CommitError>,
) -> Result<bool, CommitError> {
    if record.version != 2 {
        return Err(CommitError::InvalidManifest);
    }
    super::view_segments::visit_scoped_segments(
        store,
        &record.pipeline_id,
        &record.stream,
        &record.output_segments,
        &record.attempts,
        record.output_records,
        timeout,
        history,
        &mut visit,
    )
}

/// Visit replacement objects reachable from inline and archived maintenance records.
pub(super) fn visit_maintenance_refs<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline: &str,
    refs: &[ObjectRef],
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    visit: &mut impl FnMut(&[ObjectRef]) -> bool,
) -> Result<bool, CommitError> {
    for reference in refs.iter().filter(|r| paths::is_maintenance_path(&r.path)) {
        let bytes = history.complete(super::read_verified_record(
            store,
            reference,
            history.timeout(timeout)?,
        ))?;
        let record = decode_repartition_record(reference, &bytes)?;
        if record.pipeline_id != pipeline {
            return Err(CommitError::InvalidManifest);
        }
        history.check()?;
        if visit_repartition_outputs(store, &record, timeout, history, |_, objects, _| {
            Ok(visit(objects))
        })? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn visit_maintenance_objects<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    pointer: &CommitPointer,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    mut visit: impl FnMut(&[ObjectRef]) -> bool,
) -> Result<(), CommitError> {
    if visit_maintenance_refs(
        store,
        pipeline_id,
        &pointer.terminal_outcomes,
        timeout,
        history,
        &mut visit,
    )? {
        return Ok(());
    }
    let mut next = pointer.archive_head.clone();
    while let Some(reference) = next {
        history.start_segment(reference.sequence)?;
        let segment = archive::read_archive_segment(
            store,
            pipeline_id,
            &reference,
            history.timeout(timeout)?,
        );
        history.check()?;
        let segment = segment.map_err(|error| history.segment_error(error))?;
        history.verified_segment();
        next = segment.parent.clone();
        if visit_maintenance_refs(
            store,
            pipeline_id,
            &segment.terminal_outcomes,
            timeout,
            history,
            &mut visit,
        )? {
            break;
        }
    }
    Ok(())
}

/// The operation was committed now or recovered from its durable terminal record.
#[derive(Clone, Debug)]
pub struct RepartitionOutcome {
    pub reused: bool,
    pub receipt: Option<super::CommitReceipt>,
}

mod resumable;
pub use resumable::run_repartition_resumable;

#[cfg(test)]
#[path = "../../tests/unit/commit/repartition/resume_scale_tests.rs"]
mod resume_scale_tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/repartition/lifecycle_tests.rs"]
mod lifecycle_tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/repartition/golden_digests.rs"]
mod golden_digests;
