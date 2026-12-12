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
pub const MAX_REPARTITION_OBJECTS: usize = 4096;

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
    pub connection_id: String,
    pub stream: String,
    pub source_semantic_sha256: String,
    pub connection_semantic_sha256: String,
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
    pub connection_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub plan_sha256: String,
    pub source_semantic_sha256: String,
    pub connection_semantic_sha256: String,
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
        if !matches!(self.version, 1 | 2)
            || !super::valid_segment(&self.connection_id)
            || !super::valid_stream_key(&self.stream)
            || ![
                &self.source_semantic_sha256,
                &self.connection_semantic_sha256,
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
            || (self.version == 1
                && (self.source_objects.is_empty()
                    || self.source_objects.len() > MAX_REPARTITION_OBJECTS
                    || self.snapshot.is_some()))
            || (self.version == 2
                && (!self.source_objects.is_empty()
                    || self
                        .snapshot
                        .as_ref()
                        .is_none_or(|s| s.objects == 0 || s.view.identity != self.source_identity)))
            || self
                .source_objects
                .iter()
                .try_fold(0u64, |sum, object| sum.checked_add(object.records))
                .is_none()
            || self
                .source_objects
                .iter()
                .any(|o| o.generation == 0 || !super::valid_digest(&o.sha256))
            || serde_json::to_vec(self).map_or(true, |v| v.len() > MAX_POINTER_BYTES)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(())
    }

    pub fn source_object_count(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(self.source_objects.len() as u64, |s| s.objects)
    }

    pub fn source_byte_count(&self) -> Option<u64> {
        self.snapshot.as_ref().map(|s| s.bytes).or_else(|| {
            self.source_objects
                .iter()
                .try_fold(0u64, |n, o| n.checked_add(o.bytes))
        })
    }

    pub fn source_record_count(&self) -> Option<u64> {
        self.snapshot.as_ref().map(|s| s.records).or_else(|| {
            self.source_objects
                .iter()
                .try_fold(0u64, |n, o| n.checked_add(o.records))
        })
    }

    pub fn max_source_object_bytes(&self) -> u64 {
        self.snapshot.as_ref().map_or_else(
            || {
                self.source_objects
                    .iter()
                    .map(|o| o.bytes)
                    .max()
                    .unwrap_or(0)
            },
            |s| s.max_object_bytes,
        )
    }
}

/// Read the pointer and recover its active run, if any, before a maintenance claim. The clock
/// is sampled after the read, and each effect takes its timeout from `next_timeout` just before
/// it runs, so the callers' clock and budget accounting does not change.
pub(super) fn recover_if_active<S: CommitControlPort>(
    store: &mut S,
    connection_id: &str,
    policy: super::LeasePolicy,
    clock: &dyn Fn() -> DateTime<Utc>,
    next_timeout: &mut dyn FnMut() -> Result<Duration, CommitError>,
) -> Result<(), CommitError> {
    // Idle recovery materializes the previous run, including unrelated streams.
    // Only an active attempt needs recovery; the subsequent claim remains fenced.
    let (_, pointer) = read_pointer(store, connection_id, next_timeout()?)?;
    if pointer.active_run.is_some() {
        super::recover_expired_run(
            store,
            connection_id,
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
        &plan.connection_id,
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
        &plan.connection_id,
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
    connection: &str,
    timeout: Duration,
) -> Result<(u64, CommitPointer), CommitError> {
    let current = store
        .read(&super::pointer_path(connection), timeout)?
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

fn bounded_view(
    store: &mut impl CommitControlPort,
    connection: &str,
    stream: &str,
    view: &StreamView,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Vec<ObjectRef>, CommitError> {
    let mut objects = Vec::new();
    let mut exceeded = false;
    super::view_segments::visit_view_objects(
        store,
        connection,
        stream,
        view,
        timeout,
        history,
        |batch| {
            if batch.len() > MAX_REPARTITION_OBJECTS.saturating_sub(objects.len()) {
                exceeded = true;
                return true;
            }
            objects.extend_from_slice(batch);
            false
        },
    )?;
    if exceeded {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(objects)
}

/// Capture the exact pointer-visible view and prove each object's producer.
#[allow(clippy::too_many_arguments)]
pub fn plan_repartition(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    stream: &str,
    source_semantic_sha256: &str,
    connection_semantic_sha256: &str,
    target_destination_semantic_sha256: &str,
    target_destination_type: &str,
    target_bucket: &str,
    target_prefix: &str,
    expected_mode: super::WriteMode,
    target_identity: OutputIdentity,
    timeout: Duration,
) -> Result<RepartitionPlan, CommitError> {
    if !super::valid_segment(connection_id) || !super::valid_stream_key(stream) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    super::external::known_destination(target_destination_type)?;
    let mut history = HistoryReadContext::new(timeout, None);
    let (_, pointer) = history.complete(read_pointer(
        store,
        connection_id,
        history.timeout(timeout)?,
    ))?;
    if pointer.active_run.is_some()
        || pointer.continuations.contains_key(stream)
        || !pointer.metadata_generations.contains_key(stream)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let view = pointer
        .streams
        .get(stream)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    if history
        .complete(super::read_schema_document(
            store,
            connection_id,
            &view.identity.schema,
            history.timeout(timeout)?,
        ))?
        .is_none()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let objects = bounded_view(store, connection_id, stream, view, timeout, &mut history)?;
    if objects.is_empty() || objects.len() > MAX_REPARTITION_OBJECTS {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let (view_sha256, checkpoint_sha256, metadata_sha256) = evidence(&pointer, stream)?;
    let plan = RepartitionPlan {
        version: 1,
        connection_id: connection_id.into(),
        stream: stream.into(),
        source_semantic_sha256: source_semantic_sha256.into(),
        connection_semantic_sha256: connection_semantic_sha256.into(),
        target_destination_semantic_sha256: target_destination_semantic_sha256.into(),
        target_destination_type: target_destination_type.into(),
        source_identity: view.identity.clone(),
        target_bucket: target_bucket.into(),
        target_prefix: target_prefix.into(),
        expected_mode,
        target_identity,
        source_objects: objects,
        snapshot: None,
        view_sha256,
        checkpoint_sha256,
        metadata_sha256,
    };
    plan.validate()?;
    verify_producers(store, &pointer, &plan, timeout, &mut history)?;
    Ok(plan)
}

pub(in crate::commit) mod paths;
mod provenance;
use provenance::{ProducerProofSession, verify_producer_batch, verify_producers};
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
    if let Some(snapshot) = &plan.snapshot {
        if view != &snapshot.view {
            return Err(CommitError::ConcurrentModification);
        }
        let mut index = 0u64;
        let mut cursor = RepartitionCursor::new(plan)?;
        let mut proof = ProducerProofSession::default();
        let mut bytes = 0u64;
        let mut records = 0u64;
        let mut nonempty_inputs = 0u64;
        let output_capacity =
            super::continuation::maintenance_output_capacity(&plan.connection_id)?;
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
            let mut singleton = plan.clone();
            singleton.version = 1;
            singleton.snapshot = None;
            singleton.source_objects = batch;
            verify_producer_batch(
                store,
                &pointer,
                &singleton,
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
    } else if bounded_view(
        store,
        &plan.connection_id,
        &plan.stream,
        view,
        timeout,
        &mut history,
    )? != plan.source_objects
    {
        return Err(CommitError::ConcurrentModification);
    }
    if plan.snapshot.is_none() {
        verify_producers(store, &pointer, plan, timeout, &mut history)?;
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
    if !matches!(record.version, 1 | 2)
        || !super::valid_segment(&record.connection_id)
        || !super::valid_segment(&record.run_id)
        || !super::valid_segment(&record.attempt_id)
        || !super::valid_stream_key(&record.stream)
        || reference.path
            != paths::maintenance_record_path(
                &record.connection_id,
                &record.run_id,
                &record.attempt_id,
            )
        || !super::valid_digest(&record.plan_sha256)
        || !super::valid_digest(&record.source_semantic_sha256)
        || !super::valid_digest(&record.connection_semantic_sha256)
        || !super::valid_identity(&record.target_identity)
        || !matches!(
            record.expected_mode,
            super::WriteMode::Append | super::WriteMode::Overwrite
        )
        || record.created_at > record.finished_at
        || !super::manifest_inputs_complete(&record.manifest_inputs)
        || (record.version == 1
            && (record.outputs.len() > MAX_REPARTITION_OBJECTS
                || !record.output_segments.is_empty()
                || !record.attempts.is_empty()
                || record.output_records.is_some()
                || record.binding_sha256.is_some()))
        || (record.version == 2
            && (!record.outputs.is_empty()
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
                    .is_none_or(|a| a.attempt_id != record.attempt_id)))
        || record.manifest_inputs.source_semantic_sha256 != record.source_semantic_sha256
        || record.manifest_inputs.connection_semantic_sha256 != record.connection_semantic_sha256
        || record.manifest_inputs.selected_stream_names != [record.stream.clone()]
        || record.outputs.iter().any(|o| {
            o.generation == 0
                || !super::valid_digest(&o.sha256)
                || !super::validation::output_is_attempt_scoped(
                    &o.path,
                    &record.connection_id,
                    &record.run_id,
                    &record.attempt_id,
                )
        })
        || (record.version == 1
            && record
                .outputs
                .iter()
                .try_fold(0u64, |n, o| n.checked_add(o.records))
                != Some(reference.records))
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(record)
}

/// Publish a complete replacement view while retaining all extraction state.
#[allow(clippy::too_many_arguments)]
pub fn publish_repartition(
    store: &mut impl CommitControlPort,
    plan: &RepartitionPlan,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    clock: &dyn Fn() -> DateTime<Utc>,
    cancel: &dyn crate::execution::CancellationPort,
    objects: Vec<ObjectRef>,
    timeout: Duration,
) -> Result<super::CommitReceipt, CommitError> {
    let started = Instant::now();
    check_cancel(cancel)?;
    let bounded = store.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
    let (_, pointer) = validate_repartition_claim(
        store,
        plan,
        run_id,
        attempt_id,
        owner,
        fence,
        clock(),
        cancel,
        bounded,
    )?;
    let active = pointer
        .active_run
        .as_ref()
        .ok_or(CommitError::FencedOwner)?;
    if super::read_schema_document(
        store,
        &plan.connection_id,
        &plan.target_identity.schema,
        remaining(started, timeout, timeout)?,
    )?
    .is_none()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    check_cancel(cancel)?;
    if objects.len() > MAX_REPARTITION_OBJECTS
        || objects.iter().any(|o| {
            o.generation == 0
                || !super::valid_digest(&o.sha256)
                || !super::validation::output_is_attempt_scoped(
                    &o.path,
                    &plan.connection_id,
                    run_id,
                    attempt_id,
                )
        })
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let output_prefix =
        paths::attempt_staging_prefix(&plan.target_prefix, &plan.connection_id, run_id, attempt_id);
    if objects.iter().any(|o| !o.path.starts_with(&output_prefix)) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let mut seen = std::collections::BTreeSet::new();
    if objects.iter().any(|o| !seen.insert(&o.path)) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let count = |items: &[ObjectRef]| {
        items
            .iter()
            .try_fold(0u64, |sum, o| sum.checked_add(o.records))
    };
    let records = count(&objects).ok_or(CommitError::InvalidPreparedOutput)?;
    if Some(records) != count(&plan.source_objects) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    for object in &objects {
        check_cancel(cancel)?;
        let bounded = store.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        store.verify_output(object, bounded)?;
        check_cancel(cancel)?;
    }
    let record = RepartitionRecord {
        version: 1,
        connection_id: plan.connection_id.clone(),
        run_id: run_id.into(),
        attempt_id: attempt_id.into(),
        plan_sha256: repartition_plan_digest(plan)?,
        source_semantic_sha256: plan.source_semantic_sha256.clone(),
        connection_semantic_sha256: plan.connection_semantic_sha256.clone(),
        stream: plan.stream.clone(),
        target_identity: plan.target_identity.clone(),
        expected_mode: plan.expected_mode,
        outputs: objects.clone(),
        output_segments: Vec::new(),
        attempts: Vec::new(),
        output_records: None,
        binding_sha256: None,
        created_at: active.created_at.ok_or(CommitError::InvalidPointer)?,
        finished_at: super::terminal_finished_at(active.created_at, clock()),
        manifest_inputs: active.manifest_inputs.clone(),
    };
    let bytes = serde_json::to_vec(&record).map_err(|_| CommitError::InvalidPreparedOutput)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::ArchiveEntryTooLarge);
    }
    let path = paths::maintenance_record_path(&plan.connection_id, run_id, attempt_id);
    let reference = ObjectRef {
        path: path.clone(),
        generation: u64::MAX,
        sha256: hex::encode(Sha256::digest(&bytes)),
        bytes: bytes.len() as u64,
        records,
    };
    decode_repartition_record(&reference, &bytes)?;
    check_cancel(cancel)?;
    let bounded = store.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
    // An adopted record is the one stored: its digest and size are the stored bytes', not ours.
    let (generation, record_bytes) = match store.create_immutable(&path, bytes.clone(), bounded) {
        Ok(generation) if generation > 0 => (generation, bytes),
        _ => match store.read(&path, bounded)? {
            Some(existing) if existing.generation > 0 && existing.bytes == bytes => {
                (existing.generation, existing.bytes)
            }
            _ => return Err(CommitError::StoreFailure),
        },
    };
    let reference = ObjectRef {
        generation,
        sha256: hex::encode(Sha256::digest(&record_bytes)),
        bytes: record_bytes.len() as u64,
        ..reference
    };
    let pointer_path = super::pointer_path(&plan.connection_id);
    for _ in 0..3 {
        check_cancel(cancel)?;
        let bounded = store.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        let (observed_generation, mut candidate) = validate_repartition_claim(
            store,
            plan,
            run_id,
            attempt_id,
            owner,
            fence,
            clock(),
            cancel,
            bounded,
        )?;
        candidate.streams.insert(
            plan.stream.clone(),
            StreamView {
                identity: plan.target_identity.clone(),
                objects: objects.clone(),
                segments: Vec::new(),
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        );
        candidate.active_run = None;
        candidate.terminal_outcomes.push(reference.clone());
        candidate.schema_version = candidate
            .schema_version
            .max(POINTER_SCHEMA_VERSION_MAINTENANCE);
        let bounded = store.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        archive::archive_overflow(store, &plan.connection_id, &mut candidate, bounded)?;
        check_cancel(cancel)?;
        super::view_segments::segment_stream_views(
            store,
            &plan.connection_id,
            &mut candidate,
            bounded,
        )?;
        let pointer_bytes =
            serde_json::to_vec(&candidate).map_err(|_| CommitError::InvalidPointer)?;
        if pointer_bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        // Archiving and segment writes may have crossed a renewal boundary.
        // Recheck ownership and the snapshot after those effects, then bound
        // the CAS itself by a fresh lease supervision. A renewal changes the
        // generation, so the candidate must be rebuilt on the next pass.
        let bounded = store.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        let (latest_generation, _) = validate_repartition_claim(
            store,
            plan,
            run_id,
            attempt_id,
            owner,
            fence,
            clock(),
            cancel,
            bounded,
        )?;
        if latest_generation != observed_generation {
            continue;
        }
        let bounded = store.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        check_cancel(cancel)?;
        match store.compare_and_swap(
            &pointer_path,
            Some(observed_generation),
            pointer_bytes.clone(),
            bounded,
        ) {
            Ok(CasResult::Written { generation }) => {
                return Ok(super::CommitReceipt {
                    pointer_generation: generation,
                    pointer_path,
                    prepared_path: path,
                    idle: None,
                });
            }
            Ok(CasResult::Conflict) | Err(_) => {
                let current = store
                    .read(&pointer_path, bounded)?
                    .ok_or(CommitError::ConcurrentModification)?;
                if current.bytes == pointer_bytes {
                    return Ok(super::CommitReceipt {
                        pointer_generation: current.generation,
                        pointer_path,
                        prepared_path: path,
                        idle: None,
                    });
                }
                if repartition_completed(
                    store,
                    plan,
                    run_id,
                    remaining(started, timeout, timeout)?,
                )? {
                    return Ok(super::CommitReceipt {
                        pointer_generation: current.generation,
                        pointer_path,
                        prepared_path: path,
                        idle: None,
                    });
                }
            }
        }
    }
    Err(CommitError::ConcurrentModification)
}

/// Recover a successful lost acknowledgement, including after history archival.
pub fn repartition_completed(
    store: &mut impl CommitControlPort,
    plan: &RepartitionPlan,
    run_id: &str,
    timeout: Duration,
) -> Result<bool, CommitError> {
    repartition_completed_bound(store, plan, run_id, None, timeout)
}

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
    repartition_completed_bound(store, plan, run_id, Some(binding_sha256), timeout)
}

fn repartition_completed_bound(
    store: &mut impl CommitControlPort,
    plan: &RepartitionPlan,
    run_id: &str,
    binding: Option<&str>,
    timeout: Duration,
) -> Result<bool, CommitError> {
    plan.validate()?;
    let mut history = HistoryReadContext::new(timeout, None);
    let (_, pointer) = history.complete(read_pointer(
        store,
        &plan.connection_id,
        history.timeout(timeout)?,
    ))?;
    let Some(reference) = super::find_run_terminal_outcome_with_history(
        store,
        &plan.connection_id,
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
            &plan.connection_id,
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
        || (record.version == 2 && record.binding_sha256.as_deref() != binding)
        || (record.version == 1 && binding.is_some())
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
    if record.version == 1 {
        return visit(store, &record.outputs, history);
    }
    if record.version != 2 {
        return Err(CommitError::InvalidManifest);
    }
    super::view_segments::visit_scoped_segments(
        store,
        &record.connection_id,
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
    connection: &str,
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
        if record.connection_id != connection {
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
    connection_id: &str,
    pointer: &CommitPointer,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    mut visit: impl FnMut(&[ObjectRef]) -> bool,
) -> Result<(), CommitError> {
    if visit_maintenance_refs(
        store,
        connection_id,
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
            connection_id,
            &reference,
            history.timeout(timeout)?,
        );
        history.check()?;
        let segment = segment.map_err(|error| history.segment_error(error))?;
        history.verified_segment();
        next = segment.parent.clone();
        if visit_maintenance_refs(
            store,
            connection_id,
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

/// Run the maintenance lifecycle around an adapter-supplied, lease-supervised rewrite.
#[allow(clippy::too_many_arguments)]
pub fn run_repartition<S, F>(
    store: &mut S,
    plan: &RepartitionPlan,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    clock: &dyn Fn() -> DateTime<Utc>,
    cancel: &dyn crate::execution::CancellationPort,
    policy: super::LeasePolicy,
    timeout: Duration,
    manifest_inputs: ManifestInputs,
    rewrite: F,
) -> Result<RepartitionOutcome, CommitError>
where
    S: CommitControlPort,
    F: FnOnce(
        &mut crate::execution::DestinationRunControl<'_, S>,
        &RepartitionPlan,
    ) -> Result<Vec<ObjectRef>, CommitError>,
{
    plan.validate()?;
    let wall_started = Instant::now();
    let budget = timeout.min(policy.run_deadline);
    if repartition_completed(
        store,
        plan,
        run_id,
        remaining(wall_started, budget, timeout)?,
    )? {
        return Ok(RepartitionOutcome {
            reused: true,
            receipt: None,
        });
    }
    check_cancel(cancel)?;
    recover_if_active(store, &plan.connection_id, policy, clock, &mut || {
        remaining(wall_started, budget, timeout)
    })?;
    check_cancel(cancel)?;
    let started = clock();
    let mut control = claim_maintenance_run(
        store,
        plan,
        run_id,
        attempt_id,
        owner,
        started,
        policy,
        remaining(wall_started, budget, timeout)?,
        manifest_inputs,
    )?;
    let fence = control.fence();
    let result = (|| {
        let bounded =
            control.supervise_lease(clock(), remaining(wall_started, budget, timeout)?)?;
        validate_repartition_claim(
            &mut control,
            plan,
            run_id,
            attempt_id,
            owner,
            fence,
            clock(),
            cancel,
            bounded,
        )?;
        let objects = rewrite(&mut control, plan)?;
        check_cancel(cancel)?;
        publish_repartition(
            &mut control,
            plan,
            run_id,
            attempt_id,
            owner,
            fence,
            clock,
            cancel,
            objects,
            remaining(wall_started, budget, timeout)?,
        )
    })();
    let result = result.map_err(|error| {
        if cancel.is_cancelled() {
            CommitError::Cancelled
        } else {
            error
        }
    });
    match result {
        Ok(receipt) => Ok(RepartitionOutcome {
            reused: false,
            receipt: Some(receipt),
        }),
        Err(error) => {
            // A lost acknowledgement takes precedence over terminalizing a successful run.
            if remaining(wall_started, budget, timeout).is_ok_and(|left| {
                repartition_completed(&mut control, plan, run_id, left).unwrap_or(false)
            }) {
                return Ok(RepartitionOutcome {
                    reused: true,
                    receipt: None,
                });
            }
            let status = if error == CommitError::Cancelled {
                super::TerminalStatus::Cancelled
            } else {
                super::TerminalStatus::Failed
            };
            let code = if status == super::TerminalStatus::Cancelled {
                "cancelled"
            } else {
                "commit_failed"
            };
            if let Ok(left) = remaining(wall_started, budget, timeout) {
                let _ = super::finish_failed_run(
                    &mut control,
                    &plan.connection_id,
                    run_id,
                    attempt_id,
                    owner,
                    fence,
                    clock(),
                    status,
                    Some(code),
                    left,
                );
            }
            Err(error)
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit/repartition/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/repartition/resume_scale_tests.rs"]
mod resume_scale_tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/repartition/golden_digests.rs"]
mod golden_digests;
