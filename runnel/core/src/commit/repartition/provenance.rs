//! Bounded source-view traversal and producer proof.
use super::*;
use crate::commit;

/// Recheck only the lease owner and the exact immutable snapshot/control state.
#[allow(clippy::too_many_arguments)]
pub(super) fn validate_snapshot_claim(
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
    check_cancel(cancel)?;
    let (generation, pointer) = read_pointer(store, &plan.connection_id, timeout)?;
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
    if active.lease_expired(now) {
        return Err(CommitError::LeaseExpired);
    }
    if active.manifest_inputs.source_semantic_sha256 != plan.source_semantic_sha256
        || active.manifest_inputs.connection_semantic_sha256 != plan.connection_semantic_sha256
        || active.manifest_inputs.destination_semantic_sha256
            != plan.target_destination_semantic_sha256
        || active.manifest_inputs.destination_type != plan.target_destination_type
        || active.manifest_inputs.destination_bucket != plan.target_bucket
        || active.manifest_inputs.selected_stream_names != [plan.stream.clone()]
        || evidence(&pointer, &plan.stream)?
            != (
                plan.view_sha256.clone(),
                plan.checkpoint_sha256.clone(),
                plan.metadata_sha256.clone(),
            )
    {
        return Err(CommitError::ConcurrentModification);
    }
    let view = pointer
        .streams
        .get(&plan.stream)
        .ok_or(CommitError::ConcurrentModification)?;
    if view.identity != plan.source_identity
        || plan
            .snapshot
            .as_ref()
            .is_some_and(|snapshot| view != &snapshot.view)
    {
        return Err(CommitError::ConcurrentModification);
    }
    check_cancel(cancel)?;
    Ok((generation, pointer))
}

/// One bounded producer cache; later batches continue from the previously verified segment.
#[derive(Default)]
pub(super) struct ProducerProofSession {
    maintenance: Option<MaintenanceProducer>,
}

struct MaintenanceProducer {
    run: String,
    record: RepartitionRecord,
    next_segment: usize,
    current: Vec<ObjectRef>,
    offset: usize,
}

fn maintenance_identity_matches(
    record: &RepartitionRecord,
    plan: &RepartitionPlan,
    run: &str,
    attempt: &str,
) -> bool {
    record.run_id == run
        && record
            .attempts
            .iter()
            .any(|scope| scope.run_id == run && scope.attempt_id == attempt)
        && record.stream == plan.stream
        && record.connection_id == plan.connection_id
        && record.target_identity == plan.source_identity
        && record.expected_mode == plan.expected_mode
        && record.manifest_inputs.destination_type == plan.target_destination_type
        && record.manifest_inputs.destination_bucket == plan.target_bucket
        && record.source_semantic_sha256 == plan.source_semantic_sha256
        && record.connection_semantic_sha256 == plan.connection_semantic_sha256
}

fn prove_maintenance_batch(
    store: &mut impl CommitControlPort,
    cache: &mut MaintenanceProducer,
    plan: &RepartitionPlan,
    scope: &str,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<(), CommitError> {
    let mut pending: std::collections::BTreeSet<_> = plan
        .source_objects
        .iter()
        .filter(|item| item.path.starts_with(scope))
        .map(|o| {
            (
                o.path.clone(),
                o.generation,
                o.sha256.clone(),
                o.bytes,
                o.records,
            )
        })
        .collect();
    let mut restarted = false;
    while !pending.is_empty() {
        if cache.offset == cache.current.len() {
            if cache.next_segment == cache.record.output_segments.len() {
                if restarted {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                restarted = true;
                cache.next_segment = 0;
            }
            let reference = cache
                .record
                .output_segments
                .get(cache.next_segment)
                .ok_or(CommitError::InvalidPreparedOutput)?;
            cache.current = history.complete(commit::view_segments::read_segment(
                store,
                &plan.connection_id,
                &plan.stream,
                reference,
                history.timeout(timeout)?,
            ))?;
            cache.next_segment += 1;
            cache.offset = 0;
            if cache.current.is_empty() {
                return Err(CommitError::InvalidManifest);
            }
        }
        let candidate = &cache.current[cache.offset];
        cache.offset += 1;
        if pending.remove(&(
            candidate.path.clone(),
            candidate.generation,
            candidate.sha256.clone(),
            candidate.bytes,
            candidate.records,
        )) {
            history.complete(store.verify_output(candidate, history.timeout(timeout)?))?;
        }
        history.check()?;
    }
    Ok(())
}

/// A bounded index over immutable source segments, prepared once per traversal.
pub struct RepartitionCursor<'a> {
    plan: &'a RepartitionPlan,
    ends: Vec<u64>,
    index: u64,
}

pub(in crate::commit) fn source_segment_ends(
    plan: &RepartitionPlan,
) -> Result<Vec<u64>, CommitError> {
    plan.validate()?;
    let mut ends = Vec::new();
    if let Some(snapshot) = &plan.snapshot {
        let mut count = 0u64;
        for segment in &snapshot.view.segments {
            if segment.objects == 0 {
                return Err(CommitError::InvalidPointer);
            }
            count = count
                .checked_add(segment.objects)
                .ok_or(CommitError::InvalidPointer)?;
            ends.push(count);
        }
        count = count
            .checked_add(snapshot.view.objects.len() as u64)
            .ok_or(CommitError::InvalidPointer)?;
        if count != snapshot.objects {
            return Err(CommitError::InvalidPointer);
        }
    }
    Ok(ends)
}

impl<'a> RepartitionCursor<'a> {
    pub fn new(plan: &'a RepartitionPlan) -> Result<Self, CommitError> {
        Ok(Self {
            plan,
            ends: source_segment_ends(plan)?,
            index: 0,
        })
    }

    pub fn seek(&mut self, index: u64) -> Result<(), CommitError> {
        if index > self.plan.source_object_count() {
            return Err(CommitError::InvalidPointer);
        }
        self.index = index;
        Ok(())
    }

    pub fn next_batch<S: CommitControlPort + ?Sized>(
        &mut self,
        store: &mut S,
        timeout: Duration,
    ) -> Result<Vec<ObjectRef>, CommitError> {
        let batch = indexed_repartition_batch(store, self.plan, &self.ends, self.index, timeout)?;
        self.index = self
            .index
            .checked_add(batch.len() as u64)
            .ok_or(CommitError::InvalidPointer)?;
        Ok(batch)
    }
}

pub(in crate::commit) fn indexed_repartition_batch<S: CommitControlPort + ?Sized>(
    store: &mut S,
    plan: &RepartitionPlan,
    ends: &[u64],
    index: u64,
    timeout: Duration,
) -> Result<Vec<ObjectRef>, CommitError> {
    let Some(snapshot) = &plan.snapshot else {
        let i = usize::try_from(index).map_err(|_| CommitError::InvalidPointer)?;
        return Ok(plan
            .source_objects
            .get(i..)
            .unwrap_or(&[])
            .iter()
            .take(128)
            .cloned()
            .collect());
    };
    if index >= snapshot.objects {
        return Ok(Vec::new());
    }
    let segment_index = ends.partition_point(|end| *end <= index);
    let start = if segment_index == 0 {
        0
    } else {
        ends[segment_index - 1]
    };
    let offset = usize::try_from(index - start).map_err(|_| CommitError::InvalidPointer)?;
    if let Some(segment) = snapshot.view.segments.get(segment_index) {
        let objects = commit::view_segments::read_segment(
            store,
            &plan.connection_id,
            &plan.stream,
            segment,
            timeout,
        )?;
        return Ok(objects.into_iter().skip(offset).collect());
    }
    Ok(snapshot
        .view
        .objects
        .get(offset..)
        .ok_or(CommitError::InvalidPointer)?
        .to_vec())
}

/// Capture a segmented view without collecting its object inventory.
#[allow(clippy::too_many_arguments)]
pub fn plan_repartition_segmented(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    stream: &str,
    source_semantic_sha256: &str,
    connection_semantic_sha256: &str,
    target_destination_semantic_sha256: &str,
    target_destination_type: &str,
    target_bucket: &str,
    target_prefix: &str,
    expected_mode: commit::WriteMode,
    target_identity: OutputIdentity,
    timeout: Duration,
) -> Result<RepartitionPlan, CommitError> {
    if !commit::valid_segment(connection_id) || !commit::valid_stream_key(stream) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    commit::external::known_destination(target_destination_type)?;
    let mut history = HistoryReadContext::new(timeout, None);
    let (_, pointer) = history.complete(read_pointer(
        store,
        connection_id,
        history.timeout(timeout)?,
    ))?;
    if pointer.active_run.is_some() || !pointer.metadata_generations.contains_key(stream) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if let Some(entry) = pointer.continuations.get(stream)
        && !commit::continuation::maintenance_abandonable(
            store,
            connection_id,
            stream,
            entry,
            Utc::now(),
            history.timeout(timeout)?,
        )?
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let view = pointer
        .streams
        .get(stream)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    if history
        .complete(commit::read_schema_document(
            store,
            connection_id,
            &view.identity.schema,
            history.timeout(timeout)?,
        ))?
        .is_none()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let (view_sha256, checkpoint_sha256, metadata_sha256) = evidence(&pointer, stream)?;
    let mut plan = RepartitionPlan {
        version: 2,
        connection_id: connection_id.into(),
        stream: stream.into(),
        source_semantic_sha256: source_semantic_sha256.into(),
        connection_semantic_sha256: connection_semantic_sha256.into(),
        target_destination_semantic_sha256: target_destination_semantic_sha256.into(),
        target_destination_type: target_destination_type.into(),
        target_bucket: target_bucket.into(),
        target_prefix: target_prefix.into(),
        expected_mode,
        source_identity: view.identity.clone(),
        target_identity,
        source_objects: Vec::new(),
        snapshot: Some(RepartitionSnapshot {
            view: view.clone(),
            objects: 0,
            bytes: 0,
            records: 0,
            max_object_bytes: 0,
        }),
        view_sha256,
        checkpoint_sha256,
        metadata_sha256,
    };
    let mut snapshot = plan
        .snapshot
        .take()
        .ok_or(CommitError::InvalidPreparedOutput)?;
    commit::view_segments::visit_view_objects_with_store(
        store,
        connection_id,
        stream,
        view,
        timeout,
        &mut history,
        |_, batch, _| {
            for object in batch {
                if object.generation == 0 || !commit::valid_digest(&object.sha256) {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                snapshot.objects = snapshot
                    .objects
                    .checked_add(1)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                snapshot.bytes = snapshot
                    .bytes
                    .checked_add(object.bytes)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                snapshot.records = snapshot
                    .records
                    .checked_add(object.records)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                snapshot.max_object_bytes = snapshot.max_object_bytes.max(object.bytes);
            }
            Ok(false)
        },
    )?;
    plan.snapshot = Some(snapshot);
    plan.validate()?;
    // Per-object proof bounds memory independently of the number of producers.
    let mut index = 0;
    let mut cursor = RepartitionCursor::new(&plan)?;
    let mut proof = ProducerProofSession::default();
    while index < plan.source_object_count() {
        let batch = cursor.next_batch(store, history.timeout(timeout)?)?;
        if batch.is_empty() {
            return Err(CommitError::InvalidPointer);
        }
        index = index
            .checked_add(batch.len() as u64)
            .ok_or(CommitError::InvalidPointer)?;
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
    Ok(plan)
}

/// Read one ordered reference from a plan, holding at most one verified view segment.
pub fn next_repartition_input<S: CommitControlPort + ?Sized>(
    store: &mut S,
    plan: &RepartitionPlan,
    index: u64,
    timeout: Duration,
) -> Result<Option<ObjectRef>, CommitError> {
    Ok(next_repartition_batch(store, plan, index, timeout)?
        .into_iter()
        .next())
}

/// Read the remaining references in one verified segment, starting at an object boundary.
pub fn next_repartition_batch<S: CommitControlPort + ?Sized>(
    store: &mut S,
    plan: &RepartitionPlan,
    index: u64,
    timeout: Duration,
) -> Result<Vec<ObjectRef>, CommitError> {
    let mut cursor = RepartitionCursor::new(plan)?;
    cursor.seek(index)?;
    cursor.next_batch(store, timeout)
}

pub(super) fn verify_producers(
    store: &mut impl CommitControlPort,
    pointer: &CommitPointer,
    plan: &RepartitionPlan,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<(), CommitError> {
    verify_producer_batch(
        store,
        pointer,
        plan,
        timeout,
        history,
        &mut ProducerProofSession::default(),
    )
}

pub(super) fn verify_producer_batch(
    store: &mut impl CommitControlPort,
    pointer: &CommitPointer,
    plan: &RepartitionPlan,
    timeout: Duration,
    history: &mut HistoryReadContext<'_>,
    session: &mut ProducerProofSession,
) -> Result<(), CommitError> {
    let mut proven = std::collections::BTreeSet::new();
    for object in &plan.source_objects {
        history.check()?;
        let staging_prefix = paths::staging_prefix(&plan.target_prefix, &plan.connection_id);
        let suffix = object
            .path
            .strip_prefix(&staging_prefix)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let mut parts = suffix.split('/');
        let run = parts.next().ok_or(CommitError::InvalidPreparedOutput)?;
        let attempt = parts.next().ok_or(CommitError::InvalidPreparedOutput)?;
        if parts.next().is_none() {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if !commit::valid_segment(run) || !commit::valid_segment(attempt) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        if !proven.contains(&(run.to_owned(), attempt.to_owned())) {
            if let Some(cache) = session
                .maintenance
                .as_mut()
                .filter(|cache| cache.run == run)
            {
                if !maintenance_identity_matches(&cache.record, plan, run, attempt) {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                let scope = paths::attempt_staging_prefix(
                    &plan.target_prefix,
                    &plan.connection_id,
                    run,
                    attempt,
                );
                prove_maintenance_batch(store, cache, plan, &scope, timeout, history)?;
                proven.insert((run.to_owned(), attempt.to_owned()));
                continue;
            }
            let reference = commit::find_run_terminal_outcome_with_history(
                store,
                &plan.connection_id,
                pointer,
                run,
                timeout,
                history,
            )?
            .ok_or(CommitError::InvalidPreparedOutput)?;
            let bytes = history.complete(commit::read_verified_record(
                store,
                &reference,
                history.timeout(timeout)?,
            ))?;
            commit::run_manifest::terminal_run_status(
                &reference,
                &bytes,
                &plan.connection_id,
                run,
            )?;
            let producer_objects = if paths::is_maintenance_path(&reference.path) {
                let record = decode_repartition_record(&reference, &bytes)?;
                if record.run_id != run
                    || (record.version == 1 && record.attempt_id != attempt)
                    || (record.version == 2
                        && !record
                            .attempts
                            .iter()
                            .any(|scope| scope.run_id == run && scope.attempt_id == attempt))
                    || record.stream != plan.stream
                    || record.connection_id != plan.connection_id
                    || record.target_identity != plan.source_identity
                    || record.expected_mode != plan.expected_mode
                    || record.manifest_inputs.destination_type != plan.target_destination_type
                    || record.manifest_inputs.destination_bucket != plan.target_bucket
                    || record.source_semantic_sha256 != plan.source_semantic_sha256
                    || record.connection_semantic_sha256 != plan.connection_semantic_sha256
                {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                if record.version == 2 {
                    let scope = paths::attempt_staging_prefix(
                        &plan.target_prefix,
                        &plan.connection_id,
                        run,
                        attempt,
                    );
                    // Validate every segment's structure and aggregate count once per producer;
                    // only selected objects receive physical output verification below.
                    visit_repartition_outputs(store, &record, timeout, history, |_, _, _| {
                        Ok(false)
                    })?;
                    session.maintenance = Some(MaintenanceProducer {
                        run: run.to_owned(),
                        record,
                        next_segment: 0,
                        current: Vec::new(),
                        offset: 0,
                    });
                    prove_maintenance_batch(
                        store,
                        session
                            .maintenance
                            .as_mut()
                            .ok_or(CommitError::InvalidPointer)?,
                        plan,
                        &scope,
                        timeout,
                        history,
                    )?;
                    proven.insert((run.to_owned(), attempt.to_owned()));
                    continue;
                }
                record.outputs
            } else if reference.path.starts_with("commits/") {
                let record: PreparedCommitRecord =
                    serde_json::from_slice(&bytes).map_err(|_| CommitError::InvalidManifest)?;
                if record.connection_id != plan.connection_id
                    || record.run_id != run
                    || record.attempt_id != attempt
                    || record.manifest_inputs.source_semantic_sha256 != plan.source_semantic_sha256
                    || record.manifest_inputs.connection_semantic_sha256
                        != plan.connection_semantic_sha256
                {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                if record.manifest_inputs.destination_type != plan.target_destination_type
                    || record.manifest_inputs.destination_bucket != plan.target_bucket
                {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                let entry = record
                    .streams
                    .iter()
                    .find(|s| s.stream == plan.stream)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                if matches!(
                    entry.mode,
                    commit::WriteMode::AppendDeduped | commit::WriteMode::OverwriteDeduped
                ) || entry.mode != plan.expected_mode
                    || entry.dedup_delta
                    || !entry.kept_objects.is_empty()
                    || !record.carried.is_empty()
                    || entry.identity != plan.source_identity
                    || history
                        .complete(commit::read_schema_document(
                            store,
                            &plan.connection_id,
                            &entry.identity.schema,
                            history.timeout(timeout)?,
                        ))?
                        .is_none()
                {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                entry.objects.clone()
            } else {
                return Err(CommitError::InvalidPreparedOutput);
            };
            let scope = paths::attempt_staging_prefix(
                &plan.target_prefix,
                &plan.connection_id,
                run,
                attempt,
            );
            for candidate in plan
                .source_objects
                .iter()
                .filter(|item| item.path.starts_with(&scope))
            {
                if !producer_objects.contains(candidate) {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                history.complete(store.verify_output(candidate, history.timeout(timeout)?))?;
            }
            proven.insert((run.to_owned(), attempt.to_owned()));
        }
    }
    Ok(())
}
