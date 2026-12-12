//! Resumable maintenance coordinator and final atomic publication.
use super::*;
use crate::commit;

/// Supervise every control read and output verification during a long preflight.
struct SupervisedReads<'a, 's, S> {
    inner: &'a mut crate::execution::DestinationRunControl<'s, S>,
    clock: &'a (dyn Fn() -> DateTime<Utc> + Sync),
    started: Instant,
    budget: Duration,
}

impl<S: CommitControlPort> SupervisedReads<'_, '_, S> {
    fn bound(&mut self, timeout: Duration) -> Result<Duration, CommitError> {
        self.inner.supervise_lease(
            (self.clock)(),
            remaining(self.started, self.budget, timeout)?,
        )
    }
}

impl<S: CommitControlPort> CommitControlPort for SupervisedReads<'_, '_, S> {
    fn object_namespace(&self) -> Option<&str> {
        self.inner.object_namespace()
    }
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<commit::VersionedObject>, CommitError> {
        let bounded = self.bound(timeout)?;
        self.inner.read(path, bounded)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        let bounded = self.bound(timeout)?;
        self.inner.create_immutable(path, bytes, bounded)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let bounded = self.bound(timeout)?;
        self.inner.compare_and_swap(path, expected, bytes, bounded)
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        let bounded = self.bound(timeout)?;
        self.inner.verify_output(object, bounded)
    }
    fn supervise_lease(
        &mut self,
        _now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.bound(timeout)
    }
}

#[allow(clippy::too_many_arguments)]
fn publish_repartition_resumable<S: CommitControlPort>(
    control: &mut crate::execution::DestinationRunControl<'_, S>,
    plan: &RepartitionPlan,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    binding: &str,
    handle: &commit::ContinuationHandle,
    clock: &(dyn Fn() -> DateTime<Utc> + Sync),
    cancel: &dyn crate::execution::CancellationPort,
    timeout: Duration,
) -> Result<commit::CommitReceipt, CommitError> {
    let started = Instant::now();
    let position = handle.maintenance_position().cloned().unwrap_or_default();
    if position.next_input != plan.source_object_count()
        || Some(position.input_bytes) != plan.source_byte_count()
        || Some(position.input_records) != plan.source_record_count()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let holder = commit::Holder {
        connection_id: &plan.connection_id,
        run_id,
        attempt_id,
        owner,
        fence,
    };
    let bounded = control.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
    let (_, pointer) = super::provenance::validate_snapshot_claim(
        control,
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
    let created_at = active.created_at.ok_or(CommitError::InvalidPointer)?;
    let manifest_inputs = active.manifest_inputs.clone();
    if commit::read_schema_document(
        control,
        &plan.connection_id,
        &plan.target_identity.schema,
        remaining(started, timeout, timeout)?,
    )?
    .is_none()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let (segments, attempts) = commit::continuation::maintenance_segments(
        control,
        handle,
        &holder,
        clock,
        remaining(started, timeout, timeout)?,
    )?;
    if segments
        .iter()
        .try_fold(0u64, |n, s| n.checked_add(s.objects))
        != Some(position.output_objects)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let record = RepartitionRecord {
        version: 2,
        connection_id: plan.connection_id.clone(),
        run_id: run_id.into(),
        attempt_id: attempt_id.into(),
        plan_sha256: repartition_plan_digest(plan)?,
        source_semantic_sha256: plan.source_semantic_sha256.clone(),
        connection_semantic_sha256: plan.connection_semantic_sha256.clone(),
        stream: plan.stream.clone(),
        target_identity: plan.target_identity.clone(),
        expected_mode: plan.expected_mode,
        outputs: Vec::new(),
        output_segments: segments.clone(),
        attempts,
        output_records: Some(position.input_records),
        binding_sha256: Some(binding.into()),
        created_at,
        finished_at: commit::terminal_finished_at(Some(created_at), clock()),
        manifest_inputs,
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
        records: position.input_records,
    };
    decode_repartition_record(&reference, &bytes)?;
    let bounded = control.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
    // An adopted record is the one stored: its digest and size are the stored bytes', not ours.
    let (generation, record_bytes) = match control.create_immutable(&path, bytes.clone(), bounded) {
        Ok(generation) if generation > 0 => (generation, bytes),
        _ => match control.read(&path, bounded)? {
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
    let pointer_path = commit::pointer_path(&plan.connection_id);
    for _ in 0..3 {
        let bounded = control.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        let (observed, mut candidate) = super::provenance::validate_snapshot_claim(
            control,
            plan,
            run_id,
            attempt_id,
            owner,
            fence,
            clock(),
            cancel,
            bounded,
        )?;
        let entry = candidate
            .continuations
            .get(&plan.stream)
            .ok_or(CommitError::FencedOwner)?;
        if entry
            .attempts
            .last()
            .is_none_or(|scope| scope.run_id != run_id || scope.attempt_id != attempt_id)
        {
            return Err(CommitError::FencedOwner);
        }
        candidate.streams.insert(
            plan.stream.clone(),
            StreamView {
                identity: plan.target_identity.clone(),
                objects: Vec::new(),
                segments: segments.clone(),
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        );
        candidate.active_run = None;
        candidate.drop_continuation(&plan.stream);
        candidate.terminal_outcomes.push(reference.clone());
        candidate.schema_version = candidate
            .schema_version
            .max(POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE);
        let bounded = control.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        archive::archive_overflow(control, &plan.connection_id, &mut candidate, bounded)?;
        commit::view_segments::segment_stream_views(
            control,
            &plan.connection_id,
            &mut candidate,
            bounded,
        )?;
        let pointer_bytes =
            serde_json::to_vec(&candidate).map_err(|_| CommitError::InvalidPointer)?;
        if pointer_bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        let bounded = control.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        let (latest, _) = super::provenance::validate_snapshot_claim(
            control,
            plan,
            run_id,
            attempt_id,
            owner,
            fence,
            clock(),
            cancel,
            bounded,
        )?;
        if latest != observed {
            continue;
        }
        let bounded = control.supervise_lease(clock(), remaining(started, timeout, timeout)?)?;
        check_cancel(cancel)?;
        match control.compare_and_swap(
            &pointer_path,
            Some(observed),
            pointer_bytes.clone(),
            bounded,
        ) {
            Ok(CasResult::Written { generation }) => {
                return Ok(commit::CommitReceipt {
                    pointer_generation: generation,
                    pointer_path,
                    prepared_path: path,
                    idle: None,
                });
            }
            Ok(CasResult::Conflict) | Err(_) => {
                if repartition_completed_resumable(
                    control,
                    plan,
                    run_id,
                    binding,
                    remaining(started, timeout, timeout)?,
                )? {
                    let current = control
                        .read(&pointer_path, bounded)?
                        .ok_or(CommitError::ConcurrentModification)?;
                    return Ok(commit::CommitReceipt {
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

/// Run maintenance with durable progress at complete input-object boundaries.
#[allow(clippy::too_many_arguments)]
pub fn run_repartition_resumable<S, F>(
    store: &mut S,
    plan: &RepartitionPlan,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    clock: &(dyn Fn() -> DateTime<Utc> + Sync),
    cancel: &dyn crate::execution::CancellationPort,
    policy: commit::LeasePolicy,
    timeout: Duration,
    manifest_inputs: ManifestInputs,
    binding: &str,
    rewrite: F,
) -> Result<RepartitionOutcome, CommitError>
where
    S: CommitControlPort,
    F: FnOnce(
        &mut crate::execution::DestinationRunControl<'_, S>,
        &RepartitionPlan,
        &mut commit::ContinuationHandle,
        commit::MaintenancePosition,
    ) -> Result<(), CommitError>,
{
    use crate::execution::LeaseSupervisor;
    plan.validate()?;
    if plan.version != 2 || !commit::valid_digest(binding) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let wall_started = Instant::now();
    let budget = timeout.min(policy.run_deadline);
    if repartition_completed_resumable(
        store,
        plan,
        run_id,
        binding,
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
    let mut adopted_identity = None;
    let mut rewrite_failed = false;
    let result = (|| {
        let preflight_budget = remaining(wall_started, budget, timeout)?;
        {
            let mut supervised = SupervisedReads {
                inner: &mut control,
                clock,
                started: Instant::now(),
                budget: preflight_budget,
            };
            validate_repartition_claim(
                &mut supervised,
                plan,
                run_id,
                attempt_id,
                owner,
                fence,
                clock(),
                cancel,
                preflight_budget,
            )?;
        }
        let maintenance_sha256 = digest(&(
            binding,
            &plan.view_sha256,
            &plan.checkpoint_sha256,
            &plan.metadata_sha256,
            repartition_plan_digest(plan)?,
        ))?;
        let identity = commit::ContinuationIdentity {
            connection_id: plan.connection_id.clone(),
            stream: plan.stream.clone(),
            source_semantic_sha256: plan.source_semantic_sha256.clone(),
            connection_semantic_sha256: plan.connection_semantic_sha256.clone(),
            destination_semantic_sha256: plan.target_destination_semantic_sha256.clone(),
            write_mode: plan.expected_mode,
            output: plan.target_identity.clone(),
            maintenance_sha256: Some(maintenance_sha256),
        };
        let holder = commit::Holder {
            connection_id: &plan.connection_id,
            run_id,
            attempt_id,
            owner,
            fence,
        };
        let mut begun = commit::continuation::begin_maintenance(
            &mut control,
            &holder,
            &identity,
            Duration::from_secs(7 * 24 * 3600),
            clock,
            remaining(wall_started, budget, timeout)?,
        )?;
        control.adopt_pointer_generation(begun.pointer_generation);
        adopted_identity = Some(identity.clone());
        let bound_plan = std::sync::Arc::new(plan.clone());
        begun.handle.bind_maintenance_plan(bound_plan.clone())?;
        // Recompute the confirmed prefix from the bound snapshot, rather than trusting counters.
        let mut index = 0u64;
        let mut bytes = 0u64;
        let mut records = 0u64;
        let mut replay = RepartitionCursor::new(plan)?;
        while index < begun.position.next_input {
            let bounded =
                control.supervise_lease(clock(), remaining(wall_started, budget, timeout)?)?;
            let batch = replay.next_batch(&mut control, bounded)?;
            if batch.is_empty() {
                return Err(CommitError::InvalidPointer);
            }
            for object in batch
                .into_iter()
                .take((begun.position.next_input - index) as usize)
            {
                bytes = bytes
                    .checked_add(object.bytes)
                    .ok_or(CommitError::InvalidPointer)?;
                records = records
                    .checked_add(object.records)
                    .ok_or(CommitError::InvalidPointer)?;
                index += 1;
            }
        }
        if index != begun.position.next_input
            || bytes != begun.position.input_bytes
            || records != begun.position.input_records
        {
            return Err(CommitError::InvalidPointer);
        }
        if let Err(error) = rewrite(&mut control, &bound_plan, &mut begun.handle, begun.position) {
            rewrite_failed = true;
            return Err(error);
        }
        check_cancel(cancel)?;
        publish_repartition_resumable(
            &mut control,
            plan,
            run_id,
            attempt_id,
            owner,
            fence,
            binding,
            &begun.handle,
            clock,
            cancel,
            remaining(wall_started, budget, timeout)?,
        )
    })();
    match result {
        Ok(receipt) => Ok(RepartitionOutcome {
            reused: false,
            receipt: Some(receipt),
        }),
        Err(error) => {
            let reconciliation = remaining(wall_started, budget, timeout).and_then(|left| {
                repartition_completed_resumable(&mut control, plan, run_id, binding, left)
            });
            if matches!(reconciliation, Ok(true)) {
                return Ok(RepartitionOutcome {
                    reused: true,
                    receipt: None,
                });
            }
            let mut permanent_failure = false;
            let deterministic = matches!(
                error,
                CommitError::PointerTooLarge | CommitError::ArchiveEntryTooLarge
            ) || (rewrite_failed
                && error == CommitError::InvalidPreparedOutput);
            if matches!(reconciliation, Ok(false))
                && deterministic
                && !cancel.is_cancelled()
                && let Some(identity) = adopted_identity.as_ref()
                && let Ok(left) = remaining(wall_started, budget, timeout)
            {
                let holder = commit::Holder {
                    connection_id: &plan.connection_id,
                    run_id,
                    attempt_id,
                    owner,
                    fence,
                };
                if commit::continuation::close(&mut control, &holder, identity, clock, left).is_ok()
                {
                    permanent_failure = true;
                    if let Ok(left) = remaining(wall_started, budget, timeout)
                        && let Ok(generation) = commit::continuation::drop_closed_maintenance(
                            &mut control,
                            &holder,
                            identity,
                            clock,
                            left,
                        )
                    {
                        control.adopt_pointer_generation(generation);
                    }
                }
            }
            if let Ok(left) = remaining(wall_started, budget, timeout) {
                if permanent_failure {
                    let _ = commit::finish_failed_run(
                        &mut control,
                        &plan.connection_id,
                        run_id,
                        attempt_id,
                        owner,
                        fence,
                        clock(),
                        commit::TerminalStatus::Failed,
                        Some("commit_failed"),
                        left,
                    );
                } else {
                    let _ = commit::release_run_for_retry(
                        &mut control,
                        &plan.connection_id,
                        run_id,
                        attempt_id,
                        owner,
                        fence,
                        clock(),
                        left,
                    );
                }
            }
            Err(if cancel.is_cancelled() {
                CommitError::Cancelled
            } else {
                error
            })
        }
    }
}
