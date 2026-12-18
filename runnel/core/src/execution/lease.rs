//! Lease supervision for a selected destination run: fenced control-store
//! access that renews the run lease when due and bounds every effect by it.
use super::{ExecutionError, LeaseSupervisor, Result};
use chrono::{DateTime, Utc};
use std::{collections::BTreeMap, time::Duration};

/// Fenced control-store access for a selected destination run. Destination
/// adapters can use one object for both lease renewal and commit-protocol I/O.
pub struct DestinationRunControl<'a, S> {
    pub(super) store: &'a mut S,
    pub(super) pipeline_id: &'a str,
    pub(super) run_id: &'a str,
    pub(super) attempt_id: &'a str,
    pub(super) owner: &'a str,
    pub(super) fence: u64,
    pub(super) generation: u64,
    pub(super) claimed_at: DateTime<Utc>,
    pub(super) started_at: DateTime<Utc>,
    pub(super) lease_deadline: DateTime<Utc>,
    pub(super) policy: crate::commit::LeasePolicy,
    /// Let an effect that would get less than half its time before the renewal point run
    /// past it instead (the commit's verifications, which would otherwise fail the run on a
    /// sliver). A renewal is refused before its point, but the lease holds until its deadline:
    /// such an effect still ends a third of the TTL before it.
    pub(super) cross_renewal_point: bool,
    /// Versions belonging to the destination remain present across source pin rotations.
    pub(super) destination_pins: BTreeMap<String, String>,
    /// A checkpoint of this run made objects or a cursor visible: the run is not idle.
    pub(super) cursor_boundary: BTreeMap<usize, BTreeMap<String, u32>>,
    /// The validators the last commit of each conditional stream stored, handed to the read once.
    pub(super) http_validators: BTreeMap<usize, crate::commit::HttpValidators>,
    pub(super) checkpoints_published: bool,
    /// The repair this run performs, from its claim; `None` for any other run.
    pub(super) repair: Option<super::RepairHold>,
    /// Streams whose record metadata is reserved when the run's first record asks for its
    /// context (`true` is a refresh). Empty once reserved, and for a run that reserved before
    /// reading its source.
    pub(super) deferred_metadata: BTreeMap<String, bool>,
}

impl<S: crate::commit::CommitControlPort> crate::commit::CommitControlPort
    for DestinationRunControl<'_, S>
{
    fn object_namespace(&self) -> Option<&str> {
        self.store.object_namespace()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> std::result::Result<Option<crate::commit::VersionedObject>, crate::commit::CommitError>
    {
        self.store.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<u64, crate::commit::CommitError> {
        self.store.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<crate::commit::CasResult, crate::commit::CommitError> {
        self.store
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn verify_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        timeout: Duration,
    ) -> std::result::Result<(), crate::commit::CommitError> {
        self.store.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.store.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[crate::commit::ObjectRef],
        timeout: Duration,
    ) -> std::result::Result<(), crate::commit::CommitError> {
        self.store.verify_outputs(objects, timeout)
    }

    fn read_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> std::result::Result<Vec<u8>, crate::commit::CommitError> {
        self.store.read_output(object, max_bytes, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<Duration> {
        Some(
            self.lease_deadline
                .signed_duration_since(now)
                .to_std()
                .unwrap_or(Duration::ZERO),
        )
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> std::result::Result<Duration, crate::commit::CommitError> {
        <Self as LeaseSupervisor>::before_effect(self, now)
            .map_err(|_| crate::commit::CommitError::LeaseExpired)?;
        let bound = <Self as LeaseSupervisor>::bound_timeout(self, now, timeout)
            .map_err(|_| crate::commit::CommitError::LeaseExpired)?;
        // So close to the renewal point that the effect would get less than half its time, and
        // too early to renew (`renew_run` refuses before the point): let it run past the point,
        // ending a third of the TTL before the deadline. The next effect renews.
        if self.cross_renewal_point && bound < timeout / 2 {
            let latest_end = self.latest_effect_end()?;
            let until = latest_end
                .signed_duration_since(now)
                .to_std()
                .unwrap_or_default();
            return Ok(timeout.min(until).max(bound));
        }
        Ok(bound)
    }
}

impl<S: crate::commit::CommitControlPort> DestinationRunControl<'_, S> {
    /// Construct supervision for a freshly claimed fenced maintenance attempt.
    #[allow(clippy::too_many_arguments)]
    pub fn for_claim<'a>(
        store: &'a mut S,
        pipeline_id: &'a str,
        run_id: &'a str,
        attempt_id: &'a str,
        owner: &'a str,
        fence: u64,
        generation: u64,
        started_at: DateTime<Utc>,
        policy: crate::commit::LeasePolicy,
    ) -> std::result::Result<DestinationRunControl<'a, S>, crate::commit::CommitError> {
        policy.validate()?;
        let lease_deadline = policy.lease_deadline(started_at)?;
        Ok(DestinationRunControl {
            store,
            pipeline_id,
            run_id,
            attempt_id,
            owner,
            fence,
            generation,
            claimed_at: started_at,
            started_at,
            lease_deadline,
            policy,
            cross_renewal_point: true,
            destination_pins: BTreeMap::new(),
            cursor_boundary: BTreeMap::new(),
            http_validators: BTreeMap::new(),
            checkpoints_published: false,
            repair: None,
            deferred_metadata: BTreeMap::new(),
        })
    }

    /// Verify the exact active attempt even when lease renewal is not due.
    /// This read-only precondition does not make an external effect atomic:
    /// adapters still need their durable publication decision/recovery barrier.
    pub fn verify_ownership(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> std::result::Result<(), crate::commit::CommitError> {
        use crate::commit::{CommitError, check_pointer_object, decode_pointer, pointer_path};
        if timeout.is_zero() {
            return Err(CommitError::InvalidLeasePolicy);
        }
        let remaining = self
            .lease_deadline
            .signed_duration_since(now)
            .to_std()
            .ok()
            .filter(|remaining| !remaining.is_zero())
            .ok_or(CommitError::LeaseExpired)?;
        let current = self
            .store
            .read(&pointer_path(self.pipeline_id), timeout.min(remaining))?
            .ok_or(CommitError::FencedOwner)?;
        check_pointer_object(&current)?;
        let pointer = decode_pointer(&current.bytes)?;
        crate::commit::object_revision::check_pointer_namespace(
            &pointer,
            self.store.object_namespace(),
        )?;
        if current.generation != self.generation {
            return Err(CommitError::ConcurrentModification);
        }
        let active = pointer
            .active_run
            .as_ref()
            .ok_or(CommitError::FencedOwner)?;
        if active.run_id != self.run_id
            || active.attempt_id != self.attempt_id
            || active.owner != self.owner
            || active.fence != self.fence
        {
            return Err(CommitError::FencedOwner);
        }
        if active.lease_expired(now) {
            return Err(CommitError::LeaseExpired);
        }
        Ok(())
    }

    /// The latest instant an effect may still be running: a third of the TTL before the lease
    /// deadline. The commit's verifications and every checkpoint publication end by it, which
    /// leaves the run time to renew the lease and commit.
    fn latest_effect_end(&self) -> std::result::Result<DateTime<Utc>, crate::commit::CommitError> {
        self.lease_deadline
            .checked_sub_signed(
                chrono::Duration::from_std(self.policy.ttl / 3)
                    .map_err(|_| crate::commit::CommitError::InvalidLeasePolicy)?,
            )
            .ok_or(crate::commit::CommitError::InvalidLeasePolicy)
    }

    /// How long effects that do not renew the lease may run from `now` on: until
    /// [`Self::latest_effect_end`]. Zero once the lease is inside its last third, where the run
    /// still holds it and keeps the time for its renewal and commit, so the effects wait and the
    /// run goes on. `Lease` only when the lease itself is past its deadline.
    pub(super) fn effect_window(&self, now: DateTime<Utc>) -> Result<Duration> {
        if self.lease_deadline <= now {
            return Err(ExecutionError::Lease);
        }
        Ok(self
            .latest_effect_end()
            .map_err(|_| ExecutionError::Lease)?
            .signed_duration_since(now)
            .to_std()
            .unwrap_or(Duration::ZERO))
    }

    /// Renew the run lease now: a new deadline, and the pointer generation the renewal wrote.
    fn renew(&mut self, now: DateTime<Utc>) -> Result<()> {
        // The renewal makes several calls (a read, a write, and the reads that settle an unknown
        // write). All of them end by the lease the run holds now: past it there is nothing to renew.
        let remaining = self
            .lease_deadline
            .signed_duration_since(now)
            .to_std()
            .ok()
            .filter(|remaining| !remaining.is_zero())
            .ok_or(ExecutionError::Lease)?;
        let mut until_lease_ends =
            crate::commit::UntilDeadline::within(&mut *self.store, remaining);
        self.generation = crate::commit::renew_run(
            &mut until_lease_ends,
            self.pipeline_id,
            self.generation,
            self.owner,
            self.fence,
            now,
            self.policy,
            self.policy.renewal_timeout,
        )
        .map_err(|_| ExecutionError::Lease)?;
        self.started_at = now;
        self.lease_deadline = self
            .policy
            .bounded_deadline(self.claimed_at, now)
            .map_err(|_| ExecutionError::Lease)?;
        Ok(())
    }
}

impl<S: crate::commit::CommitControlPort> LeaseSupervisor for DestinationRunControl<'_, S> {
    fn take_cursor_boundary(&mut self, index: usize) -> BTreeMap<String, u32> {
        self.cursor_boundary.remove(&index).unwrap_or_default()
    }

    fn take_http_validators(&mut self, index: usize) -> Option<crate::commit::HttpValidators> {
        self.http_validators.remove(&index)
    }

    fn source_job_run_id(&self) -> Option<&str> {
        Some(self.run_id)
    }

    fn adopt_pointer_generation(&mut self, generation: u64) {
        self.generation = generation;
    }

    fn pipeline_id(&self) -> Option<&str> {
        Some(self.pipeline_id)
    }

    fn continuation_begin(
        &mut self,
        identity: &crate::commit::ContinuationIdentity,
        max_age: Duration,
        clock: &dyn Fn() -> DateTime<Utc>,
    ) -> Result<crate::commit::Begun> {
        let holder = self.holder();
        let timeout = self.policy.renewal_timeout;
        let begun =
            crate::commit::begin_continuation(self, &holder, identity, max_age, clock, timeout)
                .map_err(continuation_error)?;
        self.generation = begun.pointer_generation;
        Ok(begun)
    }

    fn continuation_confirm(
        &mut self,
        handle: &mut crate::commit::ContinuationHandle,
        objects: Vec<crate::commit::ObjectRef>,
        position: crate::commit::ContinuationPosition,
        clock: &dyn Fn() -> DateTime<Utc>,
    ) -> Result<()> {
        let timeout = self.policy.renewal_timeout;
        crate::commit::confirm_continuation(self, handle, objects, position, clock, timeout)
            .map_err(continuation_error)
    }

    fn record_context(
        &mut self,
        stream: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<crate::mapping::RecordContext>> {
        // The first record of the run: reserve every deferred stream in one allocation, as the
        // reservation before the source did. A failure leaves them deferred, and the run fails.
        if !self.deferred_metadata.is_empty() {
            let (generation, mut contexts) = crate::commit::reserve_record_metadata(
                self.store,
                self.pipeline_id,
                self.run_id,
                self.attempt_id,
                self.owner,
                self.fence,
                now,
                self.policy.renewal_timeout,
                self.deferred_metadata.clone(),
            )
            .map_err(reservation_error)?;
            self.generation = generation;
            self.deferred_metadata.clear();
            if let Some(context) = contexts.remove(stream) {
                return Ok(Some(context));
            }
        }
        crate::commit::read_record_context(
            self.store,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            self.owner,
            self.fence,
            now,
            stream,
            self.policy.renewal_timeout,
        )
        .map_err(reservation_error)
    }

    fn pointer_generation(&self) -> Option<u64> {
        Some(self.generation)
    }

    fn before_effect(&mut self, now: DateTime<Utc>) -> Result<()> {
        if self.lease_deadline <= now {
            return Err(ExecutionError::Lease);
        }
        if self
            .policy
            .renewal_due(self.started_at, now)
            .map_err(|_| ExecutionError::Lease)?
        {
            self.renew(now)?;
        }
        Ok(())
    }

    fn bound_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        let renewal_at = self
            .started_at
            .checked_add_signed(
                chrono::Duration::from_std(self.policy.ttl / 3)
                    .map_err(|_| ExecutionError::Lease)?,
            )
            .ok_or(ExecutionError::Lease)?;
        if self.lease_deadline <= now {
            return Err(ExecutionError::Lease);
        }
        let safe = match renewal_at.signed_duration_since(now).to_std() {
            Ok(until_renewal) if !until_renewal.is_zero() => until_renewal.min(
                (self.lease_deadline - now)
                    .to_std()
                    .map_err(|_| ExecutionError::Lease)?,
            ),
            // The renewal point fell between this run's `before_effect` and this call, which
            // read the clock a moment later: renewal is due and the next effect makes it. This
            // effect may run until a third of the TTL before the lease deadline, as an effect
            // that crosses the point does (`supervise_lease`); inside that last third no
            // effect starts.
            _ => {
                let latest_end = self
                    .latest_effect_end()
                    .map_err(|_| ExecutionError::Lease)?;
                latest_end
                    .signed_duration_since(now)
                    .to_std()
                    .ok()
                    .filter(|until| !until.is_zero())
                    .ok_or(ExecutionError::Lease)?
            }
        };
        Ok(timeout.min(safe))
    }

    fn bound_effect_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        let bound = <Self as LeaseSupervisor>::bound_timeout(self, now, timeout)?;
        if bound >= timeout / 2 {
            return Ok(bound);
        }
        // Too close to the renewal point, and too early to renew: run past it, ending a third of
        // the TTL before the deadline, as `supervise_lease` lets a commit's effect do.
        let latest_end = self
            .latest_effect_end()
            .map_err(|_| ExecutionError::Lease)?;
        let until = latest_end
            .signed_duration_since(now)
            .to_std()
            .unwrap_or_default();
        Ok(timeout.min(until).max(bound))
    }

    fn commit_checkpoint(
        &mut self,
        stream: &str,
        identity: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        checkpoint: &crate::commit::CursorCheckpoint,
        clock: &dyn Fn() -> DateTime<Utc>,
        work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        self.commit_checkpoint_with_observation(
            stream, identity, objects, checkpoint, None, clock, work_left,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_checkpoint_with_observation(
        &mut self,
        stream: &str,
        identity: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        checkpoint: &crate::commit::CursorCheckpoint,
        observation: Option<super::SourceSchemaObservation>,
        clock: &dyn Fn() -> DateTime<Utc>,
        work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        let prepared = crate::commit::PreparedStream {
            source_schema_observation: observation,
            pipeline_id: self.pipeline_id.to_owned(),
            run_id: self.run_id.to_owned(),
            attempt_id: self.attempt_id.to_owned(),
            stream: stream.to_owned(),
            identity: identity.clone(),
            mode: crate::commit::WriteMode::Append,
            source_mode: crate::commit::SourceSyncMode::Incremental,
            cursor_checkpoint: Some(checkpoint.clone()),
            // Fenced by owner and fence on the pointer it reads, not by an expected generation.
            expected_pointer_generation: None,
            objects,
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        };
        let (owner, fence, timeout) = (self.owner, self.fence, self.policy.renewal_timeout);
        // Verifying many objects may cross a renewal point; none of them gets only a sliver.
        let cross_renewal_point = std::mem::replace(&mut self.cross_renewal_point, true);
        let committed = crate::commit::commit_checkpoint(
            self, prepared, owner, fence, clock, work_left, timeout,
        );
        self.cross_renewal_point = cross_renewal_point;
        let generation = committed.map_err(|error| match error {
            crate::commit::CommitError::LeaseExpired | crate::commit::CommitError::FencedOwner => {
                ExecutionError::Lease
            }
            crate::commit::CommitError::Cancelled => ExecutionError::Cancelled,
            crate::commit::CommitError::OutcomeUnknown => ExecutionError::CheckpointOutcomeUnknown,
            crate::commit::CommitError::PointerWriteNotApplied => {
                ExecutionError::CheckpointWriteNotApplied
            }
            _ => ExecutionError::CheckpointCommit,
        })?;
        if let Some(generation) = generation {
            self.generation = generation;
            self.checkpoints_published = true;
        }
        Ok(generation)
    }

    fn repair_hold(&self) -> Option<&super::RepairHold> {
        self.repair.as_ref()
    }

    fn repair_yield_requested(&mut self, now: DateTime<Utc>) -> bool {
        if self.repair.is_none() {
            return false;
        }
        let Ok(timeout) = self.bound_effect_timeout(now, self.policy.renewal_timeout) else {
            return false;
        };
        crate::commit::read_yield_request(&mut *self.store, self.pipeline_id, timeout)
            .ok()
            .flatten()
            .is_some_and(|request| request.requested_at > self.claimed_at)
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_repair_replacement(
        &mut self,
        stream: &str,
        identity: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        kept: &[crate::commit::ObjectRef],
        progress: &crate::commit::RepairProgress,
        observation: Option<super::SourceSchemaObservation>,
        clock: &dyn Fn() -> DateTime<Utc>,
        work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        let prepared = crate::commit::PreparedStream {
            source_schema_observation: observation,
            pipeline_id: self.pipeline_id.to_owned(),
            run_id: self.run_id.to_owned(),
            attempt_id: self.attempt_id.to_owned(),
            stream: stream.to_owned(),
            identity: identity.clone(),
            mode: crate::commit::WriteMode::Append,
            source_mode: crate::commit::SourceSyncMode::Incremental,
            cursor_checkpoint: None,
            expected_pointer_generation: None,
            objects,
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        };
        let (owner, fence, timeout) = (self.owner, self.fence, self.policy.renewal_timeout);
        let cross_renewal_point = std::mem::replace(&mut self.cross_renewal_point, true);
        let committed = crate::commit::commit_repair_replacement(
            self, prepared, kept, progress, owner, fence, clock, work_left, timeout,
        );
        self.cross_renewal_point = cross_renewal_point;
        let generation = committed.map_err(|error| match error {
            crate::commit::CommitError::LeaseExpired | crate::commit::CommitError::FencedOwner => {
                ExecutionError::Lease
            }
            crate::commit::CommitError::Cancelled => ExecutionError::Cancelled,
            crate::commit::CommitError::OutcomeUnknown => ExecutionError::CheckpointOutcomeUnknown,
            _ => ExecutionError::CheckpointCommit,
        })?;
        if let Some(generation) = generation {
            self.generation = generation;
            self.checkpoints_published = true;
        }
        Ok(generation)
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_repair_window(
        &mut self,
        stream: &str,
        identity: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        progress: &crate::commit::RepairProgress,
        observation: Option<super::SourceSchemaObservation>,
        clock: &dyn Fn() -> DateTime<Utc>,
        work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        let prepared = crate::commit::PreparedStream {
            source_schema_observation: observation,
            pipeline_id: self.pipeline_id.to_owned(),
            run_id: self.run_id.to_owned(),
            attempt_id: self.attempt_id.to_owned(),
            stream: stream.to_owned(),
            identity: identity.clone(),
            // The objects of an `append_deduped` stream's window are the merged view.
            mode: if self.repair.as_ref().is_some_and(|hold| hold.merges_view) {
                crate::commit::WriteMode::AppendDeduped
            } else {
                crate::commit::WriteMode::Append
            },
            source_mode: crate::commit::SourceSyncMode::Incremental,
            // A repair never moves the live cursor.
            cursor_checkpoint: None,
            expected_pointer_generation: None,
            objects,
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        };
        let (owner, fence, timeout) = (self.owner, self.fence, self.policy.renewal_timeout);
        let cross_renewal_point = std::mem::replace(&mut self.cross_renewal_point, true);
        let committed = crate::commit::commit_repair_window(
            self, prepared, progress, owner, fence, clock, work_left, timeout,
        );
        self.cross_renewal_point = cross_renewal_point;
        let generation = committed.map_err(|error| match error {
            crate::commit::CommitError::LeaseExpired | crate::commit::CommitError::FencedOwner => {
                ExecutionError::Lease
            }
            crate::commit::CommitError::Cancelled => ExecutionError::Cancelled,
            crate::commit::CommitError::OutcomeUnknown => ExecutionError::CheckpointOutcomeUnknown,
            _ => ExecutionError::CheckpointCommit,
        })?;
        if let Some(generation) = generation {
            self.generation = generation;
            self.checkpoints_published = true;
        }
        Ok(generation)
    }

    fn with_checkpoint_control(
        &mut self,
        now: DateTime<Utc>,
        work_left: Duration,
        publish: &mut dyn FnMut(&mut dyn crate::commit::CommitControlPort, Duration),
    ) {
        if let Ok(budget) = self.bound_effect_timeout(now, work_left / 2)
            && !budget.is_zero()
        {
            publish(self.store, budget);
        }
    }

    fn record_secret_versions(
        &mut self,
        pins: &BTreeMap<String, String>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        if pins.is_empty() && self.destination_pins.is_empty() {
            return Ok(());
        }
        let mut merged = pins.clone();
        for (key, value) in &self.destination_pins {
            if merged.insert(key.clone(), value.clone()).is_some() {
                return Err(ExecutionError::Collision);
            }
        }
        self.generation = crate::commit::record_secret_versions(
            self.store,
            self.pipeline_id,
            self.generation,
            self.owner,
            self.fence,
            now,
            &merged,
            self.policy.renewal_timeout,
        )
        .map_err(|_| ExecutionError::Lease)?;
        Ok(())
    }

    fn read_source_job_record(
        &mut self,
        key: &str,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        let path = source_job_record_path(self.pipeline_id, key)?;
        self.before_effect(now)?;
        let timeout = self.bound_effect_timeout(now, timeout)?;
        let record = self
            .store
            .read(&path, timeout)
            .map_err(|_| ExecutionError::SourceJobControl)?;
        match record {
            None => Ok(None),
            Some(record)
                if record.generation > 0
                    && record.bytes.len() <= super::MAX_SOURCE_JOB_RECORD_BYTES =>
            {
                Ok(Some((record.generation, record.bytes)))
            }
            Some(_) => Err(ExecutionError::SourceJobControl),
        }
    }

    fn compare_and_swap_source_job_record(
        &mut self,
        key: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<u64> {
        if bytes.len() > super::MAX_SOURCE_JOB_RECORD_BYTES || expected_generation == Some(0) {
            return Err(ExecutionError::SourceJobControl);
        }
        let path = source_job_record_path(self.pipeline_id, key)?;
        self.before_effect(now)?;
        let timeout = self.bound_effect_timeout(now, timeout)?;
        match self
            .store
            .compare_and_swap(&path, expected_generation, bytes, timeout)
        {
            Ok(crate::commit::CasResult::Written { generation }) => Ok(generation),
            Ok(crate::commit::CasResult::Conflict) | Err(_) => {
                Err(ExecutionError::SourceJobControl)
            }
        }
    }
}

/// A continuation write that failed, as the run sees it: a lost lease is one, a cancellation
/// is one, and anything else is a control record that could not be kept safely.
fn continuation_error(error: crate::commit::CommitError) -> ExecutionError {
    match error {
        crate::commit::CommitError::LeaseExpired | crate::commit::CommitError::FencedOwner => {
            ExecutionError::Lease
        }
        crate::commit::CommitError::Cancelled => ExecutionError::Cancelled,
        _ => ExecutionError::SourceJobControl,
    }
}

/// A failed reservation or read of record metadata, as the run sees it: a lost lease, as before.
/// The class of any other failure (the pointer moved, the pointer or the cursor state outgrew
/// its limit, the store failed) is no longer dropped: it is noted as the run's failing step
/// (`commit`, `reserve`) with the error's code, which the terminal event reports as `diagnostic`.
fn reservation_error(error: crate::commit::CommitError) -> ExecutionError {
    if !matches!(
        error,
        crate::commit::CommitError::LeaseExpired | crate::commit::CommitError::FencedOwner
    ) {
        crate::sources::failure::note_commit_failure("commit", "reserve", &error);
    }
    ExecutionError::Lease
}

fn source_job_record_path(pipeline_id: &str, key: &str) -> Result<String> {
    if !crate::commit::valid_segment(pipeline_id)
        || key.len() != 64
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(ExecutionError::SourceJobControl);
    }
    Ok(format!("pipelines/{pipeline_id}/source-jobs/{key}.json"))
}

impl<'a, S> DestinationRunControl<'a, S> {
    /// This lease's holder, for the commit protocol's fenced calls.
    fn holder(&self) -> crate::commit::Holder<'a> {
        crate::commit::Holder {
            pipeline_id: self.pipeline_id,
            run_id: self.run_id,
            attempt_id: self.attempt_id,
            owner: self.owner,
            fence: self.fence,
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn fence(&self) -> u64 {
        self.fence
    }

    pub fn finish_failed_with_diagnostic(
        &mut self,
        now: DateTime<Utc>,
        status: crate::commit::TerminalStatus,
        safe_code: &'static str,
        http_error: Option<super::SourceHttpDiagnostic>,
    ) -> std::result::Result<u64, crate::commit::CommitError>
    where
        S: crate::commit::CommitControlPort,
    {
        crate::commit::finish_failed_run_with_diagnostic(
            self.store,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            self.owner,
            self.fence,
            now,
            status,
            Some(safe_code),
            self.policy.renewal_timeout,
            http_error,
            None,
        )
    }

    pub fn finish_failed(
        &mut self,
        now: DateTime<Utc>,
        status: crate::commit::TerminalStatus,
        safe_code: &'static str,
    ) -> std::result::Result<u64, crate::commit::CommitError>
    where
        S: crate::commit::CommitControlPort,
    {
        crate::commit::finish_failed_run(
            self.store,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            self.owner,
            self.fence,
            now,
            status,
            Some(safe_code),
            self.policy.renewal_timeout,
        )
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/lease/tests.rs"]
mod tests;
