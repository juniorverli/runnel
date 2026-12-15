//! Run leases: claiming a pipeline, renewing the lease under its fence,
//! and recording resolved secret versions on the active run.
use super::external::{known_destination, known_terminal_refs};
use super::object_revision::decode_pointer_for_write;
use super::{
    ActiveRun, CasResult, CommitControlPort, CommitError, CommitPointer, ConflictStage,
    CursorCheckpoint, MAX_CURSOR_STATE_BYTES, MAX_POINTER_BYTES, ManifestInputs, archive,
    check_pointer_object, manifest_inputs_complete, pointer_path, secret_versions_are_safe,
    valid_segment,
};
use crate::digest::canonical_sha256_hex;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::collections::BTreeMap;

/// Explicit deployment timing values. There is deliberately no `Default`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeasePolicy {
    pub ttl: std::time::Duration,
    pub renewal_timeout: std::time::Duration,
    pub tolerated_clock_skew: std::time::Duration,
    pub run_deadline: std::time::Duration,
    pub reserved_commit_tail: std::time::Duration,
}

impl LeasePolicy {
    pub fn new(
        ttl: std::time::Duration,
        renewal_timeout: std::time::Duration,
        tolerated_clock_skew: std::time::Duration,
        run_deadline: std::time::Duration,
        reserved_commit_tail: std::time::Duration,
    ) -> Result<Self, CommitError> {
        let policy = Self {
            ttl,
            renewal_timeout,
            tolerated_clock_skew,
            run_deadline,
            reserved_commit_tail,
        };
        policy.validate()?;
        Ok(policy)
    }

    pub fn validate(self) -> Result<(), CommitError> {
        if self.ttl.is_zero()
            || self.renewal_timeout.is_zero()
            || self.run_deadline.is_zero()
            || self.renewal_timeout > self.ttl / 3
            || self.tolerated_clock_skew >= self.ttl
            || self.reserved_commit_tail >= self.run_deadline
            || self.reserved_commit_tail < self.renewal_timeout
        {
            return Err(CommitError::InvalidLeasePolicy);
        }
        Ok(())
    }

    /// The latest lease deadline another instance may treat as expired at `now`: its clock
    /// may run up to `tolerated_clock_skew` ahead of the holder's, so a lease is taken over
    /// only that long after its deadline.
    pub fn expired_before(self, now: DateTime<Utc>) -> DateTime<Utc> {
        ChronoDuration::from_std(self.tolerated_clock_skew)
            .ok()
            .and_then(|skew| now.checked_sub_signed(skew))
            .unwrap_or(now)
    }

    pub fn renewal_due(
        self,
        lease_started: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<bool, CommitError> {
        self.validate()?;
        let threshold = lease_started
            .checked_add_signed(
                ChronoDuration::from_std(self.ttl / 3)
                    .map_err(|_| CommitError::InvalidLeasePolicy)?,
            )
            .ok_or(CommitError::InvalidLeasePolicy)?;
        Ok(now >= threshold)
    }

    /// `run_deadline - reserved_commit_tail`; `InvalidLeasePolicy` when it is not positive.
    pub fn work_budget(self) -> Result<std::time::Duration, CommitError> {
        self.run_deadline
            .checked_sub(self.reserved_commit_tail)
            .filter(|budget| !budget.is_zero())
            .ok_or(CommitError::InvalidLeasePolicy)
    }

    /// Initial deadline, bounded by the maximum lifetime of the attempt.
    pub fn lease_deadline(self, claimed_at: DateTime<Utc>) -> Result<DateTime<Utc>, CommitError> {
        self.bounded_deadline(claimed_at, claimed_at)
    }

    pub(crate) fn bounded_deadline(
        self,
        claimed_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<DateTime<Utc>, CommitError> {
        let lifetime = self
            .run_deadline
            .checked_add(self.tolerated_clock_skew)
            .ok_or(CommitError::InvalidLeasePolicy)?;
        let add = |instant: DateTime<Utc>, duration| {
            instant
                .checked_add_signed(
                    ChronoDuration::from_std(duration)
                        .map_err(|_| CommitError::InvalidLeasePolicy)?,
                )
                .ok_or(CommitError::InvalidLeasePolicy)
        };
        Ok(add(now, self.ttl)?.min(add(claimed_at, lifetime)?))
    }

    /// True when `ttl >= run_deadline`.
    pub fn covers_run_deadline(self) -> bool {
        self.ttl >= self.run_deadline
    }
}

/// Claim an idle pipeline pointer. Expired attempts are deliberately left
/// for terminal-outcome reconciliation before another logical run can claim it.
#[allow(clippy::too_many_arguments)]
pub fn claim_run_with_manifest_inputs(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    now: DateTime<Utc>,
    policy: LeasePolicy,
    timeout: std::time::Duration,
    manifest_inputs: ManifestInputs,
) -> Result<(u64, u64), CommitError> {
    let mut history = super::HistoryReadContext::new(timeout, None);
    claim_run_with_manifest_inputs_with_history(
        store,
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        now,
        policy,
        timeout,
        manifest_inputs,
        &mut history,
    )
    .map_err(super::history_read::compatibility_error)
}

/// Share one history deadline and cancellation signal with nested lookups.
#[allow(clippy::too_many_arguments)]
pub fn claim_run_with_manifest_inputs_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    now: DateTime<Utc>,
    policy: LeasePolicy,
    timeout: std::time::Duration,
    manifest_inputs: ManifestInputs,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<(u64, u64), CommitError> {
    claim_run_with_initial_secret_versions_with_history(
        store,
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        now,
        policy,
        timeout,
        manifest_inputs,
        &BTreeMap::new(),
        history,
    )
}

/// Claim and persist destination versions in the same pointer CAS.
#[allow(clippy::too_many_arguments)]
pub(crate) fn claim_run_with_initial_secret_versions_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    now: DateTime<Utc>,
    policy: LeasePolicy,
    timeout: std::time::Duration,
    manifest_inputs: ManifestInputs,
    initial_versions: &BTreeMap<String, String>,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<(u64, u64), CommitError> {
    claim_run_from_observed_with_history(
        store,
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        now,
        policy,
        timeout,
        manifest_inputs,
        initial_versions,
        None,
        history,
    )
}

/// [`claim_run_with_initial_secret_versions_with_history`] starting from the pointer an earlier
/// phase of the same run already read (`observed`), instead of reading it again. The claim proves
/// the run ID fresh on that pointer and writes with a compare-and-swap on its generation, so a
/// claim that lands proves the pointer did not change in between. A stale pointer loses the swap,
/// and the claim then starts over from a fresh read exactly as a claim without `observed` does.
#[allow(clippy::too_many_arguments)]
pub(crate) fn claim_run_from_observed_with_history(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    now: DateTime<Utc>,
    policy: LeasePolicy,
    timeout: std::time::Duration,
    manifest_inputs: ManifestInputs,
    initial_versions: &BTreeMap<String, String>,
    observed: Option<super::VersionedObject>,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<(u64, u64), CommitError> {
    let from_observed = observed.is_some();
    let claim = ClaimRequest {
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        now,
        policy,
        timeout,
        initial_versions,
        repair: None,
    };
    match claim_once(store, &claim, manifest_inputs.clone(), observed, history)? {
        Ok(claimed) => Ok(claimed),
        Err(StaleObservation) if from_observed => {
            claim_once(store, &claim, manifest_inputs, None, history)?
                .map_err(|StaleObservation| CommitError::ConcurrentModification)
        }
        Err(StaleObservation) => Err(CommitError::ConcurrentModification),
    }
}

/// What a claim needs besides its store, inputs and observed pointer.
pub(super) struct ClaimRequest<'a> {
    pub(super) pipeline_id: &'a str,
    pub(super) run_id: &'a str,
    pub(super) attempt_id: &'a str,
    pub(super) owner: &'a str,
    pub(super) now: DateTime<Utc>,
    pub(super) policy: LeasePolicy,
    pub(super) timeout: std::time::Duration,
    pub(super) initial_versions: &'a BTreeMap<String, String>,
    /// The repair this claim creates or continues, in the same swap that takes the lease.
    pub(super) repair: Option<&'a super::repair_commit::RepairClaimTarget<'a>>,
}

/// A claim from an observed pointer lost its swap to a writer that changed the pointer since.
pub(super) struct StaleObservation;

pub(super) fn claim_once(
    store: &mut impl CommitControlPort,
    claim: &ClaimRequest<'_>,
    manifest_inputs: ManifestInputs,
    observed: Option<super::VersionedObject>,
    history: &mut super::HistoryReadContext<'_>,
) -> Result<Result<(u64, u64), StaleObservation>, CommitError> {
    let ClaimRequest {
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        now,
        policy,
        timeout,
        initial_versions,
        repair,
    } = *claim;
    let from_observed = observed.is_some();
    history.check()?;
    policy.validate()?;
    validate_secret_versions(initial_versions)?;
    if !valid_segment(pipeline_id)
        || !valid_segment(run_id)
        || !valid_segment(attempt_id)
        || !valid_segment(owner)
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    known_destination(&manifest_inputs.destination_type)?;
    if !manifest_inputs_complete(&manifest_inputs) {
        return Err(CommitError::InvalidManifest);
    }
    let path = pointer_path(pipeline_id);
    // Layout-aware stores refuse retired pointers on a canonical miss, before any claim write.
    let observed = match observed {
        Some(object) => Some(object),
        None => history.complete(store.read(&path, history.timeout(timeout)?))?,
    };
    history.check()?;
    let (mut pointer, generation) = match observed {
        Some(value) => {
            check_pointer_object(&value)?;
            let pointer = decode_pointer_for_write(&value.bytes, store)?;
            known_terminal_refs(&pointer.terminal_outcomes)?;
            if let Some(reference) = super::find_run_terminal_outcome_with_history(
                store,
                pipeline_id,
                &pointer,
                run_id,
                timeout,
                history,
            )? && !super::recovery::retriable_after_expiry_with_history(
                store,
                pipeline_id,
                &pointer,
                run_id,
                &reference,
                timeout,
                history,
            )? {
                return Err(CommitError::RunAlreadyTerminal);
            }
            if let Some(active) = &pointer.active_run {
                // An earlier phase's pointer proves nothing about a lease now: read it again.
                if from_observed {
                    return Ok(Err(StaleObservation));
                }
                // A run that is not a repair meets a repair holding the lease: ask it to step aside
                // at its next window boundary. The request lies outside the pointer, so the
                // holder's commits are not disturbed, and failing to leave it changes nothing for
                // the caller, which is refused as before.
                if repair.is_none()
                    && !active.lease_expired(now)
                    && let Some(repair_id) = &active.repair_id
                {
                    let _ = super::write_yield_request(
                        store,
                        pipeline_id,
                        repair_id,
                        now,
                        history.timeout(timeout)?,
                    );
                }
                return Err(if active.lease_expired(now) {
                    CommitError::LeaseExpired
                } else {
                    CommitError::LeaseAlreadyHeld
                });
            }
            (pointer, Some(value.generation))
        }
        None => {
            if store.object_namespace().is_some() {
                return Err(CommitError::ManifestIntegrity);
            }
            (CommitPointer::empty(), None)
        }
    };
    pointer.fencing_epoch = pointer
        .fencing_epoch
        .checked_add(1)
        .ok_or(CommitError::InvalidPointer)?;
    let fence = pointer.fencing_epoch;
    let repair_id = repair
        .map(|target| target.apply(&mut pointer, run_id, now))
        .transpose()?;
    let cursor_boundaries = manifest_inputs
        .selected_stream_names
        .iter()
        .filter_map(|stream| {
            pointer
                .cursor_states
                .get(stream)
                .and_then(cursor_boundary_digest)
                .map(|digest| (stream.clone(), digest))
        })
        .collect();
    let active = ActiveRun {
        repair_id,
        source_schema_observations: Default::default(),
        run_id: run_id.to_owned(),
        attempt_id: attempt_id.to_owned(),
        owner: owner.to_owned(),
        fence,
        resolved_secret_versions: initial_versions.clone(),
        lease_deadline: policy.lease_deadline(now)?,
        created_at: Some(now),
        manifest_inputs,
        cursor_boundaries,
    };
    // The longest lease the writer of a later archive batch must wait out before it deletes
    // superseded run index objects (`run_index/auto.rs`).
    super::run_index::observe_lease_ttl(policy.ttl);
    pointer.active_run = Some(active);
    history.check()?;
    archive::archive_overflow_with_history(store, pipeline_id, &mut pointer, timeout, history)?;
    history.check()?;
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    match history.complete(store.compare_and_swap(
        &path,
        generation,
        bytes.clone(),
        history.timeout(timeout)?,
    )) {
        Ok(CasResult::Written { generation }) => Ok(Ok((generation, fence))),
        // The observed pointer was stale: the caller claims again from a fresh read.
        Ok(CasResult::Conflict) if from_observed => {
            super::conflict::note(pipeline_id, ConflictStage::Claim);
            Ok(Err(StaleObservation))
        }
        Ok(CasResult::Conflict) => {
            super::conflict::note(pipeline_id, ConflictStage::Claim);
            let current = history.complete(store.read(&path, history.timeout(timeout)?))?;
            Err(lost_claim_race(current.as_ref(), now, store)?)
        }
        Err(_) => {
            let current = history.complete(store.read(&path, history.timeout(timeout)?))?;
            if let Some(current) = &current
                && current.bytes == bytes
            {
                return Ok(Ok((current.generation, fence)));
            }
            if current.as_ref().map(|value| value.generation) != generation {
                super::conflict::note(pipeline_id, ConflictStage::Claim);
                if from_observed {
                    return Ok(Err(StaleObservation));
                }
                return Err(lost_claim_race(current.as_ref(), now, store)?);
            }
            match history.complete(store.compare_and_swap(
                &path,
                generation,
                bytes.clone(),
                history.timeout(timeout)?,
            )) {
                Ok(CasResult::Written { generation }) => Ok(Ok((generation, fence))),
                Ok(CasResult::Conflict) | Err(_) => {
                    let current = history.complete(store.read(&path, history.timeout(timeout)?))?;
                    if let Some(current) = current.filter(|value| value.bytes == bytes) {
                        Ok(Ok((current.generation, fence)))
                    } else {
                        super::conflict::note(pipeline_id, ConflictStage::Claim);
                        Err(CommitError::ConcurrentModification)
                    }
                }
            }
        }
    }
}

/// The answer to a claim whose pointer write lost to another writer, given the pointer that writer
/// left. A run that holds the pipeline refuses this claim as a second run, as a claim that found
/// the lease taken does. Without one, the conflict is a retry for the caller.
fn lost_claim_race(
    current: Option<&super::VersionedObject>,
    now: DateTime<Utc>,
    store: &mut impl CommitControlPort,
) -> Result<CommitError, CommitError> {
    let Some(object) = current else {
        return Ok(CommitError::ConcurrentModification);
    };
    let pointer = decode_pointer_for_write(&object.bytes, store)?;
    Ok(match &pointer.active_run {
        Some(active) if active.lease_expired(now) => CommitError::LeaseExpired,
        Some(_) => CommitError::LeaseAlreadyHeld,
        None => CommitError::ConcurrentModification,
    })
}

/// Expire the observed attempt so ordinary recovery can reconcile its outcome.
/// The generation precondition prevents fencing a replacement or a changed attempt.
pub fn fence_abandoned_run(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    expected_generation: u64,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let path = pointer_path(pipeline_id);
    let current = store
        .read(&path, timeout)?
        .ok_or(CommitError::FencedOwner)?;
    if current.generation != expected_generation {
        return Err(CommitError::ConcurrentModification);
    }
    check_pointer_object(&current)?;
    let mut pointer = decode_pointer_for_write(&current.bytes, store)?;
    let active = pointer
        .active_run
        .as_mut()
        .ok_or(CommitError::FencedOwner)?;
    // Keep the attempt identity and fence used by its staged objects and recovery.
    active.lease_deadline = active.created_at.ok_or(CommitError::InvalidPointer)?;
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    if bytes == current.bytes {
        return Ok(current.generation);
    }
    match store.compare_and_swap(&path, Some(expected_generation), bytes.clone(), timeout) {
        Ok(CasResult::Written { generation }) => Ok(generation),
        Ok(CasResult::Conflict) => Err(CommitError::ConcurrentModification),
        Err(error) => match store.read(&path, timeout)? {
            Some(observed) if observed.bytes == bytes => Ok(observed.generation),
            _ => Err(error),
        },
    }
}

/// Renew an active attempt under the observed pointer generation and fence.
#[allow(clippy::too_many_arguments)]
pub fn renew_run(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    expected_generation: u64,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    policy: LeasePolicy,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    policy.validate()?;
    let path = pointer_path(pipeline_id);
    let current = store
        .read(&path, timeout)?
        .ok_or(CommitError::FencedOwner)?;
    if current.generation != expected_generation || current.bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::ConcurrentModification);
    }
    let mut pointer = decode_pointer_for_write(&current.bytes, store)?;
    let active = pointer
        .active_run
        .as_mut()
        .ok_or(CommitError::FencedOwner)?;
    if active.owner != owner || active.fence != fence {
        return Err(CommitError::FencedOwner);
    }
    let created_at = active.created_at.ok_or(CommitError::FencedOwner)?;
    if active.lease_deadline <= created_at {
        return Err(CommitError::FencedOwner);
    }
    let deadline = policy.bounded_deadline(created_at, now)?;
    if active.lease_expired(now) || deadline <= now {
        return Err(CommitError::LeaseExpired);
    }
    let latest_safe_start = active
        .lease_deadline
        .checked_sub_signed(
            ChronoDuration::from_std(policy.ttl - policy.ttl / 3)
                .map_err(|_| CommitError::InvalidLeasePolicy)?,
        )
        .ok_or(CommitError::InvalidLeasePolicy)?;
    if now < latest_safe_start {
        return Err(CommitError::RenewalTooEarly);
    }
    if deadline == active.lease_deadline {
        return Ok(expected_generation);
    }
    active.lease_deadline = deadline;
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    match store.compare_and_swap(&path, Some(expected_generation), bytes.clone(), timeout) {
        Ok(CasResult::Written { generation }) => Ok(generation),
        Ok(CasResult::Conflict) => Err(CommitError::ConcurrentModification),
        Err(_) => {
            let current = store
                .read(&path, timeout)?
                .ok_or(CommitError::StoreFailure)?;
            if current.bytes == bytes {
                return Ok(current.generation);
            }
            if current.generation != expected_generation {
                return Err(CommitError::ConcurrentModification);
            }
            match store.compare_and_swap(&path, Some(expected_generation), bytes.clone(), timeout) {
                Ok(CasResult::Written { generation }) => Ok(generation),
                Ok(CasResult::Conflict) | Err(_) => {
                    let current = store
                        .read(&path, timeout)?
                        .ok_or(CommitError::StoreFailure)?;
                    if current.bytes == bytes {
                        Ok(current.generation)
                    } else {
                        Err(CommitError::ConcurrentModification)
                    }
                }
            }
        }
    }
}

/// Record only resolved secret version identifiers in the active
/// pointer before any source request can begin.
#[allow(clippy::too_many_arguments)]
pub fn record_secret_versions(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    expected_generation: u64,
    owner: &str,
    fence: u64,
    now: DateTime<Utc>,
    versions: &BTreeMap<String, String>,
    timeout: std::time::Duration,
) -> Result<u64, CommitError> {
    if !valid_segment(pipeline_id) || !valid_segment(owner) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    validate_secret_versions(versions)?;
    let path = pointer_path(pipeline_id);
    let current = store
        .read(&path, timeout)?
        .ok_or(CommitError::FencedOwner)?;
    if current.generation != expected_generation || current.bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::ConcurrentModification);
    }
    let mut pointer = decode_pointer_for_write(&current.bytes, store)?;
    let active = pointer
        .active_run
        .as_mut()
        .ok_or(CommitError::FencedOwner)?;
    if active.owner != owner || active.fence != fence {
        return Err(CommitError::FencedOwner);
    }
    if active.lease_expired(now) {
        return Err(CommitError::LeaseExpired);
    }
    active.resolved_secret_versions = versions.clone();
    let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
    if bytes.len() > MAX_POINTER_BYTES {
        return Err(CommitError::PointerTooLarge);
    }
    match store.compare_and_swap(&path, Some(expected_generation), bytes.clone(), timeout) {
        Ok(CasResult::Written { generation }) => Ok(generation),
        Ok(CasResult::Conflict) => Err(CommitError::ConcurrentModification),
        Err(_) => {
            let latest = store
                .read(&path, timeout)?
                .ok_or(CommitError::StoreFailure)?;
            if latest.bytes == bytes {
                return Ok(latest.generation);
            }
            if latest.generation != expected_generation {
                return Err(CommitError::ConcurrentModification);
            }
            match store.compare_and_swap(&path, Some(expected_generation), bytes.clone(), timeout) {
                Ok(CasResult::Written { generation }) => Ok(generation),
                Ok(CasResult::Conflict) | Err(_) => {
                    let latest = store
                        .read(&path, timeout)?
                        .ok_or(CommitError::StoreFailure)?;
                    if latest.bytes == bytes {
                        Ok(latest.generation)
                    } else {
                        Err(CommitError::ConcurrentModification)
                    }
                }
            }
        }
    }
}

pub(crate) fn cursor_boundary_digest(checkpoint: &CursorCheckpoint) -> Option<String> {
    let value = serde_json::to_value(checkpoint).ok()?;
    canonical_sha256_hex(&value).ok()
}

fn validate_secret_versions(versions: &BTreeMap<String, String>) -> Result<(), CommitError> {
    if !secret_versions_are_safe(versions) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let encoded = serde_json::to_vec(versions).map_err(|_| CommitError::InvalidPointer)?;
    if encoded.len() > MAX_CURSOR_STATE_BYTES {
        return Err(CommitError::CursorStateTooLarge);
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/commit/lease/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/commit/lease/pinned_claim.rs"]
mod pinned_claim;

#[cfg(test)]
#[path = "../../tests/unit/commit/lease/policy_methods.rs"]
mod policy_methods;

#[cfg(test)]
#[path = "../../tests/unit/commit/lease/golden_digests.rs"]
mod golden_digests;
