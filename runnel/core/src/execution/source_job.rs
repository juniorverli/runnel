//! Versioned, bounded control records for resumable asynchronous source jobs.
use super::{
    CancellationPort, Clock, ExecutionError, LeaseSupervisor, MAX_SOURCE_JOB_RECORD_BYTES,
};
use crate::digest::{canonical_sha256_hex, is_lowercase_sha256_hex};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::time::Duration;

const RECORD_VERSION: u8 = 2;
const MAX_FAILED_JOB_RETRIES: u8 = 3;

fn attempt_identity(
    identity: &SourceJobIdentity,
    retry: u8,
) -> Result<SourceJobIdentity, ExecutionError> {
    let mut next = identity.clone();
    if retry != 0 {
        next.request_digest = canonical_sha256_hex(&(identity.request_digest.as_str(), retry))
            .map_err(|_| ExecutionError::SourceJobControl)?;
    }
    Ok(next)
}

/// Whether a logical job already has durable work under its original identity.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum AsyncJobPreflight {
    Absent,
    Existing,
    Skipped,
    Creating,
    Failed,
}

/// Consult durable outcomes before auxiliary authenticators can perform HTTP.
/// The lifecycle still re-reads and CASes the record after authentication: this
/// preflight neither claims fresh work nor weakens ambiguous-creation fencing.
pub(super) fn async_job_preflight<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &C,
    cancellation: Option<&dyn CancellationPort>,
    identity: &SourceJobIdentity,
    deadline: Duration,
) -> Result<AsyncJobPreflight, ExecutionError> {
    let started = clock.elapsed();
    for retry in 0..=MAX_FAILED_JOB_RETRIES {
        let identity = attempt_identity(identity, retry)?;
        let key = identity.control_key()?;
        if cancellation.is_some_and(CancellationPort::is_cancelled) {
            return Err(ExecutionError::Cancelled);
        }
        control.before_effect(clock.now())?;
        let timeout = deadline
            .checked_sub(clock.elapsed().saturating_sub(started))
            .filter(|timeout| !timeout.is_zero())
            .ok_or(ExecutionError::Deadline)?;
        let timeout = control.bound_timeout(clock.now(), timeout)?;
        let Some((_, bytes)) = control.read_source_job_record(&key, clock.now(), timeout)? else {
            return Ok(if retry == 0 {
                AsyncJobPreflight::Absent
            } else {
                AsyncJobPreflight::Existing
            });
        };
        let record = SourceJobRecord::decode_for_resume(&bytes, clock.now())?;
        if record.identity != identity {
            return Err(ExecutionError::SourceJobControl);
        }
        match record.status {
            SourceJobStatus::Skipped => return Ok(AsyncJobPreflight::Skipped),
            SourceJobStatus::Creating => return Ok(AsyncJobPreflight::Creating),
            SourceJobStatus::Failed if retry < MAX_FAILED_JOB_RETRIES => continue,
            SourceJobStatus::Failed | SourceJobStatus::Expired => {
                return Ok(AsyncJobPreflight::Failed);
            }
            _ => return Ok(AsyncJobPreflight::Existing),
        }
    }
    unreachable!("the last failed attempt returns above")
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AsyncJobLocator {
    version: u8,
    kind: String,
    identity: SourceJobIdentity,
}

/// A separate, credential-independent address for the affected creation auth.
/// Existing source-job record keys and bytes are never rewritten.
pub(super) fn async_job_locator_key(
    identity: &SourceJobIdentity,
    normalized_creation_digest: &str,
    credential_secrets: &std::collections::BTreeMap<String, String>,
) -> Result<String, ExecutionError> {
    identity.control_key()?;
    if !is_lowercase_sha256_hex(normalized_creation_digest) {
        return Err(ExecutionError::SourceJobControl);
    }
    let shape = serde_json::json!({
        "kind":"async_job_identity_v1", "run_id":identity.run_id,
        "stream_key":identity.stream_key, "partition_key":identity.partition_key,
        "creation_shape":normalized_creation_digest, "credential_secrets":credential_secrets,
    });
    canonical_sha256_hex(&shape).map_err(|_| ExecutionError::SourceJobControl)
}

fn locator_timeout<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &C,
    cancellation: Option<&dyn CancellationPort>,
    deadline: Duration,
) -> Result<Duration, ExecutionError> {
    if cancellation.is_some_and(CancellationPort::is_cancelled) {
        return Err(ExecutionError::Cancelled);
    }
    control.before_effect(clock.now())?;
    let timeout = deadline
        .checked_sub(clock.elapsed())
        .filter(|timeout| !timeout.is_zero())
        .ok_or(ExecutionError::Deadline)?;
    control.bound_timeout(clock.now(), timeout)
}

pub(super) fn read_async_job_locator<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &C,
    cancellation: Option<&dyn CancellationPort>,
    key: &str,
    namespace: &SourceJobIdentity,
    timeout: Duration,
) -> Result<Option<SourceJobIdentity>, ExecutionError> {
    let deadline = clock.elapsed().saturating_add(timeout);
    if !is_lowercase_sha256_hex(key) {
        return Err(ExecutionError::SourceJobControl);
    }
    let timeout = locator_timeout(control, clock, cancellation, deadline)?;
    let Some((_, bytes)) = control.read_source_job_record(key, clock.now(), timeout)? else {
        return Ok(None);
    };
    if bytes.len() > MAX_SOURCE_JOB_RECORD_BYTES {
        return Err(ExecutionError::SourceJobControl);
    }
    let locator: AsyncJobLocator =
        serde_json::from_slice(&bytes).map_err(|_| ExecutionError::SourceJobControl)?;
    locator.identity.control_key()?;
    if locator.version != 1
        || locator.kind != "async_job_identity_v1"
        || locator.identity.run_id != namespace.run_id
        || locator.identity.stream_key != namespace.stream_key
        || locator.identity.partition_key != namespace.partition_key
    {
        return Err(ExecutionError::SourceJobControl);
    }
    Ok(Some(locator.identity))
}

/// Create the binding once, before any source creation. An ambiguous write is
/// never retried here: a locator whose base job is absent remains guarded.
pub(super) fn record_async_job_locator<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &C,
    cancellation: Option<&dyn CancellationPort>,
    key: &str,
    identity: &SourceJobIdentity,
    timeout: Duration,
) -> Result<(), ExecutionError> {
    let deadline = clock.elapsed().saturating_add(timeout);
    identity.control_key()?;
    if !is_lowercase_sha256_hex(key) {
        return Err(ExecutionError::SourceJobControl);
    }
    let bytes = serde_json::to_vec(&AsyncJobLocator {
        version: 1,
        kind: "async_job_identity_v1".into(),
        identity: identity.clone(),
    })
    .map_err(|_| ExecutionError::SourceJobControl)?;
    if bytes.len() > MAX_SOURCE_JOB_RECORD_BYTES {
        return Err(ExecutionError::SourceJobControl);
    }
    let timeout = locator_timeout(control, clock, cancellation, deadline)?;
    control.compare_and_swap_source_job_record(key, None, bytes, clock.now(), timeout)?;
    Ok(())
}

/// Stable identity for one export request in one configured connection.
/// The control-store adapter adds the connection namespace separately.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceJobIdentity {
    /// The fenced logical run ID: retries share records, later runs do not.
    pub run_id: String,
    pub stream_key: String,
    pub partition_key: String,
    pub request_digest: String,
}

impl SourceJobIdentity {
    /// Derive a control-store-safe key without exposing request contents.
    pub fn control_key(&self) -> Result<String, ExecutionError> {
        if self.run_id.is_empty()
            || self.run_id.len() > 256
            || self.run_id.chars().any(char::is_control)
            || self.stream_key.is_empty()
            || self.partition_key.is_empty()
            || !is_lowercase_sha256_hex(&self.request_digest)
        {
            return Err(ExecutionError::SourceJobControl);
        }
        canonical_sha256_hex(self).map_err(|_| ExecutionError::SourceJobControl)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceJobStatus {
    Creating,
    Running,
    Completed,
    Failed,
    Expired,
    Skipped,
}

/// One provider status response. A download target is required only for the
/// completed state and is persisted before download so recovery can retry a
/// lost download without creating another provider job.
pub struct AsyncPollResult {
    pub status: String,
    pub download_target: Option<String>,
}

/// Execute one durable asynchronous export through caller-supplied HTTP
/// operations. The create intent is stored before `create` is called; an
/// ambiguous create therefore fails closed on a later attempt instead of
/// silently creating a second provider job.
#[allow(clippy::too_many_arguments)]
pub fn execute_async_job<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &mut C,
    cancellation: Option<&dyn CancellationPort>,
    identity: SourceJobIdentity,
    statuses: &AsyncJobStatusMap,
    deadline: Duration,
    poll_interval: Duration,
    max_polls: usize,
    max_download_bytes: usize,
    mut create: impl FnMut(Duration) -> Result<String, ExecutionError>,
    mut poll: impl FnMut(&str, Duration) -> Result<AsyncPollResult, ExecutionError>,
    mut download: impl FnMut(&str, usize, Duration) -> Result<Vec<u8>, ExecutionError>,
) -> Result<Option<Vec<u8>>, ExecutionError> {
    execute_async_job_with_context(
        control,
        clock,
        cancellation,
        identity,
        statuses,
        deadline,
        deadline,
        Duration::ZERO,
        poll_interval,
        max_polls,
        max_download_bytes,
        false,
        |_, _, timeout| create(timeout),
        |_, _, job_id, timeout| poll(job_id, timeout),
        |_, _, _, target, max_bytes, timeout| download(target, max_bytes, timeout),
        |_, _, _, _| Ok(()),
    )
}

/// Execute an asynchronous export while giving each HTTP callback access to
/// the same lease and monotonic clock used by the durable lifecycle.
#[allow(clippy::too_many_arguments)]
pub(super) fn execute_async_job_with_context<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &mut C,
    cancellation: Option<&dyn CancellationPort>,
    identity: SourceJobIdentity,
    statuses: &AsyncJobStatusMap,
    deadline: Duration,
    run_deadline: Duration,
    failed_retry_wait: Duration,
    poll_interval: Duration,
    max_polls: usize,
    max_download_bytes: usize,
    target_is_id: bool,
    mut create: impl FnMut(&mut dyn LeaseSupervisor, &mut C, Duration) -> Result<String, ExecutionError>,
    mut poll: impl FnMut(
        &mut dyn LeaseSupervisor,
        &mut C,
        &str,
        Duration,
    ) -> Result<AsyncPollResult, ExecutionError>,
    mut download: impl FnMut(
        &mut dyn LeaseSupervisor,
        &mut C,
        &str,
        &str,
        usize,
        Duration,
    ) -> Result<Vec<u8>, ExecutionError>,
    mut abort: impl FnMut(
        &mut dyn LeaseSupervisor,
        &mut C,
        &str,
        Duration,
    ) -> Result<(), ExecutionError>,
) -> Result<Option<Vec<u8>>, ExecutionError> {
    let started = clock.elapsed();
    for retry in 0..=MAX_FAILED_JOB_RETRIES {
        let attempt_identity = attempt_identity(&identity, retry)?;
        let elapsed = clock.elapsed().saturating_sub(started);
        let run_left = run_deadline
            .checked_sub(elapsed)
            .filter(|duration| !duration.is_zero())
            .ok_or(ExecutionError::Deadline)?;
        let attempt_deadline = deadline.min(run_left);
        let result = execute_async_job_attempt(
            control,
            clock,
            cancellation,
            attempt_identity.clone(),
            statuses,
            attempt_deadline,
            run_left,
            poll_interval,
            max_polls,
            max_download_bytes,
            target_is_id,
            |control, clock, timeout| create(control, clock, timeout),
            |control, clock, job_id, timeout| poll(control, clock, job_id, timeout),
            |control, clock, job_id, target, max_bytes, timeout| {
                download(control, clock, job_id, target, max_bytes, timeout)
            },
            |control, clock, job_id, timeout| abort(control, clock, job_id, timeout),
        );
        if !matches!(&result, Err(ExecutionError::Response)) {
            return result;
        }
        let key = attempt_identity.control_key()?;
        if cancellation.is_some_and(CancellationPort::is_cancelled) {
            return Err(ExecutionError::Cancelled);
        }
        control.before_effect(clock.now())?;
        let elapsed = clock.elapsed().saturating_sub(started);
        let read_timeout = run_deadline
            .checked_sub(elapsed)
            .filter(|duration| !duration.is_zero())
            .ok_or(ExecutionError::Deadline)?;
        let read_timeout = control.bound_timeout(clock.now(), read_timeout)?;
        let Some((_, bytes)) = control.read_source_job_record(&key, clock.now(), read_timeout)?
        else {
            return result;
        };
        let record = SourceJobRecord::decode(&bytes)?;
        if record.identity != attempt_identity || record.status != SourceJobStatus::Failed {
            return result;
        }
        if retry == MAX_FAILED_JOB_RETRIES {
            return result;
        }
        if !failed_retry_wait.is_zero() {
            let failed_at = record.failed_at.unwrap_or_else(|| clock.now());
            let retry_at = failed_at
                .checked_add_signed(
                    chrono::Duration::from_std(failed_retry_wait)
                        .map_err(|_| ExecutionError::Deadline)?,
                )
                .ok_or(ExecutionError::Deadline)?;
            let wait = retry_at
                .signed_duration_since(clock.now())
                .to_std()
                .unwrap_or(Duration::ZERO);
            if wait.is_zero() {
                continue;
            }
            sleep_until_job_timeout(control, clock, cancellation, wait, &|elapsed| {
                run_deadline
                    .checked_sub(elapsed.saturating_sub(started))
                    .filter(|duration| !duration.is_zero())
                    .ok_or(ExecutionError::Deadline)
            })?;
        }
    }
    Err(ExecutionError::Budget)
}

#[allow(clippy::too_many_arguments)]
fn execute_async_job_attempt<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &mut C,
    cancellation: Option<&dyn CancellationPort>,
    identity: SourceJobIdentity,
    statuses: &AsyncJobStatusMap,
    deadline: Duration,
    run_deadline: Duration,
    poll_interval: Duration,
    max_polls: usize,
    max_download_bytes: usize,
    target_is_id: bool,
    mut create: impl FnMut(&mut dyn LeaseSupervisor, &mut C, Duration) -> Result<String, ExecutionError>,
    mut poll: impl FnMut(
        &mut dyn LeaseSupervisor,
        &mut C,
        &str,
        Duration,
    ) -> Result<AsyncPollResult, ExecutionError>,
    mut download: impl FnMut(
        &mut dyn LeaseSupervisor,
        &mut C,
        &str,
        &str,
        usize,
        Duration,
    ) -> Result<Vec<u8>, ExecutionError>,
    mut abort: impl FnMut(
        &mut dyn LeaseSupervisor,
        &mut C,
        &str,
        Duration,
    ) -> Result<(), ExecutionError>,
) -> Result<Option<Vec<u8>>, ExecutionError> {
    if deadline.is_zero()
        || run_deadline.is_zero()
        || poll_interval.is_zero()
        || max_polls == 0
        || max_download_bytes == 0
    {
        return Err(ExecutionError::Configuration);
    }
    let started = clock.elapsed();
    let active_job_deadline = Cell::new(deadline);
    let remaining = |elapsed: Duration| {
        active_job_deadline
            .get()
            .checked_sub(elapsed.saturating_sub(started))
            .filter(|duration| !duration.is_zero())
            .ok_or(ExecutionError::Deadline)
    };
    let run_remaining = |elapsed: Duration| {
        run_deadline
            .checked_sub(elapsed.saturating_sub(started))
            .filter(|duration| !duration.is_zero())
            .ok_or(ExecutionError::Deadline)
    };
    let check_cancelled = || {
        if cancellation.is_some_and(CancellationPort::is_cancelled) {
            Err(ExecutionError::Cancelled)
        } else {
            Ok(())
        }
    };
    let key = identity.control_key()?;
    check_cancelled()?;
    let timeout = remaining(clock.elapsed())?;
    control.before_effect(clock.now())?;
    let timeout = control.bound_timeout(clock.now(), timeout)?;
    let existing = control.read_source_job_record(&key, clock.now(), timeout)?;
    let (mut record, mut generation) = match existing {
        Some((generation, bytes)) => {
            let record = SourceJobRecord::decode_for_resume(&bytes, clock.now())?;
            if record.identity != identity {
                return Err(ExecutionError::SourceJobControl);
            }
            match record.status {
                SourceJobStatus::Running => (record, Some(generation)),
                SourceJobStatus::Skipped => return Ok(None),
                SourceJobStatus::Completed => (record, Some(generation)),
                SourceJobStatus::Failed | SourceJobStatus::Expired => {
                    Err(ExecutionError::Response)?
                }
                SourceJobStatus::Creating => return Err(ExecutionError::SourceJobControl),
            }
        }
        None => {
            let expires_at = clock
                .now()
                .checked_add_signed(
                    chrono::Duration::from_std(remaining(clock.elapsed())?)
                        .map_err(|_| ExecutionError::Deadline)?,
                )
                .ok_or(ExecutionError::Deadline)?;
            let record = SourceJobRecord::new(identity, clock.now(), expires_at)?;
            let bytes = record.encode()?;
            check_cancelled()?;
            control.before_effect(clock.now())?;
            let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
            let generation = control.compare_and_swap_source_job_record(
                &key,
                None,
                bytes,
                clock.now(),
                timeout,
            )?;
            (record, Some(generation))
        }
    };
    if record.status == SourceJobStatus::Running {
        let record_remaining = record
            .expires_at
            .signed_duration_since(clock.now())
            .to_std()
            .map_err(|_| ExecutionError::Deadline)?;
        active_job_deadline.set(active_job_deadline.get().min(record_remaining));
    }

    if record.status == SourceJobStatus::Creating {
        check_cancelled()?;
        control.before_effect(clock.now())?;
        let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
        let provider_job_id = match create(control, clock, timeout) {
            Ok(id) => id,
            Err(ExecutionError::AsyncJobIgnored) => {
                persist_ignored(
                    control,
                    clock,
                    cancellation,
                    &key,
                    generation,
                    &mut record,
                    &remaining,
                )?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        record.mark_running(provider_job_id)?;
        check_cancelled()?;
        control.before_effect(clock.now())?;
        let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
        generation = Some(control.compare_and_swap_source_job_record(
            &key,
            generation,
            record.encode()?,
            clock.now(),
            timeout,
        )?);
    }

    let provider_job_id = record
        .provider_job_id
        .clone()
        .ok_or(ExecutionError::SourceJobControl)?;
    if record.status == SourceJobStatus::Completed {
        let target = record
            .download_target
            .as_deref()
            .ok_or(ExecutionError::SourceJobControl)?
            .to_owned();
        check_download_target(&target, target_is_id)?;
        check_cancelled()?;
        control.before_effect(clock.now())?;
        let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
        let bytes = match download(
            control,
            clock,
            provider_job_id.as_str(),
            &target,
            max_download_bytes,
            timeout,
        ) {
            Ok(bytes) => bytes,
            Err(ExecutionError::AsyncJobIgnored) => {
                persist_ignored(
                    control,
                    clock,
                    cancellation,
                    &key,
                    generation,
                    &mut record,
                    &remaining,
                )?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if bytes.len() > max_download_bytes {
            return Err(ExecutionError::Budget);
        }
        return Ok(Some(bytes));
    }
    for _ in 0..max_polls {
        check_cancelled()?;
        control.before_effect(clock.now())?;
        let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
        let result = match poll(control, clock, &provider_job_id, timeout) {
            Ok(result) => result,
            Err(ExecutionError::AsyncJobIgnored) => {
                persist_ignored(
                    control,
                    clock,
                    cancellation,
                    &key,
                    generation,
                    &mut record,
                    &remaining,
                )?;
                return Ok(None);
            }
            Err(error)
                if error.is_deadline_stop(started.saturating_add(active_job_deadline.get()))
                    && active_job_deadline.get() < run_deadline =>
            {
                local_timeout_and_abort(
                    control,
                    clock,
                    cancellation,
                    &key,
                    generation,
                    &mut record,
                    &provider_job_id,
                    &run_remaining,
                    &mut abort,
                )?;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        match statuses.classify(&result.status)? {
            SourceJobStatus::Running => {
                let time_left = remaining(clock.elapsed())?;
                // Do not consume the whole run budget in a partial wait. The
                // next poll must still have time for its bounded HTTP effect.
                if poll_interval >= time_left {
                    if time_left < run_remaining(clock.elapsed())? {
                        sleep_until_job_timeout(
                            control,
                            clock,
                            cancellation,
                            time_left,
                            &run_remaining,
                        )?;
                        local_timeout_and_abort(
                            control,
                            clock,
                            cancellation,
                            &key,
                            generation,
                            &mut record,
                            &provider_job_id,
                            &run_remaining,
                            &mut abort,
                        )?;
                        return Err(ExecutionError::Deadline);
                    }
                    return Err(ExecutionError::Deadline);
                }
                let wake_at = clock.elapsed().saturating_add(poll_interval);
                while clock.elapsed() < wake_at {
                    check_cancelled()?;
                    control.before_effect(clock.now())?;
                    let wait_left = wake_at.saturating_sub(clock.elapsed());
                    if wait_left >= remaining(clock.elapsed())? {
                        let time_left = remaining(clock.elapsed())?;
                        if time_left < run_remaining(clock.elapsed())? {
                            sleep_until_job_timeout(
                                control,
                                clock,
                                cancellation,
                                time_left,
                                &run_remaining,
                            )?;
                            local_timeout_and_abort(
                                control,
                                clock,
                                cancellation,
                                &key,
                                generation,
                                &mut record,
                                &provider_job_id,
                                &run_remaining,
                                &mut abort,
                            )?;
                            return Err(ExecutionError::Deadline);
                        }
                        return Err(ExecutionError::Deadline);
                    }
                    let timeout = control.bound_timeout(clock.now(), Duration::from_millis(100))?;
                    let slice = timeout.min(wait_left);
                    if slice.is_zero() {
                        return Err(ExecutionError::Deadline);
                    }
                    clock.sleep(slice);
                }
            }
            SourceJobStatus::Completed => {
                let target = result
                    .download_target
                    .as_deref()
                    .filter(|target| !target.is_empty() && target.len() <= 16_384)
                    .ok_or(ExecutionError::Response)?;
                check_download_target(target, target_is_id)?;
                record.mark_completed(target.to_owned())?;
                check_cancelled()?;
                control.before_effect(clock.now())?;
                let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
                generation = Some(control.compare_and_swap_source_job_record(
                    &key,
                    generation,
                    record.encode()?,
                    clock.now(),
                    timeout,
                )?);
                check_cancelled()?;
                control.before_effect(clock.now())?;
                let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
                let bytes = match download(
                    control,
                    clock,
                    provider_job_id.as_str(),
                    target,
                    max_download_bytes,
                    timeout,
                ) {
                    Ok(bytes) => bytes,
                    Err(ExecutionError::AsyncJobIgnored) => {
                        persist_ignored(
                            control,
                            clock,
                            cancellation,
                            &key,
                            generation,
                            &mut record,
                            &remaining,
                        )?;
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                if bytes.len() > max_download_bytes {
                    return Err(ExecutionError::Budget);
                }
                return Ok(Some(bytes));
            }
            SourceJobStatus::Skipped => {
                record.mark_terminal(SourceJobStatus::Skipped, clock.now())?;
                check_cancelled()?;
                control.before_effect(clock.now())?;
                let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
                control.compare_and_swap_source_job_record(
                    &key,
                    generation,
                    record.encode()?,
                    clock.now(),
                    timeout,
                )?;
                return Ok(None);
            }
            terminal @ (SourceJobStatus::Failed | SourceJobStatus::Expired) => {
                record.mark_terminal(terminal, clock.now())?;
                check_cancelled()?;
                control.before_effect(clock.now())?;
                let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
                control.compare_and_swap_source_job_record(
                    &key,
                    generation,
                    record.encode()?,
                    clock.now(),
                    timeout,
                )?;
                if terminal == SourceJobStatus::Expired
                    && let Ok(timeout) = run_remaining(clock.elapsed())
                    && let Ok(timeout) = control.bound_timeout(clock.now(), timeout)
                {
                    // Aborting a provider-side expired job is best effort in
                    // the CDK as well. Persist terminal state first so a
                    // failed cleanup never causes this job to be polled again.
                    let _ = abort(control, clock, &provider_job_id, timeout);
                }
                return Err(ExecutionError::Response);
            }
            SourceJobStatus::Creating => return Err(ExecutionError::SourceJobControl),
        }
    }
    Err(ExecutionError::Budget)
}

/// A download target is a URL the provider names, or, when the download requester builds its own
/// URL, an id that must stay one path segment of unreserved characters.
fn check_download_target(target: &str, is_id: bool) -> Result<(), ExecutionError> {
    let valid = if is_id {
        !target.is_empty()
            && target.len() <= 256
            && target.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'-')
            })
            && !target.bytes().all(|byte| byte == b'.')
    } else {
        super::safe_url(target).is_ok()
    };
    if valid {
        Ok(())
    } else {
        Err(ExecutionError::Response)
    }
}

/// An explicit manifest IGNORE is known to mean no data. Persist that result
/// before acknowledging success; all ambiguous HTTP outcomes keep their state.
#[allow(clippy::too_many_arguments)]
fn persist_ignored<C: Clock + ?Sized>(
    control: &mut dyn LeaseSupervisor,
    clock: &C,
    cancellation: Option<&dyn CancellationPort>,
    key: &str,
    generation: Option<u64>,
    record: &mut SourceJobRecord,
    remaining: &impl Fn(Duration) -> Result<Duration, ExecutionError>,
) -> Result<(), ExecutionError> {
    if cancellation.is_some_and(CancellationPort::is_cancelled) {
        return Err(ExecutionError::Cancelled);
    }
    record.mark_ignored()?;
    control.before_effect(clock.now())?;
    let timeout = control.bound_timeout(clock.now(), remaining(clock.elapsed())?)?;
    control.compare_and_swap_source_job_record(
        key,
        generation,
        record.encode()?,
        clock.now(),
        timeout,
    )?;
    Ok(())
}

fn sleep_until_job_timeout<C, R>(
    control: &mut dyn LeaseSupervisor,
    clock: &mut C,
    cancellation: Option<&dyn CancellationPort>,
    duration: Duration,
    run_remaining: &R,
) -> Result<(), ExecutionError>
where
    C: Clock + ?Sized,
    R: Fn(Duration) -> Result<Duration, ExecutionError>,
{
    let wake_at = clock.elapsed().saturating_add(duration);
    while clock.elapsed() < wake_at {
        if cancellation.is_some_and(CancellationPort::is_cancelled) {
            return Err(ExecutionError::Cancelled);
        }
        control.before_effect(clock.now())?;
        let wait_left = wake_at.saturating_sub(clock.elapsed());
        let run_left = run_remaining(clock.elapsed())?;
        if wait_left >= run_left {
            return Err(ExecutionError::Deadline);
        }
        let timeout =
            control.bound_timeout(clock.now(), wait_left.min(Duration::from_millis(100)))?;
        let slice = timeout.min(wait_left);
        if slice.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        clock.sleep(slice);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn local_timeout_and_abort<C, R, A>(
    control: &mut dyn LeaseSupervisor,
    clock: &mut C,
    cancellation: Option<&dyn CancellationPort>,
    key: &str,
    generation: Option<u64>,
    record: &mut SourceJobRecord,
    provider_job_id: &str,
    run_remaining: &R,
    abort: &mut A,
) -> Result<(), ExecutionError>
where
    C: Clock + ?Sized,
    R: Fn(Duration) -> Result<Duration, ExecutionError>,
    A: FnMut(&mut dyn LeaseSupervisor, &mut C, &str, Duration) -> Result<(), ExecutionError>,
{
    if cancellation.is_some_and(CancellationPort::is_cancelled) {
        return Err(ExecutionError::Cancelled);
    }
    record.mark_terminal(SourceJobStatus::Expired, clock.now())?;
    control.before_effect(clock.now())?;
    let timeout = control.bound_timeout(clock.now(), run_remaining(clock.elapsed())?)?;
    control.compare_and_swap_source_job_record(
        key,
        generation,
        record.encode()?,
        clock.now(),
        timeout,
    )?;
    if let Ok(timeout) = run_remaining(clock.elapsed())
        && let Ok(timeout) = control.bound_timeout(clock.now(), timeout)
    {
        // Terminal state is durable before best-effort cancellation. A failed
        // abort cannot make a later attempt poll a provider job past timeout.
        let _ = abort(control, clock, provider_job_id, timeout);
    }
    Ok(())
}

/// Provider-specific status strings mapped to the stable async-job lifecycle.
/// The manifest compiler builds this before execution and rejects ambiguous
/// status declarations rather than guessing during polling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AsyncJobStatusMap {
    running: std::collections::BTreeSet<String>,
    completed: std::collections::BTreeSet<String>,
    failed: std::collections::BTreeSet<String>,
    timeout: std::collections::BTreeSet<String>,
    skipped: std::collections::BTreeSet<String>,
}

impl AsyncJobStatusMap {
    pub fn compile(value: &serde_json::Value) -> Result<Self, ExecutionError> {
        let object = value.as_object().ok_or(ExecutionError::Configuration)?;
        if object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "type" | "running" | "completed" | "failed" | "timeout" | "skipped"
            )
            // The schema's `status_mapping` takes only this one component, so the CDK reads it
            // without a `type` (the real manifests omit it).
        }) || !matches!(
            value.get("type").and_then(serde_json::Value::as_str),
            None | Some("AsyncJobStatusMap")
        ) {
            return Err(ExecutionError::Configuration);
        }
        fn statuses(
            value: &serde_json::Value,
            key: &str,
            required: bool,
        ) -> Result<std::collections::BTreeSet<String>, ExecutionError> {
            let Some(value) = value.get(key) else {
                return if required {
                    Err(ExecutionError::Configuration)
                } else {
                    Ok(Default::default())
                };
            };
            let values = value.as_array().ok_or(ExecutionError::Configuration)?;
            // An empty list is a status the provider never reports (one provider maps only
            // `completed`), as the CDK reads it.
            let mut statuses = std::collections::BTreeSet::new();
            for value in values {
                let status = value
                    .as_str()
                    .filter(|status| {
                        !status.is_empty()
                            && status.len() <= 256
                            && !status.chars().any(char::is_control)
                    })
                    .ok_or(ExecutionError::Configuration)?;
                if !statuses.insert(status.to_ascii_uppercase()) {
                    return Err(ExecutionError::Configuration);
                }
            }
            Ok(statuses)
        }
        let mapping = Self {
            running: statuses(value, "running", true)?,
            completed: statuses(value, "completed", true)?,
            failed: statuses(value, "failed", true)?,
            timeout: statuses(value, "timeout", true)?,
            skipped: statuses(value, "skipped", false)?,
        };
        let groups = [
            &mapping.running,
            &mapping.completed,
            &mapping.failed,
            &mapping.timeout,
            &mapping.skipped,
        ];
        for left in 0..groups.len() {
            for right in left + 1..groups.len() {
                if groups[left]
                    .iter()
                    .any(|status| groups[right].contains(status))
                {
                    return Err(ExecutionError::Configuration);
                }
            }
        }
        Ok(mapping)
    }

    pub fn classify(&self, provider_status: &str) -> Result<SourceJobStatus, ExecutionError> {
        let status = provider_status.to_ascii_uppercase();
        if self.running.contains(&status) {
            Ok(SourceJobStatus::Running)
        } else if self.completed.contains(&status) {
            Ok(SourceJobStatus::Completed)
        } else if self.failed.contains(&status) {
            Ok(SourceJobStatus::Failed)
        } else if self.timeout.contains(&status) {
            Ok(SourceJobStatus::Expired)
        } else if self.skipped.contains(&status) {
            Ok(SourceJobStatus::Skipped)
        } else {
            Err(ExecutionError::SourceJobControl)
        }
    }
}

/// Durable source-owned job state. `Creating` is persisted before the create
/// request, so recovery can fail closed when provider idempotency is unknown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceJobRecord {
    version: u8,
    pub identity: SourceJobIdentity,
    pub status: SourceJobStatus,
    pub provider_job_id: Option<String>,
    pub download_target: Option<String>,
    #[serde(default)]
    pub failed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl SourceJobRecord {
    pub fn new(
        identity: SourceJobIdentity,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Self, ExecutionError> {
        identity.control_key()?;
        if expires_at <= now {
            return Err(ExecutionError::SourceJobControl);
        }
        Ok(Self {
            version: RECORD_VERSION,
            identity,
            status: SourceJobStatus::Creating,
            provider_job_id: None,
            download_target: None,
            failed_at: None,
            created_at: now,
            expires_at,
        })
    }

    pub fn encode(&self) -> Result<Vec<u8>, ExecutionError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| ExecutionError::SourceJobControl)?;
        if bytes.len() > MAX_SOURCE_JOB_RECORD_BYTES {
            return Err(ExecutionError::SourceJobControl);
        }
        Ok(bytes)
    }

    /// Attach the provider's identifier after a successful create response.
    pub fn mark_running(&mut self, provider_job_id: String) -> Result<(), ExecutionError> {
        if self.status != SourceJobStatus::Creating
            || provider_job_id.is_empty()
            || provider_job_id.len() > 4096
            || provider_job_id.chars().any(char::is_control)
        {
            return Err(ExecutionError::SourceJobControl);
        }
        self.provider_job_id = Some(provider_job_id);
        self.status = SourceJobStatus::Running;
        Ok(())
    }

    fn mark_ignored(&mut self) -> Result<(), ExecutionError> {
        if !matches!(
            self.status,
            SourceJobStatus::Creating | SourceJobStatus::Running | SourceJobStatus::Completed
        ) {
            return Err(ExecutionError::SourceJobControl);
        }
        self.status = SourceJobStatus::Skipped;
        self.download_target = None;
        self.validate()
    }

    /// Record a terminal provider result without allowing terminal states to
    /// be reopened by a stale poll response.
    pub fn mark_terminal(
        &mut self,
        status: SourceJobStatus,
        now: DateTime<Utc>,
    ) -> Result<(), ExecutionError> {
        if self.status != SourceJobStatus::Running
            || !matches!(
                status,
                SourceJobStatus::Failed | SourceJobStatus::Expired | SourceJobStatus::Skipped
            )
        {
            return Err(ExecutionError::SourceJobControl);
        }
        self.status = status;
        self.failed_at = (status == SourceJobStatus::Failed).then_some(now);
        Ok(())
    }

    pub fn mark_completed(&mut self, download_target: String) -> Result<(), ExecutionError> {
        if self.status != SourceJobStatus::Running
            || download_target.is_empty()
            || download_target.len() > 16_384
            || download_target.chars().any(char::is_control)
        {
            return Err(ExecutionError::SourceJobControl);
        }
        self.download_target = Some(download_target);
        self.status = SourceJobStatus::Completed;
        self.validate()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ExecutionError> {
        if bytes.len() > MAX_SOURCE_JOB_RECORD_BYTES {
            return Err(ExecutionError::SourceJobControl);
        }
        let record: Self =
            serde_json::from_slice(bytes).map_err(|_| ExecutionError::SourceJobControl)?;
        record.validate()?;
        Ok(record)
    }

    /// Decode a record that is about to be resumed. Terminal records remain
    /// readable after expiry for audit/reconciliation, while active jobs must
    /// not be polled or recreated once their configured lifetime has elapsed.
    pub fn decode_for_resume(bytes: &[u8], now: DateTime<Utc>) -> Result<Self, ExecutionError> {
        let record = Self::decode(bytes)?;
        record.validate_for_resume(now)?;
        Ok(record)
    }

    pub fn validate_for_resume(&self, now: DateTime<Utc>) -> Result<(), ExecutionError> {
        self.validate()?;
        if matches!(
            self.status,
            SourceJobStatus::Creating | SourceJobStatus::Running
        ) && now >= self.expires_at
        {
            return Err(ExecutionError::SourceJobControl);
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), ExecutionError> {
        if self.version != RECORD_VERSION
            || self.expires_at <= self.created_at
            || self
                .failed_at
                .is_some_and(|failed_at| failed_at < self.created_at)
            || (self.status != SourceJobStatus::Failed && self.failed_at.is_some())
        {
            return Err(ExecutionError::SourceJobControl);
        }
        self.identity.control_key()?;
        match (self.status, self.provider_job_id.as_deref()) {
            (SourceJobStatus::Creating, None) if self.download_target.is_none() => Ok(()),
            (SourceJobStatus::Skipped, None) if self.download_target.is_none() => Ok(()),
            (SourceJobStatus::Creating, Some(_)) => Err(ExecutionError::SourceJobControl),
            (SourceJobStatus::Completed, Some(id))
                if valid_job_id(id)
                    && self.download_target.as_ref().is_some_and(|target| {
                        !target.is_empty()
                            && target.len() <= 16_384
                            && !target.chars().any(char::is_control)
                    }) =>
            {
                Ok(())
            }
            (
                SourceJobStatus::Running
                | SourceJobStatus::Failed
                | SourceJobStatus::Expired
                | SourceJobStatus::Skipped,
                Some(id),
            ) if valid_job_id(id) && self.download_target.is_none() => Ok(()),
            _ => Err(ExecutionError::SourceJobControl),
        }
    }
}

fn valid_job_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 4096 && !value.chars().any(char::is_control)
}

#[cfg(test)]
#[path = "../../tests/unit/execution/source_job/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/execution/source_job/golden.rs"]
mod golden;
