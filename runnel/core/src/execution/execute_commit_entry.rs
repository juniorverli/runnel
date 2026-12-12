//! The public entry points of the commit-protocol run that differ only in how they publish: the
//! plain commit, and the commit that lets a run with nothing new release its lease instead
//! (`docs/architecture/idle-run-note.md`). Both run [`ExecutionPlan::execute_and_commit`].
use super::{
    CancellationPort, Clock, CommittedExecution, CommittedExecutionError, CompletingRecordSink,
    DeduplicationProgress, DestinationRunControl, ExecutionError, ExecutionPlan, HttpPort, Limits,
    SecretPort,
};
use std::{collections::BTreeMap, time::Duration};

impl ExecutionPlan {
    /// [`Self::execute_and_commit_selected_streams`], with validated destination versions audited
    /// before source execution.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_and_commit_selected_streams_with_destination_pins<S: CompletingRecordSink>(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        connection_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: S,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        destination_pins: &[super::DestinationSecretPin],
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        self.execute_and_commit(
            store,
            connection_id,
            run_id,
            attempt_id,
            owner,
            lease_policy,
            cancellation,
            http,
            secrets,
            clock,
            sink,
            limits,
            pins,
            destination_pins,
            false,
            None,
        )
    }

    /// [`Self::execute_and_commit_selected_streams_with_destination_pins`], except that a run with
    /// nothing new releases its lease and writes no record
    /// (`crate::commit::commit_selected_streams_or_release_idle`); its receipt's `idle` then
    /// carries the run's in-memory manifest. A run that published a checkpoint always commits.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_and_commit_selected_streams_allowing_idle<S: CompletingRecordSink>(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        connection_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: S,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        destination_pins: &[super::DestinationSecretPin],
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        self.execute_and_commit(
            store,
            connection_id,
            run_id,
            attempt_id,
            owner,
            lease_policy,
            cancellation,
            http,
            secrets,
            clock,
            sink,
            limits,
            pins,
            destination_pins,
            true,
            None,
        )
    }

    /// [`Self::execute_and_commit_selected_streams_allowing_idle`], claiming from the pointer the
    /// run's lookup already read (`observed`) instead of reading it again; see
    /// `crate::commit::claim_run_from_observed_with_history`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_and_commit_allowing_idle_from_observed<S: CompletingRecordSink>(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        connection_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: S,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        destination_pins: &[super::DestinationSecretPin],
        observed: Option<crate::commit::VersionedObject>,
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        self.execute_and_commit(
            store,
            connection_id,
            run_id,
            attempt_id,
            owner,
            lease_policy,
            cancellation,
            http,
            secrets,
            clock,
            sink,
            limits,
            pins,
            destination_pins,
            true,
            observed,
        )
    }
}

/// The runs whose staged objects a view holds: `staging/<connection>/<run>/<attempt>/<stream
/// dir>/<part>` at the end of each path (a destination prefix may itself contain `staging/`).
pub(super) fn view_runs(objects: &[crate::commit::ObjectRef], connection_id: &str) -> usize {
    objects
        .iter()
        .filter_map(|object| {
            let parts = object.path.split('/').collect::<Vec<_>>();
            let [.., staging, connection, run, _, _, _] = parts[..] else {
                return None;
            };
            (staging == "staging" && connection == connection_id).then(|| run.to_owned())
        })
        .collect::<std::collections::BTreeSet<_>>()
        .len()
}

pub(super) fn remaining_run_work(
    clock: &(impl Clock + ?Sized),
    run_started_elapsed: Duration,
    work_budget: Duration,
) -> std::result::Result<Duration, ExecutionError> {
    work_budget
        .checked_sub(clock.elapsed().saturating_sub(run_started_elapsed))
        .filter(|remaining| !remaining.is_zero())
        .ok_or(ExecutionError::Deadline)
}

pub(super) struct RunDeduplicationProgress<'control, 'store, S> {
    pub(super) supervisor: &'control mut DestinationRunControl<'store, S>,
    pub(super) clock: &'control dyn Clock,
    pub(super) cancellation: &'control dyn CancellationPort,
    pub(super) run_started_elapsed: Duration,
    pub(super) work_budget: Duration,
    pub(super) renewal_timeout: Duration,
}

impl<S: crate::commit::CommitControlPort> RunDeduplicationProgress<'_, '_, S> {
    fn bounded_timeout(
        &mut self,
        requested: Duration,
    ) -> std::result::Result<Duration, ExecutionError> {
        if self.cancellation.is_cancelled() {
            return Err(ExecutionError::Cancelled);
        }
        let remaining = remaining_run_work(self.clock, self.run_started_elapsed, self.work_budget)?;
        let timeout = crate::commit::CommitControlPort::supervise_lease(
            self.supervisor,
            self.clock.now(),
            requested.min(remaining),
        )
        .map_err(|_| ExecutionError::Lease)?;
        if self.cancellation.is_cancelled() {
            return Err(ExecutionError::Cancelled);
        }
        let remaining = remaining_run_work(self.clock, self.run_started_elapsed, self.work_budget)?;
        Ok(timeout.min(remaining))
    }
}

impl<S: crate::commit::CommitControlPort> DeduplicationProgress
    for RunDeduplicationProgress<'_, '_, S>
{
    fn checkpoint(&mut self) -> std::result::Result<(), ExecutionError> {
        self.bounded_timeout(self.renewal_timeout).map(|_| ())
    }

    fn bound_write_timeout(
        &mut self,
        requested: Duration,
    ) -> std::result::Result<Duration, ExecutionError> {
        self.bounded_timeout(requested)
    }

    fn lease_window(&mut self) -> std::result::Result<Option<Duration>, ExecutionError> {
        // The checkpoint renews the lease when it is due, so the window is the longest the lease
        // allows, and it stops on cancellation and on the work deadline.
        self.bounded_timeout(self.renewal_timeout)?;
        let window = self.supervisor.effect_window(self.clock.now())?;
        let remaining = remaining_run_work(self.clock, self.run_started_elapsed, self.work_budget)?;
        Ok(Some(window.min(remaining)))
    }
}
