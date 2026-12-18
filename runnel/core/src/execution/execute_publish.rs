//! The registered-destination entry point: run every selected stream under
//! one fenced lease, then delegate publication to the destination adapter.
use super::{
    CancellationPort, Clock, CommittedExecutionError, DestinationRecordSink, DestinationRunControl,
    ExecutionError, ExecutionOutcome, ExecutionPlan, HttpPort, LeaseSupervisor, Limits, Mode,
    SecretPort, SelectedStreamDescriptor,
};
use crate::sources::SourceRunContext;
use chrono::{DateTime, Utc};
use std::{collections::BTreeMap, time::Duration};

/// Source results passed from the family-neutral run coordinator to a
/// destination publisher after source execution and cursor computation finish.
pub struct DestinationRunContext<'a, Input = ()> {
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub owner: String,
    pub fence: u64,
    pub selected_streams: Vec<SelectedStreamDescriptor>,
    pub cursor_checkpoints: BTreeMap<usize, crate::commit::CursorCheckpoint>,
    pub source_completed_at: DateTime<Utc>,
    pub publisher_budget: Duration,
    /// The run's injected clock, shared with destination-specific waits.
    pub clock: &'a mut dyn Clock,
    pub destination_input: Input,
    pub outcome: ExecutionOutcome,
}

/// The claimed selected run, with the lease-derived timing every executor needs.
pub(super) struct SelectedClaim {
    pub(super) work_budget: Duration,
    pub(super) run_started_elapsed: Duration,
    pub(super) claimed_at: DateTime<Utc>,
    pub(super) lease_deadline: DateTime<Utc>,
    pub(super) lease_generation: u64,
    pub(super) fence: u64,
}

/// Derive the work budget and lease deadline, then claim the selected run and its
/// destination pins in one pointer CAS. The caller validates the policy and admits memory first.
/// `observed` is the pointer an earlier phase of the run read, when it handed one on (see
/// `crate::commit::claim_run_from_observed_with_history`).
#[allow(clippy::too_many_arguments)]
pub(super) fn claim_selected_run<S: crate::commit::CommitControlPort>(
    store: &mut S,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    lease_policy: crate::commit::LeasePolicy,
    cancellation: &impl CancellationPort,
    clock: &mut impl Clock,
    manifest_inputs: crate::commit::ManifestInputs,
    destination_pins: &BTreeMap<String, String>,
    observed: Option<crate::commit::VersionedObject>,
) -> std::result::Result<SelectedClaim, CommittedExecutionError> {
    let work_budget = lease_policy
        .work_budget()
        .map_err(CommittedExecutionError::Commit)?;
    let run_started_elapsed = clock.elapsed();
    let claimed_at = clock.now();
    let lease_deadline = lease_policy
        .lease_deadline(claimed_at)
        .map_err(CommittedExecutionError::Commit)?;
    let mut history =
        crate::commit::HistoryReadContext::new(lease_policy.renewal_timeout, Some(cancellation));
    let (lease_generation, fence) =
        crate::sources::failure::with_commit_step("commit", "claim", |_| {
            crate::commit::claim_run_from_observed_with_history(
                store,
                pipeline_id,
                run_id,
                attempt_id,
                owner,
                claimed_at,
                lease_policy,
                lease_policy.renewal_timeout,
                manifest_inputs,
                destination_pins,
                observed,
                &mut history,
            )
        })
        .map_err(CommittedExecutionError::Commit)?;
    Ok(SelectedClaim {
        work_budget,
        run_started_elapsed,
        claimed_at,
        lease_deadline,
        lease_generation,
        fence,
    })
}

impl ExecutionPlan {
    /// Execute selected source streams under one fenced run, then delegate
    /// publication to a destination adapter using the same lease-aware control
    /// port. The publisher owns its destination-specific durability protocol.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_and_publish_selected_streams<S, Sink, Publish, Receipt>(
        &self,
        store: &mut S,
        pipeline_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: Sink,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        publish: Publish,
    ) -> std::result::Result<Receipt, CommittedExecutionError>
    where
        S: crate::commit::CommitControlPort,
        Publish: FnOnce(
            &mut DestinationRunControl<'_, S>,
            DestinationRunContext<'_, Sink::Input>,
            &dyn CancellationPort,
        ) -> std::result::Result<Receipt, CommittedExecutionError>,
        Sink: DestinationRecordSink,
    {
        self.execute_or_resume_selected_streams(
            store,
            pipeline_id,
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
            None,
            publish,
        )
    }

    /// Like [`execute_and_publish_selected_streams`](Self::execute_and_publish_selected_streams),
    /// but with `resume` set it makes no source request: the sink already holds
    /// the completed extraction of this `run_id` and `resume` carries the cursor
    /// checkpoints that extraction computed. The destination has verified that
    /// staging; the run is claimed and published under a fresh fenced lease.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_or_resume_selected_streams<S, Sink, Publish, Receipt>(
        &self,
        store: &mut S,
        pipeline_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: Sink,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        resume: Option<BTreeMap<usize, crate::commit::CursorCheckpoint>>,
        publish: Publish,
    ) -> std::result::Result<Receipt, CommittedExecutionError>
    where
        S: crate::commit::CommitControlPort,
        Publish: FnOnce(
            &mut DestinationRunControl<'_, S>,
            DestinationRunContext<'_, Sink::Input>,
            &dyn CancellationPort,
        ) -> std::result::Result<Receipt, CommittedExecutionError>,
        Sink: DestinationRecordSink,
    {
        self.execute_or_resume_selected_streams_with_destination_pins(
            store,
            pipeline_id,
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
            resume,
            &[],
            publish,
        )
    }

    /// Execute or resume with destination credential versions audited before source effects.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_or_resume_selected_streams_with_destination_pins<S, Sink, Publish, Receipt>(
        &self,
        store: &mut S,
        pipeline_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: Sink,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        resume: Option<BTreeMap<usize, crate::commit::CursorCheckpoint>>,
        destination_pins: &[super::DestinationSecretPin],
        publish: Publish,
    ) -> std::result::Result<Receipt, CommittedExecutionError>
    where
        S: crate::commit::CommitControlPort,
        Publish: FnOnce(
            &mut DestinationRunControl<'_, S>,
            DestinationRunContext<'_, Sink::Input>,
            &dyn CancellationPort,
        ) -> std::result::Result<Receipt, CommittedExecutionError>,
        Sink: DestinationRecordSink,
    {
        let result = self.execute_or_resume_unsettled(
            store,
            pipeline_id,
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
            resume,
            destination_pins,
            publish,
        );
        self.settle_streams(result.as_ref().ok().map(|(_, states)| states));
        result.map(|(receipt, _)| receipt)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_or_resume_unsettled<S, Sink, Publish, Receipt>(
        &self,
        store: &mut S,
        pipeline_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        mut sink: Sink,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        resume: Option<BTreeMap<usize, crate::commit::CursorCheckpoint>>,
        destination_pins: &[super::DestinationSecretPin],
        publish: Publish,
    ) -> std::result::Result<(Receipt, BTreeMap<usize, serde_json::Value>), CommittedExecutionError>
    where
        S: crate::commit::CommitControlPort,
        Publish: FnOnce(
            &mut DestinationRunControl<'_, S>,
            DestinationRunContext<'_, Sink::Input>,
            &dyn CancellationPort,
        ) -> std::result::Result<Receipt, CommittedExecutionError>,
        Sink: DestinationRecordSink,
    {
        let destination_pins =
            super::destination_secret::pin_map(destination_pins, self.secrets.as_map(), pins)
                .map_err(CommittedExecutionError::Execution)?;
        let selected_source_type = self
            .manifest_inputs
            .source_type
            .as_deref()
            .unwrap_or(crate::sources::SourceType::API.as_str());
        if !crate::sources::supports(selected_source_type) {
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Configuration,
            ));
        }
        lease_policy
            .validate()
            .map_err(CommittedExecutionError::Commit)?;
        // A publication-only resume does not run a source or allocate a new extraction sink.
        let admitted = if resume.is_none() {
            Some(
                self.admit_destination_memory(&mut sink, Some(cancellation))
                    .map_err(CommittedExecutionError::Execution)?,
            )
        } else {
            None
        };
        let mut manifest_inputs = self.manifest_inputs.clone();
        manifest_inputs.selected_stream_names = self.selected_stream_keys.clone();
        // A repair of a table destination reads one stream into a sink that commits each window in
        // its own transaction, or not at all: refused before the lease is claimed.
        if self.repair.is_some()
            && !(sink.repair_commits_in_destination()
                && self.repair_scope_holds(sink.wants_checkpoints()))
        {
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Configuration,
            ));
        }
        let (claim, run_id, repair_hold) = match &self.repair {
            Some(resolution) => {
                let (claim, hold) = super::execute_repair::claim_repair(
                    resolution,
                    store,
                    pipeline_id,
                    &attempt_id,
                    owner,
                    lease_policy,
                    clock,
                    manifest_inputs,
                    Some(&run_id),
                )?;
                (claim, hold.run_id.clone(), Some(hold))
            }
            None => (
                claim_selected_run(
                    store,
                    pipeline_id,
                    &run_id,
                    &attempt_id,
                    owner,
                    lease_policy,
                    cancellation,
                    clock,
                    manifest_inputs,
                    &destination_pins,
                    None,
                )?,
                run_id,
                None,
            ),
        };
        let SelectedClaim {
            work_budget,
            run_started_elapsed,
            claimed_at,
            lease_deadline,
            lease_generation,
            fence,
        } = claim;
        let mut execution_limits = limits.clone();
        execution_limits.elapsed = execution_limits.elapsed.min(work_budget);
        let super::preparation::PreparedExecution {
            preflights,
            pointer_generation: lease_generation,
            contexts,
            deferred_metadata: _,
        } = self.prepare_selected_streams(
            store,
            pipeline_id,
            &run_id,
            &attempt_id,
            owner,
            fence,
            lease_generation,
            clock,
            limits,
            lease_policy.renewal_timeout,
            sink.wants_record_contexts(),
            sink.reserves_record_metadata(),
            false,
        )?;
        sink.set_record_contexts(contexts.clone());
        let elapsed_before_execution = clock.elapsed().saturating_sub(run_started_elapsed);
        let remaining_work = work_budget
            .checked_sub(elapsed_before_execution)
            .filter(|remaining| !remaining.is_zero());
        let Some(remaining_work) = remaining_work else {
            crate::commit::finish_failed_run(
                store,
                pipeline_id,
                &run_id,
                &attempt_id,
                owner,
                fence,
                clock.now(),
                crate::commit::TerminalStatus::Failed,
                Some("execution_failed"),
                lease_policy.renewal_timeout,
            )
            .map_err(CommittedExecutionError::Commit)?;
            return Err(CommittedExecutionError::Execution(ExecutionError::Deadline));
        };
        execution_limits.elapsed = execution_limits.elapsed.min(remaining_work);
        let cursor_states = preflights
            .iter()
            .filter_map(|(index, _, _, checkpoint, _, _)| {
                checkpoint
                    .as_ref()
                    .map(|value| (*index, value.value.clone()))
            })
            .collect();
        let mut control = DestinationRunControl {
            store,
            pipeline_id,
            run_id: &run_id,
            attempt_id: &attempt_id,
            owner,
            fence,
            generation: lease_generation,
            claimed_at,
            started_at: claimed_at,
            lease_deadline,
            policy: lease_policy,
            cross_renewal_point: false,
            destination_pins,
            cursor_boundary: preflights
                .iter()
                .filter_map(|(index, _, _, checkpoint, _, _)| {
                    Some((*index, checkpoint.as_ref()?.boundary_records.clone()))
                })
                .collect(),
            http_validators: preflights
                .iter()
                .filter_map(|(index, _, _, checkpoint, _, _)| {
                    Some((*index, checkpoint.as_ref()?.http_validators.clone()?))
                })
                .collect(),
            checkpoints_published: false,
            repair: repair_hold,
            deferred_metadata: BTreeMap::new(),
        };
        control
            .record_secret_versions(&BTreeMap::new(), clock.now())
            .map_err(CommittedExecutionError::Execution)?;
        let execution_result = {
            let mut source_sink =
                super::native_metadata::NativeMetadataSink::new(self, &mut sink, contexts);
            if let Some((memory, _)) = &admitted {
                source_sink = source_sink.with_admitted_memory(std::sync::Arc::clone(memory));
            }
            if resume.is_some() {
                Ok(ExecutionOutcome::new())
            } else {
                self.execute_selected_checked(
                    selected_source_type,
                    SourceRunContext {
                        config: &self.config,
                        secret_references: self.secrets.as_map(),
                        selected_streams: self.selected_stream_descriptors(),
                        adapter_plan: self.source_adapter_plan(),
                        committed_cursor_states: cursor_states,
                        limits: &execution_limits,
                        mode: Mode::Extract,
                        allow_incremental: true,
                        pins,
                        http,
                        secrets,
                        clock,
                        sink: &mut source_sink,
                        lease_supervisor: Some(&mut control),
                        cancellation: Some(cancellation),
                    },
                )
            }
        };
        let mut outcome = match execution_result {
            Ok(outcome) => outcome,
            Err(error) => {
                let (status, safe_code) = match error.primary_error() {
                    ExecutionError::Cancelled => {
                        (crate::commit::TerminalStatus::Cancelled, "cancelled")
                    }
                    ExecutionError::QualityCheckFailed => {
                        self.record_quality(
                            &mut *control.store,
                            (pipeline_id, &run_id, &attempt_id),
                            "stopped",
                            lease_policy.renewal_timeout,
                        );
                        (
                            crate::commit::TerminalStatus::Failed,
                            crate::quality::CODE_CHECK_FAILED,
                        )
                    }
                    ExecutionError::Mapping(mapping)
                        if mapping.code() == crate::schema_drift::CODE_UNDECLARED =>
                    {
                        (
                            crate::commit::TerminalStatus::Failed,
                            crate::schema_drift::CODE_UNDECLARED,
                        )
                    }
                    ExecutionError::Mapping(mapping)
                        if mapping.run_code().is_some()
                            && error.source_http_diagnostic().is_none() =>
                    {
                        (
                            crate::commit::TerminalStatus::Failed,
                            mapping.run_code().unwrap_or("execution_failed"),
                        )
                    }
                    _ => (crate::commit::TerminalStatus::Failed, "execution_failed"),
                };
                control
                    .finish_failed_with_diagnostic(
                        clock.now(),
                        status,
                        safe_code,
                        error.source_http_diagnostic().cloned(),
                    )
                    .map_err(CommittedExecutionError::Commit)?;
                return Err(CommittedExecutionError::Execution(error));
            }
        };
        if cancellation.is_cancelled() {
            control
                .finish_failed(
                    clock.now(),
                    crate::commit::TerminalStatus::Cancelled,
                    "cancelled",
                )
                .map_err(CommittedExecutionError::Commit)?;
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Cancelled,
            ));
        }
        control
            .before_effect(clock.now())
            .map_err(CommittedExecutionError::Execution)?;
        // A repair never moves the live cursor: its windows are committed in the destination and
        // the final publication carries no checkpoint.
        let resumed = resume.is_some();
        let cursor_checkpoints = match resume.map(Ok).unwrap_or_else(|| {
            if self.repair.is_some() {
                Ok(BTreeMap::new())
            } else {
                self.selected_cursor_checkpoints(&outcome)
            }
        }) {
            Ok(checkpoints) => checkpoints,
            Err(error) => {
                control
                    .finish_failed(
                        clock.now(),
                        crate::commit::TerminalStatus::Failed,
                        "execution_failed",
                    )
                    .map_err(CommittedExecutionError::Commit)?;
                return Err(CommittedExecutionError::Execution(error));
            }
        };
        // Whether the run moved anything, noted for `runnel run` to report. A repair commits its
        // windows itself and moves no live cursor, and a resumed publication read nothing now: neither
        // has anything to say.
        if self.repair.is_none() && !resumed {
            let prior: BTreeMap<usize, &crate::commit::CursorCheckpoint> = preflights
                .iter()
                .filter_map(|(index, _, _, checkpoint, _, _)| {
                    checkpoint.as_ref().map(|checkpoint| (*index, checkpoint))
                })
                .collect();
            crate::run_progress::note(self.assess_progress(
                u64::try_from(outcome.report.records).unwrap_or(u64::MAX),
                &prior,
                &cursor_checkpoints,
                clock.now(),
            ));
        }
        let destination_input = match sink.finish_selected(&cursor_checkpoints) {
            Ok(input) => input,
            Err(error) => {
                control
                    .finish_failed(
                        clock.now(),
                        crate::commit::TerminalStatus::Failed,
                        "execution_failed",
                    )
                    .map_err(CommittedExecutionError::Commit)?;
                return Err(CommittedExecutionError::Execution(error));
            }
        };
        let Some(publisher_budget) = work_budget
            .checked_sub(clock.elapsed().saturating_sub(run_started_elapsed))
            .filter(|remaining| !remaining.is_zero())
        else {
            control
                .finish_failed(
                    clock.now(),
                    crate::commit::TerminalStatus::Failed,
                    "execution_failed",
                )
                .map_err(CommittedExecutionError::Commit)?;
            return Err(CommittedExecutionError::Execution(ExecutionError::Deadline));
        };
        let cleanup_requests = std::mem::take(&mut outcome.async_cleanup_requests);
        let mut cleanup_budget_state = outcome.async_cleanup_budget_state.take();
        let mut cleanup_retry_delay = outcome.async_cleanup_retry_delay;
        let prior_requests = outcome.report.requests;
        let prior_bytes = outcome.report.response_bytes;
        let freshness_checkpoints = self.freshness_observer.as_ref().map(|_| {
            let mut final_checkpoints = preflights
                .iter()
                .filter_map(|(index, mode, _, checkpoint, _, _)| {
                    (*mode == super::SyncMode::Incremental)
                        .then(|| checkpoint.clone().map(|checkpoint| (*index, checkpoint)))
                        .flatten()
                })
                .collect::<BTreeMap<_, _>>();
            final_checkpoints.extend(cursor_checkpoints.clone());
            final_checkpoints
        });
        let next_cursor_states = if self.reads_streams() {
            outcome.next_cursor_states.clone()
        } else {
            BTreeMap::new()
        };
        let context = DestinationRunContext {
            pipeline_id: pipeline_id.to_owned(),
            run_id: run_id.clone(),
            attempt_id: attempt_id.clone(),
            owner: owner.to_owned(),
            fence,
            selected_streams: self.selected_stream_descriptors(),
            cursor_checkpoints,
            source_completed_at: clock.now(),
            publisher_budget,
            clock,
            destination_input,
            outcome,
        };
        // The destination's own commit protocol, pointer update included, under one span.
        #[cfg(feature = "otel")]
        let publish_span = crate::telemetry::Phase::start("runnel.commit.publish");
        let published = publish(&mut control, context, cancellation);
        #[cfg(feature = "otel")]
        match &published {
            Ok(_) => publish_span.finish(false),
            Err(error) => publish_span.fail(crate::commit::safe_execution_error(error)),
        }
        let receipt = published?;
        if let Some(checkpoints) = freshness_checkpoints {
            self.record_freshness(pipeline_id, &checkpoints, clock);
        }
        // The outcome moved into the publisher, so cleanup requests are held
        // separately and executed only after its publication receipt succeeds.
        super::runner::run_async_cleanups(
            cleanup_requests,
            http,
            &self.insecure_http_hosts,
            clock,
            limits,
            run_started_elapsed,
            prior_requests,
            prior_bytes,
            &mut cleanup_retry_delay,
            self.budget.as_ref(),
            cleanup_budget_state.as_mut(),
            None,
        );
        Ok((receipt, next_cursor_states))
    }
}
