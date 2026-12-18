//! The entry point of a repair run: the same fenced run as a live one, claimed with the repair's
//! entry and reading the entry's windows instead of the stream's own.
use super::execute_publish::SelectedClaim;
use super::{
    CancellationPort, Clock, CommittedExecution, CommittedExecutionError, CompletingRecordSink,
    ExecutionError, ExecutionPlan, HttpPort, Limits, RepairDisposition, RepairHold,
    RepairResolution, SecretPort, SyncMode,
};
use crate::commit::{
    CommitControlPort, LeasePolicy, ManifestInputs, RepairClaim, RepairClaimRequest,
    RepairClaimTarget, WriteMode, claim_repair_run,
};
use std::collections::BTreeMap;

/// How a repair run ended when it did not fail.
pub enum RepairRunOutcome {
    /// The repair is complete: nothing was claimed, requested or written.
    AlreadyComplete { id: String },
    /// A run held the pipeline for the repair and committed what it read. Its report says how
    /// many windows it read and how many rows each of the counts holds.
    Ran(Box<CommittedExecution>),
}

impl ExecutionPlan {
    /// Make this plan run `resolution` instead of its stream's live read. The plan must select that
    /// stream alone; [`Self::execute_repair_and_commit`] refuses any other selection.
    pub fn set_repair(&mut self, resolution: RepairResolution) {
        self.repair = Some(resolution);
    }

    /// Whether the plan selects the one stream its repair names, as an incremental `append` or
    /// `append_deduped`, and the sink commits window by window through the control store.
    pub(super) fn repair_scope_holds(&self, sink_checkpoints: bool) -> bool {
        let Some(repair) = &self.repair else {
            return false;
        };
        sink_checkpoints
            && self.selected == [repair.stream_index]
            && self.selected_modes.first() == Some(&SyncMode::Incremental)
            && self.destination_write_modes.first() == Some(&repair.write_mode)
            && matches!(
                repair.write_mode,
                WriteMode::Append | WriteMode::AppendDeduped
            )
    }

    /// Run the repair this plan was given: claim the pipeline with the repair's entry, read the
    /// windows the entry has not committed from the first of them, commit each with its progress,
    /// and end the run with an ordinary commit that carries no object and no cursor.
    ///
    /// A repair already complete is answered without a claim, a request or a write. The run's own
    /// ID is the resolution's `run_id` (`repair-<id>-<n>`): the caller names the sink's staging area
    /// with it, and the claim refuses a pointer that derives another.
    ///
    /// # Errors
    /// `Configuration` for a plan without a repair, with another selection or with a sink that does
    /// not commit window by window; otherwise as [`Self::execute_and_commit_selected_streams`], and
    /// `ConcurrentModification` when the pointer moved since the resolution read it, so the caller
    /// resolves again.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_repair_and_commit<S: CompletingRecordSink>(
        &self,
        store: &mut impl CommitControlPort,
        pipeline_id: &str,
        attempt_id: String,
        owner: &str,
        lease_policy: LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: S,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        destination_pins: &[super::DestinationSecretPin],
    ) -> Result<RepairRunOutcome, CommittedExecutionError> {
        let Some(repair) = &self.repair else {
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Configuration,
            ));
        };
        if let RepairDisposition::Complete { id } = &repair.disposition {
            return Ok(RepairRunOutcome::AlreadyComplete { id: id.clone() });
        }
        // The run's ID is the entry's, which the resolution derived and the claim proves.
        let run_id = repair
            .run_id
            .clone()
            .ok_or(CommittedExecutionError::Execution(
                ExecutionError::Configuration,
            ))?;
        self.execute_and_commit(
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
            destination_pins,
            true,
            None,
        )
        .map(|committed| RepairRunOutcome::Ran(Box::new(committed)))
    }
}

/// Claim the pipeline for the next run of `resolution`'s repair, with the lease timing every
/// executor needs and what the windows start from.
#[allow(clippy::too_many_arguments)]
pub(super) fn claim_repair<S: CommitControlPort>(
    resolution: &RepairResolution,
    store: &mut S,
    pipeline_id: &str,
    attempt_id: &str,
    owner: &str,
    lease_policy: LeasePolicy,
    clock: &mut impl Clock,
    manifest_inputs: ManifestInputs,
    expected_run_id: Option<&str>,
) -> Result<(SelectedClaim, RepairHold), CommittedExecutionError> {
    let work_budget = lease_policy
        .work_budget()
        .map_err(CommittedExecutionError::Commit)?;
    let run_started_elapsed = clock.elapsed();
    let claimed_at = clock.now();
    let lease_deadline = lease_policy
        .lease_deadline(claimed_at)
        .map_err(CommittedExecutionError::Commit)?;
    let request = RepairClaimRequest {
        pipeline_id,
        attempt_id,
        owner,
        now: claimed_at,
        policy: lease_policy,
        timeout: lease_policy.renewal_timeout,
        manifest_inputs,
        target: RepairClaimTarget {
            key: &resolution.key,
            replaces: resolution.replaces.as_deref(),
            stream: &resolution.stream,
            from: resolution.from,
            to: resolution.to,
            dedup: resolution.dedup,
            cursor_identity: &resolution.cursor_identity,
            output_identity: &resolution.output_identity,
            live_cursor: &resolution.live_cursor_text,
            step: &resolution.step,
        },
        expected_run_id,
    };
    let claim = crate::sources::failure::with_commit_step("commit", "claim", |_| {
        claim_repair_run(store, &request)
    })
    .map_err(CommittedExecutionError::Commit)?;
    match claim {
        // The entry was completed after the resolution read the pointer: resolve again.
        RepairClaim::Complete { .. } => Err(CommittedExecutionError::Commit(
            crate::commit::CommitError::ConcurrentModification,
        )),
        RepairClaim::Claimed {
            generation,
            fence,
            run_id,
            repair_id,
            done_through,
            partition_progress,
            ..
        } => Ok((
            SelectedClaim {
                work_budget,
                run_started_elapsed,
                claimed_at,
                lease_deadline,
                lease_generation: generation,
                fence,
            },
            RepairHold {
                repair_id,
                run_id,
                done_through,
                partition_progress,
                merges_view: resolution.write_mode == WriteMode::AppendDeduped,
            },
        )),
    }
}
