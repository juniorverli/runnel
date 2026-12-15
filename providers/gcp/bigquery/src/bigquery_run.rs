//! The BigQuery run: reconcile a durable query intent left by an earlier
//! attempt (claiming a not-found job ID before recording failure), then
//! execute the selected streams and publish them under the run lease.
use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use crate::bigquery_collector::execution_error;
use crate::bigquery_stage::{
    ClientStager, RowStager, SharedStore, StageBatch, StageIds, StageProgress, StageWindow,
    StagerPorts,
};
use runnel_core::commit::{PriorRun, RunFailure, safe_commit_error, safe_execution_error};
use runnel_core::destinations::signals;
use runnel_core::execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, Limits, SecretPort,
};

/// How long the best-effort deletion of a failed run's staging tables may take.
const STAGING_CLEANUP_BUDGET: Duration = Duration::from_secs(30);

/// A run with `reject_empty_overwrite` and an overwrite stream may not touch BigQuery until it
/// knows no such stream is empty, which it knows only when the source ends: it holds its rows
/// until then instead of staging them (see the collector).
fn holds_rows_until_the_source_ends(
    config: &crate::bigquery_planner::DestinationConfig,
    source_modes: &[runnel_core::commit::SourceSyncMode],
) -> bool {
    config.reject_empty_overwrite
        && source_modes.iter().any(|mode| {
            matches!(
                config.mode_for_source(crate::bigquery_stage::source_mode_label(*mode)),
                Ok(crate::bigquery_planner::WriteMode::FullRefreshOverwrite
                    | crate::bigquery_planner::WriteMode::FullRefreshOverwriteDeduped)
            )
        })
}

/// Stages nothing: the attempt already holds a durable query intent, which decides what is
/// published, so the rows of this extraction are only counted.
struct DiscardStager;

impl RowStager for DiscardStager {
    fn stage(
        &mut self,
        _: usize,
        _: StageBatch,
        _: &[serde_json::Value],
    ) -> Result<(), crate::BigQueryApiError> {
        Ok(())
    }
}

/// The control bucket that keeps a run's state, chosen by the destination:
/// a BigQuery destination keeps it in the configured `RUNNEL_CONTROL_BUCKET`
/// (`configured`), which must be a valid bucket name; every other destination
/// keeps it in its own bucket, so this returns `Ok(None)`.
///
/// # Errors
/// [`ControlBucketInvalid`] when a BigQuery destination has no valid bucket.
pub fn bigquery_control_bucket(
    destination_type: &str,
    configured: Option<String>,
) -> Result<Option<String>, ControlBucketInvalid> {
    if destination_type != crate::bigquery_control::BIGQUERY_DESTINATION_TYPE {
        return Ok(None);
    }
    match configured {
        Some(bucket) if runnel_gcs::valid_gcs_bucket_name(&bucket) => Ok(Some(bucket)),
        _ => Err(ControlBucketInvalid),
    }
}

/// A BigQuery destination has no valid control bucket for its run state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlBucketInvalid;

/// The lease policy of a BigQuery run with a `run_deadline_seconds` deadline.
///
/// The lease must outlive the whole run (`ttl >= run_deadline`; this uses the
/// deadline plus 60 seconds): BigQuery jobs and table writes take effect in the
/// provider as soon as they are submitted, and the commit pointer cannot fence
/// them afterwards. A shorter lease could expire mid-publication and let
/// another worker recover the run while this one's jobs still land.
/// [`run_bigquery_with_ports`] rejects a policy that breaks this. A GCS run
/// does not need it (see `runnel_core::commit::gcs_run_lease_policy`).
pub fn bigquery_run_lease_policy(
    run_deadline_seconds: u64,
) -> Result<runnel_core::commit::LeasePolicy, runnel_core::commit::CommitError> {
    runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(run_deadline_seconds.saturating_add(60)),
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_secs(run_deadline_seconds),
        Duration::from_secs(10),
    )
}

/// Run a BigQuery destination: reconcile any pending query intent, recover an
/// expired owner, then execute and publish the selected streams. Registers the
/// BigQuery destination with the core first (idempotent).
#[allow(clippy::too_many_arguments)]
pub fn run_bigquery_with_ports<S, H, A>(
    loaded: &runnel_core::ValidatedConfiguration,
    control_scope: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    control: &mut S,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: runnel_core::commit::LeasePolicy,
    bigquery: &mut crate::BigQueryRestClient<H, A>,
) -> Result<(runnel_core::commit::RunManifest, bool), RunFailure>
where
    S: runnel_core::commit::CommitControlPort,
    H: crate::BigQueryHttpPort,
    A: runnel_gcp_auth::GoogleTokenPort,
{
    if loaded.source_type != runnel_core::sources::SourceType::API.as_str() {
        return Err(RunFailure::Execution("source_adapter_unavailable"));
    }
    if loaded.destination_type != "bigquery" {
        return Err(RunFailure::Execution("destination_adapter_unavailable"));
    }
    if !runnel_gcs::valid_gcs_bucket_name(control_scope) {
        return Err(RunFailure::Execution("destination_invalid"));
    }
    signals::set_step("register");
    crate::bigquery_control::register().map_err(|_| RunFailure::Adapter)?;
    if !lease_policy.covers_run_deadline() {
        return Err(RunFailure::Execution("lease_policy_invalid"));
    }
    let config = crate::bigquery_control::destination_config(loaded)
        .cloned()
        .ok_or(RunFailure::Execution("destination_invalid"))?;
    signals::set_step("recovery");
    if let Some(manifest) = recover_bigquery_pipeline(
        &loaded.pipeline_id,
        run_id,
        &loaded.report.destination_sha256,
        &config,
        control,
        clock,
        bigquery,
        lease_policy,
        cancellation,
    )? {
        return Ok((manifest, true));
    }
    // The schema document of this run is recorded before the run is preflighted, as every other
    // table destination does: the schema drift check reads the committed document and this one to
    // name what changed and to apply the policy to it. Without it a changed schema is refused by the
    // commit protocol's identity check, whatever the policy says.
    signals::set_step("record_contract");
    let (schema, format) = config
        .output_identity()
        .map_err(|_| RunFailure::Execution("destination_invalid"))?;
    let document = config
        .output_schema()
        .map_err(|_| RunFailure::Execution("destination_invalid"))?;
    runnel_core::commit::record_external_output_schema(
        control,
        &loaded.pipeline_id,
        &runnel_core::mapping::OutputIdentity { schema, format },
        &document,
        Duration::from_secs(10),
    )?;
    let selected = loaded.plan.selected_stream_descriptors();
    let selected_modes = selected
        .iter()
        .map(|stream| stream.source_mode)
        .collect::<Vec<_>>();
    let stage_limits = crate::BigQueryStageLimits {
        records: limits.records,
        bytes: limits
            .total_bytes
            .min(crate::bigquery_collector::MAX_BIGQUERY_RUN_BYTES),
    };
    let execution_limits = loaded.remaining_execution_limits(limits);
    // An attempt that already holds a durable intent stages nothing again.
    signals::set_step("intent_read");
    let intent_recorded = crate::bigquery_control::read_bigquery_query_intent(
        control,
        &loaded.pipeline_id,
        run_id,
        attempt_id,
        Duration::from_secs(10),
    )?
    .is_some();
    // The collector stages through the same client and control store the publication uses;
    // they are shared, and the source runner, the collector and the publication use them one
    // after the other.
    let mut control = SharedStore::new(control);
    let client = RefCell::new(bigquery);
    let is_cancelled = || cancellation.is_cancelled();
    let progress = Rc::new(RefCell::new(StageProgress::default()));
    signals::set_step("stage_open");
    let stager: Box<dyn RowStager + '_> = if intent_recorded {
        Box::new(DiscardStager)
    } else {
        Box::new(
            ClientStager::new(
                StagerPorts {
                    client: &client,
                    store: control.clone(),
                    is_cancelled: &is_cancelled,
                    progress: Rc::clone(&progress),
                },
                &config,
                StageIds {
                    control_scope: control_scope.to_owned(),
                    pipeline_id: loaded.pipeline_id.clone(),
                    run_id: run_id.to_owned(),
                    attempt_id: attempt_id.to_owned(),
                },
                owner,
                StageWindow {
                    base_now: clock.now(),
                    started: Instant::now(),
                    timeout: execution_limits.elapsed,
                },
                &selected,
            )
            .map_err(|_| RunFailure::Execution("destination_invalid"))?,
        )
    };
    let collector =
        crate::BigQueryRecordCollector::new(config.clone(), selected, stage_limits, stager)?
            .with_checkpoints(loaded.commit_granularity == runnel_core::CommitGranularity::Window)
            // An attempt that stages nothing again has no use for rows held back for staging.
            .with_held_rows(
                !intent_recorded && holds_rows_until_the_source_ends(&config, &selected_modes),
            );
    let mut publisher_fence = None;
    let mut publisher_started_elapsed = None;
    let mut publisher_budget = Duration::ZERO;
    let mut publisher_diagnostic = None;
    // What the run's budget saw, kept for the manifest this invocation returns. The durable
    // record does not carry it, so a later read of the run has none.
    let mut memory_estimate = None;
    signals::set_step("execute");
    let execution = loaded.plan.execute_and_publish_selected_streams(
        &mut control,
        &loaded.pipeline_id,
        run_id.to_owned(),
        attempt_id.to_owned(),
        owner,
        lease_policy,
        cancellation,
        http,
        secrets,
        clock,
        collector,
        &execution_limits,
        &loaded.resolver_secret_pins,
        |control, context, cancellation| {
            signals::set_step("publication");
            memory_estimate = Some(context.outcome.report.memory);
            publisher_fence = Some(context.fence);
            publisher_started_elapsed = Some(context.clock.elapsed());
            publisher_budget = context.publisher_budget;
            if cancellation.is_cancelled() {
                control
                    .finish_failed(
                        context.source_completed_at,
                        runnel_core::commit::TerminalStatus::Cancelled,
                        "cancelled",
                    )
                    .map_err(runnel_core::execution::CommittedExecutionError::Commit)?;
                return Err(runnel_core::execution::CommittedExecutionError::Execution(
                    ExecutionError::Cancelled,
                ));
            }
            let now = context.source_completed_at;
            let publisher_budget = context.publisher_budget;
            let pipeline_id = context.pipeline_id.clone();
            let run_id = context.run_id.clone();
            let attempt_id = context.attempt_id.clone();
            let staged = context.destination_input;
            let pointer_generation = control.generation();
            let publication = client.borrow_mut().publish_staged_streams(
                control,
                &config,
                crate::BigQueryRunIdentity {
                    control_scope,
                    pipeline_id: &pipeline_id,
                    run_id: &run_id,
                    attempt_id: &attempt_id,
                    owner: &context.owner,
                    fence: context.fence,
                    pointer_generation,
                    now,
                },
                staged,
                &progress.borrow(),
                publisher_budget,
                Duration::from_millis(250),
                &|| cancellation.is_cancelled(),
                |duration| context.clock.sleep(duration),
            );
            publication.map_err(|error| {
                publisher_diagnostic = error.diagnostic_code();
                runnel_core::execution::CommittedExecutionError::Execution(execution_error(error))
            })
        },
    );
    if publisher_fence.is_none() {
        // The run failed while reading the source (or finishing the collector), before any
        // publication: a staging error keeps its stable diagnostic, and the attempt's staging
        // tables, which no query intent can reference yet, are deleted now rather than left to
        // expire.
        if publisher_diagnostic.is_none() {
            publisher_diagnostic = progress
                .borrow()
                .error
                .and_then(crate::BigQueryApiError::diagnostic_code);
        }
        if execution.is_err() {
            let tables = progress.borrow().staging_tables.clone();
            if !tables.is_empty() {
                client.borrow_mut().cleanup_staging_tables(
                    &config.project_id,
                    &config.dataset_id,
                    &tables,
                    STAGING_CLEANUP_BUDGET,
                );
            }
        }
    }
    match execution {
        Ok(_) => {
            signals::set_step("manifest");
            let manifest = runnel_core::commit::materialize_run_manifest(
                &mut control,
                &loaded.pipeline_id,
                run_id,
                Duration::from_secs(10),
            )?;
            if manifest.status != runnel_core::commit::TerminalStatus::Succeeded {
                return Err(RunFailure::OutcomeMismatch);
            }
            let mut manifest = manifest;
            manifest.memory_estimate = memory_estimate;
            Ok((manifest, false))
        }
        Err(runnel_core::execution::CommittedExecutionError::Commit(
            error @ runnel_core::commit::CommitError::HistoryRead(_),
        )) => Err(error.into()),
        Err(error) => {
            // A stable ownership/adoption diagnostic is reported only once
            // the run is terminal; until then the generic outcome stands.
            if let Ok(manifest) = runnel_core::commit::materialize_run_manifest(
                &mut control,
                &loaded.pipeline_id,
                run_id,
                Duration::from_secs(10),
            ) {
                if let Some(code) =
                    publisher_diagnostic.filter(|code| *code != "empty_overwrite_rejected")
                {
                    return Err(RunFailure::Execution(code));
                }
                return Ok((manifest, false));
            }
            let mut intent_timeout = publisher_started_elapsed
                .map(|started| {
                    publisher_budget.saturating_sub(clock.elapsed().saturating_sub(started))
                })
                .unwrap_or(Duration::ZERO)
                .min(Duration::from_secs(5));
            if publisher_diagnostic.is_some() && publisher_started_elapsed.is_some() {
                // Terminalizing is what makes the diagnostic reportable, so it
                // gets a bounded control-store budget of its own.
                intent_timeout = Duration::from_secs(5);
            }
            if intent_timeout.is_zero() {
                return Err(RunFailure::Execution(safe_execution_error(&error)));
            }
            let intent = crate::bigquery_control::read_bigquery_query_intent(
                &mut control,
                &loaded.pipeline_id,
                run_id,
                attempt_id,
                intent_timeout,
            );
            if let Err(read_error) = &intent
                && publisher_diagnostic.is_some()
            {
                return Err(RunFailure::Execution(safe_commit_error(read_error)));
            }
            if matches!(intent, Ok(None)) {
                if let Some(fence) = publisher_fence {
                    let cancelled = matches!(
                        &error,
                        runnel_core::execution::CommittedExecutionError::Execution(
                            ExecutionError::Cancelled
                        )
                    );
                    // The step the run failed at stays the one a failure is noted at: stamping the
                    // run is a step of its own only while it runs.
                    let failed_at = signals::current_step();
                    signals::set_step("finish_failed");
                    let finished = runnel_core::commit::finish_failed_run(
                        &mut control,
                        &loaded.pipeline_id,
                        run_id,
                        attempt_id,
                        owner,
                        fence,
                        clock.now(),
                        if cancelled {
                            runnel_core::commit::TerminalStatus::Cancelled
                        } else {
                            runnel_core::commit::TerminalStatus::Failed
                        },
                        Some(if cancelled {
                            "cancelled"
                        } else if publisher_diagnostic == Some("empty_overwrite_rejected") {
                            "empty_overwrite_rejected"
                        } else {
                            "execution_failed"
                        }),
                        Duration::from_secs(10),
                    );
                    if let Some(code) = publisher_diagnostic {
                        finished?;
                        signals::set_step(failed_at);
                        if code != "empty_overwrite_rejected" {
                            return Err(RunFailure::Execution(code));
                        }
                    } else {
                        // The stamp is not what the run reports, and it is not lost either.
                        signals::swallowed_commit(
                            crate::bigquery_control::BIGQUERY_DESTINATION_TYPE,
                            "finish_failed",
                            finished,
                        );
                        signals::set_step(failed_at);
                    }
                }
                if let Ok(manifest) = runnel_core::commit::materialize_run_manifest(
                    &mut control,
                    &loaded.pipeline_id,
                    run_id,
                    Duration::from_secs(10),
                ) {
                    return Ok((manifest, false));
                }
            }
            Err(RunFailure::Execution(safe_execution_error(&error)))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn recover_bigquery_pipeline<S, H, A>(
    pipeline_id: &str,
    run_id: &str,
    destination_sha256: &str,
    config: &crate::bigquery_planner::DestinationConfig,
    control: &mut S,
    clock: &mut impl Clock,
    bigquery: &mut crate::BigQueryRestClient<H, A>,
    lease_policy: runnel_core::commit::LeasePolicy,
    cancellation: &impl CancellationPort,
) -> Result<Option<runnel_core::commit::RunManifest>, RunFailure>
where
    S: runnel_core::commit::CommitControlPort,
    H: crate::BigQueryHttpPort,
    A: runnel_gcp_auth::GoogleTokenPort,
{
    let mut history =
        runnel_core::commit::HistoryReadContext::new(Duration::from_secs(10), Some(cancellation));
    recover_bigquery_pipeline_with_history(
        pipeline_id,
        run_id,
        destination_sha256,
        config,
        control,
        clock,
        bigquery,
        lease_policy,
        &mut history,
    )
}

#[allow(clippy::too_many_arguments)]
fn recover_bigquery_pipeline_with_history<S, H, A>(
    pipeline_id: &str,
    run_id: &str,
    destination_sha256: &str,
    config: &crate::bigquery_planner::DestinationConfig,
    control: &mut S,
    clock: &mut impl Clock,
    bigquery: &mut crate::BigQueryRestClient<H, A>,
    lease_policy: runnel_core::commit::LeasePolicy,
    history: &mut runnel_core::commit::HistoryReadContext<'_>,
) -> Result<Option<runnel_core::commit::RunManifest>, RunFailure>
where
    S: runnel_core::commit::CommitControlPort,
    H: crate::BigQueryHttpPort,
    A: runnel_gcp_auth::GoogleTokenPort,
{
    history.check()?;
    if let Some(PriorRun::Terminal(manifest)) =
        runnel_core::commit::prior_terminal_snapshot_with_history(
            control,
            pipeline_id,
            run_id,
            history,
        )?
    {
        return Ok(Some(*manifest));
    }
    if let Some(pending) = crate::bigquery_control::pending_bigquery_recovery_with_history(
        control,
        pipeline_id,
        clock.now(),
        Duration::from_secs(10),
        history,
    )? {
        // Reconcile and claim where the job was submitted. Only an older
        // intent without its provider project/location falls back to the
        // current configuration, which must then still match the attempt.
        let (job_project, job_location) =
            match (&pending.intent.project_id, &pending.intent.location) {
                (Some(project), Some(location)) => (project.clone(), location.clone()),
                _ => {
                    if pending.active_run.manifest_inputs.destination_sha256 != destination_sha256
                        || pending
                            .intent
                            .proposed_streams
                            .values()
                            .any(|stream| stream.target.project != config.project_id)
                    {
                        return Err(RunFailure::Execution("pipeline_active"));
                    }
                    (config.project_id.clone(), config.location.clone())
                }
            };
        let mut reconciled = bigquery.reconcile_query_intent(
            &job_project,
            &job_location,
            &pending.intent,
            history.timeout(Duration::from_secs(10))?,
        );
        history.check()?;
        if matches!(reconciled, Ok(crate::BigQueryJobRecoveryState::NotFound)) {
            // "Not found" is not terminal: a fenced worker may still deliver
            // its delayed jobs.insert. Burn the stable job ID first so that
            // submission is rejected as a duplicate, then record failure.
            let claimed = bigquery.claim_job_id(
                &job_project,
                &pending.intent.job_id,
                &job_location,
                history.timeout(Duration::from_secs(10))?,
            );
            history.check()?;
            reconciled = match claimed {
                Ok(crate::BigQueryJobClaim::Claimed) => {
                    Ok(crate::BigQueryJobRecoveryState::Claimed)
                }
                Ok(crate::BigQueryJobClaim::AlreadyExists) => {
                    let reconciled = bigquery.reconcile_query_intent(
                        &job_project,
                        &job_location,
                        &pending.intent,
                        history.timeout(Duration::from_secs(10))?,
                    );
                    history.check()?;
                    match reconciled {
                        // A duplicate claim followed by "not found" is
                        // contradictory; keep the run for later recovery.
                        Ok(crate::BigQueryJobRecoveryState::NotFound) => {
                            return Err(RunFailure::Execution("pipeline_active"));
                        }
                        other => other,
                    }
                }
                Err(error) => Err(error),
            };
        }
        match reconciled {
            Ok(crate::BigQueryJobRecoveryState::Succeeded) => {
                crate::bigquery_control::record_bigquery_query_success_with_history(
                    control,
                    pipeline_id,
                    &pending.active_run.run_id,
                    &pending.active_run.attempt_id,
                    &pending.intent.job_id,
                    &pending.intent.query_sha256,
                    Duration::from_secs(10),
                    history,
                )?;
            }
            Ok(
                crate::BigQueryJobRecoveryState::Running
                | crate::BigQueryJobRecoveryState::NotFound,
            )
            | Err(_) => {
                return Err(RunFailure::Execution("pipeline_active"));
            }
            Ok(
                state @ (crate::BigQueryJobRecoveryState::Claimed
                | crate::BigQueryJobRecoveryState::Failed),
            ) => {
                let reason = match state {
                    // `NotFound` evidence means the real job never ran and
                    // its ID is now provably burned by the placeholder.
                    crate::BigQueryJobRecoveryState::Claimed => {
                        crate::bigquery_control::BigQueryQueryFailureReason::NotFound
                    }
                    crate::BigQueryJobRecoveryState::Failed => {
                        crate::bigquery_control::BigQueryQueryFailureReason::JobFailed
                    }
                    _ => unreachable!(),
                };
                crate::bigquery_control::record_bigquery_query_failure_with_history(
                    control,
                    pipeline_id,
                    &pending.active_run.run_id,
                    &pending.active_run.attempt_id,
                    &pending.intent.job_id,
                    &pending.intent.query_sha256,
                    reason,
                    Duration::from_secs(10),
                    history,
                )?;
            }
        }
    }
    runnel_core::commit::recover_before_run_with_history(
        control,
        pipeline_id,
        lease_policy.expired_before(clock.now()),
        history,
    )?;
    match runnel_core::commit::prior_terminal_snapshot_with_history(
        control,
        pipeline_id,
        run_id,
        history,
    )? {
        Some(PriorRun::Terminal(manifest)) => Ok(Some(*manifest)),
        Some(PriorRun::Active) => Err(RunFailure::Execution("pipeline_active")),
        Some(_) => Err(RunFailure::Execution("pipeline_active")),
        None => Ok(None),
    }
}

#[cfg(all(test, feature = "airbyte-import"))]
#[path = "../tests/unit/bigquery_run/drift_tests.rs"]
mod drift_tests;
#[cfg(test)]
#[path = "../tests/unit/bigquery_run/history_bounds.rs"]
mod history_bounds;
#[cfg(all(test, feature = "airbyte-import"))]
#[path = "../tests/unit/bigquery_run/staging_tests.rs"]
mod staging_tests;
