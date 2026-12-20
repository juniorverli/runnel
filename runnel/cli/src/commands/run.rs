//! `runnel run`: execute and publish one complete run through the configured
//! destination adapter.
//!
//! Run, recovery, and publication outcomes are decided by the core
//! (`runnel_core::commit`) and by the destination's runtime
//! (`runnel_core::destinations::DestinationRuntime`). This module selects the
//! runtime by destination type, composes its ports, and projects the outcome to
//! output, lifecycle logs, and the exit code.
#[cfg(test)]
use runnel_runtime::cloud_execution::cloud_run_execution_reference_from;
use runnel_runtime::cloud_execution::{attach_cloud_run_execution, cloud_run_execution_reference};

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use runnel_core::commit::RunFailure;
use runnel_core::destinations::RunInvocation;
use runnel_core::execution::{CancellationPort, RequestObserver};
use runnel_runtime::cancellation::{self, SignalCancellation};
use runnel_runtime::exit::{
    EXIT_NOT_STARTED, EXIT_SUCCESS, failed_exit_code, run_failure_exit_code,
};
#[cfg(test)]
pub(super) use runnel_runtime::invocation::logical_run_id;
use runnel_runtime::invocation::{chained_run_id, runs_again};
use runnel_runtime::result::{
    self, Console, Process, RunLogEvent, RunTerminalEvent, committed_attempt, emit_run_log_events,
    emit_run_terminal_event, idle_published, run_resources_event,
};
#[cfg(test)]
use runnel_runtime::result::{run_error_value, run_lifecycle_event};
use uuid::Uuid;

use super::log;
use super::resources::{self, ResourceArgs};
use super::telemetry::{Telemetry, Timeline};
use super::{configured_pipeline_digest, valid_idempotency_key};

#[derive(clap::Args)]
pub(crate) struct RunArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long)]
    pipeline: Option<PathBuf>,
    /// Names this run: a run started again with the same key returns the outcome of the first
    /// instead of running twice.
    #[arg(long)]
    idempotency_key: Option<String>,
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    resources: ResourceArgs,
    /// Run again, up to this many runs in all (1 to 1000), while each succeeds leaving
    /// windows for the next (`windows_remaining`): a backfill continues in this process, each
    /// run committing what it read. Each run has its own deadline and limits.
    #[arg(long, default_value_t = 1)]
    max_runs: u32,
    #[command(flatten)]
    webhook: super::webhook::WebhookArgs,
}

pub(crate) fn run(mut args: RunArgs) -> ExitCode {
    // First, so a SIGTERM that arrives while the run is still loading (a stopping `serve` hands
    // its own on at once) cancels it instead of killing it.
    cancellation::reset();
    let telemetry = Telemetry::from_environment();
    if cancellation::install_signal_handler().is_err() {
        let code = start_failed(
            &mut Process,
            &telemetry,
            args.json,
            None,
            None,
            "signal_handler_unavailable",
            None,
        );
        telemetry.shutdown();
        return ExitCode::from(code);
    }
    if let Some(pipeline) = args.pipeline.as_deref() {
        args.pipeline = Some(super::config_dir::resolve_pipeline(pipeline));
    }
    let _snapshot = match args
        .pipeline
        .as_deref()
        .map(super::config_snapshot::load)
        .transpose()
    {
        Ok(snapshot) => snapshot.flatten(),
        Err(error) => {
            eprintln!("runnel run configuration: {error}");
            telemetry.shutdown();
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    if let Some(snapshot) = &_snapshot {
        args.pipeline = Some(snapshot.pipeline.clone());
    }
    let host = RunHost {
        cancellation: &SignalCancellation,
        telemetry: &telemetry,
        pipeline_pin: configured_pipeline_digest(),
        runs_sharing: 1,
        request_observer: None,
        process_context: true,
    };
    let code = execute(&args, &mut Process, &host);
    telemetry.shutdown();
    ExitCode::from(code)
}

/// What the process that runs a run supplies: `runnel run` gives its own signal flag, telemetry and
/// pin, and a `runnel serve` that hosts several pipelines gives its stop flag, its one telemetry,
/// each pipeline's pin and its share of the memory.
pub(crate) struct RunHost<'a> {
    pub(crate) cancellation: &'a dyn CancellationPort,
    pub(crate) telemetry: &'a Telemetry,
    /// The SHA-256 the Pipeline document must have, when one is pinned.
    pub(crate) pipeline_pin: Option<String>,
    /// The runs that share the process's memory budget: each takes `1 / runs_sharing` of it.
    pub(crate) runs_sharing: u32,
    /// Observes the run's requests in place of the telemetry's own observer.
    pub(crate) request_observer: Option<Arc<dyn RequestObserver>>,
    /// Whether this run is the only one of its process, so the panic hook may name it.
    pub(crate) process_context: bool,
}

/// One `runnel run` with arguments built by a host: the pipeline document and the idempotency
/// key. Its answer is the JSON `runnel run --json` prints, captured in `console`.
pub(crate) fn hosted_run_args(
    pipeline: PathBuf,
    idempotency_key: String,
    resources: ResourceArgs,
) -> RunArgs {
    RunArgs {
        pipeline: Some(pipeline),
        idempotency_key: Some(idempotency_key),
        json: true,
        resources,
        max_runs: 1,
        webhook: super::webhook::WebhookArgs::default(),
    }
}

/// The body of `runnel run`, for the process or a host: its exit code, with every line of output in
/// `console`.
pub(crate) fn execute(args: &RunArgs, console: &mut dyn Console, host: &RunHost<'_>) -> u8 {
    let mut timeline = Timeline::start();
    let telemetry = host.telemetry;
    let super::open::Opened {
        mut loaded,
        runtime,
        prepared,
        mut http,
        mut secrets,
        mut clock,
        limits,
        control_database,
        control_bucket,
    } = match super::open::open_pipeline(&super::open::Open {
        pipeline: args.pipeline.as_deref(),
        control_database: None,
        resources: &args.resources,
        stream: None,
        repair: false,
        pipeline_pin: host.pipeline_pin.as_deref(),
        runs_sharing: host.runs_sharing,
    }) {
        Ok(opened) => opened,
        Err(super::open::OpenFailure::Start { code, details }) => {
            return start_failed(console, telemetry, args.json, None, None, &code, details);
        }
        Err(super::open::OpenFailure::Resources(resources)) => {
            telemetry.record_start_failure("resources");
            return result::resources_invalid(console, args.json, &resources);
        }
        Err(super::open::OpenFailure::Refused { code, .. }) => {
            return start_failed(console, telemetry, args.json, None, None, code, None);
        }
    };
    let deadline_seconds = limits.elapsed.as_secs();
    let generated_idempotency_key = args
        .idempotency_key
        .is_none()
        .then(|| Uuid::new_v4().to_string());
    let idempotency_key = args
        .idempotency_key
        .clone()
        .or_else(|| generated_idempotency_key.clone())
        .expect("one idempotency key was selected");
    let display_idempotency_key = generated_idempotency_key.as_deref();
    if !valid_idempotency_key(&idempotency_key) {
        return start_failed(
            console,
            telemetry,
            args.json,
            None,
            None,
            "RNL-RUN-IDEMPOTENCY-KEY-INVALID",
            None,
        );
    }
    if !runnel_core::commit::valid_run_deadline(deadline_seconds) {
        return start_failed(
            console,
            telemetry,
            args.json,
            None,
            display_idempotency_key,
            "deadline_invalid",
            None,
        );
    }
    if !(1..=1000).contains(&args.max_runs) {
        return start_failed(
            console,
            telemetry,
            args.json,
            None,
            display_idempotency_key,
            "RNL-RUN-MAX-RUNS-INVALID",
            None,
        );
    }
    let execution_reference = cloud_run_execution_reference();
    attach_cloud_run_execution(&mut loaded, execution_reference.clone());
    // The hosts the source may reach over plain HTTP. Not empty only when the pipeline opted in.
    let insecure_hosts = loaded.plan.insecure_http_hosts().entries();
    let insecure = !insecure_hosts.is_empty();
    if host.process_context {
        super::panic_hook::set_pipeline(&loaded.pipeline_id);
    }
    timeline.mark_loaded();
    // The listener of a webhook stream (none for any other pipeline) lives as long as the
    // chain of runs, and answers what it still owes when the chain ends.
    let _webhook = match super::webhook::start(&loaded.plan, &mut secrets, &args.webhook) {
        Ok(listener) => listener,
        Err(error) => {
            return start_failed(
                console,
                telemetry,
                args.json,
                None,
                display_idempotency_key,
                error.code(),
                None,
            );
        }
    };
    // A streaming plan runs one micro-batch per run for as long as its session lasts: the stream's
    // own maximum duration, its end or a signal stops the chain, not the run count.
    let max_runs = if loaded.plan.reads_streams() {
        u32::MAX
    } else {
        args.max_runs
    };
    let mut runs = 0;
    // Every run of the chain, in order: `--json` prints one object for the chain, which lists them.
    let mut run_ids: Vec<String> = Vec::new();
    loop {
        runs += 1;
        let run_id = chained_run_id(&loaded.pipeline_id, &idempotency_key, runs);
        run_ids.push(run_id.clone());
        if host.process_context {
            super::panic_hook::set_run(&run_id);
        }
        let attempt_id = Uuid::new_v4().to_string();
        // The instance is read only when the event is printed.
        if log::enabled("DEBUG") {
            let mut event = run_resources_event(
                &run_id,
                resources::instance_limits(),
                loaded.plan.resources(),
            );
            event["pipeline_id"] = serde_json::json!(loaded.pipeline_id);
            log::emit(&event);
        }
        // Said once per run, before anything is sent: plain HTTP is in use for these hosts.
        if insecure {
            log::emit(&super::insecure_transport::run_event(
                &run_id,
                &loaded.pipeline_id,
                &insecure_hosts,
            ));
        }
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id: None,
                phase: "invocation",
                state: "started",
                error_code: None,
                http_error: None,
                execution_failure: None,
                step_failure: None,
                history_error: None,
                execution_reference: execution_reference.as_deref(),
                published: None,
            },
        );
        let times = timeline.for_run(runs);
        let observer = match &host.request_observer {
            Some(observer) => Some(Arc::clone(observer)),
            None => telemetry.request_observer_for(&loaded.pipeline_id),
        };
        loaded.plan.set_request_observer(Some(Arc::new(
            super::credential_log::CredentialLog::new(observer, &run_id, &loaded.pipeline_id),
        )));
        loaded
            .plan
            .set_freshness_observer(telemetry.freshness_observer());
        #[cfg(feature = "otel")]
        let run_trace = if host.process_context {
            telemetry.begin_run(&loaded.pipeline_id, &idempotency_key, times.started)
        } else {
            telemetry.begin_run_with_parent(
                &loaded.pipeline_id,
                &idempotency_key,
                times.started,
                &opentelemetry::Context::current(),
            )
        };
        #[cfg(not(feature = "otel"))]
        let run_trace = telemetry.begin_run(&loaded.pipeline_id, &idempotency_key, times.started);
        let run_started = std::time::Instant::now();
        #[allow(clippy::redundant_closure_call)]
        // A note left by an earlier run of this process is not this run's.
        let _ = runnel_core::sources::failure::take_failure();
        let _ = runnel_core::schema_drift::take_applied();
        let _ = runnel_core::schema_drift::take_refused();
        let _ = runnel_core::schema_drift::take_undeclared();
        let _ = runnel_core::schema_drift::take_coerced();
        let _ = runnel_core::commit::identity_change::take_changed();
        let _ = runnel_core::run_progress::take();
        let result = (|| {
            // Validation rejects a destination this build left out, so this fails closed only if
            // that guarantee is ever broken.
            let runtime = runtime.as_ref().ok_or(RunFailure::Adapter)?;
            let owner = format!("local-{attempt_id}");
            runtime.run(
                RunInvocation {
                    loaded: &loaded,
                    run_id: &run_id,
                    attempt_id: &attempt_id,
                    owner: &owner,
                    limits: &limits,
                    deadline_seconds,
                    instance: resources::instance_limits(),
                    control_bucket: &control_bucket,
                    control_database,
                    http: &mut *http,
                    secrets: &mut secrets,
                    clock: &mut clock,
                    cancellation: host.cancellation,
                },
                prepared.as_ref(),
            )
        })();
        let step_failure = runnel_core::sources::failure::take_failure();
        // What the schema drift check decided for this run: a refusal is printed with the field
        // and the types it names, and an applied change goes into the run's status output.
        let drift_applied = runnel_core::schema_drift::take_applied();
        // The fields the records carried that no column holds (`schema_drift.undeclared`): each
        // report is an event, and the ones the run went on from are warnings in its output.
        let drift_undeclared = runnel_core::schema_drift::take_undeclared();
        super::telemetry::emit_schema_undeclared(&run_id, &loaded.pipeline_id, &drift_undeclared);
        super::telemetry::emit_schema_coerced(
            &run_id,
            &loaded.pipeline_id,
            &runnel_core::schema_drift::take_coerced(),
        );
        super::telemetry::emit_stream_definition_changes(
            &run_id,
            &loaded.pipeline_id,
            &runnel_core::commit::identity_change::take_changed(),
        );
        let undeclared_warnings = drift_undeclared
            .into_iter()
            .filter(|report| report.outcome == "reported")
            .collect::<Vec<_>>();
        // The streams that answered `304 Not Modified`: the run read nothing of them.
        let not_modified = runnel_core::execution::take_not_modified();
        // Whether the run moved a cursor or wrote a record: reported only for a run that did the
        // work and succeeded, never for a stored outcome returned for the same key.
        let progress = runnel_core::run_progress::take().filter(|_| {
            matches!(
                &result,
                Ok((manifest, false))
                    if manifest.status == runnel_core::commit::TerminalStatus::Succeeded
            )
        });
        if let Some(progress) = &progress {
            super::telemetry::emit_no_progress(&run_id, &loaded.pipeline_id, progress);
            telemetry.record_no_progress(&run_trace, &loaded.pipeline_id, progress);
        }
        print_schema_drift_refusals(console, args.json);
        let (terminal_state, error_code) = runnel_core::commit::run_outcome_state(&result);
        let is_reused = matches!(&result, Ok((_, true)));
        let quality = super::quality::last_report(&loaded, is_reused);
        let schema_validation = super::schema_validation::last(&loaded, is_reused);
        let emitted_step_failure = result::is_failure_state(terminal_state).then(|| {
            step_failure
                .clone()
                .unwrap_or_else(|| runnel_core::sources::failure::unrecorded(error_code))
        });
        if !args.json
            && !is_reused
            && let Some(failure) = &emitted_step_failure
        {
            console.err(&failure.to_string());
        }
        let committed_attempt_id = committed_attempt(&result);
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id,
                phase: "run",
                state: terminal_state,
                error_code,
                http_error: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.http_error.as_ref()),
                execution_failure: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.execution_failure.as_ref()),
                step_failure: emitted_step_failure.as_ref(),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: execution_reference.as_deref(),
                published: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| idle_published(manifest)),
            },
        );
        let duration_ms = run_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        let (records, output_objects, idle) = match &result {
            Ok((manifest, _)) => (
                manifest.counts.records,
                manifest.counts.output_objects,
                manifest.idle.is_some(),
            ),
            Err(_) => (0, 0, false),
        };
        emit_run_terminal_event(
            &loaded,
            RunTerminalEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id,
                state: terminal_state,
                reused: is_reused,
                idle,
                streams_selected: loaded.plan.selected_stream_descriptors().len(),
                records,
                output_objects,
                duration_ms,
                error_code,
                http_error: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.http_error.as_ref()),
                execution_failure: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.execution_failure.as_ref()),
                step_failure: emitted_step_failure.as_ref(),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: execution_reference.as_deref(),
                published: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| idle_published(manifest)),
            },
        );
        telemetry.record_result(&loaded, &run_id, &result, times, run_trace);
        // The code of a failed run borrows from the result, which the match below takes apart.
        let failure_exit = run_failure_exit_code(terminal_state, error_code);
        match result {
            Ok((manifest, reused)) => {
                if runs_again(&manifest, runs, max_runs, host.cancellation.is_cancelled()) {
                    if !args.json {
                        print_run_result(
                            console,
                            &manifest,
                            false,
                            reused,
                            display_idempotency_key,
                            insecure,
                            ResultNotes {
                                quality: quality.as_ref(),
                                schema_validation: &schema_validation,
                                schema_changes: &drift_applied,
                                schema_undeclared: &undeclared_warnings,
                                not_modified: &not_modified,
                                progress: progress.as_ref(),
                            },
                        );
                    }
                    continue;
                }
                if args.json && runs > 1 {
                    let mut value = run_result_value(&manifest, reused, display_idempotency_key);
                    super::insecure_transport::mark_result(&mut value, insecure);
                    super::quality::mark_result(&mut value, quality.as_ref());
                    super::schema_validation::mark_result(&mut value, &schema_validation);
                    mark_not_modified(&mut value, &manifest, &not_modified);
                    mark_progress(&mut value, &manifest, progress.as_ref());
                    value["runs"] = serde_json::json!(runs);
                    value["run_ids"] = serde_json::json!(run_ids);
                    console.out(&value.to_string());
                } else {
                    print_run_result(
                        console,
                        &manifest,
                        args.json,
                        reused,
                        display_idempotency_key,
                        insecure,
                        ResultNotes {
                            quality: quality.as_ref(),
                            schema_validation: &schema_validation,
                            schema_changes: &drift_applied,
                            schema_undeclared: &undeclared_warnings,
                            not_modified: &not_modified,
                            progress: progress.as_ref(),
                        },
                    );
                }
                // A stored outcome returned for the same key keeps its own status.
                let outcome = match manifest.status {
                    runnel_core::commit::TerminalStatus::Succeeded => "succeeded",
                    runnel_core::commit::TerminalStatus::Failed => "failed",
                    runnel_core::commit::TerminalStatus::Cancelled => "cancelled",
                };
                if let Some(code) = failed_exit_code(outcome) {
                    return code;
                }
            }
            Err(failure) => {
                print_run_error_with_history(
                    console,
                    args.json,
                    Some(&run_id),
                    display_idempotency_key,
                    failure.safe_code(),
                    runnel_core::execution::quality_failure(&loaded.plan)
                        .filter(|_| failure.safe_code() == runnel_core::quality::CODE_CHECK_FAILED),
                    failure.history_diagnostic(),
                    &run_ids,
                );
                return failure_exit;
            }
        }
        break;
    }
    EXIT_SUCCESS
}

/// The exit code of a run that could not start: `2`, after its failure is printed, logged as an
/// event and counted by its closed class. Exit code `2` stays reserved for input or configuration the
/// run could not start from.
fn start_failed(
    console: &mut dyn Console,
    telemetry: &Telemetry,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<runnel_core::ValidationFailure>,
) -> u8 {
    telemetry.record_start_failure(result::start_failure_class(code, details.is_some()));
    result::start_failed(console, json, run_id, idempotency_key, code, details)
}

/// What a run reports beyond its manifest: the quality results, what it validated of each stream's
/// records, the schema changes it applied and the streams that answered `304 Not Modified`.
struct ResultNotes<'a> {
    quality: Option<&'a runnel_core::quality::QualityReport>,
    schema_validation:
        &'a std::collections::BTreeMap<String, runnel_core::execution::SchemaValidation>,
    schema_changes: &'a [runnel_core::schema_drift::DriftDiagnostic],
    /// The fields the records carried that the schema does not declare, under `warn`.
    schema_undeclared: &'a [runnel_core::schema_drift::DriftDiagnostic],
    not_modified: &'a [String],
    /// What the run moved, when it did the work and succeeded.
    progress: Option<&'a runnel_core::run_progress::RunProgress>,
}

/// Add the streams of a succeeded run that answered `304 Not Modified` as `not_modified`: the
/// source had nothing new, which is why the run is idle.
fn mark_not_modified(
    value: &mut serde_json::Value,
    manifest: &runnel_core::commit::RunManifest,
    not_modified: &[String],
) {
    if manifest.status == runnel_core::commit::TerminalStatus::Succeeded && !not_modified.is_empty()
    {
        value["not_modified"] = serde_json::json!(not_modified);
    }
}

/// Add what a run that succeeded moved: `progress: false` with each stream's reason and the
/// warning (`RNL-RUN-NO-PROGRESS`) when a stream could have moved, and the full-refresh streams
/// that read no row as `empty_streams`.
fn mark_progress(
    value: &mut serde_json::Value,
    manifest: &runnel_core::commit::RunManifest,
    progress: Option<&runnel_core::run_progress::RunProgress>,
) {
    // A run that did the work reports what it assessed; a stored outcome returned for the same key
    // reports what its record kept, and says nothing when the record predates the field.
    if manifest.status == runnel_core::commit::TerminalStatus::Succeeded
        && let Some(progress) = progress.or(manifest.run_progress.as_ref())
    {
        progress.mark_result(value);
    }
}

fn print_run_result(
    console: &mut dyn Console,
    manifest: &runnel_core::commit::RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
    insecure: bool,
    notes: ResultNotes<'_>,
) {
    let ResultNotes {
        quality,
        schema_validation,
        schema_changes,
        schema_undeclared,
        not_modified,
        progress,
    } = notes;
    result::print_run_result_with(
        console,
        manifest,
        json,
        reused,
        idempotency_key,
        insecure,
        |_| None,
        |manifest| {
            let mut lines = result::describe_outputs(manifest).lines;
            lines.extend(schema_changes.iter().map(|change| {
                format!(
                    "Schema change applied ({}): {}",
                    change.code, change.message
                )
            }));
            lines.extend(
                schema_undeclared
                    .iter()
                    .map(|report| format!("Schema warning ({}): {}", report.code, report.message)),
            );
            lines
        },
        |value| {
            super::insecure_transport::mark_result(value, insecure);
            super::quality::mark_result(value, quality);
            super::schema_validation::mark_result(value, schema_validation);
            mark_not_modified(value, manifest, not_modified);
            mark_progress(value, manifest, progress);
            if manifest.status == runnel_core::commit::TerminalStatus::Succeeded
                && !schema_changes.is_empty()
            {
                value["schema_changes"] = serde_json::json!(schema_changes);
            }
            if manifest.status == runnel_core::commit::TerminalStatus::Succeeded
                && !schema_undeclared.is_empty()
            {
                value["schema_undeclared"] = serde_json::json!(schema_undeclared);
            }
        },
    );
    // After the result, so an idle run (which prints no output lines) names the stream too.
    if !json && manifest.status == runnel_core::commit::TerminalStatus::Succeeded {
        for stream in not_modified {
            console.out(&format!("Not modified at the source: {stream}"));
        }
    }
    if !json
        && manifest.status == runnel_core::commit::TerminalStatus::Succeeded
        && let Some(progress) = progress
    {
        for stream in &progress.empty {
            console.out(&format!("Empty at the source: {stream}"));
        }
        // The warning goes to stderr: the result stays what a script reads from stdout.
        for line in progress.lines() {
            console.err(&line);
        }
    }
    if let Some(report) = quality.filter(|_| !json) {
        super::quality::print_lines(console, report);
    }
    if !json {
        super::schema_validation::print_lines(console, schema_validation);
    }
}

/// Print the schema drift changes the run refused, one line of JSON each with `--json`, and the
/// message and what to do about it otherwise. They are noted by the check that ended the run.
fn print_schema_drift_refusals(console: &mut dyn Console, json: bool) {
    for refusal in runnel_core::schema_drift::take_refused() {
        if json {
            if let Ok(line) = serde_json::to_string(&refusal) {
                console.err(&line);
            }
        } else {
            console.err(&format!("{}: {}", refusal.code, refusal.message));
            if !refusal.action.is_empty() {
                console.err(&format!("What to do: {}", refusal.action));
            }
        }
    }
}

#[cfg_attr(not(test), allow(dead_code))]
fn run_result_value(
    manifest: &runnel_core::commit::RunManifest,
    reused: bool,
    idempotency_key: Option<&str>,
) -> serde_json::Value {
    result::run_result_value_with(manifest, reused, idempotency_key, |_| None)
}

#[allow(clippy::too_many_arguments)]
fn print_run_error_with_history(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<runnel_core::ValidationFailure>,
    history_error: Option<&runnel_core::commit::HistoryReadDiagnostic>,
    run_ids: &[String],
) {
    result::print_run_error_in_chain(
        console,
        json,
        run_id,
        idempotency_key,
        code,
        details,
        history_error,
        run_ids,
    );
}

#[cfg(test)]
#[path = "../../tests/unit/commands/run/tests.rs"]
mod tests;
#[cfg(all(test, feature = "gcs", feature = "http"))]
use runnel_runtime::object::run_with_ports;

#[cfg(test)]
#[path = "../../tests/unit/commands/run/event_tests.rs"]
mod event_tests;
