//! `runnel repair run`: extract the range of one repair and commit it window by window.
//!
//! The arguments are explicit: copy them from `repair plan`. The same arguments name the same
//! repair, so the same command continues it. A repair is a run of the pipeline (it takes the
//! pipeline's lease, has a run ID and a run record), so it goes through the destination's
//! runtime like `runnel run`, with the repair set on the plan.
use std::process::ExitCode;

use runnel_core::commit::{
    RepairDedup, RepairStatus, RunFailure, read_pointer_snapshot, stream_label,
    wait_for_yield_satisfied,
};
use runnel_core::destinations::RunInvocation;
use runnel_core::execution::{
    CancellationPort, RepairDisposition, RepairOptions, RepairRequest, RepairResolution, RepairStop,
};
use runnel_runtime::cancellation::{self, SignalCancellation};
use runnel_runtime::exit::{EXIT_SUCCESS, failed_exit_code, run_failure_exit_code};
use runnel_runtime::resources::ResourceArgs;
use runnel_runtime::result::{
    self, Console, Process, RunLogEvent, RunTerminalEvent, committed_attempt, emit_run_log_events,
    emit_run_terminal_event,
};
use uuid::Uuid;

use super::report::{Outcome, RunSummary};
use super::shared::{
    READ_TIMEOUT, RunArguments, YIELD_POLL, dedup_refusal_detail, open_failed, open_refusal_detail,
    open_store, refuse, snapshot_pipeline,
};
use super::{DedupArg, PipelineArgs};
use crate::commands::open::{Open, Opened, open_pipeline};
use runnel_core::destinations::ControlAccess;

#[derive(clap::Args)]
pub(crate) struct RunArgs {
    #[command(flatten)]
    target: PipelineArgs,
    /// The stream: its name, or `namespace/name`.
    #[arg(long)]
    stream: String,
    /// First instant of the range, included.
    #[arg(long)]
    from: String,
    /// Instant the range ends before, excluded.
    #[arg(long)]
    to: String,
    /// Which rows of a window are written [default `skip_existing` with a primary key, else `replace`; an append_deduped stream takes no value, and its own rule decides]
    #[arg(long, value_enum)]
    dedup: Option<DedupArg>,
    /// Length of one window, an ISO 8601 duration; it may change between runs of one repair.
    #[arg(long)]
    step: String,
    /// Allow a range that starts before the stream's start date.
    #[arg(long)]
    allow_before_start_date: bool,
    /// For an API that takes no window start or end: read each partition to the present in one
    /// window and keep only the rows of the range.
    #[arg(long)]
    client_side_range: bool,
    /// Run again, up to this many runs in all (1 to 1000), while each run succeeds and windows
    /// remain. Each run has its own deadline and limits.
    #[arg(long, default_value_t = 1)]
    max_runs: u32,
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    resources: ResourceArgs,
}

pub(crate) fn run(args: RunArgs) -> ExitCode {
    // First, so a SIGTERM that arrives while the repair is still loading cancels it.
    cancellation::reset();
    if cancellation::install_signal_handler().is_err() {
        return ExitCode::from(result::start_failed(
            &mut Process,
            args.json,
            None,
            None,
            "signal_handler_unavailable",
            None,
        ));
    }
    ExitCode::from(execute(args, &mut Process, &SignalCancellation))
}

fn execute(mut args: RunArgs, console: &mut dyn Console, cancelled: &dyn CancellationPort) -> u8 {
    let json = args.json;
    let given = args.target.pipeline.clone();
    let _snapshot = match snapshot_pipeline(&mut args.target.pipeline) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            console.err(&format!("runnel repair run configuration: {error}"));
            return runnel_runtime::exit::EXIT_NOT_STARTED;
        }
    };
    if !(1..=1000).contains(&args.max_runs) {
        return refuse(console, json, "max_runs_invalid", "");
    }
    let pin = runnel_runtime::invocation::configured_pipeline_digest();
    let Opened {
        mut loaded,
        runtime,
        prepared,
        mut http,
        mut secrets,
        mut clock,
        limits,
        control_database,
        control_bucket,
    } = match open_pipeline(&Open {
        pipeline: args.target.pipeline.as_deref(),
        control_database: None,
        resources: &args.resources,
        stream: Some(&args.stream),
        repair: true,
        pipeline_pin: pin.as_deref(),
        runs_sharing: 1,
    }) {
        Ok(opened) => opened,
        Err(failure) => return open_failed(console, json, failure),
    };
    let deadline_seconds = limits.elapsed.as_secs();
    if !runnel_core::commit::valid_run_deadline(deadline_seconds) {
        return refuse(console, json, "deadline_invalid", "");
    }
    let Some(runtime) = runtime else {
        return refuse(console, json, "destination_adapter_unavailable", "");
    };
    let supported = true;
    let mut store = match open_store(&*runtime, &loaded, ControlAccess::ReadWrite) {
        Ok(store) => Some(store),
        Err(code) => {
            return refuse(console, json, code, &open_refusal_detail(code, &loaded));
        }
    };
    let run_arguments = |resolution: &RepairResolution| RunArguments {
        pipeline: given
            .as_deref()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default(),
        stream: args.stream.clone(),
        from: resolution.from,
        to: resolution.to,
        dedup: resolution.dedup,
        step: resolution.step.clone(),
        allow_before_start_date: args.allow_before_start_date,
        client_side_range: args.client_side_range,
    };
    super::super::panic_hook::set_pipeline(&loaded.pipeline_id);
    let mut runs = 0u32;
    loop {
        let pointer = match store.as_mut() {
            Some(store) => match read_pointer_snapshot(store, &loaded.pipeline_id, READ_TIMEOUT) {
                Ok(pointer) => pointer,
                Err(error) => {
                    return refuse(
                        console,
                        json,
                        runnel_core::commit::safe_commit_error(&error),
                        "",
                    );
                }
            },
            None => None,
        };
        let now = runnel_core::execution::Clock::now(&clock);
        // A flag that is left out takes the value `plan` would print: the stream's own rule for an
        // `append_deduped` stream, else by its primary key.
        let dedup = args.dedup.map_or_else(
            || {
                loaded
                    .plan
                    .repair_defaults(&args.stream, now, pointer.as_ref())
                    .map_or(RepairDedup::Merge, |defaults| {
                        super::shared::default_dedup(
                            defaults.write_mode,
                            defaults.primary_key.is_empty(),
                        )
                        .0
                    })
            },
            DedupArg::dedup,
        );
        let request = RepairRequest {
            pipeline_id: &loaded.pipeline_id,
            stream: &args.stream,
            from: &args.from,
            to: &args.to,
            step: &args.step,
            dedup,
            allow_before_start_date: args.allow_before_start_date,
            destination_supported: supported,
            now,
        };
        let options = RepairOptions {
            client_side_range: args.client_side_range,
        };
        let resolution = match loaded
            .plan
            .resolve_repair_with(&request, pointer.as_ref(), options)
        {
            Ok(resolution) => resolution,
            Err(refusal) => {
                return refuse(console, json, refusal.code.code(), &refusal.detail);
            }
        };
        if let Some(defaults) = loaded
            .plan
            .repair_defaults(&args.stream, request.now, pointer.as_ref())
            .ok()
            && let Err(code) = super::shared::dedup_supported(
                &*runtime,
                &loaded,
                resolution.dedup,
                &defaults.cursor_field,
                &defaults.primary_key,
            )
        {
            return refuse(
                console,
                json,
                code,
                &dedup_refusal_detail(code, resolution.dedup),
            );
        }
        if let Err(refusal) = super::shared::bounds_supported(&*runtime, &loaded, &resolution) {
            return refuse(console, json, refusal.code.code(), &refusal.detail);
        }
        let entry_of = |pointer: &Option<runnel_core::commit::CommitPointer>| {
            pointer
                .as_ref()
                .and_then(|pointer| pointer.repairs.as_ref())
                .and_then(|repairs| repairs.entry_by_key(&resolution.key))
                .cloned()
        };
        let before = entry_of(&pointer);
        let arguments = run_arguments(&resolution);
        let known_repair_id = match &resolution.disposition {
            RepairDisposition::Continue { id, .. } | RepairDisposition::Complete { id } => {
                Some(id.clone())
            }
            RepairDisposition::New => None,
        };
        let base = Outcome {
            stream: stream_label(&resolution.stream),
            from: resolution.from,
            to: resolution.to,
            dedup: resolution.dedup.as_str(),
            step: resolution.step.clone(),
            known_repair_id,
            run_id: resolution.run_id.clone(),
            before: before.as_ref(),
            after: None,
            run: None,
            runs,
            windows_remaining: 0,
            arguments: &arguments,
        };
        // A repair that is complete is answered without a run, a claim or a request.
        if matches!(resolution.disposition, RepairDisposition::Complete { .. }) {
            print(
                console,
                json,
                &Outcome {
                    after: before.as_ref(),
                    ..base
                },
            );
            return EXIT_SUCCESS;
        }
        runs += 1;
        let run_id = resolution
            .run_id
            .clone()
            .expect("an open repair has its run's ID");
        loaded.plan.set_repair(resolution.clone());
        let attempt_id = Uuid::new_v4().to_string();
        emit_run_log_events(
            &loaded,
            log_event(&run_id, &attempt_id, "invocation", "started", None, None),
        );
        let started = std::time::Instant::now();
        let _ = runnel_core::sources::failure::take_failure();
        let result = {
            let owner = format!("local-{attempt_id}");
            runtime.run(
                RunInvocation {
                    loaded: &loaded,
                    run_id: &run_id,
                    attempt_id: &attempt_id,
                    owner: &owner,
                    limits: &limits,
                    deadline_seconds,
                    instance: runnel_runtime::resources::instance_limits(),
                    control_bucket: &control_bucket,
                    control_database,
                    http: &mut *http,
                    secrets: &mut secrets,
                    clock: &mut clock,
                    cancellation: cancelled,
                },
                prepared.as_ref(),
            )
        };
        let step_failure = runnel_core::sources::failure::take_failure();
        let (state, error_code) = runnel_core::commit::run_outcome_state(&result);
        let step_failure = result::is_failure_state(state).then(|| {
            step_failure.unwrap_or_else(|| runnel_core::sources::failure::unrecorded(error_code))
        });
        if !json && let Some(failure) = &step_failure {
            console.err(&failure.to_string());
        }
        let committed = committed_attempt(&result);
        emit_run_log_events(
            &loaded,
            log_event(&run_id, &attempt_id, "run", state, error_code, committed),
        );
        let records = result
            .as_ref()
            .map_or(0, |(manifest, _)| manifest.counts.records);
        let output_objects = result
            .as_ref()
            .map_or(0, |(manifest, _)| manifest.counts.output_objects);
        emit_run_terminal_event(
            &loaded,
            RunTerminalEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id: committed,
                state,
                reused: false,
                idle: false,
                streams_selected: loaded.plan.selected_stream_descriptors().len(),
                records,
                output_objects,
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                error_code,
                http_error: None,
                execution_failure: None,
                step_failure: step_failure.as_ref(),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: None,
                published: None,
            },
        );
        let after_pointer = store.as_mut().and_then(|store| {
            read_pointer_snapshot(store, &loaded.pipeline_id, READ_TIMEOUT)
                .ok()
                .flatten()
        });
        let after = entry_of(&after_pointer);
        let remaining = after.as_ref().map_or(0, |entry| {
            if entry.status == RepairStatus::Complete {
                0
            } else {
                // For a stream with partitions this is what each partition still has to read; the
                // entry stays open until the last partition is done.
                resolution
                    .windows_from(entry.done_through)
                    .map_or(0, |windows| windows.len() as u64)
            }
        });
        let ended_well = matches!(&result, Ok((manifest, _)) if manifest.status == runnel_core::commit::TerminalStatus::Succeeded);
        let more = ended_well && remaining > 0 && runs < args.max_runs && !cancelled.is_cancelled();
        let yielded =
            matches!(&result, Ok((manifest, _)) if manifest.repair_stop == Some(RepairStop::Yield));
        let summary = RunSummary {
            state: match state {
                "succeeded" => "succeeded",
                "cancelled" => "cancelled",
                "unknown" => "unknown",
                _ => "failed",
            },
            error_code: error_code.map(str::to_owned),
            stop: result
                .as_ref()
                .ok()
                .and_then(|(manifest, _)| manifest.repair_stop),
            manifest: result.as_ref().ok().map(|(manifest, _)| manifest),
        };
        let report = Outcome {
            after: after.as_ref(),
            run: Some(summary),
            runs,
            windows_remaining: remaining,
            ..base
        };
        if more {
            if !json {
                print(console, false, &report);
            }
            // A run that stepped aside for a live run is followed by one that waits for it: until
            // the live run has started, or one deadline of this repair at most.
            if yielded && let Some(store) = store.as_mut() {
                let begun = std::time::Instant::now();
                let _ = wait_for_yield_satisfied(
                    store,
                    &loaded.pipeline_id,
                    READ_TIMEOUT,
                    std::time::Duration::from_secs(deadline_seconds),
                    YIELD_POLL,
                    &mut || begun.elapsed(),
                    &mut std::thread::sleep,
                    &|| cancelled.is_cancelled(),
                );
            }
            continue;
        }
        print(console, json, &report);
        return match &result {
            Ok((manifest, _)) => {
                let state = match manifest.status {
                    runnel_core::commit::TerminalStatus::Succeeded => "succeeded",
                    runnel_core::commit::TerminalStatus::Failed => "failed",
                    runnel_core::commit::TerminalStatus::Cancelled => "cancelled",
                };
                failed_exit_code(state).unwrap_or(EXIT_SUCCESS)
            }
            Err(_) => run_failure_exit_code(state, error_code),
        };
    }
}

fn log_event<'a>(
    run_id: &'a str,
    invocation_id: &'a str,
    phase: &'static str,
    state: &'static str,
    error_code: Option<&'a str>,
    committed_attempt_id: Option<&'a str>,
) -> RunLogEvent<'a> {
    RunLogEvent {
        run_id,
        invocation_id,
        committed_attempt_id,
        phase,
        state,
        error_code,
        http_error: None,
        execution_failure: None,
        step_failure: None,
        history_error: None,
        execution_reference: None,
        published: None,
    }
}

/// Print one invocation's outcome as text, or as the one JSON document.
fn print(console: &mut dyn Console, json: bool, outcome: &Outcome<'_>) {
    if json {
        console.out(&outcome.value().to_string());
    } else {
        for line in outcome.lines() {
            console.out(&line);
        }
    }
}
