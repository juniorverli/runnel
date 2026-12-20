//! `runnel-enrich status`: what a stage holds in its control area, read and never changed.
//!
//! The command lists the batch jobs of the stage with their phase, the holds the installation's
//! ledger keeps for batch jobs and for running runs, and the tokens used in the period at
//! each level. It reads only the stage's control records and the ledger's entries of the current
//! period. It calls no model, asks no provider for the state of a job, reads no prediction, writes
//! nothing, releases nothing and submits nothing: to move a job along, run `runnel-enrich run`; to take
//! back a hold nobody settled, run `runnel-enrich ledger release`.
//!
//! A job's phase is the last one a run recorded. A job that finished at the provider since the last
//! poll is still `open` here, and `next_poll_after` says when a run asks again.

use std::path::PathBuf;
use std::process::ExitCode;

use chrono::{DateTime, Duration, Utc};
use runnel_enrich::Mode;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use runnel_runtime::result::{Console, Process};
use serde_json::{Value, json};

use crate::batch::records::{BatchState, JobPhase, JobRecord, jobs_in, state_in};
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{Valid, check_block};
use crate::{ledger, limits};

/// The version of the `--json` shape.
const SCHEMA_VERSION: u64 = 1;

/// The flags of `runnel-enrich status`.
#[derive(clap::Args, Clone, Default)]
pub struct StatusArgs {
    /// Pipeline document that holds the `enrich` stage. It names its source and destination
    /// documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to read: its key under `enrich`. Needed only when the Pipeline
    /// holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Print the status as JSON.
    #[arg(long)]
    pub json: bool,
}

fn refuse(console: &mut dyn Console, json: bool, diagnostics: &[runnel_enrich::Diagnostic]) -> u8 {
    if json {
        console.err(&serde_json::to_string(diagnostics).expect("diagnostics serialize"));
    } else {
        for diagnostic in diagnostics {
            console.err_raw(&format!("{diagnostic}\n"));
        }
    }
    EXIT_NOT_STARTED
}

fn store_failed(stage: &str, detail: String) -> runnel_enrich::Diagnostic {
    runnel_enrich::Diagnostic::new(
        "ENR-SPEND-STORE-FAILED",
        "destination",
        format!("{}/budget", limits::stage_pointer(stage)),
        "The store that records billed model usage cannot be read, so the stage's status is unknown.",
    )
    .with_detail(detail)
}

fn ledger_failed(detail: String) -> runnel_enrich::Diagnostic {
    runnel_enrich::Diagnostic::new(
        "ENR-TOKEN-LEDGER-UNREACHABLE",
        "pipeline",
        "/environment/RUNNEL_TOKEN_LEDGER",
        "The installation's token ledger cannot be read, so its holds and its use are unknown.",
    )
    .with_detail(detail)
}

fn stamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// `last` plus `seconds`, as the run's cadence reads it: a time never seen is due now.
fn after(last: Option<&str>, seconds: u32) -> Option<String> {
    let last = DateTime::parse_from_rfc3339(last?).ok()?;
    Some(stamp(
        last.with_timezone(&Utc) + Duration::seconds(i64::from(seconds)),
    ))
}

fn phase_name(phase: JobPhase) -> &'static str {
    match phase {
        JobPhase::Created => "created",
        JobPhase::Open => "open",
        JobPhase::Succeeded => "succeeded",
        JobPhase::Failed => "failed",
    }
}

/// A job that a run still has to collect or recover.
fn is_open(job: &JobRecord) -> bool {
    matches!(job.phase, JobPhase::Created | JobPhase::Open)
}

fn job_value(job: &JobRecord) -> Value {
    json!({
        "id": job.id,
        "table": job.table,
        "model": job.model,
        "phase": phase_name(job.phase),
        "attempt": job.attempt,
        "calls": job.calls,
        "created_at": job.created_at,
        "finished_at": job.finished_at,
        "error": job.error,
        "estimated_tokens": job.estimated_tokens,
        "reserved_in": job.reservation,
        "accounted": job.accounted,
    })
}

/// What the stage's control area holds.
struct Found {
    jobs: Vec<JobRecord>,
    state: BatchState,
    failed_calls: usize,
}

fn read_found(
    results: Option<&ResultStore<runnel_core::destinations::DestinationStore>>,
    stage: &str,
) -> Result<Found, String> {
    let Some(results) = results else {
        return Ok(Found {
            jobs: Vec::new(),
            state: BatchState::default(),
            failed_calls: 0,
        });
    };
    let mut jobs: Vec<JobRecord> = jobs_in(results, stage)?
        .into_iter()
        .map(|(job, _)| job)
        .collect();
    jobs.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));
    Ok(Found {
        jobs,
        state: state_in(results, stage)?,
        failed_calls: results
            .list_objects(&format!("enrich/{stage}/batch/failures/"))?
            .len(),
    })
}

fn entry_value(entry: &ledger::EntryView) -> Value {
    json!({
        "entry": entry.entry,
        "kind": if entry.is_job() { "batch_job" } else { "run" },
        "reserved": entry.reserved,
        "used": entry.used,
    })
}

fn batch_value(valid: &Valid, found: &Found) -> Value {
    let Some(config) = valid.block.batch else {
        return Value::Null;
    };
    let open = found.jobs.iter().filter(|job| is_open(job)).count();
    json!({
        "open_jobs": open,
        "max_open_jobs": config.max_open_jobs,
        "last_poll_at": found.state.last_poll_at,
        "next_poll_after": if open > 0 {
            after(found.state.last_poll_at.as_deref(), config.poll_interval_seconds)
        } else {
            None
        },
        "last_submit_at": found.state.last_submit_at,
        "next_submit_after": after(
            found.state.last_submit_at.as_deref(),
            config.submit_interval_seconds,
        ),
        "waiting_since": found.state.waiting_since,
        "failed_calls": found.failed_calls,
    })
}

fn text(
    console: &mut dyn Console,
    stage: &str,
    valid: &Valid,
    found: &Found,
    view: &limits::View<'_>,
    entries: Option<&[ledger::EntryView]>,
) {
    console.out(&format!("Stage {stage}"));
    console.out(&format!("  Mode: {}", valid.block.mode.name()));
    console.out("  Limits:");
    for line in view.lines() {
        console.out(&format!("    {line}"));
    }
    if valid.block.mode == Mode::Batch {
        let open = found.jobs.iter().filter(|job| is_open(job)).count();
        console.out(&format!(
            "  Batch jobs: {} recorded, {open} open, {} call(s) failed for good.",
            found.jobs.len(),
            found.failed_calls
        ));
        for job in &found.jobs {
            console.out(&format!(
                "    {} {} table {} model {} attempt {}: {} call(s), up to {} token(s) held{}",
                job.id,
                phase_name(job.phase),
                job.table,
                job.model,
                job.attempt,
                job.calls,
                job.estimated_tokens,
                job.error
                    .as_deref()
                    .map_or(String::new(), |error| format!(", {error}"))
            ));
        }
        if let Some(config) = valid.block.batch
            && open > 0
        {
            console.out(&format!(
                "  Next poll after: {}.",
                after(
                    found.state.last_poll_at.as_deref(),
                    config.poll_interval_seconds
                )
                .unwrap_or_else(|| "now".to_owned())
            ));
        }
    }
    match entries {
        None => console.out("  Ledger holds: no installation total is set."),
        Some(entries) => {
            console.out(&format!(
                "  Ledger entries of the period: {}.",
                entries.len()
            ));
            for entry in entries.iter().filter(|e| e.reserved > 0 || e.is_job()) {
                console.out(&format!(
                    "    {}: reserved {}, used {}",
                    entry.entry, entry.reserved, entry.used
                ));
            }
        }
    }
}

/// Runs the command on `console` and returns its exit code: `0`, or `2` when the Pipeline does not
/// load or a store or the ledger cannot be read.
pub fn execute(args: &StatusArgs, console: &mut dyn Console) -> u8 {
    let valid = match check_block(args.pipeline.as_deref(), args.stage.as_deref()) {
        Ok((valid, _)) => valid,
        Err(failure) => return refuse(console, args.json, &failure.0),
    };
    let loaded = &valid.loaded;
    let stage = loaded.pipeline_id.clone();
    let now = Utc::now();
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    let results = match ProcessStores::open_existing(loaded, &bucket, &prefix) {
        Ok(store) => store.map(|store| ResultStore::for_process(store, &prefix)),
        Err(code) => {
            return refuse(
                console,
                args.json,
                &[store_failed(
                    &stage,
                    format!("the destination cannot be opened: {code}"),
                )],
            );
        }
    };
    let found = match read_found(results.as_ref(), &stage) {
        Ok(found) => found,
        Err(detail) => return refuse(console, args.json, &[store_failed(&stage, detail)]),
    };
    let stage_usage = match &results {
        Some(results) => {
            match limits::stage_usage(
                results,
                &stage,
                valid.block.budget.as_ref().and_then(|b| b.period),
                now,
            ) {
                Ok(usage) => Some(usage),
                Err(detail) => return refuse(console, args.json, &[store_failed(&stage, detail)]),
            }
        }
        None => None,
    };
    let global = match ledger::GlobalConfig::from_process_env() {
        Ok(global) => global,
        Err(refusal) => {
            return refuse(
                console,
                args.json,
                &[runnel_enrich::Diagnostic::new(
                    refusal.code,
                    "pipeline",
                    "/environment/RUNNEL_TOKEN_LIMIT",
                    "The installation's token limit cannot be read from the environment.",
                )
                .with_detail(refusal.message)],
            );
        }
    };
    let (global_usage, entries) = match &global {
        Some(config) => {
            let usage = match ledger::usage(config, now) {
                Ok(usage) => usage,
                Err(detail) => return refuse(console, args.json, &[ledger_failed(detail)]),
            };
            let entries = match ledger::entries(config, now) {
                Ok(entries) => entries,
                Err(detail) => return refuse(console, args.json, &[ledger_failed(detail)]),
            };
            (Some(usage), Some(entries))
        }
        None => (None, None),
    };
    let view = limits::View {
        block: &valid.block,
        key: limits::stage_key(&stage),
        stage_usage,
        global: global.as_ref(),
        global_usage: global_usage.as_ref(),
    };
    if args.json {
        let value = json!({
            "schema_version": SCHEMA_VERSION,
            "tool": runnel_core::product::binary::ENRICH,
            "stage": stage,
            "mode": valid.block.mode.name(),
            "observed_at": stamp(now),
            "limits": view.to_json(),
            "batch": batch_value(&valid, &found),
            "jobs": found.jobs.iter().map(job_value).collect::<Vec<_>>(),
            "reservations": entries
                .as_deref()
                .map(|entries| {
                    entries
                        .iter()
                        .filter(|entry| entry.reserved > 0 || entry.is_job())
                        .map(entry_value)
                        .collect::<Vec<_>>()
                }),
        });
        console.out(&serde_json::to_string_pretty(&value).expect("status serializes"));
    } else {
        text(console, &stage, &valid, &found, &view, entries.as_deref());
    }
    EXIT_SUCCESS
}

/// The process entry of `runnel-enrich status`.
pub fn status(args: &StatusArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}
