//! Operator inspection of a pipeline's pointer and archive chain (`history audit`, read-only),
//! the repair of its run index (`history index`, a fenced pointer write) and the collection of the
//! run index objects no pointer reaches (`history index --collect`, a dry run unless `--apply`).
use runnel_runtime::exit::operator_commit_error;
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::PathBuf, process::ExitCode, time::Duration};

use runnel_core::diagnostic_registry::with_hint;

use runnel_core::{
    commit::{
        CollectOptions, CommitControlPort, HistoryReadContext, RUN_INDEX_DEFAULT_COLLECT_AGE,
        audit_history, collect_run_index, index_run_history, remove_run_index,
        run_index_min_collect_age,
    },
    execution::CancellationPort,
};

use crate::cancellation::HistoryCancellation;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct HistoryArgs {
    #[command(subcommand)]
    command: HistoryCommand,
}

#[derive(clap::Subcommand)]
enum HistoryCommand {
    /// Verify the pointer and complete archive chain, without changing stored state.
    Audit(HistoryAuditArgs),
    /// Build the run index of the archive chain in one walk and swap the pointer to it; with
    /// --remove, write the pointer back without the index (both refused while a run holds the
    /// lease); with --collect, list the objects under the pipeline's run-index/ prefix that the
    /// pointer's index does not reach and, with --apply, delete those older than a safety age.
    Index(HistoryIndexArgs),
}

#[derive(clap::Args)]
struct HistoryIndexArgs {
    /// The Pipeline whose destination holds the run history.
    #[arg(long)]
    pipeline: PathBuf,
    /// Write the pointer back without its run index, at pointer version 8, so the release before
    /// the index can run the pipeline; lookups then walk the archive chain.
    #[arg(long)]
    remove: bool,
    /// Find the run index objects the pointer's index does not reach (superseded by later archive
    /// batches). Counts and bytes only, unless --apply. Needs a pointer at schema version 9 or
    /// later; a run may hold the lease meanwhile.
    #[arg(long, conflicts_with = "remove")]
    collect: bool,
    /// With --collect, delete the objects found (at most --max-deletes, oldest first); run again
    /// to continue.
    #[arg(long, requires = "collect")]
    apply: bool,
    /// With --collect, only objects last written at least this many hours ago are deleted (1 to
    /// 8760). Never less than twice the claim deadline (10 s) plus --lease-ttl-seconds.
    #[arg(long, default_value_t = RUN_INDEX_DEFAULT_COLLECT_AGE.as_secs() / 3600, requires = "collect")]
    min_age_hours: u64,
    /// With --collect, the longest lease any run of the pipeline can hold (1 to 604800
    /// seconds): a DuckDB or BigQuery run holds its run deadline plus a minute, an object run
    /// 90 seconds. Set it to the longest in use.
    #[arg(long, default_value_t = 3600, requires = "collect")]
    lease_ttl_seconds: u64,
    /// With --collect --apply, the most objects one run deletes (1 to 1000000).
    #[arg(long, default_value_t = 1000, requires = "collect")]
    max_deletes: usize,
    /// With --collect, the most objects the listing may hold (1 to 5000000); more fails before
    /// any deletion.
    #[arg(long, default_value_t = 200_000, requires = "collect")]
    max_objects: usize,
    /// Total deadline, including every archive read (1 to 86400 seconds).
    #[arg(long, default_value_t = 600)]
    timeout_seconds: u64,
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct HistoryAuditArgs {
    /// The Pipeline whose destination holds the run history.
    #[arg(long)]
    pipeline: PathBuf,
    /// Total audit deadline, including every archive read (1 to 86400 seconds).
    #[arg(long, default_value_t = 60)]
    timeout_seconds: u64,
    #[arg(long)]
    json: bool,
}

/// The code of a pipeline with no commit pointer in the destination's control store.
const PIPELINE_NOT_FOUND: &str = "pipeline_not_found";

/// Require that the pipeline already has a commit pointer in `control`. A missing pointer is a
/// refusal naming the store's location, never an empty history.
fn require_existing_pointer(
    control: &mut runnel_core::destinations::ControlHandle,
    pipeline_id: &str,
) -> Result<(), (u8, serde_json::Value)> {
    let pointer = runnel_core::commit::pointer_path(pipeline_id);
    match control.read(&pointer, Duration::from_secs(30)) {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({
                "code": PIPELINE_NOT_FOUND,
                "message": format!(
                    "no commit pointer for pipeline {pipeline_id} under {}",
                    control.location()
                ),
            }),
        )),
        Err(_) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({"code": "history_unavailable"}),
        )),
    }
}

fn finish_missing(json: bool, message: &str) -> ExitCode {
    if json {
        // The diagnostic and its code are on stderr; stdout holds the document.
        eprintln!("{message}");
        println!(
            "{}",
            with_hint(serde_json::json!({"code": PIPELINE_NOT_FOUND, "message": message}))
        );
    } else {
        eprintln!("{message}");
    }
    ExitCode::from(EXIT_NOT_STARTED)
}

pub(crate) fn history(args: HistoryArgs) -> ExitCode {
    match args.command {
        HistoryCommand::Audit(args) => audit(args),
        HistoryCommand::Index(args) => index(args),
    }
}

/// Open the commit control store of `loaded` through its registered destination contract.
fn open_history_control(
    loaded: &runnel_core::ValidatedConfiguration,
    access: runnel_core::destinations::ControlAccess,
) -> Result<Option<runnel_core::destinations::ControlHandle>, serde_json::Value> {
    let mut secrets = runnel_runtime::composition::LazySecrets::default();
    let request = runnel_core::destinations::ControlRequest {
        loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(runnel_core::product::env::CONTROL_BUCKET).ok(),
        access,
    };
    runnel_core::destinations::open_control(request).map_err(|error| match error {
        runnel_core::destinations::ControlOpenError::Unsupported => serde_json::json!({
            "code": runnel_core::destinations::OPERATION_UNSUPPORTED,
            "destination_type": loaded.destination_type,
        }),
        runnel_core::destinations::ControlOpenError::Invalid(_) => {
            serde_json::json!({"code": "RNL-CONFIGURATION-INVALID"})
        }
        runnel_core::destinations::ControlOpenError::Unavailable => {
            serde_json::json!({"code": "history_unavailable"})
        }
    })
}

/// Print a refusal before any history walk runs. The text names the destination type when present.
fn refuse(json: bool, value: serde_json::Value, verb: &str) -> ExitCode {
    if json {
        eprintln!(
            "History {verb} failed: {}",
            value["code"].as_str().unwrap_or_default()
        );
        println!("{}", with_hint(value));
    } else {
        let code = value["code"].as_str().unwrap_or_default();
        match value["destination_type"].as_str() {
            Some(destination_type) => {
                eprintln!("History {verb} failed: {code} for destination type {destination_type}")
            }
            None => {
                eprintln!("History {verb} failed: {code}");
                if let Some(message) = value["message"].as_str() {
                    eprintln!("{message}");
                }
            }
        }
    }
    ExitCode::from(EXIT_NOT_STARTED)
}

fn audit(args: HistoryAuditArgs) -> ExitCode {
    let loaded = match super::load_pipeline(Some(&args.pipeline)) {
        Ok(loaded) => loaded,
        Err(failure) => {
            return refuse(
                args.json,
                runnel_runtime::load::operator_configuration_refusal(&failure),
                "audit",
            );
        }
    };
    let (exit_code, value) = if !runnel_core::commit::valid_segment(&loaded.pipeline_id)
        || !(1..=86400).contains(&args.timeout_seconds)
    {
        (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"history_scope_invalid"}),
        )
    } else if HistoryCancellation::install().is_err() {
        (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"history_unavailable"}),
        )
    } else {
        match open_history_control(&loaded, runnel_core::destinations::ControlAccess::ReadOnly) {
            Ok(Some(mut control)) => audit_with(
                &mut control,
                &loaded.pipeline_id,
                Duration::from_secs(args.timeout_seconds),
                &HistoryCancellation,
            ),
            Ok(None) => (
                EXIT_NOT_STARTED,
                serde_json::json!({"code":"history_unavailable"}),
            ),
            Err(value) => return refuse(args.json, value, "audit"),
        }
    };
    if args.json {
        if exit_code != EXIT_SUCCESS {
            eprintln!(
                "History audit failed: {}",
                value["code"].as_str().unwrap_or("history_unavailable")
            );
        }
        println!("{}", with_hint(value));
    } else if exit_code == EXIT_SUCCESS {
        println!(
            "Archive chain verified: {} archive segments, {} history entries, {} terminal outcomes, {} state reset audits ({} ms).",
            value["segments_verified"],
            value["history_entries"],
            value["terminal_outcomes"],
            value["state_reset_audits"],
            value["elapsed_ms"]
        );
        println!(
            "Pointer generation: {}. Entry business rules, terminal payloads, output objects and append-view segments were not audited.",
            value["pointer_generation"]
        );
    } else {
        eprintln!(
            "History audit failed: {}",
            value["code"].as_str().unwrap_or("history_unavailable")
        );
        if let Some(diagnostic) = value.get("history_error") {
            eprintln!("History progress: {diagnostic}");
        }
        if let Some(message) = value["message"].as_str() {
            eprintln!("{message}");
        }
    }
    ExitCode::from(exit_code)
}

fn audit_with(
    control: &mut impl CommitControlPort,
    pipeline_id: &str,
    timeout: Duration,
    cancellation: &impl CancellationPort,
) -> (u8, serde_json::Value) {
    let mut history = HistoryReadContext::new(timeout, Some(cancellation));
    match audit_history(
        control,
        pipeline_id,
        timeout.min(Duration::from_secs(10)),
        &mut history,
    ) {
        Ok(Some(report)) => (EXIT_SUCCESS, serde_json::json!(report)),
        Ok(None) => (
            EXIT_FAILURE,
            serde_json::json!({"code":"pipeline_not_found"}),
        ),
        Err(error) => {
            let mut value = serde_json::json!({"code":operator_commit_error(&error)});
            if let runnel_core::commit::CommitError::HistoryRead(diagnostic) = error {
                value["history_error"] = serde_json::json!(diagnostic);
            }
            (EXIT_NOT_STARTED, value)
        }
    }
}

/// What `history index` does with the pipeline.
enum IndexMode {
    Build,
    Remove,
    Collect(CollectOptions),
}

/// The collection options the flags name, or why they cannot be.
fn collect_options(args: &HistoryIndexArgs) -> Result<CollectOptions, &'static str> {
    if !(1..=8760).contains(&args.min_age_hours)
        || !(1..=604_800).contains(&args.lease_ttl_seconds)
        || !(1..=1_000_000).contains(&args.max_deletes)
        || !(1..=5_000_000).contains(&args.max_objects)
    {
        return Err("A --collect flag is out of range.");
    }
    let options = CollectOptions {
        min_age: Duration::from_secs(args.min_age_hours * 3600),
        lease_ttl: Duration::from_secs(args.lease_ttl_seconds),
        apply: args.apply,
        max_deletes: args.max_deletes,
        max_listed: args.max_objects,
    };
    if options.min_age < run_index_min_collect_age(options.lease_ttl) {
        return Err(
            "--min-age-hours is less than twice the claim deadline (10 seconds) plus --lease-ttl-seconds.",
        );
    }
    Ok(options)
}

fn index(args: HistoryIndexArgs) -> ExitCode {
    let loaded = match super::load_pipeline(Some(&args.pipeline)) {
        Ok(loaded) => loaded,
        Err(failure) => {
            return refuse(
                args.json,
                runnel_runtime::load::operator_configuration_refusal(&failure),
                "index",
            );
        }
    };
    let timeout = Duration::from_secs(args.timeout_seconds);
    let mode = if args.collect {
        collect_options(&args).map(IndexMode::Collect)
    } else if args.remove {
        Ok(IndexMode::Remove)
    } else {
        Ok(IndexMode::Build)
    };
    let (exit_code, value) = if let Err(message) = &mode {
        (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"history_scope_invalid","message":message}),
        )
    } else if !runnel_core::commit::valid_segment(&loaded.pipeline_id)
        || !(1..=86400).contains(&args.timeout_seconds)
    {
        (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"history_scope_invalid"}),
        )
    } else if HistoryCancellation::install().is_err() {
        (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"history_unavailable"}),
        )
    } else {
        let mode = mode.expect("checked above");
        let access = match &mode {
            IndexMode::Collect(options) if !options.apply => {
                runnel_core::destinations::ControlAccess::ReadOnly
            }
            _ => runnel_core::destinations::ControlAccess::ReadWrite,
        };
        match open_history_control(&loaded, access) {
            Ok(Some(mut control)) => {
                if let Err((code, value)) =
                    require_existing_pointer(&mut control, &loaded.pipeline_id)
                {
                    if value["code"] == PIPELINE_NOT_FOUND {
                        return finish_missing(
                            args.json,
                            value["message"].as_str().unwrap_or(PIPELINE_NOT_FOUND),
                        );
                    }
                    (code, value)
                } else {
                    index_with(
                        &mut control,
                        &loaded.pipeline_id,
                        mode,
                        timeout,
                        &HistoryCancellation,
                    )
                }
            }
            Ok(None) => {
                return finish_missing(
                    args.json,
                    &format!(
                        "no commit pointer for pipeline {}: the destination control store has not been initialized yet",
                        loaded.pipeline_id
                    ),
                );
            }
            Err(value) => return refuse(args.json, value, "index"),
        }
    };
    if args.json {
        if exit_code != EXIT_SUCCESS {
            eprintln!(
                "History index failed: {}",
                value["code"].as_str().unwrap_or("history_unavailable")
            );
        }
        println!("{}", with_hint(value));
    } else if exit_code == EXIT_SUCCESS {
        println!("{}", index_summary(&value));
    } else {
        eprintln!(
            "History index failed: {}",
            value["code"].as_str().unwrap_or("history_unavailable")
        );
        if let Some(diagnostic) = value.get("history_error") {
            eprintln!("History progress: {diagnostic}");
        }
        if let Some(message) = value["message"].as_str() {
            eprintln!("{message}");
        }
    }
    ExitCode::from(exit_code)
}

/// One line saying what a successful `history index` found and wrote.
fn index_summary(report: &serde_json::Value) -> String {
    if report.get("eligible_objects").is_some() {
        return collect_summary(report);
    }
    let covers = &report["covers_through_sequence"];
    let pointer = format!(
        "pointer generation {}, schema version {}",
        report["pointer_generation"], report["pointer_schema_version"]
    );
    match report["status"].as_str().unwrap_or_default() {
        "indexed" => format!(
            "Run index built over archive segments 1 to {covers}: {} segments read in {} ms; {pointer}.",
            report["segments_verified"], report["elapsed_ms"]
        ),
        "current" => format!(
            "Run index already covers archive segments 1 to {covers}; nothing was written ({pointer})."
        ),
        "not_archived" => {
            format!("The pipeline has no archive chain to index; nothing was written ({pointer}).")
        }
        "removed" => format!(
            "Run index removed; lookups walk the archive chain until it is built again ({pointer})."
        ),
        _ => format!("The pointer has no run index to remove; nothing was written ({pointer})."),
    }
}

/// One line saying what a successful `history index --collect` found and deleted.
fn collect_summary(report: &serde_json::Value) -> String {
    let count = |key: &str| report[key].as_u64().unwrap_or(0);
    let kept = format!(
        "{} reachable ({} bytes) and {} too young ({} bytes) were kept",
        count("reachable_objects"),
        count("reachable_bytes"),
        count("too_young_objects"),
        count("too_young_bytes")
    );
    if report["applied"].as_bool() == Some(true) {
        let mut line = format!(
            "Deleted {} of {} unreachable run index objects older than the safety age ({} of {} bytes); {} left ({} failed, {} already gone); {kept}.",
            count("deleted_objects"),
            count("eligible_objects"),
            count("deleted_bytes"),
            count("eligible_bytes"),
            count("remaining_objects"),
            count("failed_objects"),
            count("skipped_objects"),
        );
        if count("remaining_objects") > 0 || report["stopped"].is_object() {
            line.push_str(" Run again to continue.");
        }
        line
    } else {
        format!(
            "Dry run: {} unreachable run index objects ({} bytes) are older than the safety age and would be deleted; {kept}. Run again with --apply to delete.",
            count("eligible_objects"),
            count("eligible_bytes")
        )
    }
}

fn index_with(
    control: &mut impl CommitControlPort,
    pipeline_id: &str,
    mode: IndexMode,
    timeout: Duration,
    cancellation: &impl CancellationPort,
) -> (u8, serde_json::Value) {
    let mut history = HistoryReadContext::new(timeout, Some(cancellation));
    let per_read = timeout.min(Duration::from_secs(10));
    let result = match mode {
        IndexMode::Remove => remove_run_index(control, pipeline_id, per_read, &mut history)
            .map(|report| report.map(|report| serde_json::json!(report))),
        IndexMode::Build => index_run_history(control, pipeline_id, per_read, &mut history)
            .map(|report| report.map(|report| serde_json::json!(report))),
        IndexMode::Collect(options) => {
            if !control.collects_objects() {
                return (
                    EXIT_NOT_STARTED,
                    serde_json::json!({
                        "code":"collection_unsupported",
                        "message":"This store cannot list objects with the time they were written; use --pipeline with a gcs destination."
                    }),
                );
            }
            collect_run_index(
                control,
                pipeline_id,
                &options,
                chrono::Utc::now(),
                per_read,
                &mut history,
            )
            .map(|report| report.map(|report| serde_json::json!(report)))
        }
    };
    match result {
        Ok(Some(report)) => (EXIT_SUCCESS, report),
        Ok(None) => (
            EXIT_FAILURE,
            serde_json::json!({"code":"pipeline_not_found"}),
        ),
        Err(error) => {
            let mut value = serde_json::json!({"code":operator_commit_error(&error)});
            if let runnel_core::commit::CommitError::HistoryRead(diagnostic) = error {
                value["history_error"] = serde_json::json!(diagnostic);
            }
            (EXIT_NOT_STARTED, value)
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/history/tests.rs"]
mod tests;
