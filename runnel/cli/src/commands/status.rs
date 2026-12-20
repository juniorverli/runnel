//! `runnel status`: inspect one logical run through its pipeline-scoped
//! commit pointer, or, with no run id, list the newest runs of the pipeline.
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::PathBuf, process::ExitCode, time::Duration};

use uuid::Uuid;

#[derive(clap::Args)]
pub(crate) struct StatusArgs {
    /// Pipeline document whose destination stores the commit pointer.
    #[arg(long)]
    pipeline: PathBuf,
    /// The run to inspect, a UUID. Without it, the newest runs of the pipeline are listed.
    #[arg(long)]
    run_id: Option<String>,
    /// With no --run-id, the most runs to list, newest first (1 to 100).
    #[arg(long, default_value_t = 10, conflicts_with = "run_id")]
    limit: u64,
    #[arg(long)]
    json: bool,
}

pub(crate) fn status(args: StatusArgs) -> ExitCode {
    let run_id = match args.run_id.as_deref() {
        None => None,
        Some(text) => match Uuid::parse_str(text) {
            Ok(id) => Some(id.to_string()),
            Err(_) => {
                print_status_error(args.json, "RNL-STATUS-RUN-ID-INVALID");
                return ExitCode::from(EXIT_NOT_STARTED);
            }
        },
    };
    if run_id.is_none() && !(1..=MAX_LISTED_RUNS).contains(&args.limit) {
        print_status_error(args.json, "RNL-STATUS-LIMIT-INVALID");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    if super::cancellation::HistoryCancellation::install().is_err() {
        print_status_error(args.json, "RNL-STATUS-UNAVAILABLE");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    let cancellation = super::cancellation::HistoryCancellation;
    let (exit_code, value) = match open_read_only(&args.pipeline) {
        Err(refusal) => refusal,
        Ok((loaded, mut control)) => {
            let location = control.location().to_owned();
            match &run_id {
                Some(run_id) => {
                    let (code, mut value) = status_of_existing(
                        &mut control,
                        &location,
                        &loaded.pipeline_id,
                        run_id,
                        &cancellation,
                    );
                    if code == EXIT_SUCCESS {
                        super::quality::add_to_status(&mut control, &loaded, &mut value);
                    }
                    (code, value)
                }
                None => runs_of_existing(
                    &mut control,
                    &location,
                    &loaded.pipeline_id,
                    args.limit as usize,
                    &cancellation,
                ),
            }
        }
    };
    if exit_code != 0 {
        return print_failure(args.json, exit_code, &value);
    }
    if args.json {
        println!(
            "{}",
            serde_json::to_string(&value).expect("status serializes")
        );
    } else if let Some(run_id) = &run_id {
        print_run(run_id, &value);
    } else {
        for line in run_list_lines(&value) {
            println!("{line}");
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// The most runs one listing returns: the limit of the core read.
const MAX_LISTED_RUNS: u64 = runnel_core::commit::MAX_RECENT_RUNS as u64;

/// Open the control store of the pipeline document at `path` read-only, with the loaded
/// pipeline, or the refusal as an exit code and the value that names it. Shared by every
/// read-only inspection of the commit pointer: `status` and `state show`.
pub(super) fn open_read_only(
    path: &std::path::Path,
) -> Result<
    (
        runnel_core::ValidatedConfiguration,
        runnel_core::destinations::ControlHandle,
    ),
    (u8, serde_json::Value),
> {
    let loaded = super::load_pipeline(Some(path)).map_err(|failure| {
        (
            EXIT_NOT_STARTED,
            runnel_runtime::load::operator_configuration_refusal(&failure),
        )
    })?;
    let mut secrets = runnel_runtime::composition::LazySecrets::default();
    let request = runnel_core::destinations::ControlRequest {
        loaded: &loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(runnel_core::product::env::CONTROL_BUCKET).ok(),
        access: runnel_core::destinations::ControlAccess::ReadOnly,
    };
    match runnel_core::destinations::open_control(request) {
        Ok(Some(control)) => Ok((loaded, control)),
        Ok(None) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({
                "code": PIPELINE_NOT_FOUND,
                "message": format!(
                    "no commit pointer for pipeline {}: the destination control store has not been initialized yet",
                    loaded.pipeline_id
                ),
            }),
        )),
        Err(runnel_core::destinations::ControlOpenError::Unsupported) => Err((
            EXIT_NOT_STARTED,
            super::destination_type_refusal(&loaded.destination_type),
        )),
        Err(runnel_core::destinations::ControlOpenError::Invalid(_)) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({"code": "RNL-CONFIGURATION-INVALID"}),
        )),
        Err(runnel_core::destinations::ControlOpenError::Unavailable) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({"code": "RNL-STATUS-UNAVAILABLE"}),
        )),
    }
}

/// Print a refusal of a read-only inspection (`value` carries its code) and return its exit code.
pub(super) fn print_failure(json: bool, exit_code: u8, value: &serde_json::Value) -> ExitCode {
    let value = value.clone();
    if value.get("history_error").is_some() {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("RNL-STATUS-UNAVAILABLE")
            );
            println!("{}", runnel_core::diagnostic_registry::with_hint(value));
        } else {
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("RNL-STATUS-UNAVAILABLE")
            );
            eprintln!("History progress: {}", value["history_error"]);
        }
        return ExitCode::from(exit_code);
    }
    if value["code"] == runnel_core::destinations::OPERATION_UNSUPPORTED {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("RNL-STATUS-UNAVAILABLE")
            );
            println!("{}", runnel_core::diagnostic_registry::with_hint(value));
        } else {
            eprintln!(
                "Status unavailable: {} ({})",
                runnel_core::destinations::OPERATION_UNSUPPORTED,
                value["destination_type"].as_str().unwrap_or_default()
            );
        }
        return ExitCode::from(exit_code);
    }
    if value["code"] == "RNL-TYPE-NOT-COMPILED" {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("RNL-STATUS-UNAVAILABLE")
            );
            println!("{}", runnel_core::diagnostic_registry::with_hint(value));
        } else {
            eprintln!(
                "Status unavailable: RNL-TYPE-NOT-COMPILED\n{}",
                value["message"].as_str().unwrap_or_default()
            );
        }
        return ExitCode::from(exit_code);
    }
    if value["code"] == PIPELINE_NOT_FOUND {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("RNL-STATUS-UNAVAILABLE")
            );
            println!("{}", runnel_core::diagnostic_registry::with_hint(value));
        } else {
            eprintln!(
                "Status unavailable: {}",
                value["message"].as_str().unwrap_or_default()
            );
        }
        return ExitCode::from(exit_code);
    }
    let code = match value["code"].as_str() {
        Some("RNL-STATUS-RUN-NOT-FOUND") => "RNL-STATUS-RUN-NOT-FOUND",
        Some("RNL-STATUS-RUN-ID-INVALID") => "RNL-STATUS-RUN-ID-INVALID",
        Some("RNL-CONFIGURATION-INVALID") => "RNL-CONFIGURATION-INVALID",
        Some("RNL-PIPELINE-DESTINATION-REQUIRED") => "RNL-PIPELINE-DESTINATION-REQUIRED",
        _ => "RNL-STATUS-UNAVAILABLE",
    };
    print_status_error(json, code);
    ExitCode::from(exit_code)
}

/// The text of one run's status.
fn print_run(run_id: &str, value: &serde_json::Value) {
    println!(
        "Run {}: {}",
        run_id,
        value["state"].as_str().unwrap_or("unknown")
    );
    if let Some(deadline) = value["lease_deadline"].as_str() {
        println!("Lease deadline: {deadline}");
    }
    if let Some(uri) = value["run_record"].as_str() {
        println!("Run record: {uri}");
    }
    if let Some(reference) = value["execution_reference"].as_str() {
        println!("Cloud Run execution: {reference}");
    }
    if let Some(code) = value["error_code"].as_str() {
        println!("Outcome code: {code}");
    }
    for line in super::quality::status_lines(value) {
        println!("{line}");
    }
    if let Some(diagnostic) = value.get("http_error").and_then(|value| {
        serde_json::from_value::<runnel_core::execution::SourceHttpDiagnostic>(value.clone()).ok()
    }) {
        println!(
            "{}",
            runnel_core::execution::ExecutionError::SourceHttp(diagnostic)
        );
    }
}

/// The code of a pipeline with no commit pointer under the given prefix.
pub(super) const PIPELINE_NOT_FOUND: &str = "pipeline_not_found";

/// [`status_with`] for a pipeline that must already exist under `location`: no commit pointer
/// there is a refusal naming the location, never "run not found" for a pipeline that may live
/// elsewhere or has never run.
fn status_of_existing(
    control: &mut impl runnel_core::commit::CommitControlPort,
    location: &str,
    pipeline_id: &str,
    run_id: &str,
    cancellation: &impl runnel_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    let pointer = runnel_core::commit::pointer_path(pipeline_id);
    match control.read(&pointer, Duration::from_secs(10)) {
        Ok(Some(_)) => status_with(control, pipeline_id, run_id, cancellation),
        Ok(None) => (
            EXIT_NOT_STARTED,
            serde_json::json!({
                "code": PIPELINE_NOT_FOUND,
                "message": format!(
                    "no commit pointer for pipeline {pipeline_id} under {location}; check the destination in the Pipeline"
                ),
            }),
        ),
        Err(_) => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"RNL-STATUS-UNAVAILABLE"}),
        ),
    }
}

/// Inspect one run through the pointer with this binary's destinations
/// registered, and project it to the status JSON and exit code.
fn status_with(
    control: &mut impl runnel_core::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    cancellation: &impl runnel_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    if let Err(message) = crate::register_destinations() {
        return (
            runnel_runtime::exit::EXIT_NOT_STARTED,
            serde_json::json!({"code": crate::ADAPTER_REGISTRATION_FAILED, "message": message}),
        );
    }
    let mut history =
        runnel_core::commit::HistoryReadContext::new(Duration::from_secs(10), Some(cancellation));
    let inspection = runnel_core::commit::inspect_run_status_with_history(
        control,
        pipeline_id,
        run_id,
        Duration::from_secs(10),
        &mut history,
    );
    project_status_result(pipeline_id, run_id, inspection)
}

fn project_status_result(
    pipeline_id: &str,
    run_id: &str,
    result: Result<Option<runnel_core::commit::RunInspection>, runnel_core::commit::CommitError>,
) -> (u8, serde_json::Value) {
    match result {
        Ok(Some(inspection)) => (EXIT_SUCCESS, status_value(pipeline_id, run_id, inspection)),
        Ok(None) => (
            EXIT_FAILURE,
            serde_json::json!({"code":"RNL-STATUS-RUN-NOT-FOUND"}),
        ),
        Err(error) => status_error(error),
    }
}

/// The refusal a failed pointer read projects to: the code of the failure, and for a destination
/// this build left out the feature to rebuild with, for a history read the progress it made.
pub(super) fn status_error(error: runnel_core::commit::CommitError) -> (u8, serde_json::Value) {
    match error {
        // The run belongs to a destination this build left out: name the
        // feature instead of an opaque failure.
        runnel_core::commit::CommitError::AdapterNotCompiled(message) => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"RNL-TYPE-NOT-COMPILED","message":message}),
        ),
        runnel_core::commit::CommitError::HistoryRead(diagnostic) => {
            let error = runnel_core::commit::CommitError::HistoryRead(diagnostic);
            (
                EXIT_NOT_STARTED,
                serde_json::json!({"code":runnel_core::commit::safe_commit_error(&error),"history_error":diagnostic}),
            )
        }
        _ => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"RNL-STATUS-UNAVAILABLE"}),
        ),
    }
}

/// The newest runs of a pipeline that must already exist under `location`, as the listing JSON
/// and exit code. Like [`status_of_existing`], no commit pointer is a refusal naming the location.
fn runs_of_existing(
    control: &mut impl runnel_core::commit::CommitControlPort,
    location: &str,
    pipeline_id: &str,
    limit: usize,
    cancellation: &impl runnel_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    if let Err(message) = crate::register_destinations() {
        return (
            EXIT_NOT_STARTED,
            serde_json::json!({"code": crate::ADAPTER_REGISTRATION_FAILED, "message": message}),
        );
    }
    // Each listed run costs one control read, each read at most ten seconds; the total is bounded.
    let mut history =
        runnel_core::commit::HistoryReadContext::new(Duration::from_secs(60), Some(cancellation));
    match runnel_core::commit::list_recent_runs(
        control,
        pipeline_id,
        limit,
        Duration::from_secs(10),
        &mut history,
    ) {
        Ok(Some(list)) => {
            let mut value = runs_value(&list);
            // When each stream last made progress. Best effort: a pointer or a record that cannot
            // be read leaves the listing as it was.
            if let Ok(Some(streams)) = runnel_core::commit::last_progress_by_stream(
                control,
                pipeline_id,
                Duration::from_secs(10),
                &mut history,
                &list.runs,
            ) {
                value["streams"] = serde_json::json!(streams);
            }
            (EXIT_SUCCESS, value)
        }
        Ok(None) => missing_pointer(pipeline_id, location),
        Err(error) => status_error(error),
    }
}

/// The refusal for a pipeline with no commit pointer under `location`.
pub(super) fn missing_pointer(pipeline_id: &str, location: &str) -> (u8, serde_json::Value) {
    (
        EXIT_NOT_STARTED,
        serde_json::json!({
            "code": PIPELINE_NOT_FOUND,
            "message": format!(
                "no commit pointer for pipeline {pipeline_id} under {location}; check the destination in the Pipeline"
            ),
        }),
    )
}

/// The listing JSON: the core listing, with each run's exit code, the one `runnel run` returned
/// for that outcome (0 succeeded, 3 failed, 4 cancelled).
fn runs_value(list: &runnel_core::commit::RunList) -> serde_json::Value {
    let mut value = serde_json::to_value(list).expect("run list serializes");
    if let Some(runs) = value["runs"].as_array_mut() {
        for run in runs {
            let exit_code = run["state"]
                .as_str()
                .and_then(runnel_runtime::exit::failed_exit_code)
                .unwrap_or(EXIT_SUCCESS);
            run["exit_code"] = serde_json::json!(exit_code);
        }
    }
    value
}

fn rfc3339(value: &serde_json::Value) -> &str {
    value.as_str().unwrap_or("-")
}

/// The text of a run listing: one header line, the run that holds the lease, then one line per run.
fn run_list_lines(value: &serde_json::Value) -> Vec<String> {
    let runs = value["runs"].as_array().map_or(&[][..], Vec::as_slice);
    let mut lines = vec![format!(
        "Runs of {}: {} shown{}",
        value["pipeline_id"].as_str().unwrap_or_default(),
        runs.len(),
        if value["more"] == true {
            "; older runs exist (raise --limit)"
        } else {
            ""
        }
    )];
    if let Some(active) = value["active_run"].as_object() {
        lines.push(format!(
            "Running now: {} since {}, lease until {}",
            active
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            rfc3339(&active["started_at"]),
            rfc3339(&active["lease_deadline"]),
        ));
    }
    for run in runs {
        lines.push(format!(
            "{}  {}  {}  {}  rows {}  exit {}{}",
            run["run_id"].as_str().unwrap_or_default(),
            rfc3339(&run["started_at"]),
            rfc3339(&run["finished_at"]),
            run["state"].as_str().unwrap_or("unknown"),
            run["rows"],
            run["exit_code"],
            run["error_code"]
                .as_str()
                .map(|code| format!("  {code}"))
                .unwrap_or_default(),
        ));
    }
    for stream in value["streams"].as_array().map_or(&[][..], Vec::as_slice) {
        lines.push(format!(
            "Last progress: {}  {}{}",
            stream["stream"].as_str().unwrap_or_default(),
            stream["last_progress_at"].as_str().unwrap_or("not known"),
            stream["last_progress_run_id"]
                .as_str()
                .map(|run_id| format!("  run {run_id}"))
                .unwrap_or_default(),
        ));
    }
    lines
}

fn status_value(
    pipeline_id: &str,
    run_id: &str,
    inspection: runnel_core::commit::RunInspection,
) -> serde_json::Value {
    match inspection {
        runnel_core::commit::RunInspection::Pending {
            attempt_id,
            lease_deadline,
            runtime_execution_id,
        } => serde_json::json!({
            "pipeline_id": pipeline_id,
            "run_id": run_id,
            "state": "pending",
            "attempt_id": attempt_id,
            "lease_deadline": lease_deadline,
            "run_record": null,
            "execution_reference": runtime_execution_id,
        }),
        runnel_core::commit::RunInspection::Terminal(status) => {
            let mut value = serde_json::json!({
            "pipeline_id": pipeline_id,
            "run_id": run_id,
            "state": format!("{:?}", status.status).to_lowercase(),
            "attempt_id": status.attempt_id,
            "created_at": status.created_at,
            "finished_at": status.finished_at,
            "run_record": runnel_core::destinations::runtime(&status.destination_type)
                .and_then(|runtime| runtime.manifest_uri(&status.destination_bucket, pipeline_id, run_id))
                .map_or(serde_json::Value::Null, serde_json::Value::String),
            "execution_reference": status.runtime_execution_id,
            "error_code": status.safe_error_code,
            });
            if let Some(diagnostic) = status.http_error {
                value["http_error"] = serde_json::json!(diagnostic);
            }
            if let Some(memory) = status.memory_estimate {
                value["memory_estimate"] = serde_json::json!(memory);
            }
            // What the run's record says it moved; a record without it says nothing.
            if let Some(progress) = &status.run_progress {
                progress.mark_result(&mut value);
            }
            value
        }
    }
}

fn print_status_error(json: bool, code: &'static str) {
    // The diagnostic and its code are always on stderr; with `--json` stdout also holds the document.
    eprintln!("Status unavailable: {code}");
    if json {
        println!(
            "{}",
            runnel_core::diagnostic_registry::with_hint(serde_json::json!({ "code": code }))
        );
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/status/tests.rs"]
mod tests;
