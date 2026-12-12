//! `runnel status`: inspect one logical run through its connection-scoped
//! commit pointer.
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::PathBuf, process::ExitCode, time::Duration};

use uuid::Uuid;

#[derive(clap::Args)]
pub(crate) struct StatusArgs {
    /// Connection document whose destination stores the commit pointer.
    #[arg(long)]
    connection: PathBuf,
    #[arg(long)]
    run_id: String,
    #[arg(long)]
    json: bool,
}

pub(crate) fn status(args: StatusArgs) -> ExitCode {
    let Some(run_id) = Uuid::parse_str(&args.run_id).ok().map(|id| id.to_string()) else {
        print_status_error(args.json, "RNL-STATUS-RUN-ID-INVALID");
        return ExitCode::from(EXIT_NOT_STARTED);
    };
    if super::cancellation::HistoryCancellation::install().is_err() {
        print_status_error(args.json, "RNL-STATUS-UNAVAILABLE");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    let cancellation = super::cancellation::HistoryCancellation;
    let (exit_code, value) = match super::load_connection(Some(&args.connection)) {
        Err(failure) => (
            EXIT_NOT_STARTED,
            runnel_runtime::load::operator_configuration_refusal(&failure),
        ),
        Ok(loaded) => {
            let mut secrets = runnel_runtime::composition::LazySecrets::default();
            let request = runnel_core::destinations::ControlRequest {
                loaded: &loaded,
                secrets: &mut secrets,
                configured_bucket: std::env::var("RUNNEL_CONTROL_BUCKET").ok(),
                access: runnel_core::destinations::ControlAccess::ReadOnly,
            };
            match runnel_core::destinations::open_control(request) {
                Ok(Some(mut control)) => {
                    let location = control.location().to_owned();
                    let (code, mut value) = status_of_existing(
                        &mut control,
                        &location,
                        &loaded.connection_id,
                        &run_id,
                        &cancellation,
                    );
                    if code == EXIT_SUCCESS {
                        super::quality::add_to_status(&mut control, &loaded, &mut value);
                    }
                    (code, value)
                }
                Ok(None) => (
                    EXIT_NOT_STARTED,
                    serde_json::json!({
                        "code": CONNECTION_NOT_FOUND,
                        "message": format!(
                            "no commit pointer for connection {}: the destination control store has not been initialized yet",
                            loaded.connection_id
                        ),
                    }),
                ),
                Err(runnel_core::destinations::ControlOpenError::Unsupported) => (
                    EXIT_NOT_STARTED,
                    super::destination_type_refusal(&loaded.destination_type),
                ),
                Err(runnel_core::destinations::ControlOpenError::Invalid(_)) => (
                    EXIT_NOT_STARTED,
                    serde_json::json!({"code": "RNL-CONFIGURATION-INVALID"}),
                ),
                Err(runnel_core::destinations::ControlOpenError::Unavailable) => (
                    EXIT_NOT_STARTED,
                    serde_json::json!({"code": "RNL-STATUS-UNAVAILABLE"}),
                ),
            }
        }
    };
    if exit_code != 0 {
        if value.get("history_error").is_some() {
            if args.json {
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
            if args.json {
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
            if args.json {
                println!("{}", runnel_core::diagnostic_registry::with_hint(value));
            } else {
                eprintln!(
                    "Status unavailable: RNL-TYPE-NOT-COMPILED\n{}",
                    value["message"].as_str().unwrap_or_default()
                );
            }
            return ExitCode::from(exit_code);
        }
        if value["code"] == CONNECTION_NOT_FOUND {
            if args.json {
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
            Some("RNL-CONNECTION-DESTINATION-REQUIRED") => "RNL-CONNECTION-DESTINATION-REQUIRED",
            _ => "RNL-STATUS-UNAVAILABLE",
        };
        print_status_error(args.json, code);
        return ExitCode::from(exit_code);
    }
    if args.json {
        println!(
            "{}",
            serde_json::to_string(&value).expect("status serializes")
        );
    } else {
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
        for line in super::quality::status_lines(&value) {
            println!("{line}");
        }
        if let Some(diagnostic) = value.get("http_error").and_then(|value| {
            serde_json::from_value::<runnel_core::execution::SourceHttpDiagnostic>(value.clone())
                .ok()
        }) {
            println!(
                "{}",
                runnel_core::execution::ExecutionError::SourceHttp(diagnostic)
            );
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// The code of a connection with no commit pointer under the given prefix.
const CONNECTION_NOT_FOUND: &str = "connection_not_found";

/// [`status_with`] for a connection that must already exist under `location`: no commit pointer
/// there is a refusal naming the location, never "run not found" for a connection that may live
/// elsewhere or has never run.
fn status_of_existing(
    control: &mut impl runnel_core::commit::CommitControlPort,
    location: &str,
    connection_id: &str,
    run_id: &str,
    cancellation: &impl runnel_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    let pointer = runnel_core::commit::pointer_path(connection_id);
    match control.read(&pointer, Duration::from_secs(10)) {
        Ok(Some(_)) => status_with(control, connection_id, run_id, cancellation),
        Ok(None) => (
            EXIT_NOT_STARTED,
            serde_json::json!({
                "code": CONNECTION_NOT_FOUND,
                "message": format!(
                    "no commit pointer for connection {connection_id} under {location}; check the destination in the Connection"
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
    connection_id: &str,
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
        connection_id,
        run_id,
        Duration::from_secs(10),
        &mut history,
    );
    project_status_result(connection_id, run_id, inspection)
}

fn project_status_result(
    connection_id: &str,
    run_id: &str,
    result: Result<Option<runnel_core::commit::RunInspection>, runnel_core::commit::CommitError>,
) -> (u8, serde_json::Value) {
    match result {
        Ok(Some(inspection)) => (
            EXIT_SUCCESS,
            status_value(connection_id, run_id, inspection),
        ),
        Ok(None) => (
            EXIT_FAILURE,
            serde_json::json!({"code":"RNL-STATUS-RUN-NOT-FOUND"}),
        ),
        // The run belongs to a destination this build left out: name the
        // feature instead of an opaque failure.
        Err(runnel_core::commit::CommitError::AdapterNotCompiled(message)) => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"RNL-TYPE-NOT-COMPILED","message":message}),
        ),
        Err(runnel_core::commit::CommitError::HistoryRead(diagnostic)) => {
            let error = runnel_core::commit::CommitError::HistoryRead(diagnostic);
            (
                EXIT_NOT_STARTED,
                serde_json::json!({"code":runnel_core::commit::safe_commit_error(&error),"history_error":diagnostic}),
            )
        }
        Err(_) => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"RNL-STATUS-UNAVAILABLE"}),
        ),
    }
}

fn status_value(
    connection_id: &str,
    run_id: &str,
    inspection: runnel_core::commit::RunInspection,
) -> serde_json::Value {
    match inspection {
        runnel_core::commit::RunInspection::Pending {
            attempt_id,
            lease_deadline,
            runtime_execution_id,
        } => serde_json::json!({
            "connection_id": connection_id,
            "run_id": run_id,
            "state": "pending",
            "attempt_id": attempt_id,
            "lease_deadline": lease_deadline,
            "run_record": null,
            "execution_reference": runtime_execution_id,
        }),
        runnel_core::commit::RunInspection::Terminal(status) => {
            let mut value = serde_json::json!({
            "connection_id": connection_id,
            "run_id": run_id,
            "state": format!("{:?}", status.status).to_lowercase(),
            "attempt_id": status.attempt_id,
            "created_at": status.created_at,
            "finished_at": status.finished_at,
            "run_record": runnel_core::destinations::runtime(&status.destination_type)
                .and_then(|runtime| runtime.manifest_uri(&status.destination_bucket, connection_id, run_id))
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
            value
        }
    }
}

fn print_status_error(json: bool, code: &'static str) {
    if json {
        println!(
            "{}",
            runnel_core::diagnostic_registry::with_hint(serde_json::json!({ "code": code }))
        );
    } else {
        eprintln!("Status unavailable: {code}");
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/status/tests.rs"]
mod tests;
