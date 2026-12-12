//! `runnel validate`: check a Connection document, with the Source and Destination documents
//! it links, without network or cloud access.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::Path, process::ExitCode};

use super::{check_transform, load_connection, load_connection_for_source};

/// The report `--json` prints for a load with notices: its fields, then the notices.
#[derive(serde::Serialize)]
struct ReportWithNotices<'a> {
    #[serde(flatten)]
    report: &'a runnel_core::ValidationReport,
    /// Present only when the connection lists `insecure_http_hosts`.
    #[serde(skip_serializing_if = "Option::is_none")]
    insecure_transport: Option<serde_json::Value>,
    /// Present only when `interval_seconds` is shorter than the run deadline.
    #[serde(skip_serializing_if = "Option::is_none")]
    interval_warning: Option<serde_json::Value>,
}

/// The `insecure_transport` block of the JSON report, when the connection lists any host.
fn insecure_report(loaded: &runnel_core::ValidatedConfiguration) -> Option<serde_json::Value> {
    let hosts = loaded.plan.insecure_http_hosts().entries();
    (!hosts.is_empty()).then(|| super::insecure_transport::report(&hosts))
}

/// The `interval_warning` block of the JSON report, when `interval_seconds < deadline_seconds`.
fn interval_report(loaded: &runnel_core::ValidatedConfiguration) -> Option<serde_json::Value> {
    loaded.plan.interval_shorter_than_deadline().map(|(interval, deadline)| {
        serde_json::json!({
            "interval_seconds": interval,
            "deadline_seconds": deadline,
            "warning": format!(
                "interval_seconds ({interval}s) is shorter than the run deadline ({deadline}s); starts while a previous run is still active will be skipped."
            ),
        })
    })
}

pub(crate) fn validate(connection: Option<&Path>, json: bool) -> ExitCode {
    match load_connection_for_source(connection)
        .and_then(|loaded| check_transform(&loaded).map(|()| loaded))
    {
        Ok(loaded)
            if json
                && loaded.plan.insecure_http_hosts().is_empty()
                && loaded.plan.interval_shorter_than_deadline().is_none() =>
        {
            println!(
                "{}",
                serde_json::to_string_pretty(&loaded.report).expect("report serializes")
            );
            stages_exit(connection)
        }
        Ok(loaded) if json => {
            println!(
                "{}",
                serde_json::to_string_pretty(&ReportWithNotices {
                    report: &loaded.report,
                    insecure_transport: insecure_report(&loaded),
                    interval_warning: interval_report(&loaded),
                })
                .expect("report serializes")
            );
            stages_exit(connection)
        }
        Ok(loaded) => {
            let report = loaded.report;
            println!(
                "Connection is valid ({} selected stream(s)).",
                report.selected_streams
            );
            println!("Source type: {}", report.source_type);
            if let Some(overlay) = &report.applied_overlay {
                println!(
                    "Applied adaptation: {} ({})",
                    overlay.connector, overlay.label
                );
                println!("Adaptation note: {}", overlay.note);
                println!("Adaptation SHA-256: {}", overlay.overlay_sha256);
            }
            println!("Source SHA-256: {}", report.source_sha256);
            println!("Source semantic SHA-256: {}", report.source_semantic_sha256);
            println!("Connection SHA-256: {}", report.connection_sha256);
            println!(
                "Connection semantic SHA-256: {}",
                report.connection_semantic_sha256
            );
            if !report.destination_sha256.is_empty() {
                println!("Destination SHA-256: {}", report.destination_sha256);
                println!(
                    "Destination semantic SHA-256: {}",
                    report.destination_semantic_sha256
                );
            }
            println!(
                "Cursor definition SHA-256: {}",
                report.cursor_definition_sha256
            );
            let listed = |validation: bool| {
                report
                    .ignored_streams
                    .streams
                    .iter()
                    .filter(|ignored| {
                        (ignored.kind == runnel_core::IgnoredKind::Validation) == validation
                    })
                    .map(|ignored| {
                        if ignored.custom_component.is_empty() {
                            format!(
                                "{} ({}: {} at {})",
                                ignored.name,
                                ignored.cause.as_str(),
                                ignored.code,
                                ignored.path
                            )
                        } else {
                            format!(
                                "{} ({}: {})",
                                ignored.name,
                                ignored.cause.as_str(),
                                ignored.custom_component
                            )
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            if report.ignored_streams.count > 0 {
                println!(
                    "Ignored {} stream(s): {}",
                    report.ignored_streams.count,
                    listed(false)
                );
            }
            if report.ignored_streams.streams.len() > report.ignored_streams.count {
                println!(
                    "Ignored config validation(s) with a Custom strategy: {}",
                    listed(true)
                );
            }
            let hosts = loaded.plan.insecure_http_hosts().entries();
            if !hosts.is_empty() {
                for line in super::insecure_transport::warning_lines(&hosts) {
                    println!("{line}");
                }
            }
            if let Some((interval, deadline)) = loaded.plan.interval_shorter_than_deadline() {
                println!(
                    "Warning: interval_seconds ({interval}s) is shorter than the run deadline ({deadline}s); starts while a previous run is still active will be skipped."
                );
            }
            stages_exit(connection)
        }
        Err(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{failure}");
            }
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The exit of a valid Connection: when it holds stages, the companion tool of each checks its
/// stage as a child (`runnel-transform validate --stage`, `runnel-enrich validate --stage`). A tool that is not
/// installed is a warning, because the Connection itself is valid.
fn stages_exit(connection: Option<&Path>) -> ExitCode {
    use super::companion::{ENRICH, TRANSFORM, ToolValidation, validate_quietly};
    use runnel_core::transform::{Tool, stages};
    let Some(path) = connection else {
        return ExitCode::from(EXIT_SUCCESS);
    };
    let Ok(document) = runnel_core::read_document_value(path, "connection") else {
        return ExitCode::from(EXIT_SUCCESS);
    };
    for (tool, program) in [(Tool::Transform, &TRANSFORM), (Tool::Enrich, &ENRICH)] {
        for entry in stages(&document, tool) {
            let Some(id) = entry.id else { continue };
            let arguments = [
                "--connection".into(),
                path.as_os_str().to_owned(),
                "--stage".into(),
                id.into(),
            ];
            match validate_quietly(program, &arguments) {
                ToolValidation::Passed => println!("Stage {id} ({}): valid.", tool.key()),
                ToolValidation::Failed(output) => {
                    eprintln!("Stage {id} ({}) is not valid:\n{output}", tool.key());
                    return ExitCode::from(EXIT_NOT_STARTED);
                }
                ToolValidation::Skipped(why) => {
                    eprintln!(
                        "Warning: stage {id} ({}) was not checked: {why}",
                        tool.key()
                    );
                }
            }
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// `runnel validate --serve-project`: the serve project and every Connection document it lists,
/// offline, with the resource options at their defaults. A connection with a `transform` block is
/// checked by `runnel-transform validate` as a child, or skipped with a warning when Runnel Transform is not installed.
pub(crate) fn validate_serve_project(path: &Path, json: bool) -> ExitCode {
    let resources = super::resources::ResourceArgs::default();
    let load = |connection: &Path| load_connection(Some(connection));
    let project = match super::serve::project::read(path, &load, &resources) {
        Ok(project) => project,
        Err(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{failure}");
            }
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let checks = super::serve::transform::check_transforms(&project);
    if !checks.failures.is_empty() {
        if json {
            eprintln!("{}", serde_json::Value::Array(checks.failures));
        } else {
            for failure in &checks.failures {
                eprintln!("{}", tool_diagnostic_line(failure));
            }
        }
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    if json {
        let mut report = super::serve::project::report(&project);
        report["warnings"] = serde_json::Value::Array(checks.skipped.into_iter().collect());
        println!(
            "{}",
            serde_json::to_string_pretty(&report).expect("report serializes")
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    println!(
        "Serve project is valid ({} connection(s), at most {} run(s) at once).",
        project.entries.len(),
        project.limits.max_concurrent_runs
    );
    for entry in &project.entries {
        let group = entry
            .budget_group()
            .map(|group| format!(", budget_group {group}"))
            .unwrap_or_default();
        let runner = if entry.is_transform() {
            ", runs runnel-transform"
        } else {
            ""
        };
        let when = match &entry.trigger {
            super::serve::project::Trigger::Every { cadence, phase } => {
                let phase = match phase.as_secs() {
                    0 => String::new(),
                    seconds => format!(" (offset {seconds}s)"),
                };
                format!("every {}s{phase}", cadence.as_secs())
            }
            super::serve::project::Trigger::After(after) => {
                format!("after each committed run of {after}")
            }
        };
        println!(
            "Connection {}: {when}, class {}{group}{runner}",
            entry.connection_id(),
            entry.class
        );
    }
    if let Some(warning) = &checks.skipped {
        println!("Warning: {}", tool_diagnostic_line(warning));
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// One diagnostic object as `runnel validate` prints a diagnostic without `--json`:
/// `<code> [<document>] <message> at <path>`, then its detail when it has one.
fn tool_diagnostic_line(diagnostic: &serde_json::Value) -> String {
    let text = |key: &str| diagnostic[key].as_str().unwrap_or_default().to_owned();
    let mut line = runnel_core::diagnostic_text_line(
        &text("code"),
        &text("document"),
        &text("message"),
        &text("path"),
    );
    if let Some(detail) = diagnostic["detail"].as_str() {
        line.push_str("\n  ");
        line.push_str(detail);
    }
    line
}
