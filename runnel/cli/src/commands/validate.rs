//! `runnel validate`: check a Pipeline document, with the Source and Destination documents
//! it links, without network or cloud access.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::Path, process::ExitCode};

use super::{check_transform, load_pipeline, load_pipeline_for_source};

/// The report `--json` prints for a load with notices: its fields, then the notices.
#[derive(serde::Serialize)]
struct ReportWithNotices<'a> {
    #[serde(flatten)]
    report: &'a runnel_core::ValidationReport,
    /// Present only when the pipeline lists `insecure_http_hosts`.
    #[serde(skip_serializing_if = "Option::is_none")]
    insecure_transport: Option<serde_json::Value>,
    /// Present only when `interval_seconds` is shorter than the run deadline.
    #[serde(skip_serializing_if = "Option::is_none")]
    interval_warning: Option<serde_json::Value>,
    /// Present only when the destination type is declared `experimental`: a notice, not a failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    experimental_destination: Option<serde_json::Value>,
}

/// Whether the manifest of `destination_type` declares it `experimental`.
fn is_experimental(destination_type: &str) -> bool {
    runnel_core::destinations::stability_declared(destination_type) == Some("experimental")
}

/// The one sentence the text notice and the JSON block carry for an experimental destination.
fn experimental_notice(destination_type: &str) -> String {
    format!(
        "Destination {destination_type} is experimental: its behaviour and settings may change before it is declared stable. Its page states what has been proven: docs/reference/destinations/{destination_type}.md."
    )
}

/// The `experimental_destination` block of the JSON report, when the destination is experimental.
fn experimental_report(destination_type: &str) -> Option<serde_json::Value> {
    is_experimental(destination_type).then(|| {
        serde_json::json!({
            "destination_type": destination_type,
            "stability": "experimental",
            "notice": experimental_notice(destination_type),
        })
    })
}

/// The `insecure_transport` block of the JSON report, when the pipeline lists any host.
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

pub(crate) fn validate(pipeline: Option<&Path>, json: bool) -> ExitCode {
    match load_pipeline_for_source(pipeline)
        .and_then(|loaded| check_transform(&loaded).map(|()| loaded))
    {
        Ok(loaded)
            if json
                && loaded.plan.insecure_http_hosts().is_empty()
                && loaded.plan.interval_shorter_than_deadline().is_none()
                && !is_experimental(&loaded.destination_type) =>
        {
            println!(
                "{}",
                serde_json::to_string_pretty(&loaded.report).expect("report serializes")
            );
            stages_exit(pipeline, json)
        }
        Ok(loaded) if json => {
            println!(
                "{}",
                serde_json::to_string_pretty(&ReportWithNotices {
                    report: &loaded.report,
                    insecure_transport: insecure_report(&loaded),
                    interval_warning: interval_report(&loaded),
                    experimental_destination: experimental_report(&loaded.destination_type),
                })
                .expect("report serializes")
            );
            stages_exit(pipeline, json)
        }
        Ok(loaded) => {
            let report = loaded.report;
            println!(
                "Pipeline is valid ({} selected stream(s)).",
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
            println!("Pipeline SHA-256: {}", report.pipeline_sha256);
            println!(
                "Pipeline semantic SHA-256: {}",
                report.pipeline_semantic_sha256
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
            if is_experimental(&loaded.destination_type) {
                println!("Notice: {}", experimental_notice(&loaded.destination_type));
            }
            stages_exit(pipeline, json)
        }
        Err(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{}", failure.stderr_text());
            }
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The exit of a valid Pipeline: when it holds stages, the companion tool of each checks its
/// stage as a child (`runnel-transform validate --stage`, `runnel-enrich validate --stage`). A tool that is not
/// installed is a warning, because the Pipeline itself is valid. With `--json` the line of a valid
/// stage goes to standard error, so that standard output stays the one JSON document of the report.
fn stages_exit(pipeline: Option<&Path>, json: bool) -> ExitCode {
    use super::companion::{ENRICH, TRANSFORM, ToolValidation, validate_quietly};
    use runnel_core::transform::{Tool, stages};
    let Some(path) = pipeline else {
        return ExitCode::from(EXIT_SUCCESS);
    };
    let Ok(document) = runnel_core::read_document_value(path, "pipeline") else {
        return ExitCode::from(EXIT_SUCCESS);
    };
    for (tool, program) in [(Tool::Transform, &TRANSFORM), (Tool::Enrich, &ENRICH)] {
        for entry in stages(&document, tool) {
            let id = entry.id;
            let arguments = [
                "--pipeline".into(),
                path.as_os_str().to_owned(),
                "--stage".into(),
                id.into(),
            ];
            match validate_quietly(program, &arguments) {
                ToolValidation::Passed if json => {
                    eprintln!("Stage {id} ({}): valid.", tool.key());
                }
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

/// `runnel validate --serve-project`: the serve project and every Pipeline document it lists,
/// offline, with the resource options at their defaults. An entry with a transform stage is
/// checked by `runnel-transform validate` as a child, or skipped with a warning when Runnel Transform is not installed.
pub(crate) fn validate_serve_project(path: &Path, json: bool) -> ExitCode {
    let resources = super::resources::ResourceArgs::default();
    let load = |pipeline: &Path| load_pipeline(Some(pipeline));
    let project = match super::serve::project::read(path, &load, &resources) {
        Ok(project) => project,
        Err(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{}", failure.stderr_text());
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
        "Serve project is valid ({} pipeline(s), at most {} run(s) at once).",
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
            "Pipeline {}: {when}, class {}{group}{runner}",
            entry.pipeline_id(),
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
