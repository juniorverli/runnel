//! `runnel dry-run` and `runnel check`: exercise the source and
//! discard records without destination or state writes.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::PathBuf, process::ExitCode};

use runnel_core::execution::{
    Clock, DiscardSink, ExecutionError, ExecutionReport, HttpPort, Limits, Mode, SecretPort,
};

use super::limits;
use super::source_client;

#[derive(clap::Args)]
pub(crate) struct ExecutionArgs {
    /// Connection document; it names its source and destination.
    #[arg(long)]
    pub(crate) connection: Option<PathBuf>,
    #[arg(long)]
    json: bool,
    #[arg(long, default_value_t = 1)]
    sample_pages: usize,
}

pub(crate) fn execute(args: ExecutionArgs, check: bool) -> ExitCode {
    let result = execute_report(&args, check);
    match result {
        Ok(report) => {
            println!("{}", format_execution_report(&report, args.json, check));
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(ExecutionFailure::Validation(failure)) => {
            if args.json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{failure}");
            }
            ExitCode::from(EXIT_NOT_STARTED)
        }
        Err(ExecutionFailure::Runtime(error)) => {
            if args.json {
                eprintln!(
                    "{}",
                    super::source_failure::SourceOperationError::from(error).structured_json()
                );
            } else {
                eprintln!("{error}");
            }
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

fn execute_report(args: &ExecutionArgs, check: bool) -> Result<ExecutionReport, ExecutionFailure> {
    use runnel_core::execution::SystemClock;
    let limits = limits::probe_limits(&runnel_core::read_connection_limits(
        args.connection.as_deref(),
    ));
    let mut http = source_client(runnel_core::read_connection_transport(
        args.connection.as_deref(),
    ))
    .map_err(ExecutionFailure::Runtime)?;
    let mut secrets = super::composition::secrets().map_err(ExecutionFailure::Runtime)?;
    let mut clock = SystemClock::default();
    let loaded = super::load_executable_source_connection_with_ports(
        args.connection.as_deref(),
        runnel_core::LoadScope::All,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(ExecutionFailure::Validation)?;
    super::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());
    exercise_loaded_with_pins(
        &loaded,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
        mode(check, args.sample_pages),
        &loaded.resolver_secret_pins,
    )
    .map_err(ExecutionFailure::Runtime)
}

enum ExecutionFailure {
    Validation(runnel_core::ValidationFailure),
    Runtime(ExecutionError),
}

pub(super) fn mode(check: bool, sample_pages: usize) -> Mode {
    if check {
        Mode::Check
    } else {
        Mode::Sample {
            pages: sample_pages,
        }
    }
}

#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
#[cfg_attr(not(feature = "airbyte-import"), allow(dead_code))]
pub(super) fn exercise_loaded(
    loaded: &runnel_core::ValidatedConfiguration,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    limits: &Limits,
    mode: Mode,
) -> Result<ExecutionReport, ExecutionError> {
    exercise_loaded_with_pins(
        loaded,
        http,
        secrets,
        clock,
        limits,
        mode,
        &Default::default(),
    )
}

pub(super) fn exercise_loaded_with_pins(
    loaded: &runnel_core::ValidatedConfiguration,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    limits: &Limits,
    mode: Mode,
    pins: &std::collections::BTreeMap<String, String>,
) -> Result<ExecutionReport, ExecutionError> {
    let remaining = loaded.remaining_execution_limits(limits);
    let outcome = runnel_core::sources::execute_selected(
        &loaded.plan,
        &loaded.source_type,
        runnel_core::sources::SourceRunContext {
            config: loaded.plan.source_config(),
            secret_references: loaded.plan.secret_references(),
            selected_streams: loaded.plan.selected_stream_descriptors(),
            adapter_plan: loaded.plan.source_adapter_plan(),
            committed_cursor_states: Default::default(),
            limits: &remaining,
            mode,
            allow_incremental: false,
            pins,
            http,
            secrets,
            clock,
            sink: &mut DiscardSink,
            lease_supervisor: None,
            cancellation: None,
        },
    )?;
    let mut report = outcome.report;
    report.requests = report
        .requests
        .saturating_add(loaded.resolver_report.requests);
    report.pages = report.pages.saturating_add(loaded.resolver_report.pages);
    report.records = report
        .records
        .saturating_add(loaded.resolver_report.records);
    report.response_bytes = report
        .response_bytes
        .saturating_add(loaded.resolver_report.response_bytes);
    report.partitions = report
        .partitions
        .saturating_add(loaded.resolver_report.partitions);
    report.retries = report
        .retries
        .saturating_add(loaded.resolver_report.retries);
    Ok(report)
}

fn format_execution_report(report: &ExecutionReport, json: bool, check: bool) -> String {
    if json {
        serde_json::to_string(report).expect("report serializes")
    } else {
        let mut summary = if check {
            format!(
                "Source check passed: {} request(s), {} page(s), {} record(s), {} schema validation(s). No data persisted.",
                report.requests, report.pages, report.records, report.schemas_validated
            )
        } else {
            format!(
                "Source exercised: {} request(s), {} page(s), {} record(s), {} schema validation(s); incomplete sampling: {}. No data persisted.",
                report.requests,
                report.pages,
                report.records,
                report.schemas_validated,
                report.incomplete_sampling
            )
        };
        if !report.source_schema_observations.is_empty() {
            summary.push_str("\nSource schema observations by source index: ");
            summary.push_str(
                &serde_json::to_string(&report.source_schema_observations)
                    .expect("safe counters serialize"),
            );
        }
        summary
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/execute/tests.rs"]
mod tests;
