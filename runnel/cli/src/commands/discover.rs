//! `runnel discover`: emit available streams and resolved manifest schemas.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, Exit};
use std::{path::PathBuf, process::ExitCode};

use super::limits;
use super::source_failure::SourceOperationError;

#[derive(clap::Args)]
pub(crate) struct DiscoverArgs {
    /// Connection document; it names its source and destination.
    #[arg(long)]
    pub(crate) connection: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}

pub(crate) fn discover(args: DiscoverArgs) -> ExitCode {
    match discover_catalog(&args) {
        Ok(catalog) => {
            println!(
                "{}",
                serde_json::to_string(&catalog).expect("catalog serializes")
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(message) => fail(&args, message).0,
    }
}

pub(crate) fn discover_catalog(
    args: &DiscoverArgs,
) -> Result<serde_json::Value, SourceOperationError> {
    use runnel_core::execution::SystemClock;
    let limits = limits::probe_limits(&runnel_core::read_connection_limits(
        args.connection.as_deref(),
    ));
    let mut http = super::source_client(runnel_core::read_connection_transport(
        args.connection.as_deref(),
    ))?;
    let mut secrets = super::composition::secrets().map_err(SourceOperationError::from)?;
    let mut clock = SystemClock::default();
    let loaded = super::load_executable_source_connection_with_ports(
        args.connection.as_deref(),
        runnel_core::LoadScope::All,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(SourceOperationError::from)?;
    super::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());
    let remaining_limits = loaded.remaining_execution_limits(&limits);
    discover_plan(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        &remaining_limits,
        &mut http,
        &mut secrets,
        &mut clock,
    )
}

fn discover_plan(
    plan: &runnel_core::execution::ExecutionPlan,
    pins: &std::collections::BTreeMap<String, String>,
    limits: &runnel_core::execution::Limits,
    http: &mut impl runnel_core::execution::HttpPort,
    secrets: &mut impl runnel_core::execution::SecretPort,
    clock: &mut impl runnel_core::execution::Clock,
) -> Result<serde_json::Value, SourceOperationError> {
    use runnel_core::execution::DiscardSink;
    let mut streams = plan.discover_streams();
    let selected_streams = plan.selected_stream_descriptors();
    let context = runnel_core::sources::SourceRunContext {
        config: plan.source_config(),
        secret_references: plan.secret_references(),
        selected_streams,
        adapter_plan: plan.source_adapter_plan(),
        committed_cursor_states: Default::default(),
        limits,
        mode: runnel_core::execution::Mode::Discover,
        allow_incremental: false,
        pins,
        http,
        secrets,
        clock,
        sink: &mut DiscardSink,
        lease_supervisor: None,
        cancellation: None,
    };
    let outcome = runnel_core::sources::execute_selected(plan, plan.source_type(), context)
        .map_err(SourceOperationError::from)?;
    if !outcome.discovered_streams.is_empty() {
        return Ok(serde_json::json!({"streams": outcome.discovered_streams}));
    }
    for (index, stream) in streams.iter_mut().enumerate() {
        if let Some(schema) = outcome.discovered_schemas.get(&index) {
            stream.json_schema = Some(schema.clone());
            stream.schema_is_dynamic = false;
        }
    }
    Ok(serde_json::json!({"streams": streams}))
}

fn fail(args: &DiscoverArgs, message: SourceOperationError) -> Exit {
    if args.json {
        eprintln!("{}", message.json("error"));
    } else {
        eprintln!("{message}");
    }
    Exit::code(EXIT_NOT_STARTED)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/discover/tests.rs"]
mod tests;
