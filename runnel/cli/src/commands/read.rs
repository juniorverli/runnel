//! `runnel read`: emit extracted records and uncommitted cursor candidates.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, Exit};
use std::{collections::BTreeMap, path::PathBuf, process::ExitCode};

use runnel_core::execution::Limits;
use serde_json::Value;

use super::limits;
use super::read_sink::ReadSink;
use super::source_failure::SourceOperationError;

const MAX_READ_STATE_BYTES: u64 = 1024 * 1024;

#[derive(clap::Args)]
pub(crate) struct ReadArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long)]
    pub(crate) pipeline: Option<PathBuf>,
    /// State JSON that an earlier `read` of this pipeline printed.
    #[arg(long)]
    state: Option<PathBuf>,
    // Removed: sampling a manifest without a Pipeline. The hidden flags take what an old
    // invocation gave, so it is refused with the new path and not with a usage error.
    #[arg(long, hide = true, value_name = "MANIFEST")]
    source: Option<String>,
    #[arg(long = "stream", hide = true, value_name = "NAME")]
    stream: Vec<String>,
    #[arg(long = "source-config", hide = true, value_name = "FILE")]
    source_config: Option<PathBuf>,
}

pub(crate) struct ReadResult {
    pub(crate) records: Vec<(String, Value)>,
    pub(crate) state: BTreeMap<String, Value>,
    pub(crate) partition_states_evicted: usize,
    pub(crate) source_schema_observations:
        BTreeMap<String, runnel_core::execution::SourceSchemaObservation>,
}

pub(crate) fn read(args: ReadArgs) -> ExitCode {
    if args.source.is_some() || !args.stream.is_empty() || args.source_config.is_some() {
        return super::moved(
            "read --source",
            "runnel pipeline create, then runnel read --pipeline <file>",
        );
    }
    match checked_read(args) {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(exit) => exit.0,
    }
}

fn checked_read(args: ReadArgs) -> Result<(), Exit> {
    let cursor_states = read_state(args.state.as_deref()).map_err(fail)?;
    let limits = limits::probe_limits(&runnel_core::read_pipeline_limits(args.pipeline.as_deref()));
    let mut http = super::source_client(runnel_core::read_pipeline_transport(
        args.pipeline.as_deref(),
    ))
    .map_err(|error| fail(error.to_string()))?;
    let mut secrets = super::composition::secrets().map_err(|error| fail(error.to_string()))?;
    let mut clock = runnel_core::execution::SystemClock::default();
    let loaded = super::load_executable_source_pipeline_with_ports(
        args.pipeline.as_deref(),
        runnel_core::LoadScope::Selected,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|failure| fail_text(failure.stderr_text()))?;
    super::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());
    let result = execute_source_read(
        &loaded,
        cursor_states,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|error| fail_text(error.stderr_text()))?;

    if !result.source_schema_observations.is_empty() {
        eprintln!(
            "Source schema observations: {}",
            serde_json::to_string(&runnel_core::commit::labelled_by_stream(
                &result.source_schema_observations
            ))
            .expect("safe counters serialize")
        );
    }
    if result.partition_states_evicted > 0 {
        eprintln!(
            "Warning: {} ({} states)",
            runnel_core::execution::PARTITION_STATE_EVICTION_WARNING,
            result.partition_states_evicted
        );
    }
    for (key, record) in result.records {
        let (namespace, name) = decode_stream_key(&key);
        println!(
            "{}",
            serde_json::to_string(&serde_json::json!({
                "record": {
                    "stream": name,
                    "namespace": namespace,
                    "data": record
                }
            }))
            .expect("record serializes")
        );
    }
    println!(
        "{}",
        serde_json::to_string(&serde_json::json!({"state":{"streams":result.state}}))
            .expect("state serializes")
    );
    Ok(())
}

pub(crate) fn execute_source_read(
    loaded: &runnel_core::ValidatedConfiguration,
    cursor_states: BTreeMap<String, Value>,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
    limits: &Limits,
) -> Result<ReadResult, SourceOperationError> {
    execute_source_read_parts(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        loaded.remaining_execution_limits(limits),
        cursor_states,
        http,
        secrets,
        clock,
    )
}

pub(crate) fn execute_source_only_read(
    loaded: &runnel_core::SourceExecutionConfiguration,
    cursor_states: BTreeMap<String, Value>,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
    limits: &Limits,
) -> Result<ReadResult, SourceOperationError> {
    execute_source_read_parts(
        &loaded.plan,
        &loaded.resolver_secret_pins,
        loaded.remaining_execution_limits(limits),
        cursor_states,
        http,
        secrets,
        clock,
    )
}

fn execute_source_read_parts(
    plan: &runnel_core::execution::ExecutionPlan,
    resolver_secret_pins: &BTreeMap<String, String>,
    remaining_limits: Limits,
    cursor_states: BTreeMap<String, Value>,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
) -> Result<ReadResult, SourceOperationError> {
    // Read state does not carry the committed cursor identity. Refuse the operation entirely so
    // that neither input nor emitted state can be mistaken for state protected by the configured
    // source label.
    if plan.source_identity_bound() {
        return Err("RNL-READ-SOURCE-IDENTITY-UNSUPPORTED: read cannot bind external state to source_identity; use run for identity-protected checkpoints.".into());
    }
    let stream_descriptors = plan.selected_stream_descriptors();
    let mut states_by_index = BTreeMap::new();
    for (key, value) in &cursor_states {
        let Some(descriptor) = stream_descriptors
            .iter()
            .find(|descriptor| descriptor.stream_key == *key)
        else {
            return Err(
                "Read state contains a stream that is not selected by this pipeline.".into(),
            );
        };
        if descriptor.source_mode != runnel_core::commit::SourceSyncMode::Incremental {
            return Err("Read state is only valid for incrementally selected streams.".into());
        }
        states_by_index.insert(descriptor.source_index, value.clone());
    }

    let mut sink = ReadSink::new(remaining_limits.records);
    let context = runnel_core::sources::SourceRunContext {
        config: plan.source_config(),
        secret_references: plan.secret_references(),
        selected_streams: stream_descriptors.clone(),
        adapter_plan: plan.source_adapter_plan(),
        committed_cursor_states: states_by_index.clone(),
        limits: &remaining_limits,
        mode: runnel_core::execution::Mode::Read,
        allow_incremental: true,
        pins: resolver_secret_pins,
        http,
        secrets,
        clock,
        sink: &mut sink,
        lease_supervisor: None,
        cancellation: None,
    };
    let outcome = runnel_core::sources::execute_selected(plan, plan.source_type(), context)
        .map_err(SourceOperationError::from)?;

    let stream_names = stream_descriptors
        .iter()
        .map(|descriptor| (descriptor.source_index, descriptor.stream_key.as_str()))
        .collect::<BTreeMap<_, _>>();
    let mut records_out = Vec::new();
    for (index, records) in sink.pages {
        let Some(key) = stream_names.get(&index) else {
            return Err("Source produced records for an unselected stream.".into());
        };
        for record in records {
            records_out.push(((*key).to_owned(), record));
        }
    }
    let mut next_state = cursor_states;
    for (index, value) in outcome.next_cursor_states {
        if let Some(key) = stream_names.get(&index) {
            next_state.insert((*key).to_owned(), value);
        }
    }
    Ok(ReadResult {
        records: records_out,
        state: next_state,
        source_schema_observations: outcome
            .report
            .source_schema_observations
            .iter()
            .filter_map(|(index, value)| {
                stream_names
                    .get(index)
                    .map(|key| ((*key).to_owned(), *value))
            })
            .collect(),
        partition_states_evicted: outcome.report.partition_states_evicted,
    })
}

fn read_state(path: Option<&std::path::Path>) -> Result<BTreeMap<String, Value>, String> {
    let Some(path) = path else {
        return Ok(BTreeMap::new());
    };
    let metadata =
        std::fs::metadata(path).map_err(|_| "Unable to read read-state file.".to_owned())?;
    if metadata.len() > MAX_READ_STATE_BYTES {
        return Err("Read-state file exceeds the 1 MiB limit.".into());
    }
    let bytes = std::fs::read(path).map_err(|_| "Unable to read read-state file.".to_owned())?;
    let document: Value = serde_json::from_slice(&bytes)
        .map_err(|_| "Read-state file must contain valid Runnel JSON state.".to_owned())?;
    let streams = document
        .get("streams")
        .and_then(Value::as_object)
        .ok_or_else(|| "Read state must contain a streams object.".to_owned())?;
    if streams.len() > 256 {
        return Err("Read state may contain at most 256 streams.".into());
    }
    let mut state = BTreeMap::new();
    for (key, value) in streams {
        let _: (Option<String>, String) = serde_json::from_str(key)
            .map_err(|_| "Read state contains an invalid stream key.".to_owned())?;
        state.insert(key.clone(), value.clone());
    }
    Ok(state)
}

pub(crate) fn decode_stream_key(key: &str) -> (Option<String>, String) {
    serde_json::from_str(key).expect("compiled selected stream keys are valid JSON tuples")
}

/// Refuse with a text that already ends in a newline and carries its own hint lines.
fn fail_text(text: String) -> Exit {
    eprint!("{text}");
    Exit::code(EXIT_NOT_STARTED)
}

fn fail(message: String) -> Exit {
    eprintln!("{message}");
    Exit::code(EXIT_NOT_STARTED)
}

#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
#[path = "../../tests/unit/commands/read/tests.rs"]
mod tests;
