//! Structured run lifecycle/resource log events, console output, JSON run results, and error
//! formatting shared by `runnel run` and `runnel-transform run`.
use runnel_core::commit::{HistoryReadDiagnostic, RunFailure, RunManifest, TerminalStatus};
use runnel_core::destinations::RunOutputs;
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{
    ExecutionError, ExecutionFailure, InstanceLimits, PARTITION_STATE_EVICTION_WARNING,
    ResourceLimits, SourceHttpDiagnostic,
};
use runnel_core::{ValidatedConfiguration, ValidationFailure};
use serde_json::Value;

use crate::{log, resources};

/// Where command output and error messages are written. The process writes to stdout and stderr;
/// tests capture both in [`Collect`].
pub trait Console {
    /// One line on standard output.
    fn out(&mut self, line: &str);
    /// One line on standard error.
    fn err(&mut self, line: &str);
    /// Text on standard error that carries its own line breaks.
    fn err_raw(&mut self, text: &str);
}

/// The process's standard output and standard error.
pub struct Process;

impl Console for Process {
    fn out(&mut self, line: &str) {
        println!("{line}");
    }

    fn err(&mut self, line: &str) {
        eprintln!("{line}");
    }

    fn err_raw(&mut self, text: &str) {
        eprint!("{text}");
    }
}

/// An in-memory console that records stdout and stderr for tests.
#[derive(Default)]
pub struct Collect {
    pub stdout: String,
    pub stderr: String,
}

impl Console for Collect {
    fn out(&mut self, line: &str) {
        self.stdout.push_str(line);
        self.stdout.push('\n');
    }

    fn err(&mut self, line: &str) {
        self.stderr.push_str(line);
        self.stderr.push('\n');
    }

    fn err_raw(&mut self, text: &str) {
        self.stderr.push_str(text);
    }
}

/// Payload fields for emitting one `runnel_run_lifecycle` log event per selected stream.
pub struct RunLogEvent<'a> {
    pub run_id: &'a str,
    pub invocation_id: &'a str,
    pub committed_attempt_id: Option<&'a str>,
    pub phase: &'static str,
    pub state: &'static str,
    pub error_code: Option<&'a str>,
    pub http_error: Option<&'a SourceHttpDiagnostic>,
    pub execution_failure: Option<&'a ExecutionFailure>,
    pub step_failure: Option<&'a runnel_core::sources::failure::StepFailure>,
    pub history_error: Option<&'a HistoryReadDiagnostic>,
    pub execution_reference: Option<&'a str>,
    /// What an idle run published for earlier runs (see [`idle_published`]).
    pub published: Option<Value>,
}

/// The attempt a run's terminal lifecycle event names: the one that committed. An idle run and a
/// failure that stored nothing name none.
pub fn committed_attempt(result: &Result<(RunManifest, bool), RunFailure>) -> Option<&str> {
    match result {
        Ok((manifest, _)) if manifest.idle.is_none() => Some(manifest.attempt_id.as_str()),
        _ => None,
    }
}

/// What an idle run published that earlier runs had left pending: `iceberg_snapshots` and `events`,
/// counts only. `None` for a committed run and for an idle run that published nothing.
pub fn idle_published(manifest: &RunManifest) -> Option<Value> {
    manifest
        .idle
        .as_ref()
        .filter(|idle| idle.table_snapshots > 0 || idle.events_published > 0)
        .map(|idle| {
            serde_json::json!({
                "iceberg_snapshots": idle.table_snapshots,
                "events": idle.events_published,
            })
        })
}

/// Emits one `runnel_run_lifecycle` structured log event per selected stream key.
pub fn emit_run_log_events(loaded: &ValidatedConfiguration, event: RunLogEvent<'_>) {
    let raw_names = loaded.raw_names();
    let raw_path = loaded.raw_path();
    let discovered = loaded.plan.discover_streams();
    for descriptor in loaded.plan.selected_stream_descriptors() {
        let stream = &descriptor.stream_key;
        let mut value = run_lifecycle_event(
            &loaded.pipeline_id,
            &loaded.report.source_sha256,
            &sha256_hex(stream.as_bytes()),
            event.run_id,
            event.invocation_id,
            event.committed_attempt_id,
            event.phase,
            event.state,
            event.error_code,
            event.execution_reference,
            event.http_error,
            event.execution_failure,
            event.step_failure,
        );
        value["pipeline_id"] = serde_json::json!(loaded.pipeline_id);
        value["stream_index"] = serde_json::json!(descriptor.source_index);
        if let Some(stream_desc) = discovered.get(descriptor.source_index) {
            value["stream"] = serde_json::json!(stream_desc.name);
        }
        value["raw_path"] = serde_json::json!(raw_path);
        value["raw_name"] = serde_json::json!(raw_names.get(stream));
        if let Some(diagnostic) = event.history_error {
            value["history_error"] = serde_json::json!(diagnostic);
        }
        if let Some(published) = &event.published {
            value["published"] = published.clone();
        }
        // What the kernel counted for this process, to read beside the run's heap estimates.
        if event.phase == "run"
            && let Some(kib) = resources::peak_rss_kib()
        {
            value["process_peak_rss_kib"] = serde_json::json!(kib);
        }
        log::emit(&value);
    }
}

/// Whether a lifecycle `state` is a failure the event describes with its closed `component`,
/// `step` and `diagnostic`: `failed`, and `unknown`, where the commit pointer write may or may not
/// have applied. A cancellation is not an error and carries no object.
pub fn is_failure_state(state: &str) -> bool {
    matches!(state, "failed" | "unknown")
}

/// The severity of a lifecycle `state`: ERROR for `failed`, `cancelled` and `unknown` (an operator
/// must look at an `unknown` outcome: re-run with the same idempotency key to converge), INFO for
/// every other state (`succeeded`, `reused`, `idle`).
fn state_severity(state: &str) -> &'static str {
    if is_failure_state(state) || state == "cancelled" {
        "ERROR"
    } else {
        "INFO"
    }
}

/// Builds a `runnel_run_lifecycle` JSON log event.
#[allow(clippy::too_many_arguments)]
pub fn run_lifecycle_event(
    pipeline_id: &str,
    source_sha256: &str,
    stream_sha256: &str,
    run_id: &str,
    invocation_id: &str,
    committed_attempt_id: Option<&str>,
    phase: &str,
    state: &str,
    error_code: Option<&str>,
    execution_reference: Option<&str>,
    http_error: Option<&SourceHttpDiagnostic>,
    execution_failure: Option<&ExecutionFailure>,
    step_failure: Option<&runnel_core::sources::failure::StepFailure>,
) -> Value {
    let mut event = serde_json::json!({
        "severity": state_severity(state),
        "message": "runnel_run_lifecycle",
        "run_id": run_id,
        "invocation_id": invocation_id,
        "attempt_id": committed_attempt_id,
        "pipeline_id": pipeline_id,
        "source_sha256": source_sha256,
        "stream_sha256": stream_sha256,
        "phase": phase,
        "state": state,
        "error_code": error_code,
        "execution_reference": execution_reference,
    });
    if let Some(diagnostic) = http_error {
        event["http_error"] = serde_json::json!(diagnostic);
    }
    if let Some(failure) = execution_failure {
        event["execution_failure"] = serde_json::json!(failure);
    }
    // A failure, and an `unknown` outcome, names its class for monitors, plus the closed component,
    // step, and diagnostic code where it stopped (no record, URL, or provider text). A cancellation
    // is not an error and carries no object.
    if is_failure_state(state) {
        let kind = http_error.map_or("other", SourceHttpDiagnostic::kind);
        let class = runnel_core::execution::retry_class(http_error, error_code);
        event["error"] = serde_json::json!({
            "kind": kind,
            "retryable": runnel_core::execution::is_retryable(class),
            "retry_class": class,
        });
        let fallback;
        let failure = match step_failure {
            Some(failure) => failure,
            None => {
                fallback = runnel_core::sources::failure::unrecorded(error_code);
                &fallback
            }
        };
        event["component"] = serde_json::json!(failure.component);
        event["step"] = serde_json::json!(failure.step);
        event["diagnostic"] = serde_json::json!(failure.code);
        add_landing_fault(&mut event, failure);
        add_record_location(&mut event, failure);
    }
    event
}

/// Adds what a raw-file landing refusal noted to a failed run's event: its closed `reason`, and the
/// `file_key` of its object when the key is short printable ASCII (see
/// [`runnel_core::sources::failure::is_forwardable_file_key`]), the `storage_class` of the store's
/// answer when the sink could tell, and `worker_errors`, how many file workers of the page ended in
/// an error. Nothing is added for any other
/// failure. No provider text, URL or header is ever held in either.
fn add_landing_fault(event: &mut Value, failure: &runnel_core::sources::failure::StepFailure) {
    use runnel_core::sources::failure::{is_forwardable_file_key, is_safe_token};
    if let Some(reason) = failure.reason.filter(|reason| is_safe_token(reason)) {
        event["reason"] = serde_json::json!(reason);
    }
    if let Some(key) = failure
        .file_key
        .as_deref()
        .filter(|key| is_forwardable_file_key(key))
    {
        event["file_key"] = serde_json::json!(key);
    }
    if let Some(class) = failure.storage_class.filter(|class| is_safe_token(class)) {
        event["storage_class"] = serde_json::json!(class);
    }
    if failure.worker_errors > 0 {
        event["worker_errors"] = serde_json::json!(failure.worker_errors);
    }
}

/// Adds where the mapper refused a record to a failed run's event: the `stream` by name, the
/// `field` as a JSON pointer (left out when the whole record is refused), and the zero-based
/// `record_ordinal` in its stream. Nothing is added for any other failure, and never a value.
fn add_record_location(event: &mut Value, failure: &runnel_core::sources::failure::StepFailure) {
    let Some(record) = &failure.record else {
        return;
    };
    event["stream"] = serde_json::json!(record.stream);
    if !record.field.is_empty() {
        event["field"] = serde_json::json!(record.field);
    }
    event["record_ordinal"] = serde_json::json!(record.ordinal);
}

/// Payload fields for emitting one `runnel_run_terminal` log event per run.
pub struct RunTerminalEvent<'a> {
    pub run_id: &'a str,
    pub invocation_id: &'a str,
    pub committed_attempt_id: Option<&'a str>,
    pub state: &'static str,
    pub reused: bool,
    pub idle: bool,
    pub streams_selected: usize,
    pub records: u64,
    pub output_objects: usize,
    pub duration_ms: u64,
    pub error_code: Option<&'a str>,
    pub http_error: Option<&'a SourceHttpDiagnostic>,
    pub execution_failure: Option<&'a ExecutionFailure>,
    pub step_failure: Option<&'a runnel_core::sources::failure::StepFailure>,
    pub history_error: Option<&'a HistoryReadDiagnostic>,
    pub execution_reference: Option<&'a str>,
    pub published: Option<Value>,
}

/// Classifies a run failure into a closed, secret-safe `transport_kind` token.
pub fn classify_transport_kind(
    error_code: Option<&str>,
    http_error: Option<&SourceHttpDiagnostic>,
    step_failure: Option<&runnel_core::sources::failure::StepFailure>,
) -> &'static str {
    if let Some(diagnostic) = http_error {
        return diagnostic.kind();
    }
    if matches!(error_code, Some("cancelled")) {
        return "cancelled";
    }
    if let Some(failure) = step_failure {
        return match failure.component {
            "http" => "transport",
            "storage" | "control" => "storage",
            "sink" | "destination" => "sink",
            "budget" | "memory" => "budget",
            "configuration" | "validation" => "configuration",
            _ => "other",
        };
    }
    match error_code {
        Some("budget_exceeded" | "deadline_exceeded") => "budget",
        Some("configuration_invalid") => "configuration",
        Some("storage_failed" | "commit_concurrent_modification") => "storage",
        _ => "other",
    }
}

/// Builds a single run-level `runnel_run_terminal` JSON log event.
pub fn run_terminal_event(
    pipeline_id: &str,
    source_sha256: &str,
    event: &RunTerminalEvent<'_>,
) -> Value {
    let mut payload = serde_json::json!({
        "severity": state_severity(event.state),
        "message": "runnel_run_terminal",
        "run_id": event.run_id,
        "invocation_id": event.invocation_id,
        "attempt_id": event.committed_attempt_id,
        "pipeline_id": pipeline_id,
        "source_sha256": source_sha256,
        "state": event.state,
        "reused": event.reused,
        "idle": event.idle,
        "streams_selected": event.streams_selected,
        "records": event.records,
        "output_objects": event.output_objects,
        "duration_ms": event.duration_ms,
        "error_code": event.error_code,
        "execution_reference": event.execution_reference,
    });
    if let Some(diagnostic) = event.http_error {
        payload["http_error"] = serde_json::json!(diagnostic);
    }
    if let Some(failure) = event.execution_failure {
        payload["execution_failure"] = serde_json::json!(failure);
    }
    if let Some(diagnostic) = event.history_error {
        payload["history_error"] = serde_json::json!(diagnostic);
    }
    if let Some(published) = &event.published {
        payload["published"] = published.clone();
    }
    if let Some(kib) = resources::peak_rss_kib() {
        payload["process_peak_rss_kib"] = serde_json::json!(kib);
    }
    if is_failure_state(event.state) {
        let kind = event.http_error.map_or("other", SourceHttpDiagnostic::kind);
        let class = runnel_core::execution::retry_class(event.http_error, event.error_code);
        payload["error"] = serde_json::json!({
            "kind": kind,
            "retryable": runnel_core::execution::is_retryable(class),
            "retry_class": class,
        });
        let fallback;
        let failure = match event.step_failure {
            Some(failure) => failure,
            None => {
                fallback = runnel_core::sources::failure::unrecorded(event.error_code);
                &fallback
            }
        };
        payload["component"] = serde_json::json!(failure.component);
        payload["step"] = serde_json::json!(failure.step);
        payload["diagnostic"] = serde_json::json!(failure.code);
        add_landing_fault(&mut payload, failure);
        add_record_location(&mut payload, failure);
        payload["transport_kind"] = serde_json::json!(classify_transport_kind(
            event.error_code,
            event.http_error,
            Some(failure),
        ));
    }
    payload
}

/// Emits exactly one `runnel_run_terminal` structured log event for the run.
pub fn emit_run_terminal_event(loaded: &ValidatedConfiguration, event: RunTerminalEvent<'_>) {
    let payload = run_terminal_event(&loaded.pipeline_id, &loaded.report.source_sha256, &event);
    log::emit(&payload);
}

/// The DEBUG event that names the memory envelope a run runs under, in bytes: the instance's
/// memory when a limit is known, and the run's limits. Estimates of retained heap, not process
/// memory.
pub fn run_resources_event(
    run_id: &str,
    instance: Option<InstanceLimits>,
    limits: ResourceLimits,
) -> Value {
    serde_json::json!({
        "severity": "DEBUG",
        "message": "runnel_run_resources",
        "run_id": run_id,
        "instance_memory_bytes": instance.map(|instance| instance.memory_bytes),
        "run_memory_bytes": limits.memory_bytes,
        "batch_bytes": limits.batch_bytes,
        "record_bytes": limits.record_bytes,
        "parent_cache_bytes": limits.parent_cache_bytes,
    })
}

/// What the runtime of the manifest's destination prints, and adds to `--json`. A destination
/// without a runtime in this build prints and adds nothing.
pub fn describe_outputs(manifest: &RunManifest) -> RunOutputs {
    match runnel_core::destinations::runtime(&manifest.configuration.destination_type) {
        Some(runtime) => runtime.describe_outputs(manifest),
        None => RunOutputs {
            lines: Vec::new(),
            json: Vec::new(),
        },
    }
}

/// The `--json` keys every destination type carries. A runtime fills the ones it owns; the rest
/// stay empty.
const RESULT_KEYS: [&str; 2] = ["bigquery_outputs", "duckdb_outputs"];

/// The manifest URI of the manifest's destination, `null` when its runtime keeps none. Uses
/// `fallback` if no runtime is registered in the process.
pub fn manifest_uri_of_with(
    manifest: &RunManifest,
    fallback: impl FnOnce(&RunManifest) -> Option<String>,
) -> Value {
    // An idle run stores no manifest.
    if manifest.idle.is_some() {
        return Value::Null;
    }
    runnel_core::destinations::runtime(&manifest.configuration.destination_type)
        .and_then(|runtime| {
            runtime.manifest_uri(
                &manifest.configuration.destination_bucket,
                &manifest.pipeline_id,
                &manifest.run_id,
            )
        })
        .or_else(|| fallback(manifest))
        .map_or(Value::Null, Value::String)
}

/// The manifest URI using only registered destination runtimes.
pub fn manifest_uri_of(manifest: &RunManifest) -> Value {
    manifest_uri_of_with(manifest, |_| None)
}

/// Formats the `--json` result value of a completed run, using `manifest_uri_fallback` when the
/// binary registers no `DestinationRuntime` for the destination.
pub fn run_result_value_with(
    manifest: &RunManifest,
    reused: bool,
    idempotency_key: Option<&str>,
    manifest_uri_fallback: impl FnOnce(&RunManifest) -> Option<String>,
) -> Value {
    let object = |output: &runnel_core::commit::ManifestOutput| {
        serde_json::json!({
            "stream": output.stream,
            "uri": output.uri,
            "generation": output.generation,
            "sha256": output.sha256,
            "bytes": output.bytes,
            "records": output.records,
        })
    };
    let mut result = serde_json::json!({
        "run_id": manifest.run_id,
        "status": format!("{:?}", manifest.status).to_lowercase(),
        "reused": reused,
        "run_record": manifest_uri_of_with(manifest, manifest_uri_fallback),
        "outputs": if manifest.status == TerminalStatus::Succeeded {
            Value::Array(manifest.outputs.iter().map(object).collect())
        } else {
            serde_json::json!([])
        },
        "error_code": manifest.safe_error_code,
    });
    // A stored failure answered again for the same key names the code the first run registered,
    // in the same `code` field a failure printed at run time uses.
    if manifest.status == TerminalStatus::Failed
        && let Some(code) = &manifest.safe_error_code
    {
        result["code"] = serde_json::json!(code);
    }
    for key in RESULT_KEYS {
        result[key] = serde_json::json!([]);
    }
    if manifest.idle.is_some() {
        result["idle"] = serde_json::json!(true);
        if let Some(published) = idle_published(manifest) {
            result["published"] = published;
        }
    } else {
        for (key, value) in describe_outputs(manifest).json {
            result[key] = value;
        }
    }
    if let Some(diagnostic) = &manifest.http_error {
        result["http_error"] = serde_json::json!(diagnostic);
    }
    if manifest.status == TerminalStatus::Failed {
        add_retry_class(
            &mut result,
            manifest.http_error.as_ref(),
            manifest.safe_error_code.as_deref(),
        );
    }
    if let Some(failure) = &manifest.execution_failure {
        result["execution_failure"] = serde_json::json!(failure);
    }
    if let Some(failure) = &manifest.step_failure
        && !failure.schema_changes.is_empty()
    {
        result["schema_changes"] = serde_json::json!(failure.schema_changes);
    }
    if let Some(key) = idempotency_key {
        result["idempotency_key"] = serde_json::json!(key);
    }
    if manifest.windows_remaining {
        result["windows_remaining"] = serde_json::json!(true);
    }
    if let Some(bytes) = manifest.destination_buffer_peak_bytes {
        result["destination_buffer_peak_bytes"] = serde_json::json!(bytes);
    }
    if let Some(memory) = &manifest.memory_estimate {
        result["memory_estimate"] = serde_json::json!(memory);
    }
    if !manifest.continuation.is_empty() {
        result["continuation"] = serde_json::json!(manifest.continuation);
    }
    if !manifest.source_schema_observations.is_empty() {
        result["source_schema_observations"] =
            serde_json::json!(manifest.source_schema_observations);
    }
    if manifest.partition_states_evicted > 0 {
        result["partition_states_evicted"] = serde_json::json!(manifest.partition_states_evicted);
        result["partition_state_warning"] = serde_json::json!(PARTITION_STATE_EVICTION_WARNING);
    }
    if manifest.dedup_deltas {
        result["dedup_deltas"] = serde_json::json!(true);
    }
    if !manifest.partition_retries.is_empty() {
        result["partition_retries"] = serde_json::json!(manifest.partition_retries);
    }
    if !manifest.publication_warnings.is_empty() {
        result["publication_warnings"] = serde_json::json!(manifest.publication_warnings);
    }
    // Published at checkpoints, so visible whatever the run's status.
    if !manifest.checkpoint_outputs.is_empty() {
        result["checkpoint_outputs"] = manifest.checkpoint_outputs.iter().map(object).collect();
    }
    result
}

/// Prints a run's result to `console`, either as JSON (with `mark_json` applied) or human text
/// (using `output_lines` for succeeded non-idle runs).
#[allow(clippy::too_many_arguments)]
pub fn print_run_result_with(
    console: &mut dyn Console,
    manifest: &RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
    insecure: bool,
    manifest_uri_fallback: impl FnOnce(&RunManifest) -> Option<String>,
    output_lines: impl FnOnce(&RunManifest) -> Vec<String>,
    mark_json: impl FnOnce(&mut Value),
) {
    let status = format!("{:?}", manifest.status).to_lowercase();
    if json {
        let mut value =
            run_result_value_with(manifest, reused, idempotency_key, manifest_uri_fallback);
        mark_json(&mut value);
        console.out(&value.to_string());
    } else {
        console.out(&format!("Run {}: {}", manifest.run_id, status));
        if let Some(key) = idempotency_key {
            console.out(&format!("Idempotency key: {key}"));
        }
        if manifest.idle.is_some() {
            console.out("Nothing new: the run released its lease and stored no record.");
            if let Some(idle) = manifest
                .idle
                .as_ref()
                .filter(|_| idle_published(manifest).is_some())
            {
                console.out(&format!(
                    "Published what earlier runs left pending: {} Iceberg snapshots, {} events.",
                    idle.table_snapshots, idle.events_published
                ));
            }
        } else if manifest.status == TerminalStatus::Succeeded {
            for line in output_lines(manifest) {
                console.out(&line);
            }
        } else if let Some(code) = &manifest.safe_error_code {
            console.err(&format!("Outcome code: {code}"));
        }
        if let Some(diagnostic) = &manifest.http_error {
            console.err(&ExecutionError::SourceHttp(diagnostic.clone()).to_string());
        }
        if let Some(failure) = &manifest.execution_failure {
            console.err(&format!(
                "Execution failure: step={} kind={}",
                failure.step.as_str(),
                failure.kind.as_str()
            ));
        }
        if manifest.windows_remaining {
            console.out("Windows remain: the next run continues this backfill from its cursor.");
        }
        if let Some(bytes) = manifest.destination_buffer_peak_bytes {
            console.out(&format!("Peak destination buffer estimate: {bytes} bytes"));
        }
        if let Some(memory) = &manifest.memory_estimate {
            console.out(&format!(
                "Peak memory estimate: {} bytes of {} (an estimate; process peak RSS is measured separately)",
                memory.peak_bytes, memory.limit_bytes
            ));
        }
        for (stream, summary) in &manifest.continuation {
            console.out(&format!(
                "Continuation {}: resumed {}, carried pages {}, carried records {}, confirmed pages {}, attempts {}",
                runnel_core::commit::stream_label(stream),
                summary.resumed,
                summary.carried_pages,
                summary.carried_records,
                summary.confirmed_pages,
                summary.attempts
            ));
        }
        if !manifest.source_schema_observations.is_empty() {
            console.out(&format!(
                "Source schema observations: {}",
                serde_json::to_string(&runnel_core::commit::labelled_by_stream(
                    &manifest.source_schema_observations
                ))
                .expect("safe counters serialize")
            ));
        }
        if manifest.partition_states_evicted > 0 {
            console.err(&format!(
                "Warning: {} ({} states)",
                PARTITION_STATE_EVICTION_WARNING, manifest.partition_states_evicted
            ));
        }
        for warning in &manifest.publication_warnings {
            console.err(&format!("Warning: {warning}"));
        }
        if reused {
            console.out("Returned the existing terminal outcome for this idempotency key.");
            if manifest.status == TerminalStatus::Failed {
                console.out(
                    "This key already ended in a failure, and a retry with it returns that failure without running again. Fix the cause the failure names, then start the run with a new idempotency key.",
                );
            }
        }
        if insecure {
            console.out(
                "Insecure transport: plain HTTP was enabled for this run (insecure_http_hosts). Credentials and data sent to those hosts travel unencrypted.",
            );
        }
    }
}

/// The publication status only when the failure code carries that evidence.
fn commit_failure_outcome(code: &str) -> Option<(&'static str, &'static str)> {
    match code {
        "RNL-COMMIT-STORE-FAILURE" => {
            Some(("not_applied", "The commit pointer write was not applied."))
        }
        "commit_outcome_unknown" | "RNL-COMMIT-OUTCOME-UNKNOWN" => Some((
            "unknown",
            "The commit outcome is unknown. Run again with the same idempotency key to converge.",
        )),
        _ => None,
    }
}

/// Adds `retryable` and `retry_class` to a failed run's JSON, so a scheduler reads one field
/// instead of inferring from the exit code. Output only: nothing is stored.
fn add_retry_class(
    value: &mut Value,
    http_error: Option<&SourceHttpDiagnostic>,
    error_code: Option<&str>,
) {
    let class = runnel_core::execution::retry_class(http_error, error_code);
    value["retryable"] = serde_json::json!(runnel_core::execution::is_retryable(class));
    value["retry_class"] = serde_json::json!(class);
}

/// Builds the structured JSON value for a run failure or startup error.
pub fn run_error_value(
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
    history_error: Option<&HistoryReadDiagnostic>,
) -> Value {
    let mut value = runnel_core::diagnostic_registry::with_hint(serde_json::json!({"code": code}));
    if let Some((outcome, message)) = commit_failure_outcome(code) {
        value["commit_outcome"] = serde_json::json!(outcome);
        value["hint"] = serde_json::json!(message);
    }
    if let Some(id) = run_id {
        value["run_id"] = serde_json::json!(id);
    }
    if let Some(key) = idempotency_key {
        value["idempotency_key"] = serde_json::json!(key);
    }
    let mut http_error = None;
    if let Some(details) = details {
        if let Some(diagnostic) = details.source_http_diagnostic() {
            value["http_error"] = serde_json::json!(diagnostic);
            http_error = Some(diagnostic.clone());
        }
        value["diagnostics"] = serde_json::to_value(details.0).unwrap_or_default();
    }
    add_retry_class(&mut value, http_error.as_ref(), Some(code));
    if let Some(diagnostic) = history_error {
        value["history_error"] = serde_json::json!(diagnostic);
    }
    value
}

/// Prints a run error without history diagnostics to `console`.
pub fn print_run_error(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
) {
    print_run_error_with_history(console, json, run_id, idempotency_key, code, details, None);
}

/// Prints a run failure or startup error with optional history-read diagnostics to `console`.
///
/// The text diagnostic, with its code, is always written to standard error. Under the code it
/// carries the registry action of the code and the command that explains it (`runnel explain`).
/// With `json`, standard output also carries the one JSON error object, so a wrapper reads one
/// document from standard output for every outcome of a run and finds the code on standard error
/// without parsing; the object is not changed by the text lines.
pub fn print_run_error_with_history(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
    history_error: Option<&HistoryReadDiagnostic>,
) {
    print_run_error_in_chain(
        console,
        json,
        run_id,
        idempotency_key,
        code,
        details,
        history_error,
        &[],
    );
}

/// [`print_run_error_with_history`] for the last run of a chain (`--max-runs`): with `json` and
/// more than one id in `run_ids`, the error object also lists every run of the chain, so the runs
/// before the failed one are not hidden.
#[allow(clippy::too_many_arguments)]
pub fn print_run_error_in_chain(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
    history_error: Option<&HistoryReadDiagnostic>,
    run_ids: &[String],
) {
    // The text form is written from this copy: the JSON object takes the failure itself. It keeps
    // the diagnostic lines and adds the registry action of each code and the `explain` command.
    let details_text = details.as_ref().map(ValidationFailure::stderr_text);
    if json {
        let mut value = run_error_value(run_id, idempotency_key, code, details, history_error);
        if run_ids.len() > 1 {
            value["run_ids"] = serde_json::json!(run_ids);
        }
        console.out(&value.to_string());
    }
    if let Some(id) = run_id {
        console.err(&format!("Run {id}: {code}"));
    } else {
        console.err(code);
    }
    // The registry action of the code and the command that explains it, under the code. A commit
    // failure has its own sentence, which is its hint in the JSON form too.
    if let Some((_, message)) = commit_failure_outcome(code) {
        console.err(message);
        if let Some(line) = runnel_core::diagnostic_explain_line(&[code]) {
            console.err(&line);
        }
    } else {
        for line in runnel_core::diagnostic_hint_lines(code) {
            console.err(&line);
        }
    }
    if let Some(key) = idempotency_key {
        console.err(&format!("Idempotency key: {key}"));
    }
    if let Some(text) = details_text {
        console.err_raw(&text);
    }
    if let Some(diagnostic) = history_error {
        console.err(&format!(
            "History: {:?}; segment={:?}; verified={}; elapsed_ms={}",
            diagnostic.failure,
            diagnostic.segment_sequence,
            diagnostic.segments_verified,
            diagnostic.elapsed_ms,
        ));
    }
}

/// The closed classes of a start failure (exit code `2`): the `reason` of the
/// `runnel_run_start_failed` event and the `class` label of the start-failure counter.
pub const START_FAILURE_CLASSES: [&str; 8] = [
    "validation",
    "configuration",
    "arguments",
    "secrets",
    "webhook",
    "resources",
    "environment",
    "other",
];

/// The class of a start failure by its stable `code`. A failure that carries diagnostics of the
/// document (`has_details`) is `validation`. Any code not listed is `other`.
pub fn start_failure_class(code: &str, has_details: bool) -> &'static str {
    if has_details {
        return "validation";
    }
    match code {
        "configuration_invalid"
        | "manifest_config_mismatch"
        | "RNL-RUN-PIPELINE-CONFIG-MISMATCH" => "configuration",
        "RNL-RUN-IDEMPOTENCY-KEY-INVALID" | "deadline_invalid" | "RNL-RUN-MAX-RUNS-INVALID" => {
            "arguments"
        }
        "RNL-SECRET-BACKEND-UNAVAILABLE" | "RNL-RUN-WEBHOOK-SECRET-UNAVAILABLE" => "secrets",
        "RNL-RUN-WEBHOOK-NOT-CONFIGURED" | "RNL-RUN-WEBHOOK-LISTENER-FAILED" => "webhook",
        "resources_invalid" => "resources",
        "signal_handler_unavailable" => "environment",
        _ => "other",
    }
}

/// The ERROR event of a command that could not start: closed `reason` (the class), the stable
/// `error_code` when it is a safe token, `component` `run`, `step` `start`, and `exit_code` `2`.
/// No path, URL, or document text.
pub fn start_failed_event(run_id: Option<&str>, code: &str, class: &'static str) -> Value {
    let mut event = serde_json::json!({
        "severity": "ERROR",
        "message": "runnel_run_start_failed",
        "component": "run",
        "step": "start",
        "reason": class,
        "exit_code": crate::exit::EXIT_NOT_STARTED,
    });
    if runnel_core::sources::failure::is_safe_token(code) {
        event["error_code"] = serde_json::json!(code);
    }
    if let Some(id) = run_id {
        event["run_id"] = serde_json::json!(id);
    }
    event
}

/// Emits the event of a start failure and counts it by class (nothing is counted in a process
/// without a metrics exporter). A host that keeps its own telemetry counts it there as well.
fn report_start_failure(run_id: Option<&str>, code: &str, class: &'static str) {
    let mut event = start_failed_event(run_id, code, class);
    if let Some(pipeline_id) = crate::panic_hook::pipeline() {
        event["pipeline_id"] = serde_json::json!(pipeline_id);
    }
    log::emit(&event);
    crate::telemetry::record_start_failure(class);
}

/// Prints a pre-start error and returns exit code `2` (`EXIT_NOT_STARTED`). The failure is also an
/// ERROR event (`runnel_run_start_failed`) and a count by its closed class.
pub fn start_failed(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
) -> u8 {
    let class = start_failure_class(code, details.is_some());
    print_run_error(console, json, run_id, idempotency_key, code, details);
    report_start_failure(run_id, code, class);
    crate::exit::EXIT_NOT_STARTED
}

/// Refuses an unusable combination of resource options: prints `resources_invalid` and, when one
/// can be named, the sentence naming the setting to change, on standard error, and with `json` the
/// one JSON object on standard output as well. Returns `EXIT_NOT_STARTED` (`2`).
pub fn resources_invalid(
    console: &mut dyn Console,
    json: bool,
    options: &resources::ResourceArgs,
) -> u8 {
    let message = options.invalid_message(1);
    if json {
        let mut value = serde_json::json!({"code": "resources_invalid"});
        if let Some(message) = &message {
            value["message"] = serde_json::json!(message);
        }
        console.out(&value.to_string());
    }
    console.err("resources_invalid");
    if let Some(message) = &message {
        console.err(message);
    }
    report_start_failure(None, "resources_invalid", "resources");
    crate::exit::EXIT_NOT_STARTED
}

#[cfg(test)]
#[path = "../tests/unit/result/tests.rs"]
mod tests;
