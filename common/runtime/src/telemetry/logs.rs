use super::config::{
    EXPORT_TIMEOUT, EndpointConfig, exporter_failed_warning, resource_from_environment,
};
use super::exporter::RedactedExporter;
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry_otlp::{LogExporter, Protocol, WithExportConfig};
use opentelemetry_sdk::logs::{SdkLogger, SdkLoggerProvider};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::{
    Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

struct LogProvider {
    provider: SdkLoggerProvider,
    logger: SdkLogger,
    stopping: AtomicBool,
}

static LOGS: OnceLock<LogProvider> = OnceLock::new();

pub struct LogExport;

/// Whether this process has a log provider, and so a batch worker.
#[cfg(test)]
pub(super) fn started() -> bool {
    LOGS.get().is_some()
}

impl LogExport {
    pub fn from_environment(service: &'static str, version: &'static str) -> Self {
        let config = EndpointConfig::from_environment();
        Self::start(config.endpoint("LOGS", "logs"), service, version)
    }

    /// Export to `endpoint`; without one, no exporter is built and no worker starts.
    pub(super) fn start(
        endpoint: Option<String>,
        service: &'static str,
        version: &'static str,
    ) -> Self {
        let Some(endpoint) = endpoint else {
            return Self;
        };
        let exporter =
            tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
                LogExporter::builder()
                    .with_http()
                    .with_protocol(Protocol::HttpBinary)
                    .with_timeout(EXPORT_TIMEOUT)
                    .with_endpoint(endpoint)
                    .build()
            });
        let Ok(exporter) = exporter else {
            crate::log::emit(&exporter_failed_warning());
            return Self;
        };
        let provider = SdkLoggerProvider::builder()
            .with_resource(resource_from_environment(service, version, |key| {
                std::env::var(key).ok()
            }))
            .with_batch_exporter(RedactedExporter::new(exporter))
            .build();
        let _ = LOGS.set(LogProvider {
            logger: provider.logger(service),
            provider,
            stopping: AtomicBool::new(false),
        });
        Self
    }
}

impl Drop for LogExport {
    fn drop(&mut self) {
        shutdown_logs(EXPORT_TIMEOUT);
    }
}

/// Shut down the log exporter once, with an independent bound on the caller's wait.
pub fn shutdown_logs(timeout: Duration) {
    let Some(logs) = LOGS.get() else { return };
    if logs.stopping.swap(true, Ordering::AcqRel) {
        return;
    }
    let (done, finished) = std::sync::mpsc::channel::<bool>();
    std::thread::spawn(move || {
        let stopped = logs.provider.shutdown_with_timeout(timeout).is_ok();
        let _ = done.send(stopped);
    });
    // Only a shutdown that finished and succeeded has emptied the queue, so only then is what was
    // offered and never delivered a count of dropped records.
    if finished.recv_timeout(timeout) == Ok(true) {
        super::health::global().report_drained();
    }
}

pub(crate) fn export_event(event: &Value) {
    if let Some(logs) = LOGS.get() {
        super::health::global().offered_log();
        emit(&logs.logger, &exportable(event));
    }
}

/// The keys of a quality result's `observed` object that reach a collector: counts and the age,
/// never a value a record held (the newest timestamp the check read stays in the local report).
const QUALITY_OBSERVED_FIELDS: [&str; 4] =
    ["records", "null_counts", "age_seconds", "unreadable_values"];

/// The event as a collector receives it. The local line keeps its evidence; what leaves the
/// process is reduced to the permitted fields: an `http_error` to the bounded classification
/// (a response header a source echoes is never exported) and each quality result's `observed` to
/// its counts and age.
pub(crate) fn exportable(event: &Value) -> Value {
    let mut event = event.clone();
    if let Some(Value::Object(error)) = event.get_mut("http_error") {
        error.retain(|key, _| crate::log::HTTP_ERROR_FIELDS.contains(&key.as_str()));
    }
    if let Some(Value::Array(results)) = event.pointer_mut("/quality/results") {
        for result in results {
            if let Some(Value::Object(observed)) = result.get_mut("observed") {
                observed.retain(|key, _| QUALITY_OBSERVED_FIELDS.contains(&key.as_str()));
            }
        }
    }
    event
}

/// The fields of an event that are also attributes of its OTLP log record, so a collector can
/// filter on them without reading the body. The keys are the field names as they are: the stderr
/// line carries the same names at the top level, and the body stays the whole event.
const ATTRIBUTE_FIELDS: [&str; 11] = [
    "event",
    "reason",
    "error_code",
    "pipeline_id",
    "run_id",
    "stream",
    "file_key",
    "step",
    "component",
    "trace_id",
    "span_id",
];

/// The longest `file_key` attribute, in bytes. The producer already limits the key; a longer one
/// that reaches the exporter loses its attribute, never its event.
const FILE_KEY_ATTRIBUTE_MAX_BYTES: usize = 256;

/// The most event names kept for the record's event name, and the longest one. The SDK takes a
/// `&'static str`; the names come from the code, so the set is small and closed. A name beyond
/// either bound is still an `event` attribute and still in the body.
const EVENT_NAME_LIMIT: usize = 512;
const EVENT_NAME_MAX_BYTES: usize = 128;

/// The `&'static str` for an event name, kept once per distinct name.
fn static_event_name(name: &str) -> Option<&'static str> {
    static NAMES: Mutex<BTreeSet<&'static str>> = Mutex::new(BTreeSet::new());
    if name.is_empty()
        || name.len() > EVENT_NAME_MAX_BYTES
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
    {
        return None;
    }
    let mut names = NAMES.lock().ok()?;
    if let Some(known) = names.get(name) {
        return Some(*known);
    }
    if names.len() >= EVENT_NAME_LIMIT {
        return None;
    }
    let kept: &'static str = Box::leak(name.to_owned().into_boxed_str());
    names.insert(kept);
    Some(kept)
}

/// The attributes of the record for `event`: each field of [`ATTRIBUTE_FIELDS`] that is present,
/// not null and a scalar. A `file_key` over [`FILE_KEY_ATTRIBUTE_MAX_BYTES`] has none.
fn attributes(event: &Value) -> Vec<(&'static str, AnyValue)> {
    ATTRIBUTE_FIELDS
        .iter()
        .filter_map(|&field| {
            let value = event.get(field)?;
            match value {
                Value::Null | Value::Array(_) | Value::Object(_) => return None,
                Value::String(text)
                    if field == "file_key" && text.len() > FILE_KEY_ATTRIBUTE_MAX_BYTES =>
                {
                    return None;
                }
                _ => {}
            }
            Some((field, any_value(value)))
        })
        .collect()
}

fn emit(logger: &SdkLogger, event: &Value) {
    let (severity, text) = match event["severity"].as_str() {
        Some("ERROR") => (Severity::Error, "ERROR"),
        Some("WARNING") => (Severity::Warn, "WARNING"),
        Some("DEBUG") => (Severity::Debug, "DEBUG"),
        _ => (Severity::Info, "INFO"),
    };
    let mut record = logger.create_log_record();
    record.set_timestamp(std::time::SystemTime::now());
    record.set_severity_number(severity);
    record.set_severity_text(text);
    record.set_body(any_value(event));
    if let Some(name) = event
        .get("event")
        .and_then(Value::as_str)
        .and_then(static_event_name)
    {
        record.set_event_name(name);
    }
    record.add_attributes(attributes(event));
    logger.emit(record);
}

fn any_value(value: &Value) -> AnyValue {
    match value {
        Value::Bool(value) => (*value).into(),
        Value::String(value) => value.clone().into(),
        Value::Number(value) => {
            if let Some(integer) = value.as_i64() {
                AnyValue::Int(integer)
            } else if value.is_u64() {
                // OTLP supports signed integers. Decimal text preserves large unsigned values.
                value.to_string().into()
            } else {
                value.as_f64().unwrap_or_default().into()
            }
        }
        Value::Array(values) => AnyValue::ListAny(Box::new(values.iter().map(any_value).collect())),
        Value::Object(fields) => AnyValue::Map(Box::new(
            fields
                .iter()
                .map(|(key, value)| (opentelemetry::Key::new(key.clone()), any_value(value)))
                .collect(),
        )),
        // The API has no null variant.
        Value::Null => "null".into(),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/logs.rs"]
mod tests;
