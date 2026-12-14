//! The level of the structured events on stderr, and the one emitter that filters them.
//!
//! Every structured event is one JSON line with a GCP `severity`. `emit` prints it only when its
//! severity passes the process's level. `--log-level` wins over `RUNNEL_LOG_LEVEL`, and the default
//! is `info`.

use std::sync::atomic::{AtomicU8, Ordering};

/// A level passes the events at or above it. Least to most verbose.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Error = 0,
    Warn = 1,
    Info = 2,
    Debug = 3,
}

impl LogLevel {
    /// Every level, in discriminant order.
    const ALL: [LogLevel; 4] = [
        LogLevel::Error,
        LogLevel::Warn,
        LogLevel::Info,
        LogLevel::Debug,
    ];

    /// The level a name selects, ignoring ASCII case.
    pub fn parse(text: &str) -> Option<Self> {
        match text.to_ascii_lowercase().as_str() {
            "error" => Some(LogLevel::Error),
            "warn" => Some(LogLevel::Warn),
            "info" => Some(LogLevel::Info),
            "debug" => Some(LogLevel::Debug),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            LogLevel::Error => "error",
            LogLevel::Warn => "warn",
            LogLevel::Info => "info",
            LogLevel::Debug => "debug",
        }
    }

    /// The level an event's `severity` belongs to. Unknown severities are `info`.
    pub fn of_severity(severity: &str) -> Self {
        match severity {
            "ERROR" => LogLevel::Error,
            "WARNING" => LogLevel::Warn,
            "DEBUG" => LogLevel::Debug,
            _ => LogLevel::Info,
        }
    }
}

/// The keys of an `http_error` object that leave the process on a shared channel (a service's
/// forwarded events and the telemetry export): the classification, never a URL, header, body,
/// support identifier or message.
pub const HTTP_ERROR_FIELDS: [&str; 6] = [
    "status",
    "category",
    "action",
    "attempts",
    "retry_exhausted",
    "stop_reason",
];

/// The diagnostic code emitted before exit 2 when `--log-level` or `RUNNEL_LOG_LEVEL` is invalid.
pub const INVALID_LEVEL_CODE: &str = "RNL-LOG-LEVEL-INVALID";

/// The process's level, as `LogLevel as u8`. `info` until `set_level` names another.
static LEVEL: AtomicU8 = AtomicU8::new(LogLevel::Info as u8);

/// The level the flag or the variable names; `info` when neither does. `Err` when the value
/// that is given is not a level.
#[allow(clippy::result_unit_err)]
pub fn resolve_level(flag: Option<&str>, env: Option<&str>) -> Result<LogLevel, ()> {
    match flag.or(env) {
        None => Ok(LogLevel::Info),
        Some(text) => LogLevel::parse(text).ok_or(()),
    }
}

/// Sets the process's level. Called once, before any event is emitted.
pub fn set_level(level: LogLevel) {
    LEVEL.store(level as u8, Ordering::Relaxed);
}

pub fn level() -> LogLevel {
    LogLevel::ALL[usize::from(LEVEL.load(Ordering::Relaxed))]
}

/// Whether an event of `severity` passes the process's level.
pub fn enabled(severity: &str) -> bool {
    enabled_at(level(), severity)
}

/// Whether an event of `severity` passes `level`.
pub fn enabled_at(level: LogLevel, severity: &str) -> bool {
    LogLevel::of_severity(severity) <= level
}

/// Prints one structured event as a line on stderr when its severity passes the process's level.
///
/// Ensures both `severity` (GCP standard) and `level` (`INFO|WARN|ERROR|DEBUG`) are set, preserves
/// the machine event name in `event`, and enriches `message` with a concise, secret-safe summary
/// for Cloud Run Logs Explorer.
pub fn emit(event: &serde_json::Value) {
    if enabled(event["severity"].as_str().unwrap_or_default()) {
        let formatted = format_event(event);
        eprintln!("{formatted}");
        #[cfg(feature = "otel-otlp")]
        crate::telemetry::export_event(&formatted);
    }
}

/// Prints one structured event as `emit` does, without exporting it. A service that relays the
/// events of a child process it started uses this: the child exports each event itself, with its
/// own trace context, so a second export here would reach the collector twice.
pub fn emit_relayed(event: &serde_json::Value) {
    if enabled(event["severity"].as_str().unwrap_or_default()) {
        eprintln!("{}", format_event(event));
    }
}

/// Normalizes `severity`/`level`, preserves `event`, and formats a secret-safe `message` summary.
/// With `otel`, attaches the active trace and span IDs when the context is valid.
pub fn format_event(event: &serde_json::Value) -> serde_json::Value {
    let Some(source) = event.as_object() else {
        return event.clone();
    };
    let (severity, level_tag) = match source
        .get("severity")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("INFO")
    {
        "ERROR" => ("ERROR", "ERROR"),
        "WARNING" => ("WARNING", "WARN"),
        "DEBUG" => ("DEBUG", "DEBUG"),
        _ => ("INFO", "INFO"),
    };

    let mut out = source.clone();
    out.insert("severity".into(), serde_json::json!(severity));
    out.insert("level".into(), serde_json::json!(level_tag));

    #[cfg(feature = "otel")]
    {
        use opentelemetry::trace::TraceContextExt;

        let context = opentelemetry::Context::current();
        let span = context.span();
        let ids = span.span_context();
        if ids.is_valid() {
            out.insert(
                "trace_id".into(),
                serde_json::json!(ids.trace_id().to_string()),
            );
            out.insert(
                "span_id".into(),
                serde_json::json!(ids.span_id().to_string()),
            );
        }
    }

    let event_name = source
        .get("event")
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            source
                .get("message")
                .and_then(serde_json::Value::as_str)
                .filter(|msg| msg.starts_with("runnel_"))
        })
        .map(str::to_owned);

    let Some(event_name) = event_name else {
        return serde_json::Value::Object(out);
    };

    out.insert("event".into(), serde_json::json!(event_name));
    if let Some(existing) = source.get("message").and_then(serde_json::Value::as_str)
        && (existing.starts_with("[INFO] ")
            || existing.starts_with("[WARN] ")
            || existing.starts_with("[ERROR] ")
            || existing.starts_with("[DEBUG] "))
    {
        return serde_json::Value::Object(out);
    }

    let summary = summarize_event(level_tag, &event_name, source);
    out.insert("message".into(), serde_json::Value::String(summary));
    serde_json::Value::Object(out)
}

fn summarize_event(
    level_tag: &str,
    event_name: &str,
    fields: &serde_json::Map<String, serde_json::Value>,
) -> String {
    let mut parts = vec![format!("[{level_tag}] {event_name}")];

    if let Some(conn) = fields
        .get("pipeline_id")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
    {
        parts.push(format!("conn={conn}"));
    }
    if let Some(stream) = fields
        .get("stream")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
    {
        parts.push(format!("stream={stream}"));
    } else if let Some(index) = fields
        .get("stream_index")
        .and_then(serde_json::Value::as_u64)
    {
        parts.push(format!("stream=#{index}"));
    }

    match event_name {
        "runnel_run_progress" => summarize_progress(fields, &mut parts),
        "runnel_run_lifecycle" => summarize_lifecycle(fields, &mut parts),
        "runnel_run_terminal" => summarize_terminal(fields, &mut parts),
        "runnel_serve_backoff_skipped" => summarize_backoff(fields, &mut parts),
        "runnel_partition_retries" => summarize_partition_retries(fields, &mut parts),
        "runnel_run_resources" => summarize_resources(fields, &mut parts),
        "runnel_events_publication" => {
            push_u64(fields, "published", "published", &mut parts);
            push_u64(fields, "skipped", "skipped", &mut parts);
            push_str(fields, "skip_reason", "reason", &mut parts);
        }
        "runnel_run_budget_refused" | "runnel_run_dedup_refused" | "runnel_raw_folder_refused" => {
            push_str(fields, "code", "code", &mut parts);
            push_u64(fields, "records", "records", &mut parts);
            if let Some(secs) = fields
                .get("elapsed_seconds")
                .and_then(serde_json::Value::as_u64)
            {
                parts.push(format!("elapsed={secs}s"));
            }
            push_str(fields, "reason", "reason", &mut parts);
        }
        _ => {
            for (field, label) in [
                ("phase", "phase"),
                ("state", "state"),
                ("code", "code"),
                ("error_code", "error"),
                ("step", "step"),
                ("reason", "reason"),
                ("table", "table"),
            ] {
                push_str(fields, field, label, &mut parts);
            }
            for (field, label) in [
                ("published", "published"),
                ("skipped", "skipped"),
                ("pending", "pending"),
                ("exit_code", "exit"),
                ("records", "records"),
            ] {
                push_u64(fields, field, label, &mut parts);
            }
            if let Some(secs) = fields
                .get("elapsed_seconds")
                .and_then(serde_json::Value::as_u64)
            {
                parts.push(format!("elapsed={secs}s"));
            }
            push_run_short(fields, &mut parts);
        }
    }

    parts.join(" ")
}

fn summarize_progress(
    fields: &serde_json::Map<String, serde_json::Value>,
    parts: &mut Vec<String>,
) {
    push_u64(fields, "records", "records", parts);
    push_u64(fields, "pages", "pages", parts);
    push_u64(fields, "checkpoints", "checkpoints", parts);
    if let (Some(dt_min), Some(dt_max)) = (
        fields.get("dt_min").and_then(serde_json::Value::as_str),
        fields.get("dt_max").and_then(serde_json::Value::as_str),
    ) {
        let count = fields
            .get("dt_partition_count")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(1);
        if dt_min == dt_max {
            parts.push(format!("dt={dt_min}({count})"));
        } else {
            parts.push(format!("dt={dt_min}..{dt_max}({count})"));
        }
    }
    let file_counts = [
        ("reused", "files_reused"),
        ("stored", "files_stored"),
        ("skipped", "files_skipped"),
        ("deferred", "files_deferred"),
        ("failed", "files_failed"),
        ("expired", "files_expired"),
    ]
    .into_iter()
    .map(|(label, key)| {
        let count = fields
            .get(key)
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        (label, count)
    })
    .collect::<Vec<_>>();
    if file_counts.iter().any(|(_, count)| *count > 0) {
        let joined = file_counts
            .into_iter()
            .map(|(label, count)| format!("{label}:{count}"))
            .collect::<Vec<_>>()
            .join("/");
        parts.push(format!("files={joined}"));
    }
    if fields
        .get("windows_remaining")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
    {
        parts.push("more_windows=true".into());
    }
    if let Some(evicted) = fields
        .get("partition_states_evicted")
        .and_then(serde_json::Value::as_u64)
        .filter(|count| *count > 0)
    {
        parts.push(format!("evicted={evicted}"));
    }
    if let Some(secs) = fields
        .get("elapsed_seconds")
        .and_then(serde_json::Value::as_u64)
    {
        parts.push(format!("elapsed={secs}s"));
    }
}

fn summarize_lifecycle(
    fields: &serde_json::Map<String, serde_json::Value>,
    parts: &mut Vec<String>,
) {
    push_str(fields, "phase", "phase", parts);
    push_str(fields, "state", "state", parts);
    push_str(fields, "error_code", "error", parts);
    push_str(fields, "component", "component", parts);
    push_str(fields, "step", "step", parts);
    push_str(fields, "diagnostic", "diag", parts);
    push_str(fields, "reason", "reason", parts);
    if let Some(http) = fields
        .get("http_error")
        .and_then(serde_json::Value::as_object)
    {
        let status = http
            .get("status")
            .and_then(serde_json::Value::as_u64)
            .map(|code| code.to_string());
        let category = http.get("category").and_then(serde_json::Value::as_str);
        match (status, category) {
            (Some(s), Some(c)) => parts.push(format!("http={s}/{c}")),
            (Some(s), None) => parts.push(format!("http={s}")),
            (None, Some(c)) => parts.push(format!("http={c}")),
            (None, None) => {}
        }
    }
    if let Some(kib) = fields
        .get("process_peak_rss_kib")
        .and_then(serde_json::Value::as_u64)
    {
        parts.push(format!("rss={}MiB", kib / 1024));
    }
    push_run_short(fields, parts);
}

fn summarize_terminal(
    fields: &serde_json::Map<String, serde_json::Value>,
    parts: &mut Vec<String>,
) {
    push_str(fields, "state", "state", parts);
    push_str(fields, "error_code", "error", parts);
    push_str(fields, "component", "component", parts);
    push_str(fields, "step", "step", parts);
    push_str(fields, "diagnostic", "diag", parts);
    push_str(fields, "reason", "reason", parts);
    push_str(fields, "transport_kind", "transport", parts);
    push_u64(fields, "streams_selected", "streams", parts);
    push_u64(fields, "records", "records", parts);
    push_u64(fields, "output_objects", "objects", parts);
    push_u64(fields, "duration_ms", "duration_ms", parts);
    if fields.get("idle").and_then(serde_json::Value::as_bool) == Some(true) {
        parts.push("idle=true".to_owned());
    }
    if fields.get("reused").and_then(serde_json::Value::as_bool) == Some(true) {
        parts.push("reused=true".to_owned());
    }
    push_run_short(fields, parts);
}

fn summarize_backoff(fields: &serde_json::Map<String, serde_json::Value>, parts: &mut Vec<String>) {
    push_u64(fields, "start_index", "start", parts);
    push_u64(fields, "failure_streak", "streak", parts);
    push_u64(fields, "backoff_seconds", "backoff", parts);
}

fn summarize_partition_retries(
    fields: &serde_json::Map<String, serde_json::Value>,
    parts: &mut Vec<String>,
) {
    if let Some(report) = fields
        .get("partition_retries")
        .and_then(serde_json::Value::as_object)
    {
        for (key, label) in [
            ("retried", "retried"),
            ("landed_late", "landed_late"),
            ("pending", "pending"),
        ] {
            if let Some(value) = report.get(key).and_then(serde_json::Value::as_u64) {
                parts.push(format!("{label}={value}"));
            }
        }
        for (key, label) in [("owed", "owed"), ("postponed", "postponed")] {
            if let Some(value) = report
                .get(key)
                .and_then(serde_json::Value::as_u64)
                .filter(|v| *v > 0)
            {
                parts.push(format!("{label}={value}"));
            }
        }
    }
    push_run_short(fields, parts);
}

fn summarize_resources(
    fields: &serde_json::Map<String, serde_json::Value>,
    parts: &mut Vec<String>,
) {
    if let Some(limit) = fields
        .get("instance")
        .and_then(|value| value.get("memory_limit_bytes"))
        .or_else(|| fields.get("memory_limit_bytes"))
        .and_then(serde_json::Value::as_u64)
    {
        parts.push(format!("mem_limit={}MiB", limit / (1024 * 1024)));
    }
    if let Some(budget) = fields
        .get("limits")
        .and_then(|value| value.get("dedup_buffer_bytes"))
        .and_then(serde_json::Value::as_u64)
    {
        parts.push(format!("dedup_buf={}MiB", budget / (1024 * 1024)));
    }
    push_run_short(fields, parts);
}

fn push_str(
    fields: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    label: &str,
    parts: &mut Vec<String>,
) {
    if let Some(value) = fields
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
    {
        parts.push(format!("{label}={value}"));
    }
}

fn push_u64(
    fields: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    label: &str,
    parts: &mut Vec<String>,
) {
    if let Some(value) = fields.get(key).and_then(serde_json::Value::as_u64) {
        parts.push(format!("{label}={value}"));
    }
}

fn push_run_short(fields: &serde_json::Map<String, serde_json::Value>, parts: &mut Vec<String>) {
    if let Some(run_id) = fields
        .get("run_id")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
    {
        let short: String = run_id.chars().take(8).collect();
        parts.push(format!("run={short}"));
    }
}

#[cfg(test)]
#[path = "../tests/unit/log/tests.rs"]
mod tests;
