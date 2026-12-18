//! The panic hook of the `runnel` and `runnel-transform` binaries. A panic writes one `runnel_panic` line
//! on stderr in place of Rust's default text. The line names a panic's text only when that text is
//! a string literal: a formatted panic can hold run-time data, so its text is withheld and its
//! location is named.
//!
//! The line stays the fallback and is always written: a panic must reach stderr even when no export
//! is configured. With the log export on, the same event is also exported with its `event` name and
//! the trace context of the thread that panicked. The level filter does not apply, because a panic
//! is an `ERROR`, the lowest level.
use std::io::Write;
use std::panic::PanicHookInfo;
use std::sync::{Mutex, PoisonError, TryLockError};

/// The longest panic text an event carries, in bytes.
pub const PANIC_MESSAGE_LIMIT: usize = 512;

/// The pipeline and the run the process is working on, once they are known.
#[derive(Default)]
struct Context {
    pipeline_id: Option<String>,
    run_id: Option<String>,
}

static CONTEXT: Mutex<Context> = Mutex::new(Context {
    pipeline_id: None,
    run_id: None,
});

/// Installs the hook. `main` calls it before any other effect.
pub fn install() {
    std::panic::set_hook(Box::new(|info| {
        let event = panic_event(info);
        // A failed write cannot be reported from a panic hook, and a panic in the hook would abort.
        let _ = writeln!(std::io::stderr().lock(), "{event}");
        export_panic(&event);
    }));
}

/// Names the pipeline of the run the process is working on.
pub fn set_pipeline(pipeline_id: &str) {
    CONTEXT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .pipeline_id = Some(pipeline_id.to_owned());
}

/// The pipeline the process is working on, once [`set_pipeline`] named it. Read without waiting: a
/// context being set at that moment reports none.
#[must_use]
pub fn pipeline() -> Option<String> {
    match CONTEXT.try_lock() {
        Ok(context) => context.pipeline_id.clone(),
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner().pipeline_id.clone(),
        Err(TryLockError::WouldBlock) => None,
    }
}

/// Names the run the process is working on.
pub fn set_run(run_id: &str) {
    CONTEXT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .run_id = Some(run_id.to_owned());
}

/// Exports the panic event to the log exporter, when one is running. Without the export feature, or
/// without an endpoint, nothing happens and the stderr line is the whole record.
fn export_panic(event: &serde_json::Value) {
    #[cfg(feature = "otel-otlp")]
    crate::telemetry::export_event(&crate::log::format_event(event));
    #[cfg(not(feature = "otel-otlp"))]
    let _ = event;
}

/// Writes the event for one panic as one line.
#[cfg(test)]
fn write_panic_line(info: &PanicHookInfo<'_>, out: &mut impl Write) -> std::io::Result<()> {
    writeln!(out, "{}", panic_event(info))
}

/// The event for one panic. The context is read without waiting: a panic while the context is
/// being set reports no pipeline or run rather than blocking the hook.
fn panic_event(info: &PanicHookInfo<'_>) -> serde_json::Value {
    let (pipeline_id, run_id) = match CONTEXT.try_lock() {
        Ok(context) => (context.pipeline_id.clone(), context.run_id.clone()),
        Err(TryLockError::Poisoned(poisoned)) => {
            let context = poisoned.into_inner();
            (context.pipeline_id.clone(), context.run_id.clone())
        }
        Err(TryLockError::WouldBlock) => (None, None),
    };
    let (panic_message, panic_payload) = payload_text(info.payload());
    serde_json::json!({
        "severity": "ERROR",
        "level": "ERROR",
        "event": "runnel_panic",
        "message": "runnel_panic",
        "panic_message": panic_message,
        "panic_payload": panic_payload,
        "location": info
            .location()
            .map(|location| format!("{}:{}", location.file(), location.line())),
        "run_id": run_id,
        "pipeline_id": pipeline_id,
    })
}

/// The text a panic event may name, and how its payload was made. Only a string literal's text is
/// named: formatted text can hold run-time data, so it is withheld.
fn payload_text(payload: &(dyn std::any::Any + Send)) -> (Option<String>, &'static str) {
    if let Some(text) = payload.downcast_ref::<&'static str>() {
        return (Some(truncate_to_limit(text).to_owned()), "static");
    }
    if payload.is::<String>() {
        return (None, "formatted");
    }
    (None, "other")
}

/// The longest prefix of `text` that is at most `PANIC_MESSAGE_LIMIT` bytes and ends on a
/// character boundary.
fn truncate_to_limit(text: &str) -> &str {
    if text.len() <= PANIC_MESSAGE_LIMIT {
        return text;
    }
    let mut end = PANIC_MESSAGE_LIMIT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
#[path = "../tests/unit/panic_hook/tests.rs"]
mod tests;
