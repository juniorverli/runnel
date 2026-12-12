//! The panic hook of the `runnel` and `runnel-transform` binaries. A panic writes one `runnel_panic` line
//! on stderr in place of Rust's default text. The line names a panic's text only when that text is
//! a string literal: a formatted panic can hold run-time data, so its text is withheld and its
//! location is named.
use std::io::Write;
use std::panic::PanicHookInfo;
use std::sync::{Mutex, PoisonError, TryLockError};

/// The longest panic text an event carries, in bytes.
pub const PANIC_MESSAGE_LIMIT: usize = 512;

/// The connection and the run the process is working on, once they are known.
#[derive(Default)]
struct Context {
    connection_id: Option<String>,
    run_id: Option<String>,
}

static CONTEXT: Mutex<Context> = Mutex::new(Context {
    connection_id: None,
    run_id: None,
});

/// Installs the hook. `main` calls it before any other effect.
pub fn install() {
    std::panic::set_hook(Box::new(|info| {
        // A failed write cannot be reported from a panic hook, and a panic in the hook would abort.
        let _ = write_panic_line(info, &mut std::io::stderr().lock());
    }));
}

/// Names the connection of the run the process is working on.
pub fn set_connection(connection_id: &str) {
    CONTEXT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .connection_id = Some(connection_id.to_owned());
}

/// Names the run the process is working on.
pub fn set_run(run_id: &str) {
    CONTEXT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .run_id = Some(run_id.to_owned());
}

/// Writes the event for one panic as one line.
fn write_panic_line(info: &PanicHookInfo<'_>, out: &mut impl Write) -> std::io::Result<()> {
    writeln!(out, "{}", panic_event(info))
}

/// The event for one panic. The context is read without waiting: a panic while the context is
/// being set reports no connection or run rather than blocking the hook.
fn panic_event(info: &PanicHookInfo<'_>) -> serde_json::Value {
    let (connection_id, run_id) = match CONTEXT.try_lock() {
        Ok(context) => (context.connection_id.clone(), context.run_id.clone()),
        Err(TryLockError::Poisoned(poisoned)) => {
            let context = poisoned.into_inner();
            (context.connection_id.clone(), context.run_id.clone())
        }
        Err(TryLockError::WouldBlock) => (None, None),
    };
    let (panic_message, panic_payload) = payload_text(info.payload());
    serde_json::json!({
        "severity": "ERROR",
        "message": "runnel_panic",
        "panic_message": panic_message,
        "panic_payload": panic_payload,
        "location": info
            .location()
            .map(|location| format!("{}:{}", location.file(), location.line())),
        "run_id": run_id,
        "connection_id": connection_id,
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
