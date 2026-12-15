//! The closed classes a destination adds to a failed run, and the warning it logs for an error it
//! had to swallow.
//!
//! Two things live here, both free of any value a source, a database or a secret held:
//!
//! - The class of a database refusal ([`DATABASE_CLASSES`]). The three SQL destinations that share
//!   the "database failed" diagnostic name the class of the answer beside the step: the first two
//!   characters of the server's SQLSTATE, folded into a closed word. The server's own message,
//!   the statement, the table and the values never leave the adapter.
//! - The `runnel_destination_cleanup_failed` warning (see [`cleanup_failed_event`]). A destination
//!   that releases a claim, rolls back or removes what it staged after the run is over cannot fail
//!   the run for it, but the failure is not silent: it logs the component, the step and a closed
//!   reason class ([`CLEANUP_REASONS`]).

use std::cell::Cell;

use serde_json::{Value, json};

use super::failure::is_safe_token;

/// The class of a database refusal, in the order the table of [`database_class`] reads. Every
/// value a destination puts in the `reason` of a "database failed" note comes from this list.
pub const DATABASE_CLASSES: [&str; 12] = [
    "connection",
    "authorization",
    "integrity",
    "data",
    "transaction",
    "resource",
    "operator",
    "statement",
    "server_internal",
    "timeout",
    "other",
    "unknown",
];

/// The class of the SQLSTATE `state` a server answered with, or `unknown` when the text is not a
/// five-character SQLSTATE. Only the class (the first two characters) is read.
///
/// | SQLSTATE class | Class |
/// |---|---|
/// | `08` | `connection` |
/// | `28` | `authorization` |
/// | `23` | `integrity` |
/// | `22` | `data` |
/// | `25`, `2D`, `40` | `transaction` |
/// | `53`, `54` | `resource` |
/// | `57` | `operator` |
/// | `42`, `0A`, `26`, `34`, `3D`, `3F` | `statement` |
/// | `XX`, `58`, `F0`, `HV` | `server_internal` |
/// | any other | `other` |
#[must_use]
pub fn database_class(state: &str) -> &'static str {
    if state.len() != 5 || !state.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return "unknown";
    }
    match state[..2].to_ascii_uppercase().as_str() {
        "08" => "connection",
        "28" => "authorization",
        "23" => "integrity",
        "22" => "data",
        "25" | "2D" | "40" => "transaction",
        "53" | "54" => "resource",
        "57" => "operator",
        "42" | "0A" | "26" | "34" | "3D" | "3F" => "statement",
        "XX" | "58" | "F0" | "HV" => "server_internal",
        _ => "other",
    }
}

thread_local! {
    static SEEN: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// Keeps the class of the database refusal this thread just saw, until the failure is noted. A
/// value outside [`DATABASE_CLASSES`] is stored as `other`.
pub fn remember_database_class(class: &str) {
    let class = DATABASE_CLASSES
        .iter()
        .copied()
        .find(|known| *known == class)
        .unwrap_or("other");
    SEEN.with(|seen| seen.set(Some(class)));
}

/// The class [`remember_database_class`] kept, taken, so a class never outlives the failure it
/// belongs to. `None` when this thread saw none.
#[must_use]
pub fn take_database_class() -> Option<&'static str> {
    SEEN.with(Cell::take)
}

/// The name of the warning a destination logs for an error it swallowed after its work.
pub const CLEANUP_EVENT: &str = "runnel_destination_cleanup_failed";

/// The reason classes of [`CLEANUP_EVENT`]: `transport` (the connection or the call was lost or
/// timed out), `refused` (the server answered an error), `invalid_response` (the answer could not
/// be read), `claim_lost` (the claim to release was no longer this run's), `other`.
pub const CLEANUP_REASONS: [&str; 5] = [
    "transport",
    "refused",
    "invalid_response",
    "claim_lost",
    "other",
];

/// `reason` when it is one of [`CLEANUP_REASONS`], `other` for anything else, so no text a caller
/// passes by mistake reaches the log.
#[must_use]
pub fn cleanup_reason(reason: &str) -> &'static str {
    CLEANUP_REASONS
        .iter()
        .copied()
        .find(|known| *known == reason)
        .unwrap_or("other")
}

/// The warning for an error a destination swallowed after its work: `component`, the closed
/// `step` it was doing, and the closed reason class. `run_id` and `pipeline_id` are added when
/// they are safe tokens. Nothing else is held: no statement, table, path, token or error text.
#[must_use]
pub fn cleanup_failed_event(
    component: &'static str,
    step: &'static str,
    reason: &str,
    run_id: &str,
    pipeline_id: &str,
) -> Value {
    let mut event = json!({
        "severity": "WARNING",
        "message": CLEANUP_EVENT,
        "component": component,
        "step": step,
        "reason": cleanup_reason(reason),
    });
    for (key, value) in [("run_id", run_id), ("pipeline_id", pipeline_id)] {
        if is_safe_token(value) {
            event[key] = json!(value);
        }
    }
    event
}

/// Logs [`cleanup_failed_event`] through the process's event sink, the path the run index
/// warnings take: it passes the level filter, carries the trace context and reaches the log
/// export. A process that set no sink writes the line to stderr.
pub fn warn_cleanup_failed(
    component: &'static str,
    step: &'static str,
    reason: &str,
    run_id: &str,
    pipeline_id: &str,
) {
    let event = cleanup_failed_event(component, step, reason, run_id, pipeline_id);
    crate::commit::emit_process_event_line(&event.to_string());
}

#[cfg(test)]
#[path = "../../tests/unit/sources/failure_class/tests.rs"]
mod tests;
