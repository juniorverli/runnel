//! What an object-store or file destination says about an error it swallows on purpose, and about a
//! call it repeats.
//!
//! A run that fails inside such a destination notes its step with
//! [`crate::sources::failure::note_code`], so the terminal event names the component and the step.
//! Two things never reach the terminal event, because the run goes on without them: a clean-up that
//! failed (a multipart upload left open, a temporary file that stays on disk) and the second try of
//! a call. They are said here, once each, as a WARNING event with the component, the step and the
//! class of the answer that earned them.
//!
//! A run that fails in a step whose cause is worth its own line says it once more, as an ERROR
//! event ([`failed`]) with the same closed fields, so the cause class is a field of the log and not
//! a sentence.
//!
//! Everything that leaves here is closed: `component` and `step` are literals of the destination's
//! code, the class is one of the nine labels of [`StorageClass`] (for [`failed`], one of the closed
//! classes the destination lists), and the counts are numbers. No
//! path, URL, table name, token or error text crosses this module: the functions take no string
//! that is not a `&'static str` literal of the caller, so a destination cannot put one on an event
//! by mistake.

use std::cell::RefCell;

use serde_json::{Value, json};

use crate::commit::CommitError;
use crate::file_download::StorageClass;
use crate::sources::failure::is_safe_token;

/// The event of an error a destination swallowed on purpose (WARNING): the run went on without it.
pub const CLEANUP_EVENT: &str = "runnel_destination_cleanup_failed";
/// The event of a call a destination tries again after it failed (WARNING).
pub const RETRY_EVENT: &str = "runnel_destination_retry";
/// The event of a step a destination (or the source of files) stopped the run at, with the closed
/// class of its cause (ERROR).
pub const FAILED_EVENT: &str = "runnel_step_failed";

/// The class of an HTTP status that is not a success.
#[must_use]
pub const fn class_of_status(status: u16) -> StorageClass {
    match status {
        401 => StorageClass::Unauthenticated,
        403 => StorageClass::Forbidden,
        404 => StorageClass::NotFound,
        408 => StorageClass::Timeout,
        409 | 412 => StorageClass::Precondition,
        429 => StorageClass::RateLimited,
        500..=599 => StorageClass::Server,
        _ => StorageClass::Other,
    }
}

/// The class of an error of the local file system, from its kind alone.
#[must_use]
pub const fn class_of_io(kind: std::io::ErrorKind) -> StorageClass {
    match kind {
        std::io::ErrorKind::NotFound => StorageClass::NotFound,
        std::io::ErrorKind::PermissionDenied => StorageClass::Forbidden,
        std::io::ErrorKind::AlreadyExists => StorageClass::Precondition,
        std::io::ErrorKind::TimedOut => StorageClass::Timeout,
        _ => StorageClass::Other,
    }
}

/// The class of a commit-protocol error from a store call.
#[must_use]
pub const fn class_of_commit_error(error: &CommitError) -> StorageClass {
    match error {
        CommitError::OutcomeUnknown | CommitError::DurabilityUnconfirmed => StorageClass::Transport,
        CommitError::LeaseExpired => StorageClass::Timeout,
        CommitError::LeaseAlreadyHeld
        | CommitError::FencedOwner
        | CommitError::ConcurrentModification => StorageClass::Precondition,
        _ => StorageClass::Other,
    }
}

thread_local! {
    /// The events this thread said while [`capture`] runs, instead of sending them.
    static CAPTURE: RefCell<Option<Vec<Value>>> = const { RefCell::new(None) };
}

/// Runs `body` and returns the events it said on this thread, which are not sent to the process's
/// event sink meanwhile. For the tests of a destination crate, which cannot read the sink of
/// another binary; it costs a destination one thread-local read for each event.
pub fn capture<T>(body: impl FnOnce() -> T) -> (T, Vec<Value>) {
    let before = CAPTURE.with(|capture| capture.replace(Some(Vec::new())));
    let result = body();
    let events = CAPTURE
        .with(|capture| capture.replace(before))
        .unwrap_or_default();
    (result, events)
}

fn say(event: &Value) {
    let captured = CAPTURE.with(|capture| match capture.borrow_mut().as_mut() {
        Some(events) => {
            events.push(event.clone());
            true
        }
        None => false,
    });
    if !captured {
        crate::commit::emit_process_event_line(&event.to_string());
    }
}

/// The WARNING event of an error that `component` swallowed at `step`, with the class of the
/// answer that failed.
#[must_use]
pub fn cleanup_event(component: &'static str, step: &'static str, class: StorageClass) -> Value {
    json!({
        "severity": "WARNING",
        "message": CLEANUP_EVENT,
        "component": component,
        "step": step,
        "reason": class.as_str(),
    })
}

/// The WARNING event of a call of `component` at `step` that failed with `class` and is tried
/// again. `attempt` is the attempt that failed, from 1; `max_attempts` is the most the call makes,
/// the first included.
#[must_use]
pub fn retry_event(
    component: &'static str,
    step: &'static str,
    class: StorageClass,
    (attempt, max_attempts): (u32, u32),
) -> Value {
    json!({
        "severity": "WARNING",
        "message": RETRY_EVENT,
        "component": component,
        "step": step,
        "reason": class.as_str(),
        "attempt": attempt,
        "max_attempts": max_attempts,
    })
}

/// The ERROR event of a run that `component` stopped at `step` for the closed `reason` class.
#[must_use]
pub fn failed_event(component: &'static str, step: &'static str, reason: &'static str) -> Value {
    json!({
        "severity": "ERROR",
        "message": FAILED_EVENT,
        "component": component,
        "step": step,
        "reason": reason,
    })
}

/// Says that `component` swallowed an error at `step` and went on. A component or step that is not
/// a safe token says nothing, so no text can leave by this door.
pub fn cleanup_failed(component: &'static str, step: &'static str, class: StorageClass) {
    if is_safe_token(component) && is_safe_token(step) {
        say(&cleanup_event(component, step, class));
    }
}

/// Says that `component` stopped the run at `step`, and why, as one of the closed classes of the
/// destination (a literal of its code). A value that is not a safe token says nothing.
pub fn failed(component: &'static str, step: &'static str, reason: &'static str) {
    if is_safe_token(component) && is_safe_token(step) && is_safe_token(reason) {
        say(&failed_event(component, step, reason));
    }
}

/// Says that the call of `component` at `step` failed with `class` and is tried again.
pub fn retry(
    component: &'static str,
    step: &'static str,
    class: StorageClass,
    attempts: (u32, u32),
) {
    if is_safe_token(component) && is_safe_token(step) {
        say(&retry_event(component, step, class, attempts));
    }
}

#[cfg(test)]
#[path = "../tests/unit/object_failure.rs"]
mod tests;
