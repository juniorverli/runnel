//! What an object-store or file destination says about an error it swallows on purpose, about a
//! call it repeats and about the step it stopped a run at, in the terms of the store's answer.
//!
//! The events themselves, their counters and the closed set of reasons are those of
//! [`crate::destinations::signals`]: `runnel_destination_cleanup_failed` and
//! `runnel_destination_retry` are defined there once, and this module only says them with a
//! [`StorageClass`] (the nine classes of a store's answer, a subset of
//! [`signals::Reason`](crate::destinations::signals::Reason)). It also classifies a status, a
//! file-system error and a commit error as a [`StorageClass`], and holds the one event that is
//! its own: `runnel_step_failed` ([`failed`]).
//!
//! A run that fails inside such a destination notes its step with
//! [`crate::sources::failure::note_code`], so the terminal event names the component and the step.
//! A run that fails in a step whose cause is worth its own line says it once more, as an ERROR
//! event ([`failed`]) with the same closed fields, so the cause class is a field of the log and not
//! a sentence.
//!
//! Everything that leaves here is closed: `component` and `step` are literals of the destination's
//! code, the class is one of the labels of [`StorageClass`] (for [`failed`], one of the closed
//! classes the destination lists), and the counts are numbers. No path, URL, table name, token or
//! error text crosses this module: the functions take no string that is not a `&'static str`
//! literal of the caller, so a destination cannot put one on an event by mistake.

use serde_json::{Value, json};

use crate::commit::CommitError;
use crate::destinations::signals::{self, Reason};
use crate::file_download::StorageClass;
use crate::sources::failure::is_safe_token;

/// The event of a call a destination tries again after it failed (WARNING). Defined once, in
/// [`crate::destinations::signals`].
pub use crate::destinations::signals::RETRY_EVENT;
/// The event of an error a destination swallowed on purpose (WARNING): the run went on without it.
/// Defined once, in [`crate::destinations::signals`].
pub use crate::destinations::signals::SWALLOWED_EVENT as CLEANUP_EVENT;
pub use crate::destinations::signals::capture;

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

/// Says that `component` swallowed an error at `step` and went on, and counts it. The class is one
/// of the labels of [`Reason`]. A component or step that is not a safe token says nothing, so no
/// text can leave by this door.
pub fn cleanup_failed(component: &'static str, step: &'static str, class: StorageClass) {
    signals::swallowed(component, step, Reason::from(class));
}

/// Says that `component` stopped the run at `step`, and why, as one of the closed classes of the
/// destination (a literal of its code). A value that is not a safe token says nothing.
pub fn failed(component: &'static str, step: &'static str, reason: &'static str) {
    if is_safe_token(component) && is_safe_token(step) && is_safe_token(reason) {
        signals::say(&failed_event(component, step, reason));
    }
}

/// Says that the call of `component` at `step` failed with `class` and is tried again, and counts
/// it.
pub fn retry(
    component: &'static str,
    step: &'static str,
    class: StorageClass,
    attempts: (u32, u32),
) {
    signals::retry(component, step, Reason::from(class), attempts);
}

#[cfg(test)]
#[path = "../tests/unit/object_failure.rs"]
mod tests;
