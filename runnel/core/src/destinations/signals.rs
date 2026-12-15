//! What a table destination says when a run stops inside it, when one of its calls is tried again,
//! and when a clean-up that the run goes on from fails.
//!
//! A failed run keeps one closed outcome code, which names no step. A destination notes the step
//! it stopped at with [`with_run_step`], the way a source family does (see
//! [`crate::sources::failure`]), so the terminal event says `component` and `step` instead of
//! `unrecorded`. A call a destination repeats is said once for each repeat ([`retry`]), and an
//! error the destination swallows on purpose, because the run goes on without the answer (the
//! stamp of a failed run, the drop of a staging table), is said once ([`swallowed`]).
//!
//! Every value that leaves here is closed: `component` and `step` are literals of the
//! destination's code, `reason` is one of [`Reason`], and the counts are numbers. No statement,
//! table name, path, token or error text of a service crosses this module, so a destination cannot
//! put one on an event or a metric label by mistake: the types do not take it.

use std::cell::{Cell, RefCell};

use serde_json::{Value, json};

use crate::commit::{CommitError, RunFailure};
use crate::execution::CommittedExecutionError;
use crate::file_download::StorageClass;
use crate::sources::failure::{is_safe_token, note_code};

/// The event of a destination call that is tried again (WARNING).
pub const RETRY_EVENT: &str = "runnel_destination_retry";
/// The event of an error a destination swallowed on purpose (WARNING).
pub const SWALLOWED_EVENT: &str = "runnel_destination_cleanup_failed";

/// The class of the answer that failed a call, was swallowed or stopped a step. This is the one
/// closed set every destination, store client and catalog client names a `reason` from: the nine
/// labels of [`StorageClass`] (so a file landing and a destination say the same word for the same
/// answer) and six that only a destination step can have. A destination maps what it saw to one of
/// these, and the error text stays behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// 401, or a credential the client could not obtain or the service refused.
    Unauthenticated,
    /// 403: the credential lacks a grant.
    Forbidden,
    /// 404: the thing asked for does not exist.
    NotFound,
    /// 409 or 412, or the control row or the pointer belongs to another writer.
    Precondition,
    /// 429, or the service said to slow down.
    RateLimited,
    /// 5xx.
    Server,
    /// The call ran out of time, or the answer came too late (408, a deadline).
    Timeout,
    /// The connection, a read or a write failed, or the answer is not known.
    Transport,
    /// The service refused the request itself (a statement that failed, a plan it will not run).
    Rejected,
    /// The run was stopped.
    Cancelled,
    /// The control store failed and has no finer class.
    Storage,
    /// The service answered but did not confirm every message of the request.
    Unconfirmed,
    /// The answer could not be read.
    ResponseInvalid,
    /// The credential could not be obtained.
    SecretUnavailable,
    /// None of the above.
    Other,
}

impl From<StorageClass> for Reason {
    fn from(class: StorageClass) -> Self {
        match class {
            StorageClass::Unauthenticated => Self::Unauthenticated,
            StorageClass::Forbidden => Self::Forbidden,
            StorageClass::NotFound => Self::NotFound,
            StorageClass::Precondition => Self::Precondition,
            StorageClass::RateLimited => Self::RateLimited,
            StorageClass::Server => Self::Server,
            StorageClass::Timeout => Self::Timeout,
            StorageClass::Transport => Self::Transport,
            StorageClass::Other => Self::Other,
        }
    }
}

impl Reason {
    /// Every class, for a test that checks each is a safe token and for the check of a label that
    /// arrives as text.
    pub const ALL: [Reason; 15] = [
        Self::Unauthenticated,
        Self::Forbidden,
        Self::NotFound,
        Self::Precondition,
        Self::RateLimited,
        Self::Server,
        Self::Timeout,
        Self::Transport,
        Self::Rejected,
        Self::Cancelled,
        Self::Storage,
        Self::Unconfirmed,
        Self::ResponseInvalid,
        Self::SecretUnavailable,
        Self::Other,
    ];

    /// The label of the class, as an event field and a metric label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unauthenticated => "unauthenticated",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::Precondition => "precondition",
            Self::RateLimited => "rate_limited",
            Self::Server => "server",
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::Rejected => "rejected",
            Self::Cancelled => "cancelled",
            Self::Storage => "storage",
            Self::Unconfirmed => "unconfirmed",
            Self::ResponseInvalid => "response_invalid",
            Self::SecretUnavailable => "secret_unavailable",
            Self::Other => "other",
        }
    }

    /// The class named by `label`, or `None` for any text that is not one of [`Reason::ALL`].
    #[must_use]
    pub fn of_label(label: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|reason| reason.as_str() == label)
    }

    /// The class of an HTTP status that is not a success.
    #[must_use]
    pub const fn of_status(status: u16) -> Self {
        match status {
            401 => Self::Unauthenticated,
            403 => Self::Forbidden,
            404 => Self::NotFound,
            408 => Self::Timeout,
            409 | 412 => Self::Precondition,
            429 => Self::RateLimited,
            500..=599 => Self::Server,
            _ => Self::Other,
        }
    }

    /// The class of a commit-protocol error.
    #[must_use]
    pub fn of_commit_error(error: &CommitError) -> Self {
        match error {
            CommitError::Cancelled => Self::Cancelled,
            CommitError::LeaseExpired => Self::Timeout,
            CommitError::LeaseAlreadyHeld
            | CommitError::FencedOwner
            | CommitError::ConcurrentModification => Self::Precondition,
            CommitError::StoreFailure | CommitError::DurabilityUnconfirmed => Self::Storage,
            CommitError::OutcomeUnknown => Self::Transport,
            _ => Self::Other,
        }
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

/// Sends `event` to the process's event sink, or to the [`capture`] of this thread. The one door
/// every destination event leaves by.
pub(crate) fn say(event: &Value) {
    let sent = CAPTURE.with(|capture| match capture.borrow_mut().as_mut() {
        Some(events) => {
            events.push(event.clone());
            true
        }
        None => false,
    });
    if !sent {
        crate::commit::emit_process_event_line(&event.to_string());
    }
}

/// The WARNING event of a call that failed with `reason` and is tried again. `attempt` is the
/// attempt that failed, from 1; `max_attempts` is the most the call makes, the first included.
#[must_use]
pub fn retry_event(
    component: &'static str,
    step: &'static str,
    reason: Reason,
    (attempt, max_attempts): (u32, u32),
) -> Value {
    json!({
        "severity": "WARNING",
        "message": RETRY_EVENT,
        "component": component,
        "step": step,
        "reason": reason.as_str(),
        "attempt": attempt,
        "max_attempts": max_attempts,
    })
}

/// The WARNING event of an error that `component` swallowed at `step`: the run went on without it.
#[must_use]
pub fn swallowed_event(component: &'static str, step: &'static str, reason: Reason) -> Value {
    json!({
        "severity": "WARNING",
        "message": SWALLOWED_EVENT,
        "component": component,
        "step": step,
        "reason": reason.as_str(),
    })
}

/// Says that the call of `component` at `step` failed with `reason` and is tried again, and counts
/// it in `runnel.destination.retries`.
/// A component or a step that is not a safe token says and counts nothing, so no text can leave by
/// this door.
pub fn retry(component: &'static str, step: &'static str, reason: Reason, attempts: (u32, u32)) {
    if !(is_safe_token(component) && is_safe_token(step)) {
        return;
    }
    #[cfg(feature = "otel")]
    crate::telemetry::destination_retry(component, step, reason.as_str());
    say(&retry_event(component, step, reason, attempts));
}

/// Says that `component` swallowed an error at `step` and went on, and counts it in
/// `runnel.destination.swallowed`.
/// A component or a step that is not a safe token says and counts nothing.
pub fn swallowed(component: &'static str, step: &'static str, reason: Reason) {
    if !(is_safe_token(component) && is_safe_token(step)) {
        return;
    }
    #[cfg(feature = "otel")]
    crate::telemetry::destination_swallowed(component, step, reason.as_str());
    say(&swallowed_event(component, step, reason));
}

/// Says the error of `result`, a commit-protocol call whose answer the destination ignores because
/// the run goes on (or has already failed) without it, with the class of the error.
pub fn swallowed_commit<T>(
    component: &'static str,
    step: &'static str,
    result: Result<T, CommitError>,
) {
    if let Err(error) = result {
        swallowed(component, step, Reason::of_commit_error(&error));
    }
}

thread_local! {
    /// The step the run on this thread is in, set by [`set_step`] and read by [`with_run_step`].
    static STEP: Cell<&'static str> = const { Cell::new("") };
}

/// Says that the run on this thread is now in `step`, a closed label of the destination's code.
/// A failure that [`with_run_step`] sees afterwards is noted at this step.
pub fn set_step(step: &'static str) {
    STEP.with(|current| current.set(step));
}

/// The step the run on this thread is in, for the note of a failure the destination catches itself.
#[must_use]
pub fn current_step() -> &'static str {
    STEP.with(Cell::get)
}

/// Runs `body`, the run of a destination, which calls [`set_step`] as it goes (`first` until it
/// does), and notes `component`, the step it stopped at and the failure's closed code when the
/// run fails. The first note of a run wins: a step the core already noted (the sink's write, the
/// commit) is not replaced.
pub fn with_run_step<T>(
    component: &'static str,
    first: &'static str,
    body: impl FnOnce() -> Result<T, RunFailure>,
) -> Result<T, RunFailure> {
    let before = STEP.with(|current| current.replace(first));
    let result = body();
    let step = STEP.with(|current| current.replace(before));
    if let Err(failure) = &result {
        note_code(component, step, failure.safe_code());
    }
    result
}

/// Notes that `component` stopped at `step` with the closed code of a committed execution's
/// `error`. A destination's publication closure calls it before it returns the error, so its own
/// step is the one the terminal event names, not the core's generic `commit`.
pub fn note_committed_failure(
    component: &'static str,
    step: &'static str,
    error: &CommittedExecutionError,
) {
    note_code(component, step, crate::commit::safe_execution_error(error));
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/signals.rs"]
mod tests;
