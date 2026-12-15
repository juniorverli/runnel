//! The closed label of a refusal: the `refusal.code` of a tool call's span, counter and event.
//!
//! A call a guard refuses ends with the code of its refusal; the label is that code when this server
//! lists it, and `other` for anything else, so no path or text can become a label.
use super::{Called, EFFECTS_DISABLED, RUNNEL_UNAVAILABLE, refused};
use crate::audit;
use crate::companion;
use crate::confine::{ARGUMENT_INVALID, Refusal};
use crate::guard;

/// The value of `refusal.code` for a call that no guard refused.
pub(super) const NOT_REFUSED: &str = "none";
/// The value of `refusal.code` for a refusal whose code is not one of [`REFUSAL_CODES`].
pub(super) const REFUSED_OTHER: &str = "other";
/// The value of `refusal.code` for a call to a name no tool has.
pub(super) const UNKNOWN_TOOL: &str = "unknown_tool";

/// Every code a refusal of this server carries: the closed set of the `refusal.code` label of a
/// tool call. A code outside it is counted as `other`, so the label never grows with a new code
/// until it is listed here (the `refusal_codes_are_listed` test names each constant).
pub(super) const REFUSAL_CODES: [&str; 17] = [
    crate::confine::PATH_OUTSIDE,
    ARGUMENT_INVALID,
    crate::confine::SOURCE_TYPE_REFUSED,
    crate::confine::DESTINATION_TYPE_REFUSED,
    guard::NOT_ALLOWED,
    guard::CONFIRM_REQUIRED,
    guard::DESTRUCTIVE_LIMIT,
    guard::DOCUMENT_CHANGED,
    guard::AUDIT_LOG_EXPOSED,
    audit::AUDIT_LOG_FAILED,
    EFFECTS_DISABLED,
    RUNNEL_UNAVAILABLE,
    companion::UNAVAILABLE,
    companion::ENDPOINT_REFUSED,
    companion::AUDIO_REFUSED,
    "RNL-PIPELINE-WRITE-REFUSED",
    runnel_runtime::exit::COMMAND_NOT_COMPILED,
];

/// The closed label of a refusal code: the listed constant that equals it, or `other`.
pub(super) fn refusal_label(code: &str) -> &'static str {
    REFUSAL_CODES
        .iter()
        .copied()
        .find(|listed| *listed == code)
        .unwrap_or(REFUSED_OTHER)
}

/// A call's reply or end, and the closed refusal label when a guard refused it.
pub(super) type Dispatched = (Called, &'static str);

pub(super) fn refuse(refusal: Refusal) -> Dispatched {
    let label = refusal_label(refusal.code);
    (Called::Reply(refused(refusal)), label)
}
