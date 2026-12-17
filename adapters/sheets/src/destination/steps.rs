//! Where a run stopped, as a closed step and a closed reason class.
//!
//! A failed run keeps one closed outcome code (`destination_write_failed` and its siblings), which
//! names neither the step nor the cause. The step and the class of the service's answer are noted
//! here, on the thread that runs the destination, and the command that started the run prints
//! them beside the outcome: `component: sheets`, `step`, and `reason`. Nothing noted holds a
//! spreadsheet, a tab, a header, a cell, a token or the service's text.
use runnel_core::execution::ExecutionError;
use runnel_core::sources::failure::{answer_reason, note_code, note_reason, port_error_reason};

/// The component that stopped, as the failed run's event names it.
pub(crate) const COMPONENT: &str = "sheets";

/// The steps a failed run names, each a closed label.
pub(crate) const STEPS: [&str; 10] = [
    // The token the document names could not be read.
    "secret_resolve",
    // No token could be obtained from the environment's credentials.
    "credential_obtain",
    // The tabs of the spreadsheet could not be listed.
    "tabs_read",
    // The first row of an existing tab could not be read.
    "header_read",
    // An existing tab with no header could not be read to see whether it is empty.
    "tab_read",
    // The one request that replaces the tabs of an overwrite failed.
    "tab_replace",
    // The request that creates a tab, or gives an empty one its header and first rows, failed.
    "tab_create",
    // A request that appends rows failed.
    "rows_append",
    // Two selected streams resolve to one tab. Nothing was sent.
    "tab_collision",
    // An existing tab does not start with the expected header. Nothing was written to it.
    "layout_mismatch",
];

/// Notes that the run stopped at `step` for the closed class `reason`. The first failure a run
/// notes is the one kept.
pub(super) fn note(step: &'static str, reason: &'static str) {
    debug_assert!(STEPS.contains(&step), "a step outside the closed list");
    note_reason(COMPONENT, step, reason);
}

/// Notes the failure of the call itself: the port returned `error` and no answer. A cancellation
/// is not noted; the run reports it under its own code.
pub(super) fn note_port_error(step: &'static str, error: &ExecutionError) {
    if let Some(reason) = port_error_reason(error) {
        note(step, reason);
    }
}

/// Notes a service answer that is not a success, by the class of its status.
pub(super) fn note_answer(step: &'static str, status: u16) {
    note(step, answer_reason(status));
}

/// Notes a refusal that needs no answer from the service: the step and the registered code of the
/// rule the document broke, with no reason class.
pub(super) fn note_refusal(step: &'static str, error: &ExecutionError) {
    debug_assert!(STEPS.contains(&step), "a step outside the closed list");
    note_code(COMPONENT, step, error.code());
}
