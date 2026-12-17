//! Where a run stopped, as a closed step and a closed reason class.
//!
//! A failed run keeps one closed outcome code (`destination_write_failed` or `secret_unavailable`),
//! which names neither the step nor the cause. The step and the class of the service's answer are
//! noted here, on the thread that runs the destination, and the command that started the run
//! prints them beside the outcome: `component: pubsub`, `step`, and `reason`. Nothing noted holds
//! a project, a topic, a token, a message or the service's text.
use runnel_core::execution::ExecutionError;
use runnel_core::sources::failure::{answer_reason, note_reason, port_error_reason};

/// The component that stopped, as the failed run's event names it.
pub(crate) const COMPONENT: &str = "pubsub";

/// The steps a failed run names, each a closed label.
pub(crate) const STEPS: [&str; 3] = [
    // The token the document names could not be read.
    "secret_resolve",
    // No token could be obtained from the environment's credentials.
    "credential_obtain",
    // A batch was not sent, was refused, or was not confirmed message by message.
    "batch_publish",
];

/// Notes that the run stopped at `step` for the closed class `reason`. The first failure a run
/// notes is the one kept.
pub(crate) fn note(step: &'static str, reason: &'static str) {
    debug_assert!(STEPS.contains(&step), "a step outside the closed list");
    note_reason(COMPONENT, step, reason);
}

/// Notes the failure of the call itself: the port returned `error` and no answer. A cancellation
/// is not noted; the run reports it under its own code.
pub(crate) fn note_port_error(step: &'static str, error: &ExecutionError) {
    if let Some(reason) = port_error_reason(error) {
        note(step, reason);
    }
}

/// Notes a service answer that is not a success, by the class of its status.
pub(crate) fn note_answer(step: &'static str, status: u16) {
    note(step, answer_reason(status));
}
