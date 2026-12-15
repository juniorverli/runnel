//! Where a run stopped, as a closed step and a closed reason class.
//!
//! A failed run keeps one closed outcome code (`destination_write_failed`), which names neither
//! the step nor the cause. The step and the class of the brokers' failure are noted here, on the
//! thread that runs the destination, and the command that started the run prints them beside the
//! outcome: `component: kafka`, `step`, and `reason`. Nothing noted holds a topic, a broker
//! address, a login, a message or a broker's text.
use runnel_core::sources::failure::note_reason;

/// The component that stopped, as the failed run's event names it.
pub(crate) const COMPONENT: &str = "kafka";

/// The steps a failed run names, each a closed label.
pub(crate) const STEPS: [&str; 4] = [
    // The password of the login could not be read.
    "secret_resolve",
    // The client could not connect to the brokers.
    "producer_connect",
    // The partitions of the topic could not be listed, or the topic is not there.
    "topic_partitions",
    // A batch was not acknowledged, or the time for the write was spent.
    "batch_send",
];

/// Notes that the run stopped at `step` for the closed class `reason`. The first failure a run
/// notes is the one kept.
pub(crate) fn note(step: &'static str, reason: &'static str) {
    debug_assert!(STEPS.contains(&step), "a step outside the closed list");
    note_reason(COMPONENT, step, reason);
}
