//! Why a run was refused or lost, as a registered diagnostic, and what the destination did when
//! its own cleanup failed.
//!
//! A failed run keeps one closed outcome code (`execution_failed` or `commit_failed`), which names
//! no cause. The cause is noted here, on the thread that runs the destination, and the command
//! that started the run prints it beside the outcome: `Failure: clickhouse step=<code>
//! code=RNL-CLICKHOUSE-DESTINATION-DATABASE-FAILED`. The step is one of the closed codes of this
//! adapter ([`STEPS`]); nothing noted holds a statement, a table, a value or a server message.
//!
//! The claim of a run is released after the run. A release that fails cannot fail the run, but it
//! is logged: the `runnel_destination_cleanup_failed` warning names the step and a closed reason
//! class ([`cleanup_reason_of`]).

use runnel_core::commit::RunFailure;
use runnel_core::sources::failure::{note_code, note_commit_failure};
use runnel_core::sources::failure_class::{cleanup_failed_event, warn_cleanup_failed};

/// The component that stopped, as the failure line names it.
const COMPONENT: &str = "clickhouse";

/// The step a failure that no listed code names is noted under.
const OTHER: &str = "other";

/// Every closed code an `Execution` failure of this adapter carries, which is also the step the
/// failure is noted under. A code that is not listed is noted as `other`.
pub const STEPS: &[&str] = &[
    "invalid_url",
    "secret_resolution_failed",
    "http_transport_failed",
    "clickhouse_http_error",
    "clickhouse_response_invalid",
    "json_serialize_failed",
    "destination_invalid",
    "control_state_invalid",
    "lease_held",
    "lease_lost",
    "staging_incomplete",
    "append_layout_mismatch",
    "append_in_flight",
    "append_publication_incomplete",
    "empty_overwrite_rejected",
    "source_execution_failed",
    OTHER,
];

/// The step `code` is noted under: the code itself when it is one of [`STEPS`], `other` otherwise.
#[must_use]
pub fn step_of(code: &str) -> &'static str {
    STEPS
        .iter()
        .copied()
        .find(|step| *step == code)
        .unwrap_or(OTHER)
}

/// The registered diagnostic of a step, or `None` for a step the core or the source already
/// reports under its own code (an empty overwrite refused on request, a source that failed, a
/// quality check) or that no listed code names.
#[must_use]
pub fn diagnostic(step: &str) -> Option<&'static str> {
    Some(match step {
        "empty_overwrite_rejected" | "source_execution_failed" | OTHER => return None,
        "destination_invalid" | "invalid_url" => "RNL-CLICKHOUSE-DESTINATION-INVALID",
        "control_state_invalid" | "lease_held" | "lease_lost" => {
            "RNL-CLICKHOUSE-DESTINATION-CONTROL-STATE-INVALID"
        }
        _ => "RNL-CLICKHOUSE-DESTINATION-DATABASE-FAILED",
    })
}

/// Notes why a run failed, unless a component already noted its own step: the first note of a
/// run is the one kept. A success notes nothing.
pub fn note_failure(failure: &RunFailure) {
    match failure {
        RunFailure::Execution(code) => {
            let step = step_of(code);
            if let Some(code) = diagnostic(step) {
                note_code(COMPONENT, step, code);
            }
        }
        RunFailure::Commit(error) => note_commit_failure(COMPONENT, "commit", error),
        _ => {}
    }
}

/// The closed reason class of the code a swallowed release failed with.
#[must_use]
pub fn cleanup_reason_of(code: &str) -> &'static str {
    match code {
        "http_transport_failed" => "transport",
        "clickhouse_http_error" => "refused",
        "clickhouse_response_invalid" | "json_serialize_failed" => "invalid_response",
        "lease_lost" => "claim_lost",
        _ => "other",
    }
}

/// The warning for a claim that could not be released, as the event the process logs.
#[must_use]
pub fn release_failed_event(code: &str, run_id: &str, pipeline_id: &str) -> serde_json::Value {
    cleanup_failed_event(
        COMPONENT,
        "release_lease",
        cleanup_reason_of(code),
        run_id,
        pipeline_id,
    )
}

/// Logs the warning for a claim that could not be released. The run's own outcome is unchanged.
pub fn warn_release_failed(code: &str, run_id: &str, pipeline_id: &str) {
    warn_cleanup_failed(
        COMPONENT,
        "release_lease",
        cleanup_reason_of(code),
        run_id,
        pipeline_id,
    );
}
