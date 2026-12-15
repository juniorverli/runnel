//! Why a run was refused or lost, as a registered diagnostic.
//!
//! A failed run keeps one closed outcome code (`execution_failed` or `commit_failed`), which names
//! no cause. The cause is noted here, on the thread that runs the destination, and the command
//! that started the run prints it beside the outcome: `Failure: duckdb step=<code>
//! code=RNL-DUCKDB-DESTINATION-DATABASE-FAILED`. The step is one of the closed codes of this
//! adapter ([`STEPS`]); nothing noted holds a statement, a table, a path, a value or an engine
//! message.
//!
//! The adapter swallows no error after its work: a rollback, the release of a run for retry and
//! the end record of a failed run all return their error, and the first failure of a run is the
//! one noted.

use runnel_core::commit::RunFailure;
use runnel_core::sources::failure::{note_code, note_commit_failure};

/// The component that stopped, as the failure line names it.
const COMPONENT: &str = "duckdb";

/// The step a code that no listed step names is noted under.
const OTHER: &str = "other";

/// Every closed code a failure of this adapter carries, which is also the step the failure is
/// noted under. A code that is not listed is noted as `other`.
pub(crate) const STEPS: &[&str] = &[
    "database_read_failed",
    "database_write_failed",
    "database_schema_failed",
    "database_lock_failed",
    "database_commit_failed",
    "database_transaction_failed",
    "database_staging_stale",
    "storage_failed",
    "record_context_missing",
    "pointer_invalid",
    "pointer_conflict",
    "pointer_read_failed",
    "pointer_write_failed",
    "run_identity_invalid",
    "run_identity_conflict",
    "run_identity_write_failed",
    "run_receipt_invalid",
    "cursor_state_invalid",
    "cursor_state_write_failed",
    "cursor_state_clear_failed",
    "source_schema_observation_invalid",
    "control_state_invalid",
    "staging_invalid",
    "destination_invalid",
    "destination_identity_invalid",
    "write_mode_unsupported",
    "cursor_type_invalid",
    "cursor_value_invalid",
    "primary_key_invalid",
    "primary_key_schema_mismatch",
    "schema_invalid",
    "schema_type_conflict",
    "table_name_conflict",
    "table_layout_outdated",
    "deduplication_key_conflict",
    "deduplication_limit_exceeded",
    "metadata_invalid",
    "value_invalid",
    "lease_policy_invalid",
    "checkpoint_unsupported",
    "checkpoint_lease_expired",
    "repair_cursor_column_unsupported",
    "repair_bound_unrepresentable",
    "lease_expired",
    "lease_lost",
    "cancelled",
    "empty_overwrite_rejected",
    OTHER,
];

/// The step `code` is noted under: the code itself when it is one of [`STEPS`], `other` otherwise.
pub(crate) fn step_of(code: &str) -> &'static str {
    STEPS
        .iter()
        .copied()
        .find(|step| *step == code)
        .unwrap_or(OTHER)
}

/// The registered diagnostic of a step, or `None` for a step the core already reports under its
/// own code (a cancellation, a lost or expired lease, an empty overwrite that was refused on
/// request, a deduplication limit) or that no listed code names.
pub(crate) fn diagnostic(step: &str) -> Option<&'static str> {
    Some(match step {
        "cancelled"
        | "lease_expired"
        | "lease_lost"
        | "checkpoint_lease_expired"
        | "empty_overwrite_rejected"
        | "deduplication_limit_exceeded"
        | OTHER => return None,
        "destination_invalid"
        | "destination_identity_invalid"
        | "write_mode_unsupported"
        | "cursor_type_invalid"
        | "cursor_value_invalid"
        | "primary_key_invalid"
        | "primary_key_schema_mismatch"
        | "schema_invalid"
        | "schema_type_conflict"
        | "table_name_conflict"
        | "table_layout_outdated"
        | "deduplication_key_conflict"
        | "metadata_invalid"
        | "value_invalid"
        | "lease_policy_invalid"
        | "checkpoint_unsupported"
        | "repair_cursor_column_unsupported"
        | "repair_bound_unrepresentable" => "RNL-DUCKDB-DESTINATION-INVALID",
        "pointer_invalid"
        | "pointer_conflict"
        | "pointer_read_failed"
        | "pointer_write_failed"
        | "run_identity_invalid"
        | "run_identity_conflict"
        | "run_identity_write_failed"
        | "run_receipt_invalid"
        | "cursor_state_invalid"
        | "cursor_state_write_failed"
        | "cursor_state_clear_failed"
        | "source_schema_observation_invalid"
        | "control_state_invalid"
        | "staging_invalid"
        | "database_staging_stale" => "RNL-DUCKDB-DESTINATION-CONTROL-STATE-INVALID",
        _ => "RNL-DUCKDB-DESTINATION-DATABASE-FAILED",
    })
}

/// Notes the failure `code` of the destination under its step, unless the run already noted a
/// failure: the first note of a run is the one kept.
pub(crate) fn note(code: &str) {
    let step = step_of(code);
    if let Some(code) = diagnostic(step) {
        note_code(COMPONENT, step, code);
    }
}

/// Notes why a run failed, unless a component already noted its own step. A success notes
/// nothing.
pub(crate) fn note_failure(failure: &RunFailure) {
    match failure {
        RunFailure::Execution(code) => note(code),
        RunFailure::Commit(error) => note_commit_failure(COMPONENT, "commit", error),
        _ => {}
    }
}

#[cfg(test)]
#[path = "../tests/unit/refusal/tests.rs"]
mod tests;
