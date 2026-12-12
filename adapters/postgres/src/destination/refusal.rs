//! Why a run was refused or lost, as a registered diagnostic.
//!
//! A failed run keeps one closed outcome code (`execution_failed` or `commit_failed`), which names
//! no cause. The cause is noted here, on the thread that runs the destination, and the command
//! that started the run prints it beside the outcome: `Failure: postgres step=<reason>
//! code=RNL-POSTGRES-DESTINATION-DATABASE-FAILED`. The step is the closed reason label; nothing noted holds
//! a table, a column, a value or a server message.
use runnel_core::sources::failure::note_code;

/// The component that stopped, as the failure line names it.
const COMPONENT: &str = "postgres";

/// The registered diagnostic of an internal reason, or `None` for a reason the core already
/// reports under its own code (cancellation, a lost lease, an unknown commit outcome, an empty
/// overwrite that was refused on request).
pub(crate) fn diagnostic(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "cancelled"
        | "lease_expired"
        | "lease_lost"
        | "append_identity_mismatch"
        | "commit_outcome_unknown"
        | "empty_overwrite_rejected" => return None,
        "table_not_owned" => "RNL-POSTGRES-DESTINATION-TABLE-NOT-OWNED",
        "schema_type_conflict" => "RNL-POSTGRES-DESTINATION-TYPE-CONFLICT",
        "schema_column_unfillable" => "RNL-POSTGRES-DESTINATION-COLUMN-UNFILLABLE",
        "deduplication_key_conflict" => "RNL-POSTGRES-DESTINATION-KEY-CONFLICT",
        "table_name_conflict" => "RNL-POSTGRES-DESTINATION-TABLE-NAME-CONFLICT",
        "table_name_invalid" => "RNL-POSTGRES-DESTINATION-TABLE-NAME-INVALID",
        "cursor_type_invalid" => "RNL-POSTGRES-DESTINATION-CURSOR-INVALID",
        "write_mode_unsupported" => "RNL-SYNC-DESTINATION-INCOMPATIBLE",
        "record_not_an_object"
        | "json_invalid"
        | "nul_in_text"
        | "not_text"
        | "not_an_integer"
        | "not_a_number"
        | "not_a_boolean"
        | "not_a_string"
        | "not_a_date"
        | "not_a_timestamp"
        | "not_a_local_timestamp"
        | "not_a_time" => "RNL-POSTGRES-DESTINATION-VALUE-REFUSED",
        "pointer_invalid"
        | "pointer_missing"
        | "pointer_conflict"
        | "pointer_read_failed"
        | "pointer_write_failed"
        | "run_identity_invalid"
        | "run_identity_conflict"
        | "run_identity_write_failed"
        | "run_receipt_invalid"
        | "cursor_state_invalid"
        | "source_schema_observation_invalid"
        | "destination_identity_invalid"
        | "destination_invalid" => "RNL-POSTGRES-DESTINATION-CONTROL-STATE-INVALID",
        _ => "RNL-POSTGRES-DESTINATION-DATABASE-FAILED",
    })
}

/// Note the reason of a refusal, unless the core reports it under its own code. The first failure
/// a run notes is the one kept.
pub(crate) fn note(reason: &'static str) {
    if let Some(code) = diagnostic(reason) {
        note_code(COMPONENT, reason, code);
    }
}

/// Note a refusal of the record that the mapping rules already describe with a registered code of
/// their own, such as a missing primary key, and pass the error on.
pub(crate) fn note_mapping(
    step: &'static str,
    error: runnel_core::mapping::MappingError,
) -> runnel_core::execution::ExecutionError {
    note_code(COMPONENT, step, error.code());
    runnel_core::execution::ExecutionError::Mapping(error)
}
