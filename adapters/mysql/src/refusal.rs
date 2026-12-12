//! Why a run was refused or lost, as a registered diagnostic.
//!
//! A failed run keeps one closed outcome code (`execution_failed` or `commit_failed`), which names
//! no cause. The cause is noted here, on the thread that runs the destination, and the command
//! that started the run prints it beside the outcome: `Failure: mysql step=<reason>
//! code=RNL-MYSQL-DESTINATION-DATABASE-FAILED`. The step is the closed reason label; nothing noted
//! holds a table, a column, a value or a server message.
use runnel_core::sources::failure::note_code;

/// The component that stopped, as the failure line names it.
const COMPONENT: &str = "mysql";

/// The registered diagnostic of an internal reason, or `None` for a reason the core already
/// reports under its own code (an unknown commit outcome, an empty overwrite that was refused on
/// request).
pub(crate) fn diagnostic(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "commit_outcome_unknown" | "empty_overwrite_rejected" => return None,
        "table_not_owned" => "RNL-MYSQL-DESTINATION-TABLE-NOT-OWNED",
        "schema_type_conflict" => "RNL-MYSQL-DESTINATION-TYPE-CONFLICT",
        "key_policy_conflict" => "RNL-MYSQL-DESTINATION-KEY-CONFLICT",
        "table_name_conflict" => "RNL-MYSQL-DESTINATION-TABLE-NAME-CONFLICT",
        "table_name_invalid" => "RNL-MYSQL-DESTINATION-TABLE-NAME-INVALID",
        "cursor_type_invalid" => "RNL-MYSQL-DESTINATION-CURSOR-INVALID",
        "write_mode_unsupported" => "RNL-SYNC-DESTINATION-INCOMPATIBLE",
        "value_refused" => "RNL-MYSQL-DESTINATION-VALUE-REFUSED",
        "control_table_not_owned" | "pointer_invalid" | "run_receipt_invalid" => {
            "RNL-MYSQL-DESTINATION-CONTROL-STATE-INVALID"
        }
        _ => "RNL-MYSQL-DESTINATION-DATABASE-FAILED",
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
