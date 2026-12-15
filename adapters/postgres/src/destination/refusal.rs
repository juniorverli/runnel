//! Why a run was refused or lost, as a registered diagnostic.
//!
//! A failed run keeps one closed outcome code (`execution_failed` or `commit_failed`), which names
//! no cause. The cause is noted here, on the thread that runs the destination, and the command
//! that started the run prints it beside the outcome: `Failure: postgres step=<reason>
//! code=RNL-POSTGRES-DESTINATION-DATABASE-FAILED`. The step is the closed reason label; nothing noted holds
//! a table, a column, a value or a server message.
//!
//! When the fallback code is used, the failure also carries the class of the server's answer as its
//! `reason`: the first two characters of the SQLSTATE folded into a closed word (`connection`,
//! `authorization`, `integrity`, ...; see `runnel_core::sources::failure_class`), or `unknown` when
//! the server sent none. Where a statement fails, [`saw`] keeps the class until the failure is
//! noted. No server text is kept.
use runnel_core::sources::failure::{note_code, note_code_reason};
use runnel_core::sources::failure_class::{
    database_class, remember_database_class, take_database_class,
};

/// The component that stopped, as the failure line names it.
const COMPONENT: &str = "postgres";

/// The diagnostic of a refusal that no more specific code names.
const DATABASE_FAILED: &str = "RNL-POSTGRES-DESTINATION-DATABASE-FAILED";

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
        _ => DATABASE_FAILED,
    })
}

/// Note the reason of a refusal, unless the core reports it under its own code. The first failure
/// a run notes is the one kept.
pub(crate) fn note(reason: &'static str) {
    // The class belongs to this failure: it is taken whether or not it is used, so it never
    // outlives the failure it was seen with.
    let class = take_database_class();
    match diagnostic(reason) {
        Some(DATABASE_FAILED) => note_code_reason(
            COMPONENT,
            reason,
            DATABASE_FAILED,
            class.unwrap_or("unknown"),
        ),
        Some(code) => note_code(COMPONENT, reason, code),
        None => {}
    }
}

/// Keeps the class of the answer `error` carries, for the failure that is about to be noted, and
/// returns `step`, the closed reason of that failure. Only the first two characters of the
/// SQLSTATE are read; the server's message is never looked at.
pub(crate) fn saw(error: &(dyn std::error::Error + 'static), step: &'static str) -> &'static str {
    remember_database_class(class_of(error));
    step
}

/// Keeps the class `connection` for the failure that is about to be noted: the connection went
/// away with a statement in flight.
pub(crate) fn saw_connection_lost() {
    remember_database_class("connection");
}

/// The reason of a lost or refused connection: the class is `connection`.
pub(crate) fn connection_failed() -> &'static str {
    saw_connection_lost();
    "database_connection_failed"
}

/// The closed class of a driver error: the class of its SQLSTATE, `connection` for a closed
/// connection, `unknown` for anything else.
fn class_of(error: &(dyn std::error::Error + 'static)) -> &'static str {
    match error.downcast_ref::<postgres::Error>() {
        Some(error) => match error.code() {
            Some(state) => database_class(state.code()),
            None if error.is_closed() => "connection",
            None => "unknown",
        },
        None => "unknown",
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

#[cfg(test)]
#[path = "../../tests/unit/destination/refusal_tests.rs"]
mod tests;
