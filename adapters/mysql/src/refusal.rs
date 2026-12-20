//! Why a run was refused or lost, as a registered diagnostic.
//!
//! A failed run keeps one closed outcome code (`execution_failed` or `commit_failed`), which names
//! no cause. The cause is noted here, on the thread that runs the destination, and the command
//! that started the run prints it beside the outcome: `Failure: mysql step=<reason>
//! code=RNL-MYSQL-DESTINATION-DATABASE-FAILED`. The step is the closed reason label; nothing noted
//! holds a table, a column, a value or a server message.
//!
//! When the fallback code is used, the failure also carries the class of the server's answer as its
//! `reason`: the first two characters of the SQLSTATE folded into a closed word (`connection`,
//! `authorization`, `integrity`, ...; see `runnel_core::sources::failure_class`), or `unknown` when
//! the server sent none. Where a statement fails, [`saw`] keeps the class until the failure is
//! noted. No server text is kept.
use runnel_core::destinations::signals::Reason;
use runnel_core::sources::failure::{note_code, note_code_reason};
use runnel_core::sources::failure_class::{
    database_class, remember_database_class, take_database_class,
};

/// The component that stopped, as the failure line names it.
const COMPONENT: &str = "mysql";

/// The diagnostic of a refusal that no more specific code names.
const DATABASE_FAILED: &str = "RNL-MYSQL-DESTINATION-DATABASE-FAILED";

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

/// Keeps the class of the answer `error` carries, for the failure that is about to be noted. Only
/// the first two characters of the SQLSTATE are read; the server's message is never looked at.
pub(crate) fn saw(error: &mysql_async::Error) {
    remember_database_class(class_of(error));
}

/// Keeps `class`, a word of [`runnel_core::sources::failure_class::DATABASE_CLASSES`], for the
/// failure that is about to be noted: a timeout has no answer to read it from.
pub(crate) fn saw_class(class: &str) {
    remember_database_class(class);
}

/// The closed class of a driver error: the class of the server's SQLSTATE, `connection` for a
/// lost connection, `other` for any other driver error.
fn class_of(error: &mysql_async::Error) -> &'static str {
    match error {
        mysql_async::Error::Server(server) => database_class(&server.state),
        mysql_async::Error::Io(_) => "connection",
        _ => "other",
    }
}

/// The answer of a server that asks the client to send the statement again: a deadlock (1213; the
/// server rolled the statement back and says to try again), or a lock wait that ran out (1205).
/// `None` for every other answer, a lost connection included: the outcome of a statement that
/// lost its connection is not known, so it is never sent again here.
pub(crate) fn contention(error: &mysql_async::Error) -> Option<Reason> {
    match error {
        mysql_async::Error::Server(server) => match server.code {
            1213 => Some(Reason::Precondition),
            1205 => Some(Reason::Timeout),
            _ => None,
        },
        _ => None,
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
#[path = "../tests/unit/refusal_tests.rs"]
mod tests;
