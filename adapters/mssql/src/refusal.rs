//! Why a run was refused or lost, as a registered diagnostic.
//!
//! A failed run keeps one closed outcome code (`execution_failed` or `commit_failed`), which names
//! no cause. The cause is noted here, on the thread that runs the destination, and the command
//! that started the run prints it beside the outcome: `Failure: mssql step=<reason>
//! code=RNL-MSSQL-DESTINATION-DATABASE-FAILED`. The step is the closed reason label; nothing noted
//! holds a table, a column, a value or a server message.
//!
//! When the fallback code is used, the failure also carries a closed class of the server's answer
//! as its `reason` (`connection`, `authorization`, `integrity`, ...; see
//! `runnel_core::sources::failure_class`), or `unknown` when none was seen. SQL Server sends an
//! error number rather than a SQLSTATE, so the class is read from a short table of its documented
//! numbers; the server's message is never looked at. Where a statement fails, [`saw_outcome`] and
//! [`saw`] keep the class until the failure is noted.
use runnel_core::sources::failure::{note_code, note_code_reason};
use runnel_core::sources::failure_class::{remember_database_class, take_database_class};

/// The component that stopped, as the failure line names it.
const COMPONENT: &str = "mssql";

/// The diagnostic of a refusal that no more specific code names.
const DATABASE_FAILED: &str = "RNL-MSSQL-DESTINATION-DATABASE-FAILED";

/// The registered diagnostic of an internal reason, or `None` for a reason the core already
/// reports under its own code (an unknown commit outcome, an empty overwrite that was refused on
/// request).
pub(crate) fn diagnostic(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "commit_outcome_unknown" | "empty_overwrite_rejected" => return None,
        "table_not_owned" => "RNL-MSSQL-DESTINATION-TABLE-NOT-OWNED",
        "schema_type_conflict" => "RNL-MSSQL-DESTINATION-TYPE-CONFLICT",
        "key_policy_conflict" => "RNL-MSSQL-DESTINATION-KEY-CONFLICT",
        "table_name_conflict" => "RNL-MSSQL-DESTINATION-TABLE-NAME-CONFLICT",
        "table_name_invalid" => "RNL-MSSQL-DESTINATION-TABLE-NAME-INVALID",
        "write_mode_unsupported" => "RNL-SYNC-DESTINATION-INCOMPATIBLE",
        "value_refused" => "RNL-MSSQL-DESTINATION-VALUE-REFUSED",
        "control_table_not_owned" | "pointer_invalid" | "run_receipt_invalid" => {
            "RNL-MSSQL-DESTINATION-CONTROL-STATE-INVALID"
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

/// Keeps the class of the error a call failed with, for the failure that is about to be noted: a
/// timeout is `timeout`, a driver error is the class of [`class_of`], a success keeps nothing.
pub(crate) fn saw_outcome<T, W>(result: &Result<Result<T, tiberius::error::Error>, W>) {
    match result {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => remember_database_class(class_of(error)),
        Err(_) => remember_database_class("timeout"),
    }
}

/// Keeps the class of any error a connection step failed with: a driver error as [`class_of`]
/// reads it, an I/O error as `connection`, anything else as `unknown`.
pub(crate) fn saw(error: &(dyn std::error::Error + 'static)) {
    let class = if let Some(error) = error.downcast_ref::<tiberius::error::Error>() {
        class_of(error)
    } else if error.is::<std::io::Error>() {
        "connection"
    } else {
        "unknown"
    };
    remember_database_class(class);
}

/// Keeps `class`, a word of [`runnel_core::sources::failure_class::DATABASE_CLASSES`], for the
/// failure that is about to be noted.
pub(crate) fn saw_class(class: &str) {
    remember_database_class(class);
}

/// The closed class of a driver error. A server error is read from the error number: the numbers
/// SQL Server documents for a login or permission refusal, a constraint violation, a deadlock or
/// lock timeout, a value that does not fit, a statement that does not parse or name an object, and
/// a full log or file; any other number is `other`.
pub(crate) fn class_of(error: &tiberius::error::Error) -> &'static str {
    use tiberius::error::Error;
    match error {
        Error::Io { .. } | Error::Tls(_) => "connection",
        Error::Server(token) => class_of_number(token.code()),
        _ => "other",
    }
}

/// The class of a SQL Server error number; see [`class_of`].
pub(crate) fn class_of_number(number: u32) -> &'static str {
    match number {
        18456 | 229 | 262 => "authorization",
        2601 | 2627 | 547 | 515 => "integrity",
        1205 | 1222 => "transaction",
        8152 | 8115 | 245 => "data",
        102 | 207 | 208 | 2812 => "statement",
        1105 | 9002 | 701 => "resource",
        4060 | 40613 => "connection",
        _ => "other",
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
