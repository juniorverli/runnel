use super::*;
use runnel_core::sources::failure::take_failure;
use runnel_core::sources::failure_class::{DATABASE_CLASSES, take_database_class};

/// Text a server message, a key or a table could carry, and a log must never hold.
const CANARIES: [&str; 3] = ["Duplicate entry", "canary_table", "hunter2"];

fn assert_no_canary(text: &str) {
    for canary in CANARIES {
        assert!(!text.contains(canary), "{canary} leaked into {text}");
    }
}

fn server_error(state: &str) -> mysql_async::Error {
    mysql_async::Error::Server(mysql_async::ServerError {
        code: 1062,
        message: "Duplicate entry 'hunter2' for key 'canary_table.PRIMARY'".to_owned(),
        state: state.to_owned(),
    })
}

/// The sink that fails: the server refuses a statement with a unique-key violation and a message
/// that names a key and a table. The destination keeps the SQLSTATE class and nothing else.
#[test]
fn a_refused_statement_notes_its_step_and_the_class_of_its_sqlstate_and_no_server_text() {
    let _ = take_failure();
    let _ = take_database_class();
    saw(&server_error("23000"));
    note("database_commit_failed");

    let noted = take_failure().expect("the failure was noted");
    assert_eq!(noted.component, "mysql");
    assert_eq!(noted.step, "database_commit_failed");
    assert_eq!(noted.code, "RNL-MYSQL-DESTINATION-DATABASE-FAILED");
    assert_eq!(noted.reason, Some("integrity"));
    assert_no_canary(&noted.to_string());
    assert_no_canary(noted.reason.unwrap());
}

#[test]
fn every_server_class_is_closed() {
    for state in [
        "08S01",
        "28000",
        "23000",
        "40001",
        "42S02",
        "HY000",
        "",
        "free text",
    ] {
        assert!(
            DATABASE_CLASSES.contains(&class_of(&server_error(state))),
            "{state}"
        );
    }
    assert_eq!(class_of(&server_error("40001")), "transaction");
    assert_eq!(class_of(&server_error("42S02")), "statement");
}

#[test]
fn a_timeout_names_its_class_and_it_is_used_once() {
    let _ = take_failure();
    saw_class("timeout");
    note("database_failed");
    assert_eq!(take_failure().expect("a note").reason, Some("timeout"));

    note("database_failed");
    assert_eq!(take_failure().expect("a note").reason, Some("unknown"));
}

#[test]
fn only_the_fallback_code_carries_a_class() {
    let _ = take_failure();
    saw(&server_error("23000"));
    note("table_not_owned");
    let noted = take_failure().expect("a note");
    assert_eq!(noted.code, "RNL-MYSQL-DESTINATION-TABLE-NOT-OWNED");
    assert_eq!(noted.reason, None);
    assert_eq!(take_database_class(), None);
}

fn server_error_code(code: u16, state: &str) -> mysql_async::Error {
    mysql_async::Error::Server(mysql_async::ServerError {
        code,
        message: "Deadlock found when trying to get lock on 'canary_table'".to_owned(),
        state: state.to_owned(),
    })
}

/// Only the two answers that ask the client to try again are contention. A duplicate key, a
/// missing table and a lost connection are not: the first two are the answer, and the outcome of
/// a statement that lost its connection is not known.
#[test]
fn a_deadlock_and_a_lock_wait_are_contention_and_nothing_else_is() {
    use runnel_core::destinations::signals::Reason;
    assert_eq!(
        contention(&server_error_code(1213, "40001")),
        Some(Reason::Precondition)
    );
    assert_eq!(
        contention(&server_error_code(1205, "HY000")),
        Some(Reason::Timeout)
    );
    for code in [1062, 1146, 1050, 1040, 1045, 1064, 1214] {
        assert_eq!(
            contention(&server_error_code(code, "HY000")),
            None,
            "{code}"
        );
    }
    let lost = mysql_async::Error::Io(mysql_async::IoError::Io(std::io::Error::from(
        std::io::ErrorKind::ConnectionReset,
    )));
    assert_eq!(contention(&lost), None);
}
