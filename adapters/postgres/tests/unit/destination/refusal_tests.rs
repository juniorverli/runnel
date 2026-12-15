use super::*;
use runnel_core::sources::failure::take_failure;
use runnel_core::sources::failure_class::DATABASE_CLASSES;

/// Text a driver error, a role or a statement could carry, and a log must never hold.
const CANARIES: [&str; 4] = ["canary_user", "hunter2", "canary_db", "connection refused"];

fn assert_no_canary(text: &str) {
    for canary in CANARIES {
        assert!(!text.contains(canary), "{canary} leaked into {text}");
    }
}

/// The sink that fails: nothing listens on the port, so the driver refuses the connection with an
/// error that holds no SQLSTATE.
#[test]
fn a_refused_connection_notes_its_step_and_a_closed_class_and_no_driver_text() {
    let _ = take_failure();
    let error = postgres::Client::connect(
        "host=127.0.0.1 port=1 user=canary_user password=hunter2 dbname=canary_db connect_timeout=2",
        postgres::NoTls,
    )
    .err()
    .expect("nothing listens on port 1");

    let step = saw(&error, "database_connection_failed");
    assert_eq!(step, "database_connection_failed");
    note(step);

    let noted = take_failure().expect("the failure was noted");
    assert_eq!(noted.component, "postgres");
    assert_eq!(noted.step, "database_connection_failed");
    assert_eq!(noted.code, "RNL-POSTGRES-DESTINATION-DATABASE-FAILED");
    // The driver sent no SQLSTATE, so the class is the closed `unknown`.
    assert_eq!(noted.reason, Some("unknown"));
    assert_no_canary(&noted.to_string());
    assert_no_canary(noted.reason.unwrap());
}

#[test]
fn a_remembered_class_becomes_the_reason_of_the_fallback_and_is_used_once() {
    let _ = take_failure();
    remember_database_class("integrity");
    note("database_write_failed");
    let noted = take_failure().expect("a note");
    assert_eq!(noted.reason, Some("integrity"));

    // The class does not outlive the failure it was seen with.
    note("database_write_failed");
    assert_eq!(take_failure().expect("a note").reason, Some("unknown"));
}

#[test]
fn a_lost_connection_names_the_connection_class() {
    let _ = take_failure();
    assert_eq!(connection_failed(), "database_connection_failed");
    note("database_connection_failed");
    assert_eq!(take_failure().expect("a note").reason, Some("connection"));
}

#[test]
fn only_the_fallback_code_carries_a_class() {
    let _ = take_failure();
    remember_database_class("statement");
    note("table_not_owned");
    let noted = take_failure().expect("a note");
    assert_eq!(noted.code, "RNL-POSTGRES-DESTINATION-TABLE-NOT-OWNED");
    assert_eq!(noted.reason, None);
    // The class was taken with the failure; nothing is left for the next one.
    assert_eq!(
        runnel_core::sources::failure_class::take_database_class(),
        None
    );
}

#[test]
fn an_error_that_is_not_a_driver_error_has_the_unknown_class() {
    let io = std::io::Error::other("password=hunter2");
    assert_eq!(class_of(&io), "unknown");
    assert!(DATABASE_CLASSES.contains(&class_of(&io)));
}
