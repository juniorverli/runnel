use super::*;
use runnel_core::sources::failure::take_failure;
use runnel_core::sources::failure_class::{DATABASE_CLASSES, take_database_class};

/// Text a server message, a login or a host could carry, and a log must never hold.
const CANARIES: [&str; 3] = ["canary_login", "hunter2", "Connection refused"];

fn assert_no_canary(text: &str) {
    for canary in CANARIES {
        assert!(!text.contains(canary), "{canary} leaked into {text}");
    }
}

/// The sink that fails: nothing listens on the port, so the connection is refused with an I/O
/// error that holds no server number.
#[test]
fn a_refused_connection_notes_its_step_and_the_connection_class_and_no_driver_text() {
    let _ = take_failure();
    let _ = take_database_class();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let error = runtime
        .block_on(tokio::net::TcpStream::connect(("127.0.0.1", 1)))
        .err()
        .expect("nothing listens on port 1");

    saw(&error);
    note("database_failed");

    let noted = take_failure().expect("the failure was noted");
    assert_eq!(noted.component, "mssql");
    assert_eq!(noted.step, "database_failed");
    assert_eq!(noted.code, "RNL-MSSQL-DESTINATION-DATABASE-FAILED");
    assert_eq!(noted.reason, Some("connection"));
    assert_no_canary(&noted.to_string());
}

#[test]
fn a_driver_error_without_a_number_has_a_closed_class() {
    let tls = tiberius::error::Error::Tls("canary_login hunter2".to_owned());
    assert_eq!(class_of(&tls), "connection");
    let protocol = tiberius::error::Error::Protocol("hunter2".into());
    assert_eq!(class_of(&protocol), "other");
    for error in [&tls, &protocol] {
        assert!(DATABASE_CLASSES.contains(&class_of(error)));
    }
}

#[test]
fn the_documented_numbers_map_to_closed_classes_and_any_other_is_other() {
    for (number, class) in [
        (18456, "authorization"),
        (229, "authorization"),
        (2627, "integrity"),
        (547, "integrity"),
        (1205, "transaction"),
        (1222, "transaction"),
        (8152, "data"),
        (102, "statement"),
        (208, "statement"),
        (9002, "resource"),
        (4060, "connection"),
        (50000, "other"),
        (0, "other"),
    ] {
        assert_eq!(class_of_number(number), class, "{number}");
        assert!(DATABASE_CLASSES.contains(&class_of_number(number)));
    }
}

#[test]
fn a_timeout_names_its_class_and_it_is_used_once() {
    let _ = take_failure();
    saw_outcome::<(), ()>(&Err(()));
    note("database_failed");
    assert_eq!(take_failure().expect("a note").reason, Some("timeout"));

    note("database_failed");
    assert_eq!(take_failure().expect("a note").reason, Some("unknown"));
}

#[test]
fn only_the_fallback_code_carries_a_class() {
    let _ = take_failure();
    saw_class("integrity");
    note("table_not_owned");
    let noted = take_failure().expect("a note");
    assert_eq!(noted.code, "RNL-MSSQL-DESTINATION-TABLE-NOT-OWNED");
    assert_eq!(noted.reason, None);
    assert_eq!(take_database_class(), None);
}
