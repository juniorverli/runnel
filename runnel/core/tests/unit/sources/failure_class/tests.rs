use super::*;
use crate::sources::failure::{note_code_reason, take_failure};

#[test]
fn every_class_comes_from_the_closed_list() {
    for state in [
        "08006", "28000", "23505", "22001", "25P02", "2D000", "40001", "53200", "54000", "57014",
        "42601", "0A000", "26000", "34000", "3D000", "3F000", "XX000", "58030", "F0000", "HV000",
        "P0001", "00000", "02000",
    ] {
        let class = database_class(state);
        assert!(DATABASE_CLASSES.contains(&class), "{state} gave {class}");
    }
    assert_eq!(database_class("08006"), "connection");
    assert_eq!(database_class("28P01"), "authorization");
    assert_eq!(database_class("23505"), "integrity");
    assert_eq!(database_class("40001"), "transaction");
    assert_eq!(database_class("57014"), "operator");
    assert_eq!(database_class("42P01"), "statement");
    assert_eq!(database_class("P0001"), "other");
}

#[test]
fn a_text_that_is_not_a_sqlstate_is_unknown() {
    for text in [
        "",
        "08",
        "0800600",
        "08 06",
        "ÿ8006",
        "08\n06",
        "table orders missing",
    ] {
        assert_eq!(database_class(text), "unknown", "{text:?}");
    }
}

#[test]
fn a_remembered_class_is_taken_once_and_an_unlisted_one_is_other() {
    let _ = take_database_class();
    assert_eq!(take_database_class(), None);
    remember_database_class("timeout");
    assert_eq!(take_database_class(), Some("timeout"));
    assert_eq!(take_database_class(), None);
    remember_database_class("password=hunter2");
    assert_eq!(take_database_class(), Some("other"));
}

#[test]
fn a_noted_class_reaches_the_failure_as_its_reason() {
    let _ = take_failure();
    note_code_reason(
        "postgres",
        "database_write_failed",
        "RNL-POSTGRES-DESTINATION-DATABASE-FAILED",
        "integrity",
    );
    let noted = take_failure().expect("a note");
    assert_eq!(noted.component, "postgres");
    assert_eq!(noted.step, "database_write_failed");
    assert_eq!(noted.reason, Some("integrity"));
    assert_eq!(noted.file_key, None);
}
