use super::*;
use runnel_core::sources::failure::{is_safe_token, take_failure};

#[test]
fn every_step_and_reason_class_is_a_closed_label() {
    for label in step::ALL.into_iter().chain(REASONS) {
        assert!(is_safe_token(label), "{label}");
    }
}

#[test]
fn each_sentence_of_the_publication_falls_in_one_class() {
    for (sentence, class) in [
        ("deadline_exceeded", "budget"),
        ("catalog credential invalid", "credential"),
        ("catalog credential unavailable", "credential"),
        ("catalog Transport", "catalog"),
        ("table Unauthorized", "catalog"),
        ("RNL-ICEBERG-PUBLICATION-CATALOG", "catalog"),
        ("pointer read StoreFailure", "storage"),
        ("view StoreFailure", "storage"),
        ("RNL-ICEBERG-PUBLICATION-STORAGE", "storage"),
        ("RNL-ICEBERG-PUBLICATION-STALE", "conflict"),
        ("RNL-ICEBERG-PUBLICATION-VIEW-MISMATCH", "conflict"),
        ("the table's schema changed during the run", "conflict"),
        ("RNL-ICEBERG-PUBLICATION-SCHEMA-CHANGE", "schema"),
        ("RNL-ICEBERG-PUBLICATION-INVALID", "config"),
        ("RNL-ICEBERG-PUBLICATION-LOCATION-BUCKET", "config"),
        ("destination unreadable", "config"),
        ("no object store was supplied for the publication", "setup"),
        ("no catalog was opened before the run", "setup"),
        ("no field IDs were loaded before the run", "setup"),
        ("a sentence that nothing here knows", "other"),
    ] {
        assert_eq!(reason_class(sentence), class, "{sentence}");
        assert!(REASONS.contains(&class));
    }
}

#[test]
fn a_sentence_with_text_never_reaches_the_event_whole() {
    let text = "catalog secret-catalog-host.example/secret-table";
    let ((), events) = runnel_core::object_failure::capture(|| say(step::PUBLISH, text));
    assert_eq!(events.len(), 1);
    let line = events[0].to_string();
    assert!(!line.contains("secret"), "{line}");
    assert_eq!(events[0]["reason"], "catalog");
    assert_eq!(events[0]["component"], "iceberg");
    assert_eq!(events[0]["step"], "publish");
}

#[test]
fn a_failure_notes_its_step_and_code_and_says_its_class() {
    let _ = take_failure();
    let ((), events) = runnel_core::object_failure::capture(|| {
        failed(
            step::CATALOG_OPEN,
            "catalog credential invalid",
            "iceberg_catalog",
        );
    });
    let noted = take_failure().expect("noted");
    assert_eq!((noted.component, noted.step), ("iceberg", "catalog_open"));
    assert_eq!(noted.code, "iceberg_catalog");
    assert_eq!(events[0]["reason"], "credential");
    assert_eq!(events[0]["severity"], "ERROR");
}

#[test]
fn the_pending_event_carries_the_step_and_the_class_and_not_the_sentence() {
    let event = crate::iceberg_publication::pending_event(
        "run-1",
        Some("example_records"),
        "catalog secret-catalog-host.example Transport",
    );
    assert_eq!(event["message"], "runnel_iceberg_publication_pending");
    assert_eq!(event["step"], "publish");
    assert_eq!(event["reason"], "catalog");
    assert!(
        !event.to_string().contains("secret-catalog-host"),
        "{event}"
    );
    let budget = crate::iceberg_publication::pending_event("run-1", None, "deadline_exceeded");
    assert_eq!(budget["reason"], "budget");
    assert!(budget["table"].is_null());
}
