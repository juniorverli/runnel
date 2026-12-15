use super::*;
use crate::DuckDbControlStore;
use runnel_core::commit::CommitError;
use runnel_core::sources::failure::take_failure;

/// Text an engine message, a table or a path could carry, and a log must never hold.
const CANARIES: [&str; 4] = [
    "canary_table",
    "/home/canary/warehouse.duckdb",
    "Catalog Error",
    "password=hunter2",
];

fn assert_no_canary(text: &str) {
    for canary in CANARIES {
        assert!(!text.contains(canary), "{canary} leaked into {text}");
    }
}

/// A database whose writer connection is poisoned: a statement of the run can no longer take it.
/// This is the failing sink: the publication of the staged rows stops at `database_lock_failed`.
#[test]
fn a_run_whose_database_cannot_be_used_notes_its_step_and_no_engine_text() {
    let _ = take_failure();
    let control = DuckDbControlStore::in_memory().unwrap();
    let mut sink = control.record_sink(std::iter::empty()).unwrap();
    let shared = control.connection();
    let poisoner = std::thread::spawn(move || {
        let _guard = shared.lock().unwrap();
        panic!("Catalog Error: table canary_table in /home/canary/warehouse.duckdb");
    });
    assert!(poisoner.join().is_err());

    let code = sink
        .resume_staging("run-1", "identity")
        .err()
        .expect("the poisoned connection refuses the statement");
    assert_eq!(code, "database_lock_failed");

    note(&code);
    let noted = take_failure().expect("the failure was noted");
    assert_eq!(noted.component, "duckdb");
    assert_eq!(noted.step, "database_lock_failed");
    assert_eq!(noted.code, "RNL-DUCKDB-DESTINATION-DATABASE-FAILED");
    assert_eq!(noted.reason, None);
    assert_no_canary(&noted.to_string());
}

#[test]
fn the_first_note_of_a_run_wins() {
    let _ = take_failure();
    note("pointer_conflict");
    note("database_read_failed");
    note_failure(&RunFailure::Execution("destination_invalid"));
    let noted = take_failure().expect("a note");
    assert_eq!(noted.step, "pointer_conflict");
    assert_eq!(noted.code, "RNL-DUCKDB-DESTINATION-CONTROL-STATE-INVALID");
}

#[test]
fn a_failure_that_left_without_a_step_is_noted_by_its_outcome_code() {
    let _ = take_failure();
    note_failure(&RunFailure::Execution("destination_invalid"));
    let noted = take_failure().expect("a note");
    assert_eq!(noted.step, "destination_invalid");
    assert_eq!(noted.code, "RNL-DUCKDB-DESTINATION-INVALID");

    note_failure(&RunFailure::Commit(CommitError::StoreFailure));
    assert_eq!(take_failure().expect("a note").step, "commit");
}

#[test]
fn a_code_the_core_reports_under_its_own_notes_nothing() {
    let _ = take_failure();
    for code in [
        "cancelled",
        "lease_expired",
        "lease_lost",
        "empty_overwrite_rejected",
        "deduplication_limit_exceeded",
    ] {
        note(code);
    }
    assert_eq!(take_failure(), None);
}

#[test]
fn every_step_is_closed_and_text_folds_into_other() {
    for step in STEPS {
        assert_eq!(step_of(step), *step);
    }
    for text in CANARIES {
        assert_eq!(step_of(text), "other");
    }
    let _ = take_failure();
    note("Catalog Error: table canary_table does not exist");
    assert_eq!(take_failure(), None);
}
