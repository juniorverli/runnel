use super::*;
use runnel_core::sources::failure::{is_safe_token, take_failure};
use std::collections::BTreeSet;

#[test]
fn every_step_is_a_closed_label_and_none_repeats() {
    let mut seen = BTreeSet::new();
    for step in step::ALL {
        assert!(is_safe_token(step), "{step}");
        assert!(seen.insert(step), "{step} is listed twice");
    }
}

#[test]
fn a_refusal_notes_its_component_step_and_code() {
    let _ = take_failure();
    let failure = refused("local", step::CONFIG, "RNL-DESTINATION-CONFIG-INVALID");
    assert_eq!(failure.safe_code(), "RNL-DESTINATION-CONFIG-INVALID");
    let noted = take_failure().expect("noted");
    assert_eq!(noted.component, "local");
    assert_eq!(noted.step, "config");
    assert_eq!(noted.code, "RNL-DESTINATION-CONFIG-INVALID");
}

#[test]
fn the_first_note_of_a_run_wins() {
    let _ = take_failure();
    let _ = refused("local", step::CLIENT_DATA, "first");
    let _ = refused("local", step::RUN, "second");
    let noted = take_failure().expect("noted");
    assert_eq!(noted.step, "client_data");
    assert_eq!(noted.code, "first");
}

#[test]
fn a_failure_passed_on_keeps_its_code_and_notes_the_step() {
    let _ = take_failure();
    let passed = noted("s3", step::RUN)(RunFailure::Execution("commit_failed"));
    assert_eq!(passed.safe_code(), "commit_failed");
    let noted_failure = take_failure().expect("noted");
    assert_eq!((noted_failure.component, noted_failure.step), ("s3", "run"));
    assert_eq!(noted_failure.code, "commit_failed");
}

#[test]
fn a_commit_error_becomes_the_runs_failure_and_notes_the_step() {
    let _ = take_failure();
    let failure = noted_commit("local", step::LEASE_POLICY)(CommitError::StoreFailure);
    assert!(matches!(
        failure,
        RunFailure::Commit(CommitError::StoreFailure)
    ));
    let noted_failure = take_failure().expect("noted");
    assert_eq!(noted_failure.step, "lease_policy");
    assert_eq!(noted_failure.code, failure.safe_code());
}
