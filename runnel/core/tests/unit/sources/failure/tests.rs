use super::*;

#[test]
fn the_first_note_of_a_run_wins_and_a_take_clears_it() {
    let _ = take_failure();
    note_failure("files", "object_read", &ExecutionError::Sink);
    note_failure("derived", "sql", &ExecutionError::Budget);
    let noted = take_failure().expect("a note");
    assert_eq!(
        noted,
        StepFailure {
            component: "files",
            step: "object_read",
            code: "RNL-EXECUTION-SINK".to_owned(),
        }
    );
    assert_eq!(
        noted.to_string(),
        "Failure: files step=object_read code=RNL-EXECUTION-SINK"
    );
    assert_eq!(take_failure(), None);
}

#[test]
fn a_step_body_notes_the_step_it_failed_in() {
    let _ = take_failure();
    let result: Result<(), ExecutionError> = with_step("runnel-view", "origin_open", |step| {
        step.set("origin_schema");
        Err(ExecutionError::SourceOriginMismatch)
    });
    assert!(result.is_err());
    let noted = take_failure().expect("a note");
    assert_eq!(noted.step, "origin_schema");
    assert_eq!(noted.code, "RNL-EXECUTION-SOURCE-ORIGIN-MISMATCH");
    // A body that succeeds notes nothing.
    assert!(with_step("runnel-view", "origin_open", |_| Ok(())).is_ok());
    assert_eq!(take_failure(), None);
}

#[test]
fn a_code_never_carries_a_value() {
    let http = ExecutionError::RequestWindowSplitNoProgress(Some("a provider message".to_owned()));
    assert_eq!(
        failure_code(&http),
        "RNL-EXECUTION-REQUEST-WINDOW-SPLIT-NO-PROGRESS"
    );
    let budget = ExecutionError::HttpResponseBudget { status: 413 };
    assert_eq!(failure_code(&budget), "RNL-RUN-BUDGET");
    assert_eq!(
        failure_code(&ExecutionError::SourceObjectIntegrity),
        "RNL-EXECUTION-SOURCE-OBJECT-INTEGRITY"
    );
}

#[test]
fn commit_failure_and_safe_token_never_carry_values() {
    let _ = take_failure();
    note_commit_failure(
        "commit",
        "prepare",
        &crate::commit::CommitError::AppendIdentityMismatch,
    );
    let noted = take_failure().expect("a commit note");
    assert_eq!(noted.component, "commit");
    assert_eq!(noted.step, "prepare");
    assert_eq!(noted.code, "RNL-COMMIT-APPEND-IDENTITY-MISMATCH");
    assert!(is_safe_token(&noted.code));
    assert!(!is_safe_token("has space"));
    assert!(!is_safe_token("https://example.com"));
    assert!(!is_safe_token(""));
}
