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
            reason: None,
            file_key: None,
            storage_class: None,
            worker_errors: 0,
            record: None,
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

fn landing(reason: &'static str, key: Option<&str>) -> ExecutionError {
    ExecutionError::FileLanding(crate::execution::FileLandingFault {
        code: "RNL-FILES-WRITE-FAILED",
        key: key.map(str::to_owned),
        reason,
    })
}

#[test]
fn a_landing_refusal_notes_its_reason_and_its_key_beside_the_step() {
    let _ = take_failure();
    note_failure(
        "sink",
        "file_land",
        &landing("sink_deadline", Some("c1/r1.opus")),
    );
    let noted = take_failure().expect("a note");
    assert_eq!(
        noted,
        StepFailure {
            component: "sink",
            step: "file_land",
            code: "RNL-FILES-WRITE-FAILED".to_owned(),
            reason: Some("sink_deadline"),
            file_key: Some("c1/r1.opus".to_owned()),
            storage_class: None,
            worker_errors: 0,
            record: None,
        }
    );
    // The line printed beside the outcome keeps its shape.
    assert_eq!(
        noted.to_string(),
        "Failure: sink step=file_land code=RNL-FILES-WRITE-FAILED"
    );
}

#[test]
fn a_landing_refusal_without_a_key_notes_only_its_reason() {
    let _ = take_failure();
    note_failure("sink", "file_land", &landing("sink_client", None));
    let noted = take_failure().expect("a note");
    assert_eq!(noted.reason, Some("sink_client"));
    assert_eq!(noted.file_key, None);
}

#[test]
fn a_key_that_is_not_short_printable_ascii_is_not_noted() {
    for key in [
        "".to_owned(),
        "c1/line\nbreak.opus".to_owned(),
        "c1/tab\there.opus".to_owned(),
        "c1/nul\0.opus".to_owned(),
        "c1/\u{7f}.opus".to_owned(),
        "c1/m\u{e9}mo.opus".to_owned(),
        format!("c1/{}", "a".repeat(FILE_KEY_MAX_BYTES - 2)),
    ] {
        let _ = take_failure();
        note_failure("sink", "file_land", &landing("sink_storage", Some(&key)));
        let noted = take_failure().expect("a note");
        assert_eq!(noted.file_key, None, "{key:?}");
        assert_eq!(noted.reason, Some("sink_storage"), "the reason is kept");
        assert!(!is_forwardable_file_key(&key), "{key:?}");
    }
}

#[test]
fn a_key_of_printable_ascii_up_to_the_limit_is_forwardable() {
    assert!(is_forwardable_file_key("c1/r1.opus"));
    assert!(is_forwardable_file_key("survey 7/memo (1).webm"));
    assert!(is_forwardable_file_key(&"a".repeat(FILE_KEY_MAX_BYTES)));
    assert!(!is_forwardable_file_key(
        &"a".repeat(FILE_KEY_MAX_BYTES + 1)
    ));
    assert!(!is_forwardable_file_key(""));
}

#[test]
fn a_reason_that_is_not_a_closed_token_is_not_noted() {
    let _ = take_failure();
    note_failure(
        "sink",
        "file_land",
        &landing("https://example.com/x?sig=1", Some("c1/r1.opus")),
    );
    let noted = take_failure().expect("a note");
    assert_eq!(noted.reason, None);
}

#[test]
fn a_failure_that_is_not_a_landing_refusal_notes_no_reason_and_no_key() {
    let _ = take_failure();
    note_failure("sink", "file_land", &ExecutionError::Sink);
    let noted = take_failure().expect("a note");
    assert_eq!((noted.reason, noted.file_key), (None, None));
    let _ = take_failure();
    note_code("commit", "prepare", "RNL-COMMIT-APPEND-IDENTITY-MISMATCH");
    let noted = take_failure().expect("a note");
    assert_eq!((noted.reason, noted.file_key), (None, None));
    assert_eq!(unrecorded(None).reason, None);
}

#[test]
fn the_landing_detail_joins_only_a_landing_refusal_and_a_take_clears_it() {
    let _ = take_failure();
    note_landing_workers(Some("rate_limited"), 2);
    note_failure(
        "sink",
        "file_land",
        &landing("sink_storage", Some("c1/r1.opus")),
    );
    let noted = take_failure().expect("a note");
    assert_eq!(noted.storage_class, Some("rate_limited"));
    assert_eq!(noted.worker_errors, 2);

    // Another failure never carries it, and the detail does not wait for a later one.
    note_landing_workers(Some("server"), 1);
    note_failure("files", "object_read", &ExecutionError::Sink);
    let noted = take_failure().expect("a note");
    assert_eq!((noted.storage_class, noted.worker_errors), (None, 0));

    note_landing_workers(Some("server"), 1);
    let _ = take_failure();
    note_failure(
        "sink",
        "file_land",
        &landing("sink_storage", Some("c1/r1.opus")),
    );
    let noted = take_failure().expect("a note");
    assert_eq!((noted.storage_class, noted.worker_errors), (None, 0));
}

#[test]
fn a_destination_step_notes_a_closed_reason_and_its_registered_code() {
    for (reason, code) in [
        ("rate_limited", "RNL-EXECUTION-SINK"),
        ("unconfirmed", "RNL-EXECUTION-SINK"),
        ("response_invalid", "RNL-EXECUTION-RESPONSE"),
        ("secret_unavailable", "RNL-EXECUTION-SECRET"),
    ] {
        let _ = take_failure();
        note_reason("kafka", "batch_send", reason);
        let noted = take_failure().expect("a note");
        assert_eq!(noted.component, "kafka");
        assert_eq!(noted.step, "batch_send");
        assert_eq!(noted.reason, Some(reason));
        assert_eq!(noted.code, code);
        assert_eq!(noted.file_key, None);
        assert_eq!(noted.worker_errors, 0);
    }
}

#[test]
fn a_reason_outside_the_closed_set_is_noted_as_other() {
    let _ = take_failure();
    note_reason("kafka", "batch_send", "broker-1.internal:9092 refused");
    let noted = take_failure().expect("a note");
    assert_eq!(noted.reason, Some("other"));
    assert!(!format!("{noted:?}").contains("broker-1"));
}

#[test]
fn the_first_destination_note_of_a_run_wins() {
    let _ = take_failure();
    note_reason("sheets", "tabs_read", "forbidden");
    note_reason("sheets", "rows_append", "server");
    let noted = take_failure().expect("a note");
    assert_eq!(noted.step, "tabs_read");
    assert_eq!(noted.reason, Some("forbidden"));
}

#[test]
fn an_answer_status_maps_to_one_closed_reason() {
    for (status, reason) in [
        (401, "unauthenticated"),
        (403, "forbidden"),
        (404, "not_found"),
        (408, "timeout"),
        (409, "precondition"),
        (412, "precondition"),
        (429, "rate_limited"),
        (500, "server"),
        (503, "server"),
        (400, "other"),
        (302, "other"),
    ] {
        assert_eq!(answer_reason(status), reason, "{status}");
        assert!(Reason::of_label(reason).is_some(), "{reason}");
    }
}

#[test]
fn a_port_error_maps_to_a_reason_and_a_cancellation_to_none() {
    assert_eq!(
        port_error_reason(&ExecutionError::Deadline),
        Some("timeout")
    );
    assert_eq!(port_error_reason(&ExecutionError::Http), Some("transport"));
    assert_eq!(port_error_reason(&ExecutionError::Cancelled), None);
}

#[test]
fn a_refused_record_adds_its_stream_field_and_ordinal_to_the_note() {
    let _ = take_failure();
    let error = ExecutionError::Mapping(crate::mapping::MappingError::new(
        "RNL-MAPPING-INCOMPATIBLE",
        3,
        41,
        "/items/0/id",
    ));
    // Nothing noted yet: nothing to add to.
    note_record("orders", &error);
    assert_eq!(take_failure(), None);
    note_failure("source", "extract", &error);
    note_record("orders", &error);
    let noted = take_failure().expect("a note");
    assert_eq!(noted.code, "RNL-MAPPING-INCOMPATIBLE");
    assert_eq!(
        noted.record,
        Some(RecordLocation {
            stream: "orders".to_owned(),
            field: "/items/0/id".to_owned(),
            ordinal: 41,
        })
    );
    assert_eq!(
        noted.to_string(),
        "Failure: source step=extract code=RNL-MAPPING-INCOMPATIBLE stream=orders field=/items/0/id record=41"
    );
}

#[test]
fn a_note_of_another_failure_keeps_no_record_location() {
    let _ = take_failure();
    let error = ExecutionError::Mapping(crate::mapping::MappingError::new(
        "RNL-MAPPING-REQUIRED",
        0,
        1,
        "/id",
    ));
    note_failure("source", "extract", &ExecutionError::Sink);
    note_record("orders", &error);
    assert_eq!(take_failure().expect("a note").record, None);
    // A stream name that is not printable ASCII is not forwarded.
    note_failure("sink", "finish", &error);
    note_record("or\u{e9}ders", &error);
    assert_eq!(take_failure().expect("a note").record, None);
}
