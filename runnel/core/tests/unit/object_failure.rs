use super::*;
use std::io::ErrorKind;

#[test]
fn every_class_label_is_a_safe_token() {
    for class in StorageClass::ALL {
        assert!(is_safe_token(class.as_str()), "{}", class.as_str());
    }
}

#[test]
fn a_status_maps_to_one_closed_class() {
    for (status, class) in [
        (401, StorageClass::Unauthenticated),
        (403, StorageClass::Forbidden),
        (404, StorageClass::NotFound),
        (408, StorageClass::Timeout),
        (409, StorageClass::Precondition),
        (412, StorageClass::Precondition),
        (429, StorageClass::RateLimited),
        (500, StorageClass::Server),
        (503, StorageClass::Server),
        (400, StorageClass::Other),
        (302, StorageClass::Other),
    ] {
        assert_eq!(class_of_status(status), class, "{status}");
    }
}

#[test]
fn a_file_system_kind_maps_to_one_closed_class() {
    assert_eq!(class_of_io(ErrorKind::NotFound), StorageClass::NotFound);
    assert_eq!(
        class_of_io(ErrorKind::PermissionDenied),
        StorageClass::Forbidden
    );
    assert_eq!(
        class_of_io(ErrorKind::AlreadyExists),
        StorageClass::Precondition
    );
    assert_eq!(class_of_io(ErrorKind::TimedOut), StorageClass::Timeout);
    assert_eq!(class_of_io(ErrorKind::Other), StorageClass::Other);
}

#[test]
fn a_commit_error_maps_to_one_closed_class() {
    assert_eq!(
        class_of_commit_error(&CommitError::OutcomeUnknown),
        StorageClass::Transport
    );
    assert_eq!(
        class_of_commit_error(&CommitError::LeaseExpired),
        StorageClass::Timeout
    );
    assert_eq!(
        class_of_commit_error(&CommitError::ConcurrentModification),
        StorageClass::Precondition
    );
    assert_eq!(
        class_of_commit_error(&CommitError::StoreFailure),
        StorageClass::Other
    );
}

#[test]
fn a_cleanup_failure_is_one_warning_with_the_step_and_the_class() {
    let ((), events) =
        capture(|| cleanup_failed("local", "marker_remove", StorageClass::Forbidden));
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], CLEANUP_EVENT);
    assert_eq!(event["component"], "local");
    assert_eq!(event["step"], "marker_remove");
    assert_eq!(event["reason"], "forbidden");
    assert_eq!(event.as_object().map(serde_json::Map::len), Some(5));
}

#[test]
fn a_retry_is_one_warning_with_the_attempt_counts() {
    let ((), events) = capture(|| {
        retry(
            "catalog",
            "catalog_request",
            StorageClass::Unauthenticated,
            (1, 2),
        )
    });
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event["message"], RETRY_EVENT);
    assert_eq!(event["reason"], "unauthenticated");
    assert_eq!(event["attempt"], 1);
    assert_eq!(event["max_attempts"], 2);
}

#[test]
fn a_step_that_is_not_a_safe_token_says_nothing() {
    let ((), events) = capture(|| {
        cleanup_failed("local", "a path/with text", StorageClass::Other);
        cleanup_failed("", "step", StorageClass::Other);
        retry("local", "step with spaces", StorageClass::Other, (1, 2));
    });
    assert!(events.is_empty(), "{events:?}");
}

#[test]
fn capture_nests_and_restores_the_outer_capture() {
    let (inner, outer) = capture(|| {
        cleanup_failed("local", "outer_step", StorageClass::Other);
        let ((), inner) = capture(|| cleanup_failed("local", "inner_step", StorageClass::Other));
        inner
    });
    assert_eq!(inner.len(), 1);
    assert_eq!(inner[0]["step"], "inner_step");
    assert_eq!(outer.len(), 1);
    assert_eq!(outer[0]["step"], "outer_step");
}

#[test]
fn a_failed_step_is_one_error_with_the_step_and_a_closed_reason() {
    let ((), events) = capture(|| failed("catalog", "catalog_open", "credential"));
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], FAILED_EVENT);
    assert_eq!(event["component"], "catalog");
    assert_eq!(event["step"], "catalog_open");
    assert_eq!(event["reason"], "credential");
    let ((), none) = capture(|| failed("catalog", "catalog_open", "a reason with text"));
    assert!(none.is_empty(), "{none:?}");
}
