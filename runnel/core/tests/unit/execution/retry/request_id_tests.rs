//! The provider's request ID in a failure (review decision D-05). A response header on an
//! allow-list (`x-request-id`, `cf-ray`, `x-amzn-requestid`) reaches the diagnostic as one bounded
//! string, so an operator can quote it to the provider. No other header, and no URL or body, does.
use super::status_table_tests::{Run, Step, drive, drive_with, fast, manifest, ok_step};
use super::*;

fn failure(status: u16, headers: &[(&'static str, &'static str)]) -> Step {
    Step::Reply {
        status,
        headers: headers.to_vec(),
        body: br#"{"message":"scripted"}"#.to_vec(),
    }
}

/// The `request_id` of the run's diagnostic as it is written to the run record.
fn request_id(run: &Run) -> Option<String> {
    serde_json::to_value(run.diagnostic())
        .unwrap()
        .get("request_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

#[test]
fn d05_the_first_usable_allow_listed_header_is_kept() {
    for (headers, expected) in [
        (vec![("x-request-id", "req-123")], "req-123"),
        (
            vec![("cf-ray", "8a1b2c3d4e5f6a7b-LHR")],
            "8a1b2c3d4e5f6a7b-LHR",
        ),
        (
            vec![("x-amzn-requestid", "7f3e2d1c-0000-4000-8000-123456789abc")],
            "7f3e2d1c-0000-4000-8000-123456789abc",
        ),
        // The allow-list is ordered: x-request-id, then cf-ray, then x-amzn-requestid.
        (vec![("cf-ray", "ray"), ("x-request-id", "req")], "req"),
        (vec![("x-amzn-requestid", "amzn"), ("cf-ray", "ray")], "ray"),
        // A value that is not usable is skipped, and the next header decides.
        (
            vec![("x-request-id", "two words"), ("cf-ray", "ray")],
            "ray",
        ),
        (vec![("x-request-id", ""), ("cf-ray", "ray")], "ray"),
    ] {
        // A failure at once (404), and a failure that ran out of retries (503).
        let run = drive(Some(fast()), vec![failure(404, &headers), ok_step()]);
        assert_eq!(request_id(&run).as_deref(), Some(expected), "{headers:?}");
        assert!(
            run.diagnostic()
                .to_string()
                .ends_with(&format!("request_id={expected}")),
            "{}",
            run.diagnostic()
        );
        assert!(
            run.error()
                .to_string()
                .contains(&format!("request_id={expected}"))
        );
        let run = drive(
            Some(fast()),
            vec![
                failure(503, &headers),
                failure(503, &headers),
                failure(503, &headers),
            ],
        );
        assert_eq!(request_id(&run).as_deref(), Some(expected), "{headers:?}");
        assert!(run.diagnostic().retry_exhausted);
    }
}

#[test]
fn d05_a_long_value_is_cut_to_128_bytes() {
    let long: &'static str = Box::leak("a1".repeat(100).into_boxed_str());
    let run = drive(
        Some(fast()),
        vec![failure(404, &[("x-request-id", long)]), ok_step()],
    );
    let kept = request_id(&run).expect("a request ID");
    assert_eq!(kept.len(), 128);
    assert_eq!(kept, long[..128]);
    assert!(run.diagnostic().is_valid());
}

#[test]
fn d05_a_value_that_is_not_visible_ascii_is_never_kept() {
    for value in [
        "a\u{7f}b",
        "caf\u{e9}",
        "tab\there",
        "line\nbreak",
        " ",
        "\u{1b}[31m",
    ] {
        let run = drive(Some(fast()), vec![failure(404, &[("x-request-id", value)])]);
        assert_eq!(request_id(&run), None, "{value:?}");
    }
}

#[test]
fn d05_no_other_header_reaches_the_diagnostic() {
    let run = drive(
        Some(fast()),
        vec![failure(
            404,
            &[
                ("authorization", "Bearer CANARY"),
                ("set-cookie", "sid=CANARY"),
                ("x-api-key", "CANARY"),
                ("x-request-id-extra", "CANARY"),
                ("x-trace-id", "CANARY"),
            ],
        )],
    );
    assert_eq!(request_id(&run), None);
    let written = serde_json::to_string(run.diagnostic()).unwrap();
    assert!(!written.contains("CANARY"), "{written}");
    assert!(!run.error().to_string().contains("request_id"));
}

#[test]
fn d05_the_id_is_the_one_of_the_last_response_and_a_later_response_without_one_clears_it() {
    let run = drive(
        Some(fast()),
        vec![
            failure(503, &[("x-request-id", "first")]),
            failure(503, &[]),
            failure(503, &[]),
        ],
    );
    assert_eq!(request_id(&run), None);
    let run = drive(
        Some(fast()),
        vec![
            failure(503, &[]),
            failure(503, &[("x-request-id", "first")]),
            failure(503, &[("x-request-id", "last")]),
        ],
    );
    assert_eq!(request_id(&run).as_deref(), Some("last"));
}

#[test]
fn d05_a_transport_failure_has_no_request_id() {
    let run = drive(
        Some(fast()),
        vec![
            Step::Fail(ExecutionError::Http),
            Step::Fail(ExecutionError::Http),
            Step::Fail(ExecutionError::Http),
        ],
    );
    assert_eq!(request_id(&run), None);
}

#[test]
fn d05_a_wait_that_does_not_fit_still_names_the_request_that_asked_for_it() {
    let run = drive_with(
        manifest(None, false),
        vec![
            failure(429, &[("retry-after", "3600"), ("cf-ray", "ray-1")]),
            ok_step(),
        ],
        &Limits::default(),
    );
    assert_eq!(
        run.diagnostic().stop_reason,
        Some(SourceHttpStopReason::WaitExceedsBudget)
    );
    assert_eq!(request_id(&run).as_deref(), Some("ray-1"));
}

#[test]
fn d05_a_response_that_is_not_judged_by_headers_alone_keeps_the_id_too() {
    // An oversized body stops the run at the budget; the status line and headers had arrived.
    let run = drive(
        Some(fast()),
        vec![Step::Reply {
            status: 200,
            headers: vec![("x-request-id", "big-1")],
            body: vec![b'x'; 9 * 1024 * 1024],
        }],
    );
    assert_eq!(run.code(), "RNL-RUN-BUDGET");
    assert_eq!(request_id(&run).as_deref(), Some("big-1"));
}

fn written(extra: Value) -> Value {
    let mut base = json!({"status":404,"category":"system_error","action":"FAIL",
        "attempts":1,"retry_exhausted":false});
    base.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    base
}

#[test]
fn d05_the_persisted_record_reads_with_and_without_the_field() {
    // A record written before the field existed.
    let old: SourceHttpDiagnostic = serde_json::from_value(written(json!({}))).unwrap();
    assert!(old.is_valid());
    assert!(
        serde_json::to_value(&old)
            .unwrap()
            .get("request_id")
            .is_none()
    );
    // A record with it round-trips.
    let value = written(json!({"request_id":"req-123"}));
    let new: SourceHttpDiagnostic = serde_json::from_value(value.clone()).unwrap();
    assert!(new.is_valid());
    assert_eq!(serde_json::to_value(&new).unwrap(), value);
}

#[test]
fn d05_a_persisted_request_id_outside_the_bound_is_invalid() {
    for bad in [
        "".to_owned(),
        "has space".to_owned(),
        "tab\t".to_owned(),
        "caf\u{e9}".to_owned(),
        "x".repeat(129),
    ] {
        let diagnostic: SourceHttpDiagnostic =
            serde_json::from_value(written(json!({"request_id": bad}))).unwrap();
        assert!(!diagnostic.is_valid(), "{bad:?}");
    }
    let edge: SourceHttpDiagnostic =
        serde_json::from_value(written(json!({"request_id": "x".repeat(128)}))).unwrap();
    assert!(edge.is_valid());
}
