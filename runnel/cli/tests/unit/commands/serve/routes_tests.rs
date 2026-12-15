use super::*;

#[test]
fn every_answer_the_routes_return_counts_under_a_closed_outcome() {
    let cases: [(u16, &[u8], &str); 14] = [
        (200, br#"{"status":"ok"}"#, "ok"),
        (200, br#"{"run_id":"r1","status":"succeeded"}"#, "ok"),
        (400, br#"{"code":"invalid_request"}"#, "invalid_request"),
        (400, br#"{"code":"envelope_invalid"}"#, "invalid_request"),
        (
            400,
            br#"{"code":"RNL-CONFIGURATION-INVALID"}"#,
            "invalid_request",
        ),
        (401, br#"{"code":"unauthorized"}"#, "unauthorized"),
        (404, br#"{"code":"not_found"}"#, "not_found"),
        (408, br#"{"code":"envelope_timeout"}"#, "timeout"),
        (
            500,
            br#"{"code":"runtime_unavailable"}"#,
            "runtime_unavailable",
        ),
        (500, br#"not json"#, "other"),
        (502, br#"{"code":"execution_failed"}"#, "run_failed"),
        (503, br#"{"code":"service_busy"}"#, "service_busy"),
        (503, br#"{"code":"shutting_down"}"#, "shutting_down"),
        (503, br#"{"status":"not_ready"}"#, "other"),
    ];
    for (status, body, expected) in cases {
        let outcome = request_outcome(status, body);
        assert_eq!(
            outcome,
            expected,
            "{status} {}",
            String::from_utf8_lossy(body)
        );
        assert!(REQUEST_OUTCOMES.contains(&outcome), "{outcome}");
    }
    assert_eq!(request_outcome(418, b"{}"), "other");
}

#[test]
fn a_body_that_a_caller_could_shape_never_becomes_an_outcome() {
    // The outcome comes from the status and a fixed list of codes; a code a handler echoed is `other`.
    let outcome = request_outcome(503, br#"{"code":"canary-code"}"#);
    assert_eq!(outcome, "other");
    assert!(REQUEST_OUTCOMES.contains(&outcome));
}

#[test]
fn a_busy_answer_logs_a_warning_with_its_closed_reason_and_pipeline() {
    for reason in [
        "probe_pool_full",
        "connection_limit",
        "request_pool_full",
        "status_pool_full",
        "run_slots_full",
    ] {
        let reply = Reply::busy_because(reason);
        assert_eq!(reply.reason, Some(reason));
        assert_eq!(request_outcome(reply.status, &reply.body), "service_busy");
        let event = refusal_event("service_busy", reply.reason, Some("orders"), 0).unwrap();
        assert_eq!(event["severity"], "WARNING");
        assert_eq!(event["message"], "runnel_serve_busy");
        assert_eq!(event["reason"], reason);
        assert_eq!(event["pipeline_id"], "orders");
        assert!(event.get("suppressed").is_none());
        assert!(
            event.get("request_id").is_none(),
            "the service assigns none"
        );
        assert!(REFUSAL_REASONS.contains(&reason));
    }
    assert_eq!(Reply::busy().reason, Some("unspecified"));
}

#[test]
fn an_unavailable_answer_logs_an_error_with_the_reason_of_the_handler_that_returned_it() {
    let panicked = runtime_unavailable();
    assert_eq!(panicked.reason, Some("handler_panicked"));
    let event = refusal_event("runtime_unavailable", panicked.reason, Some("orders"), 3).unwrap();
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], "runnel_serve_runtime_unavailable");
    assert_eq!(event["reason"], "handler_panicked");
    assert_eq!(event["pipeline_id"], "orders");
    assert_eq!(event["suppressed"], 3);
    for (reason, expected) in [
        ("run_unavailable", Some("run_unavailable")),
        ("status_unavailable", Some("status_unavailable")),
    ] {
        let reply = answered(500, br#"{"code":"runtime_unavailable"}"#.to_vec(), reason);
        assert_eq!(reply.reason, expected);
        assert_eq!(
            request_outcome(reply.status, &reply.body),
            "runtime_unavailable"
        );
    }
}

#[test]
fn an_answer_that_is_not_a_500_carries_no_reason() {
    for status in [200, 400, 404, 502] {
        let reply = answered(status, br#"{"code":"x"}"#.to_vec(), "run_unavailable");
        assert_eq!(reply.reason, None, "{status}");
    }
}

#[test]
fn a_service_of_a_serve_project_names_no_pipeline_and_other_answers_log_no_event() {
    let event = refusal_event("service_busy", Some("request_pool_full"), None, 0).unwrap();
    assert!(event.get("pipeline_id").is_none(), "{event}");
    assert!(event.get("request_id").is_none(), "{event}");
    for outcome in [
        "ok",
        "unauthorized",
        "shutting_down",
        "not_found",
        "invalid_request",
        "timeout",
        "run_failed",
        "other",
    ] {
        assert!(
            refusal_event(outcome, None, Some("orders"), 0).is_none(),
            "{outcome}"
        );
    }
    let unspecified = refusal_event("runtime_unavailable", None, None, 0).unwrap();
    assert_eq!(unspecified["reason"], "unspecified");
}

#[test]
fn a_refused_request_event_names_the_closed_reason_and_holds_no_token_or_path() {
    let event = unauthorized_event_value(&Method::POST, "/secret-path?access=canary-token", 0);
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_serve_unauthorized");
    assert_eq!(event["reason"], UNAUTHORIZED_REASON);
    assert_eq!(event["route"], "other");
    assert!(!event.to_string().contains("canary"), "{event}");
    let limited = unauthorized_event_value(&Method::GET, "/status", 4);
    assert_eq!(limited["route"], "/status");
    assert_eq!(limited["suppressed"], 4);
}

#[test]
fn the_unauthorized_event_reaches_the_event_emitter_not_the_raw_stderr() {
    // `limited_unauthorized_value` returns the event for the emitter, so the line is formatted,
    // level-filtered and exported like every other one, and the limiter still bounds the rate.
    let limiter = runnel_core::serve_auth::LogLimiter::new(2);
    let now = std::time::Instant::now();
    let events: Vec<_> = (0..5)
        .filter_map(|_| limited_unauthorized_value(&limiter, now, &Method::POST, "/run"))
        .collect();
    assert_eq!(events.len(), 2);
    for event in &events {
        assert_eq!(event["reason"], UNAUTHORIZED_REASON);
        assert_eq!(event["route"], "/run");
    }
    let formatted = runnel_runtime::log::format_event(&events[0]);
    assert_eq!(formatted["event"], "runnel_serve_unauthorized");
    assert_eq!(formatted["level"], "WARN");
    assert_eq!(formatted["reason"], UNAUTHORIZED_REASON);
}
