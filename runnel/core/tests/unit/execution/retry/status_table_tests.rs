//! The HTTP status table, one scripted `HttpPort` fake per case (matrix rows H03, H04, H08, H11,
//! H14, H23, H25, H30, H38, H42, H43, H45 to H47, H49 to H52, H67 of the HTTP status matrix of 2026-11-18).
//!
//! The fake returns the exact response, or the exact transport error, named by each case.
//! Every case asserts the diagnostic code, whether the request retried and how many times, and
//! what the operator reads. Waits go through the fake clock, so no case depends on wall time.
use super::*;

/// One scripted answer.
pub(super) enum Step {
    Reply {
        status: u16,
        headers: Vec<(&'static str, &'static str)>,
        body: Vec<u8>,
    },
    Fail(ExecutionError),
}

pub(super) fn reply(status: u16, headers: &[(&'static str, &'static str)], body: &str) -> Step {
    Step::Reply {
        status,
        headers: headers.to_vec(),
        body: body.as_bytes().to_vec(),
    }
}

pub(super) fn error_reply(status: u16) -> Step {
    reply(status, &[], r#"{"message":"scripted"}"#)
}

pub(super) const PAGE: &str = r#"{"items":[{"id":1},{"id":2}]}"#;

pub(super) struct Sent {
    pub(super) method: HttpMethod,
    pub(super) body: Option<Vec<u8>>,
    pub(super) url: String,
    pub(super) headers: BTreeMap<String, String>,
    pub(super) at: f64,
}

/// Scripted answers; the last request after the script ends fails like a lost connection.
pub(super) struct Scripted {
    steps: VecDeque<Step>,
    pub(super) sent: Vec<Sent>,
    clock: TestClock,
}
pub(super) fn scripted(clock: &TestClock, steps: Vec<Step>) -> Scripted {
    Scripted {
        steps: steps.into(),
        sent: Vec::new(),
        clock: clock.clone(),
    }
}

impl HttpPort for Scripted {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.sent.push(Sent {
            method: request.method,
            body: request.body.clone(),
            url: request.url.clone(),
            headers: request.headers.clone(),
            at: self.clock.elapsed_secs(),
        });
        match self.steps.pop_front().ok_or(ExecutionError::Http)? {
            Step::Reply {
                status,
                headers,
                body,
            } => Ok(HttpResponse {
                status,
                headers: headers
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value.to_owned()))
                    .collect(),
                body,
            }),
            Step::Fail(error) => Err(error),
        }
    }
}

pub(super) struct Run {
    pub(super) outcome: Result<ExecutionOutcome>,
    pub(super) sent: Vec<Sent>,
    pub(super) clock: TestClock,
}
impl Run {
    pub(super) fn requests(&self) -> usize {
        self.sent.len()
    }
    /// Requests after the first: each is one retry of the single page these manifests read.
    pub(super) fn retries(&self) -> usize {
        self.sent.len().saturating_sub(1)
    }
    pub(super) fn waited(&self) -> f64 {
        self.clock.elapsed_secs()
    }
    pub(super) fn error(&self) -> &ExecutionError {
        self.outcome.as_ref().err().expect("the run failed")
    }
    /// The `RNL-EXECUTION-*` code the operator reads first.
    pub(super) fn code(&self) -> String {
        let text = self.error().to_string();
        text.split(':').next().unwrap_or_default().to_owned()
    }
    pub(super) fn diagnostic(&self) -> &SourceHttpDiagnostic {
        self.error()
            .source_http_diagnostic()
            .expect("the failure carries an HTTP diagnostic")
    }
    pub(super) fn records(&self) -> usize {
        self.outcome
            .as_ref()
            .expect("the run succeeded")
            .report
            .records
    }
}

/// The error handler most cases use: two retries, one second apart.
pub(super) fn fast() -> Value {
    json!({"type":"DefaultErrorHandler","max_retries":2,
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]})
}

pub(super) fn manifest(handler: Option<Value>, authenticated: bool) -> (Value, Value) {
    let mut requester = json!({"type":"HttpRequester",
        "url_base":"https://api.example.invalid/v1/","path":"items"});
    if let Some(handler) = handler {
        requester["error_handler"] = handler;
    }
    if authenticated {
        requester["authenticator"] =
            json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}"});
    }
    let source = json!({"type":"DeclarativeSource","version":"0.1.0",
        "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever",
            "requester":requester,
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}}}]});
    let connection = json!({"id":"test","streams":[{"name":"items","sync_mode":"full_refresh"}],
        "config":{},"secrets":{"api_key":"projects/test/secrets/key/versions/1"}});
    (source, connection)
}

pub(super) fn drive_with(
    (source, connection): (Value, Value),
    steps: Vec<Step>,
    limits: &Limits,
) -> Run {
    let plan = compile(&source, &connection).unwrap();
    let clock = TestClock::default();
    let mut http = Scripted {
        steps: steps.into(),
        sent: Vec::new(),
        clock: clock.clone(),
    };
    let outcome = plan.execute(
        &mut http,
        &mut NoSecrets,
        &mut clock.clone(),
        &mut DiscardSink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
    );
    if let Err(error) = &outcome {
        assert!(!error.to_string().contains("CANARY"), "{error}");
    }
    Run {
        outcome,
        sent: http.sent,
        clock,
    }
}

pub(super) fn drive(handler: Option<Value>, steps: Vec<Step>) -> Run {
    drive_with(manifest(handler, false), steps, &Limits::default())
}

pub(super) fn assert_diagnostic(
    run: &Run,
    status: Option<u16>,
    category: SourceHttpFailureCategory,
    action: SourceHttpAction,
    attempts: u32,
    exhausted: bool,
) {
    let diagnostic = run.diagnostic();
    assert_eq!(
        (
            diagnostic.status,
            diagnostic.category,
            diagnostic.action,
            diagnostic.attempts,
            diagnostic.retry_exhausted
        ),
        (status, category, action, attempts, exhausted),
        "{diagnostic}"
    );
    assert!(diagnostic.is_valid(), "{diagnostic}");
}

use SourceHttpAction::{Fail, Retry};
use SourceHttpFailureCategory::{SystemError, TransientError};

// --- H08: 206 ---------------------------------------------------------------------------------

#[test]
fn h08_a_206_partial_content_page_is_a_success_whose_records_are_kept() {
    let run = drive(
        None,
        vec![reply(206, &[("content-range", "bytes 0-29/30")], PAGE)],
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
    assert_eq!(run.records(), 2);
}

// --- H09 to H15: redirects are failures, never followed ---------------------------------------

#[test]
fn h11_redirects_fail_after_one_request_and_the_location_is_never_requested() {
    for status in [301, 302, 303, 304, 307, 308] {
        // The targets a hostile or careless server could name: another origin, loopback, a
        // private network, and the cloud metadata address.
        for location in [
            "https://other.example.invalid/steal",
            "https://127.0.0.1/admin",
            "https://localhost:8443/",
            "https://10.0.0.5/internal",
            "https://169.254.169.254/latest/meta-data",
            "http://api.example.invalid/v1/items",
        ] {
            let run = drive_with(
                manifest(None, true),
                vec![
                    reply(status, &[("location", location)], ""),
                    reply(200, &[], PAGE),
                ],
                &Limits::default(),
            );
            let case = format!("{status} {location}");
            assert_eq!(
                (run.requests(), run.retries(), run.waited()),
                (1, 0, 0.0),
                "{case}"
            );
            assert_eq!(run.code(), "RNL-SOURCE-HTTP", "{case}");
            assert_diagnostic(&run, Some(status), SystemError, Fail, 1, false);
            // The target was never requested, so the credential was never sent to it.
            assert_eq!(run.sent[0].url, "https://api.example.invalid/v1/items");
            assert_eq!(run.sent[0].headers["authorization"], "Bearer CANARY-secret");
            assert!(
                run.sent
                    .iter()
                    .all(|sent| sent.url.starts_with("https://api.example.invalid/")),
                "{case}"
            );
            assert_eq!(
                run.diagnostic().canonical_message(),
                "Source HTTP redirect was refused.",
                "{case}"
            );
        }
    }
}

#[test]
fn h14_a_request_the_egress_policy_refuses_is_not_retried() {
    // The transport answers `UnsafeRequest` for a private or loopback destination.
    let run = drive(
        Some(fast()),
        vec![Step::Fail(ExecutionError::UnsafeRequest), ok_step()],
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
    assert_eq!(run.code(), "RNL-EXECUTION-UNSAFE-REQUEST");
    assert!(run.error().source_http_diagnostic().is_none());
}

pub(super) fn ok_step() -> Step {
    reply(200, &[], PAGE)
}

// --- Statuses the CDK retries and the owner keeps ---------------------------------------------

#[test]
fn h23_h25_h30_h31_h32_h38_statuses_the_cdk_retries_stay_retried() {
    // 406, 409, 411, 412, 422, 423, 425 and 501 are not in the CDK's default mapping, so they
    // take its RETRY / system_error fallback.
    for status in [406, 409, 411, 412, 422, 423, 425, 501] {
        let run = drive(Some(fast()), vec![error_reply(status), ok_step()]);
        assert_eq!(
            (run.requests(), run.retries(), run.waited()),
            (2, 1, 1.0),
            "{status}"
        );
        assert_eq!(run.records(), 2, "{status}");

        let run = drive(
            Some(fast()),
            vec![
                error_reply(status),
                error_reply(status),
                error_reply(status),
            ],
        );
        assert_eq!(
            (run.requests(), run.retries(), run.waited()),
            (3, 2, 2.0),
            "{status}"
        );
        assert_eq!(run.code(), "RNL-SOURCE-HTTP", "{status}");
        assert_diagnostic(&run, Some(status), SystemError, Retry, 3, true);
        let message = if status >= 500 {
            "Source HTTP server error persisted after retry attempts were exhausted."
        } else {
            "Source HTTP request failed after retry attempts were exhausted."
        };
        assert_eq!(run.diagnostic().canonical_message(), message, "{status}");
    }
}

#[test]
fn h42_cloudflare_520_to_530_retry_then_report_exhaustion() {
    for status in 520..=530 {
        let run = drive(Some(fast()), vec![error_reply(status), ok_step()]);
        assert_eq!(
            (run.requests(), run.retries(), run.waited()),
            (2, 1, 1.0),
            "{status}"
        );
        let run = drive(
            Some(fast()),
            vec![
                error_reply(status),
                error_reply(status),
                error_reply(status),
            ],
        );
        assert_eq!((run.requests(), run.retries()), (3, 2), "{status}");
        assert_diagnostic(&run, Some(status), SystemError, Retry, 3, true);
    }
}

#[test]
fn h43_nonstandard_status_codes_follow_the_unmapped_rules() {
    // 299 is a success. 499, 599, 600, 777 and 999 are unmapped: retried as system_error.
    let run = drive(Some(fast()), vec![reply(299, &[], PAGE)]);
    assert_eq!((run.requests(), run.retries(), run.records()), (1, 0, 2));
    for status in [499, 599, 600, 777, 999] {
        let run = drive(
            Some(fast()),
            vec![
                error_reply(status),
                error_reply(status),
                error_reply(status),
            ],
        );
        assert_eq!(
            (run.requests(), run.retries(), run.waited()),
            (3, 2, 2.0),
            "{status}"
        );
        assert_diagnostic(&run, Some(status), SystemError, Retry, 3, true);
    }
}

// --- H04: an error envelope in a 200 -----------------------------------------------------------

const ENVELOPE: &str = r#"{"error":{"code":"RATE_LIMIT","message":"slow down"},"items":[]}"#;

fn filtered(filter: Value) -> Value {
    json!({"type":"DefaultErrorHandler","max_retries":2,"response_filters":[filter],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]})
}

#[test]
fn h04_a_200_error_envelope_is_a_normal_page_unless_a_filter_says_otherwise() {
    let run = drive(None, vec![reply(200, &[], ENVELOPE)]);
    assert_eq!((run.requests(), run.retries(), run.records()), (1, 0, 0));
}

#[test]
fn h04_a_predicate_filter_turns_a_200_error_envelope_into_a_failure() {
    let handler = filtered(json!({"type":"HttpResponseFilter",
        "predicate":"{{ 'error' in response }}","action":"FAIL","failure_type":"config_error"}));
    let run = drive(
        Some(handler.clone()),
        vec![reply(200, &[], ENVELOPE), ok_step()],
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
    assert_eq!(run.code(), "RNL-SOURCE-HTTP");
    assert_diagnostic(
        &run,
        Some(200),
        SourceHttpFailureCategory::ConfigError,
        Fail,
        1,
        false,
    );
    // A page without the envelope passes the same filter untouched.
    let run = drive(Some(handler), vec![ok_step()]);
    assert_eq!((run.requests(), run.records()), (1, 2));
}

#[test]
fn h04_a_predicate_filter_can_retry_a_200_error_envelope_and_recover() {
    let handler = filtered(json!({"type":"HttpResponseFilter",
        "predicate":"{{ response.error.code == 'RATE_LIMIT' }}","action":"RETRY"}));
    let run = drive(
        Some(handler.clone()),
        vec![reply(200, &[], ENVELOPE), ok_step()],
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (2, 1, 1.0));
    assert_eq!(run.records(), 2);
    // Persistent: exhaustion reports the status the provider sent, which is 200.
    let run = drive(
        Some(handler),
        vec![
            reply(200, &[], ENVELOPE),
            reply(200, &[], ENVELOPE),
            reply(200, &[], ENVELOPE),
        ],
    );
    assert_eq!((run.requests(), run.retries()), (3, 2));
    assert_diagnostic(&run, Some(200), SystemError, Retry, 3, true);
}

#[test]
fn h04_error_message_contains_matches_the_body_of_a_200() {
    let handler = filtered(json!({"type":"HttpResponseFilter",
        "error_message_contains":"slow down","action":"RATE_LIMITED"}));
    let run = drive(
        Some(handler.clone()),
        vec![reply(200, &[], ENVELOPE), ok_step()],
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (2, 1, 1.0));
    let run = drive(
        Some(handler.clone()),
        vec![
            reply(200, &[], ENVELOPE),
            reply(200, &[], ENVELOPE),
            reply(200, &[], ENVELOPE),
        ],
    );
    // The category follows the status, and a 200 is not a transient status.
    assert_diagnostic(
        &run,
        Some(200),
        SystemError,
        SourceHttpAction::RateLimited,
        3,
        true,
    );
    // A body without the text is a normal page.
    let run = drive(Some(handler), vec![ok_step()]);
    assert_eq!((run.requests(), run.records()), (1, 2));
}

// --- H03: a 200 that is not JSON (D-04: stays a hard failure) ---------------------------------

#[test]
fn h03_a_200_whose_body_is_not_json_is_a_hard_failure_and_is_not_retried() {
    for body in [
        "<html><body>Bad gateway</body></html>",
        "   ",
        r#"{"items":[{"id":1}"#,
    ] {
        let run = drive(Some(fast()), vec![reply(200, &[], body), ok_step()]);
        assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
        assert_eq!(run.code(), "RNL-EXECUTION-RESPONSE", "{body}");
        assert!(run.error().source_http_diagnostic().is_none());
    }
}

// --- Bodies the transport hands over -----------------------------------------------------------

#[test]
fn h50_a_gzip_body_that_does_not_decompress_fails_as_a_response_error_without_retry() {
    // The adapter refuses any `Content-Encoding` other than identity (`Response`).
    let run = drive(
        Some(fast()),
        vec![Step::Fail(ExecutionError::Response), ok_step()],
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
    assert_eq!(run.code(), "RNL-EXECUTION-RESPONSE");
    // A transport that hands over the compressed bytes unexpanded gives a body that is not JSON.
    let gzip = Step::Reply {
        status: 200,
        headers: vec![("content-type", "application/json")],
        body: vec![0x1f, 0x8b, 0x08, 0x00, 0xde, 0xad, 0xbe, 0xef, 0x00, 0x03],
    };
    let run = drive(Some(fast()), vec![gzip, ok_step()]);
    assert_eq!((run.requests(), run.retries()), (1, 0));
    assert_eq!(run.code(), "RNL-EXECUTION-RESPONSE");
}

#[test]
fn h51_the_content_type_header_does_not_decide_whether_a_body_is_read() {
    // Valid JSON under a wrong content type is read, as the CDK reads it.
    let run = drive(
        None,
        vec![reply(200, &[("content-type", "text/html")], PAGE)],
    );
    assert_eq!((run.requests(), run.records()), (1, 2));
    // An HTML body under a JSON content type is a response error, not a retry.
    let run = drive(
        Some(fast()),
        vec![
            reply(
                200,
                &[("content-type", "application/json")],
                "<html>login</html>",
            ),
            ok_step(),
        ],
    );
    assert_eq!((run.requests(), run.retries()), (1, 0));
    assert_eq!(run.code(), "RNL-EXECUTION-RESPONSE");
}

#[test]
fn h52_an_oversized_body_stops_the_run_at_the_byte_budget_without_retry() {
    // The adapter refuses a body over the cap and names the status it arrived with.
    for status in [200, 503] {
        let run = drive(
            Some(fast()),
            vec![
                Step::Fail(ExecutionError::HttpResponseBudget { status }),
                ok_step(),
            ],
        );
        assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
        assert_eq!(run.code(), "RNL-RUN-BUDGET", "{status}");
        let diagnostic = run.diagnostic();
        assert_eq!(diagnostic.status, Some(status));
        assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Budget));
        assert_eq!(
            diagnostic.canonical_message(),
            "Source request stopped at a resource budget."
        );
    }
    // A transport that hands over more bytes than the run allows is caught by the core too.
    let limits = Limits {
        response_bytes: 64,
        ..Limits::default()
    };
    let big = format!(r#"{{"items":[{{"id":"{}"}}]}}"#, "x".repeat(200));
    let run = drive_with(
        manifest(Some(fast()), false),
        vec![reply(200, &[], &big), ok_step()],
        &limits,
    );
    assert_eq!((run.requests(), run.retries()), (1, 0));
    assert_eq!(run.code(), "RNL-RUN-BUDGET");
}

// --- H45 to H49: a request that got no answer --------------------------------------------------

#[test]
fn h45_h46_h47_h49_a_request_with_no_answer_retries_and_reports_no_status() {
    // The adapter reports each of these as `ExecutionError::Http`: a name that does not resolve,
    // a connect or read timeout, and a body that ends before its declared length.
    // `runnel-http` proves the adapter side (`transport_fault_tests`, `policy_tests`).
    for cause in ["dns", "connect timeout", "read timeout", "truncated body"] {
        let run = drive(
            Some(fast()),
            vec![Step::Fail(ExecutionError::Http), ok_step()],
        );
        assert_eq!(
            (run.requests(), run.retries(), run.waited(), run.records()),
            (2, 1, 1.0, 2),
            "{cause}"
        );
        let run = drive(
            Some(fast()),
            vec![
                Step::Fail(ExecutionError::Http),
                Step::Fail(ExecutionError::Http),
                Step::Fail(ExecutionError::Http),
            ],
        );
        assert_eq!(
            (run.requests(), run.retries(), run.waited()),
            (3, 2, 2.0),
            "{cause}"
        );
        assert_eq!(run.code(), "RNL-SOURCE-HTTP", "{cause}");
        assert_diagnostic(&run, None, TransientError, Retry, 3, true);
        assert_eq!(
            run.diagnostic().canonical_message(),
            "Source transport failed after retry attempts were exhausted.",
            "{cause}"
        );
        assert_eq!(
            run.sent.iter().map(|sent| sent.at).collect::<Vec<_>>(),
            [0.0, 1.0, 2.0]
        );
    }
}

// --- H19: a 403 that is a rate limit; H57: a POST is retried like a GET ----------------------------

#[test]
fn h19_a_403_naming_a_secondary_rate_limit_waits_for_retry_after_and_any_other_403_fails() {
    let handler = json!({"type":"DefaultErrorHandler","max_retries":2,
        "response_filters":[{"type":"HttpResponseFilter",
            "error_message_contains":"secondary rate limit","action":"RATE_LIMITED"}],
        "backoff_strategies":[{"type":"WaitTimeFromHeader","header":"Retry-After"}]});
    let limited = || {
        reply(
            403,
            &[("retry-after", "2")],
            r#"{"message":"You have exceeded a secondary rate limit."}"#,
        )
    };
    let run = drive(Some(handler.clone()), vec![limited(), ok_step()]);
    assert_eq!((run.requests(), run.retries(), run.waited()), (2, 1, 2.0));
    assert_eq!(run.records(), 2);
    // The rate limit persists: reported as a rate limit that ran out of attempts.
    let run = drive(Some(handler.clone()), vec![limited(), limited(), limited()]);
    assert_eq!((run.requests(), run.retries(), run.waited()), (3, 2, 4.0));
    assert_diagnostic(
        &run,
        Some(403),
        SourceHttpFailureCategory::ConfigError,
        SourceHttpAction::RateLimited,
        3,
        true,
    );
    // A 403 that is a missing permission still fails at once.
    let run = drive(Some(handler), vec![error_reply(403), ok_step()]);
    assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
    assert_diagnostic(
        &run,
        Some(403),
        SourceHttpFailureCategory::ConfigError,
        Fail,
        1,
        false,
    );
}

#[test]
fn h57_a_post_request_is_retried_like_a_get_and_sends_its_body_again() {
    let (mut source, connection) = manifest(Some(fast()), false);
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    requester["http_method"] = json!("POST");
    requester["request_body_json"] = json!({"q": 1});
    let run = drive_with(
        (source, connection),
        vec![error_reply(503), ok_step()],
        &Limits::default(),
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (2, 1, 1.0));
    assert_eq!(run.records(), 2);
    assert!(run.sent.iter().all(|sent| sent.method == HttpMethod::Post));
    let body = run.sent[0].body.clone().expect("the request has a body");
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"q": 1})
    );
    assert_eq!(run.sent[1].body, Some(body));
}

// --- H66: error_message_contains matches the raw body -------------------------------------------

#[test]
fn h66_error_message_contains_matches_the_raw_body_not_a_parsed_message() {
    // The CDK matches a message parsed from known JSON keys. Runnel matches the text anywhere in
    // the body: in another field, in a body that is not JSON, in text a server echoes back. This
    // is documented in `docs/compatibility/http-error-conformance.md` and is wider than the CDK.
    let handler = json!({"type":"DefaultErrorHandler","max_retries":2,
        "response_filters":[{"type":"HttpResponseFilter","error_message_contains":"rate limit",
            "action":"RATE_LIMITED"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]});
    for (body, matched) in [
        (r#"{"message":"rate limit reached"}"#, true),
        // Not in a message field: the CDK would not match this.
        (r#"{"detail":"rate limit","message":"ok"}"#, true),
        (r#"{"request":{"echo":"a rate limit"}}"#, true),
        ("<html><body>rate limit</body></html>", true),
        (r#"{"message":"ok"}"#, false),
        // The match is case sensitive and literal, not a pattern.
        (r#"{"message":"Rate Limit"}"#, false),
        (r#"{"message":"rate.limit"}"#, false),
    ] {
        let run = drive(
            Some(handler.clone()),
            vec![reply(400, &[], body), ok_step()],
        );
        if matched {
            assert_eq!(
                (run.requests(), run.retries(), run.waited()),
                (2, 1, 1.0),
                "{body}"
            );
        } else {
            assert_eq!((run.requests(), run.retries()), (1, 0), "{body}");
            assert_diagnostic(&run, Some(400), SystemError, Fail, 1, false);
        }
    }
}
