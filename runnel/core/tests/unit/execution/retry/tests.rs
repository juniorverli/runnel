//! Backoff strategy and API budget tests. Waits go through a fake
//! clock, never a real sleep, and every header value is a `CANARY` that must
//! never reach an error or report.
use super::super::compile::compile;
#[path = "default_jitter_tests.rs"]
mod default_jitter_tests;
#[path = "jitter_tests.rs"]
mod jitter_tests;
#[path = "request_id_tests.rs"]
mod request_id_tests;
#[path = "request_url_tests.rs"]
mod request_url_tests;
#[path = "response_tests.rs"]
mod response_tests;
#[path = "retry_policy_tests.rs"]
mod retry_policy_tests;
#[path = "status_table_tests.rs"]
mod status_table_tests;
#[path = "substream_tests.rs"]
mod substream_tests;
use super::super::*;
use super::render_config;
use super::{Strategy, TOKEN_RETRY_DELAY, token_endpoint_rule};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::{cell::RefCell, collections::BTreeMap, collections::VecDeque, rc::Rc, time::Duration};

/// 2026-09-27T00:00:00Z.
const BASE: i64 = 1_790_467_200;

/// A clock whose wall time advances with its elapsed time.
#[derive(Clone, Default)]
struct TestClock(Rc<RefCell<Duration>>);
impl TestClock {
    fn elapsed_secs(&self) -> f64 {
        self.0.borrow().as_secs_f64()
    }
}
impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(BASE, 0).unwrap()
            + chrono::Duration::from_std(*self.0.borrow()).unwrap()
    }
    fn elapsed(&self) -> Duration {
        *self.0.borrow()
    }
    fn sleep(&mut self, d: Duration) {
        *self.0.borrow_mut() += d;
    }
}

type Reply = (u16, Vec<(&'static str, String)>, Value);

/// Scripted replies; records each request's URL, method, and send time.
struct Http {
    replies: VecDeque<Reply>,
    sent: Vec<(String, HttpMethod, f64)>,
    clock: TestClock,
}
impl Http {
    fn new(clock: &TestClock, replies: Vec<Reply>) -> Self {
        Self {
            replies: replies.into(),
            sent: Vec::new(),
            clock: clock.clone(),
        }
    }
    fn times(&self) -> Vec<f64> {
        self.sent.iter().map(|(_, _, t)| *t).collect()
    }
}
impl HttpPort for Http {
    fn send(&mut self, r: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.sent
            .push((r.url.clone(), r.method, self.clock.elapsed_secs()));
        let (status, headers, body) = self.replies.pop_front().ok_or(ExecutionError::Http)?;
        Ok(HttpResponse {
            status,
            headers: headers
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

/// Resolves every secret reference to a canary value.
struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue> {
        Ok(SecretValue {
            version: resource.into(),
            value: "CANARY-secret".into(),
        })
    }
}

fn ok() -> Reply {
    (200, vec![], json!({"items":[{"id":1}]}))
}
fn status(code: u16, headers: Vec<(&'static str, &str)>) -> Reply {
    (
        code,
        headers
            .into_iter()
            .map(|(k, v)| (k, v.to_owned()))
            .collect(),
        json!({}),
    )
}

/// One `items` stream retrying 429 and 503 with `strategies`.
fn documents(strategies: Value) -> (Value, Value) {
    let source = json!({"type":"DeclarativeSource","version":"0.1.0",
        "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url_base":"https://api.example.invalid/v1/","path":"items",
                "error_handler":{"type":"DefaultErrorHandler",
                    "response_filters":[{"type":"HttpResponseFilter","http_codes":[429,503],"action":"RETRY"}],
                    "backoff_strategies":strategies}},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}}}]});
    let connection = json!({"id":"test","streams":[{"name":"items","sync_mode":"full_refresh"}],
        "config":{"factor":"2","max_wait":"30","calls":"2"},
        "secrets":{"secret_wait":"projects/test/secrets/wait/versions/1"}});
    (source, connection)
}

/// `documents` with one page per record, so each page is one more request.
fn paged(mut source: Value) -> Value {
    source["streams"][0]["retriever"]["paginator"] = json!({"type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":1,"start_from_page":1},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}});
    source
}

#[test]
fn long_pagination_can_use_an_explicit_larger_run_retry_budget() {
    let (source, connection) =
        documents(json!([{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]));
    let source = paged(source);
    let replies = || {
        let mut items = Vec::new();
        for _ in 0..11 {
            items.push(status(503, vec![]));
            items.push(ok());
        }
        items.push((200, vec![], json!({"items":[]})));
        items
    };
    let limits = Limits {
        retries: 11,
        retry_delay: Duration::from_secs(60),
        ..Limits::default()
    };
    let (outcome, http, _) = run_with(&source, &connection, replies(), &limits);
    assert!(outcome.is_ok());
    assert_eq!(http.sent.len(), 23);
    let (outcome, http, _) = run_with(
        &source,
        &connection,
        replies(),
        &Limits {
            retries: 10,
            ..limits
        },
    );
    assert!(outcome.is_err());
    assert_eq!(http.sent.len(), 21);
}

fn run_with(
    source: &Value,
    connection: &Value,
    replies: Vec<Reply>,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, Http, TestClock) {
    let plan = compile(source, connection).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, replies);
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
    (outcome, http, clock)
}

fn run(strategies: Value, replies: Vec<Reply>) -> (Result<ExecutionOutcome>, Http, TestClock) {
    let (source, connection) = documents(strategies);
    run_with(&source, &connection, replies, &Limits::default())
}

/// The validation codes semantics reports for `source`.
fn validate(source: &Value, connection: &Value) -> Vec<&'static str> {
    let references = connection["secrets"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    let mut errors = Vec::new();
    crate::components::validate_component_semantics(
        source,
        "",
        &references,
        connection["config"].as_object().unwrap(),
        &mut errors,
    );
    errors.into_iter().map(|e| e.code).collect()
}

/// Validation and compilation agree; a rejected source names `code`.
fn assert_agreement(source: &Value, connection: &Value, code: Option<&str>) {
    let compiled = compile(source, connection);
    let codes = validate(source, connection);
    assert_eq!(compiled.is_ok(), code.is_none(), "compile: {source}");
    assert_eq!(codes.is_empty(), code.is_none(), "validate: {codes:?}");
    if let Some(code) = code {
        assert!(codes.contains(&code), "{code}: {codes:?}");
    }
}

// --- backoff strategies -------------------------------------------------

#[test]
fn exponential_backoff_waits_factor_times_two_to_the_attempt() {
    let (outcome, http, clock) = run(
        json!([{"type":"ExponentialBackoffStrategy","factor":1}]),
        vec![status(503, vec![]), status(503, vec![]), ok()],
    );
    assert_eq!(outcome.unwrap().report.retries, 2);
    // 1 * 2^1, then 1 * 2^2, as the CDK counts attempts from 1.
    assert_eq!(http.times(), vec![0.0, 2.0, 6.0]);
    assert_eq!(clock.elapsed_secs(), 6.0);

    // The default factor is the CDK's 5; a config template may set it.
    let (_, http, _) = run(
        json!([{"type":"ExponentialBackoffStrategy"}]),
        vec![status(503, vec![]), ok()],
    );
    assert_eq!(http.times(), vec![0.0, 10.0]);
    let (_, http, _) = run(
        json!([{"type":"ExponentialBackoffStrategy","factor":"{{ config['factor'] }}"}]),
        vec![status(503, vec![]), ok()],
    );
    assert_eq!(http.times(), vec![0.0, 4.0]);
}

#[test]
fn wait_time_from_header_reads_seconds_regex_matches_and_http_dates() {
    let header = |value: &str| vec![status(429, vec![("retry-after", value)]), ok()];
    let strategy = json!([{"type":"WaitTimeFromHeader","header":"Retry-After"}]);
    for (value, waited) in [
        ("7", 7.0),
        (" 2.5 ", 2.5),
        // IMF-fixdate, nine seconds after the clock's start.
        ("Sun, 27 Sep 2026 00:00:09 GMT", 9.0),
        ("Sunday, 27-Sep-26 00:00:04 GMT", 4.0),
    ] {
        let (outcome, http, _) = run(strategy.clone(), header(value));
        outcome.unwrap();
        assert_eq!(http.times(), vec![0.0, waited], "{value}");
    }
    // The regex's whole leftmost match, as the CDK reads it.
    let (_, http, _) = run(
        json!([{"type":"WaitTimeFromHeader","header":"X-Wait","regex":"[0-9]+"}]),
        vec![status(429, vec![("x-wait", "12 seconds")]), ok()],
    );
    assert_eq!(http.times(), vec![0.0, 12.0]);
    // A config template may name the header.
    let (source, mut connection) =
        documents(json!([{"type":"WaitTimeFromHeader","header":"{{ config['wait_header'] }}"}]));
    connection["config"]["wait_header"] = json!("X-Backoff");
    let (_, http, _) = run_with(
        &source,
        &connection,
        vec![status(429, vec![("x-backoff", "3")]), ok()],
        &Limits::default(),
    );
    assert_eq!(http.times(), vec![0.0, 3.0]);
}

#[test]
fn malformed_negative_zero_or_absent_headers_fall_back_and_never_wait_zero() {
    for value in [
        None,
        Some("-5"),
        Some("0"),
        Some("abc"),
        Some("1e3"),
        Some("NaN"),
        Some("inf"),
        Some("Sat, 26 Sep 2026 23:00:00 GMT"),
        Some("CANARY-header"),
    ] {
        let headers = value.map(|v| vec![("retry-after", v)]).unwrap_or_default();
        // The next declared strategy decides.
        let (outcome, http, _) = run(
            json!([{"type":"WaitTimeFromHeader","header":"Retry-After"},
                {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}]),
            vec![status(429, headers.clone()), ok()],
        );
        outcome.unwrap();
        assert_eq!(http.times(), vec![0.0, 3.0], "{value:?}");
        // With none left, the CDK's default exponential backoff: 1 s, 2 s, ...
        let (outcome, http, _) = run(
            json!([{"type":"WaitTimeFromHeader","header":"Retry-After"}]),
            vec![status(429, headers.clone()), status(429, headers), ok()],
        );
        outcome.unwrap();
        assert_eq!(http.times(), vec![0.0, 1.0, 3.0], "{value:?}");
    }
}

#[test]
fn the_first_strategy_that_yields_a_wait_wins() {
    let strategies = json!([{"type":"WaitTimeFromHeader","header":"Retry-After"},
        {"type":"ExponentialBackoffStrategy","factor":1}]);
    let (_, http, _) = run(
        strategies.clone(),
        vec![status(429, vec![("retry-after", "3")]), ok()],
    );
    assert_eq!(http.times(), vec![0.0, 3.0]);
    let (_, http, _) = run(strategies, vec![status(429, vec![]), ok()]);
    assert_eq!(http.times(), vec![0.0, 2.0]);
}

#[test]
fn wait_until_time_from_header_waits_for_the_epoch_time_with_min_wait() {
    let epoch = |offset: i64| (BASE + offset).to_string();
    let strategy = |min_wait: Option<Value>| {
        let mut s = json!({"type":"WaitUntilTimeFromHeader","header":"X-Reset"});
        if let Some(min_wait) = min_wait {
            s["min_wait"] = min_wait;
        }
        json!([s])
    };
    let case = |strategy: Value, header: Option<String>| {
        let headers = header.map(|v| vec![("x-reset", v)]).unwrap_or_default();
        let reply: Reply = (429, headers, json!({}));
        let (outcome, http, _) = run(strategy, vec![reply, ok()]);
        outcome.unwrap();
        http.times()[1]
    };
    assert_eq!(case(strategy(None), Some(epoch(15))), 15.0);
    // `min_wait` floors a near or past time, and stands in for an absent one.
    assert_eq!(case(strategy(Some(json!(4))), Some(epoch(1))), 4.0);
    assert_eq!(case(strategy(Some(json!("4"))), Some(epoch(-100))), 4.0);
    assert_eq!(case(strategy(Some(json!(4))), None), 4.0);
    // Without it, a past or absent time yields none: the default backoff.
    assert_eq!(case(strategy(None), Some(epoch(-100))), 1.0);
    assert_eq!(case(strategy(None), Some("CANARY".into())), 1.0);
    // An interpolated regex extracts the time.
    let (source, mut connection) = documents(json!([{"type":"WaitUntilTimeFromHeader",
        "header":"X-Reset","regex":"{{ config['reset_regex'] }}"}]));
    connection["config"]["reset_regex"] = json!("[0-9]+");
    let (_, http, _) = run_with(
        &source,
        &connection,
        vec![
            (
                429,
                vec![("x-reset", format!("{}; window", epoch(6)))],
                json!({}),
            ),
            ok(),
        ],
        &Limits::default(),
    );
    assert_eq!(http.times(), vec![0.0, 6.0]);
}

#[test]
fn max_waiting_time_stops_the_run_instead_of_waiting() {
    let (outcome, http, clock) = run(
        json!([{"type":"WaitTimeFromHeader","header":"Retry-After","max_waiting_time_in_seconds":"{{ config['max_wait'] }}"}]),
        vec![status(429, vec![("retry-after", "30")]), ok()],
    );
    assert!(
        outcome.as_ref().err().is_some_and(|error| matches!(
            error.primary_error(),
            ExecutionError::WaitExceedsMaximum
        ))
    );
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 0.0));
    let (outcome, _, _) = run(
        json!([{"type":"WaitTimeFromHeader","header":"Retry-After","max_waiting_time_in_seconds":30}]),
        vec![status(429, vec![("retry-after", "29")]), ok()],
    );
    outcome.unwrap();
    // The wait-until cap applies after min_wait, as the CDK documents.
    let (outcome, http, _) = run(
        json!([{"type":"WaitUntilTimeFromHeader","header":"X-Reset","min_wait":10,"max_waiting_time_in_seconds":5}]),
        vec![status(429, vec![]), ok()],
    );
    assert!(
        outcome.as_ref().err().is_some_and(|error| matches!(
            error.primary_error(),
            ExecutionError::WaitExceedsMaximum
        ))
    );
    assert_eq!(http.sent.len(), 1);
}

#[test]
fn a_wait_that_does_not_fit_the_remaining_budget_fails_before_waiting() {
    let strategy = json!([{"type":"WaitTimeFromHeader","header":"Retry-After"}]);
    // The run deadline: 60 s by default, already capped by the commit tail
    // on committed runs (see `server_directed_waits_fit_the_deadline_minus_the_commit_tail`).
    let (outcome, http, clock) = run(
        strategy.clone(),
        vec![status(429, vec![("retry-after", "60")]), ok()],
    );
    assert!(
        outcome.as_ref().err().is_some_and(|error| matches!(
            error.primary_error(),
            ExecutionError::WaitExceedsBudget
        ))
    );
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 0.0));
    // The total retry delay budget.
    let (source, connection) = documents(strategy);
    let limits = Limits {
        retry_delay: Duration::from_secs(10),
        ..Limits::default()
    };
    let (outcome, http, clock) = run_with(
        &source,
        &connection,
        vec![
            status(429, vec![("retry-after", "6")]),
            status(429, vec![("retry-after", "6")]),
            ok(),
        ],
        &limits,
    );
    assert!(
        outcome.as_ref().err().is_some_and(|error| matches!(
            error.primary_error(),
            ExecutionError::WaitExceedsBudget
        ))
    );
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (2, 6.0));
    // An exponential wait too.
    let (outcome, http, _) = run(
        json!([{"type":"ExponentialBackoffStrategy","factor":40}]),
        vec![status(503, vec![]), ok()],
    );
    assert!(
        outcome.as_ref().err().is_some_and(|error| matches!(
            error.primary_error(),
            ExecutionError::WaitExceedsBudget
        ))
    );
    assert_eq!(http.sent.len(), 1);
    // A constant wait keeps its existing diagnostics.
    let (outcome, _, _) = run(
        json!([{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":60}]),
        vec![status(503, vec![]), ok()],
    );
    assert!(
        outcome
            .as_ref()
            .err()
            .is_some_and(|error| matches!(error.primary_error(), ExecutionError::Budget))
    );
}

#[test]
fn backoff_validation_and_compilation_agree() {
    let accepted = [
        json!([{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0.25,"jitter_range_in_seconds":2}]),
        json!([{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":"{{ config['factor'] }}","jitter_range_in_seconds":0}]),
        json!([{"type":"ExponentialBackoffStrategy","factor":2,"jitter_range_in_seconds":1.5}]),
        json!([{"type":"ExponentialBackoffStrategy","factor":0.5}]),
        json!([{"type":"WaitTimeFromHeader","header":"Retry-After","regex":"([-+]?\\d+)","max_waiting_time_in_seconds":3600}]),
        json!([{"type":"WaitUntilTimeFromHeader","header":"X-Reset","min_wait":"{{ config['max_wait'] }}","regex":""}]),
        json!([{"type":"WaitTimeFromHeader","header":"Retry-After"},{"type":"WaitUntilTimeFromHeader","header":"X-Reset"},
            {"type":"ExponentialBackoffStrategy"},{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]),
    ];
    for strategies in accepted {
        let (source, connection) = documents(strategies);
        assert_agreement(&source, &connection, None);
    }
    let unsupported = "RNL-RETRY-BACKOFF-UNSUPPORTED";
    let template = "RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED";
    let rejected = [
        (
            json!([{"type":"ExponentialBackoffStrategy","jitter_range_in_seconds":-2}]),
            unsupported,
        ),
        (
            json!([{"type":"ExponentialBackoffStrategy","factor":0}]),
            unsupported,
        ),
        (
            json!([{"type":"ExponentialBackoffStrategy","factor":-1}]),
            unsupported,
        ),
        (
            json!([{"type":"WaitTimeFromHeader","header":"Retry-After","max_waiting_time_in_seconds":-1}]),
            unsupported,
        ),
        (
            Value::Array(vec![json!({"type":"ExponentialBackoffStrategy"}); 9]),
            unsupported,
        ),
        (
            json!([{"type":"ExponentialBackoffStrategy","factor":"{{ config['secret_wait'] }}"}]),
            template,
        ),
        (
            json!([{"type":"ExponentialBackoffStrategy","factor":"{{ config['missing'] }}"}]),
            template,
        ),
        (
            json!([{"type":"ExponentialBackoffStrategy","factor":"{{ today_utc() }}"}]),
            template,
        ),
        (
            json!([{"type":"WaitTimeFromHeader","header":"Retry-After","regex":"{{ config['factor'] }}"}]),
            template,
        ),
        (
            json!([{"type":"WaitTimeFromHeader","header":"{{ config['secret_wait'] }}"}]),
            template,
        ),
        (
            json!([{"type":"WaitTimeFromHeader","header":"Retry After"}]),
            "RNL-RETRY-BACKOFF-HEADER-INVALID",
        ),
        (
            json!([{"type":"WaitTimeFromHeader","header":"Retry-After","regex":"(?=look)"}]),
            "RNL-RETRY-BACKOFF-REGEX-INVALID",
        ),
        (
            json!([{"type":"WaitTimeFromHeader","header":"Retry-After","regex":"("}]),
            "RNL-RETRY-BACKOFF-REGEX-INVALID",
        ),
        (
            json!([{"type":"WaitUntilTimeFromHeader","header":"X-Reset","regex":"a{1000}{1000}"}]),
            "RNL-RETRY-BACKOFF-REGEX-INVALID",
        ),
    ];
    for (strategies, code) in rejected {
        let (source, connection) = documents(strategies);
        assert_agreement(&source, &connection, Some(code));
    }
}

// --- API budgets --------------------------------------------------------

fn budget(policies: Value) -> Value {
    json!({"type":"HTTPAPIBudget","policies":policies})
}

fn with_budget(budget: Value) -> (Value, Value) {
    let (source, connection) =
        documents(json!([{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]));
    let mut source = paged(source);
    source["api_budget"] = budget;
    (source, connection)
}

fn pages(n: u64) -> Vec<Reply> {
    (0..n)
        .map(|i| {
            let records = if i + 1 == n {
                json!([])
            } else {
                json!([{"id":i}])
            };
            (200, vec![], json!({"items":records}))
        })
        .collect()
}

/// Room for several windows before the deadline.
fn budget_limits() -> Limits {
    Limits {
        elapsed: Duration::from_secs(600),
        ..Limits::default()
    }
}

fn budget_times(budget: Value, replies: Vec<Reply>) -> (Result<ExecutionOutcome>, Vec<f64>) {
    let (source, connection) = with_budget(budget);
    let (outcome, http, _) = run_with(&source, &connection, replies, &budget_limits());
    (outcome, http.times())
}

#[test]
fn fixed_window_policies_wait_for_the_next_window() {
    let (outcome, times) = budget_times(
        budget(
            json!([{"type":"FixedWindowCallRatePolicy","period":"PT10S","call_limit":2,"matchers":[]}]),
        ),
        pages(5),
    );
    outcome.unwrap();
    assert_eq!(times, vec![0.0, 0.0, 10.0, 10.0, 20.0]);
}

#[test]
fn moving_window_policies_admit_at_most_their_rates() {
    let (outcome, times) = budget_times(
        budget(json!([{"type":"MovingWindowCallRatePolicy","rates":[
            {"limit":"{{ config['calls'] }}","interval":"PT10S"},{"limit":3,"interval":"PT1M"}],"matchers":[]}])),
        pages(4),
    );
    outcome.unwrap();
    // Two per 10 s, and three per minute.
    assert_eq!(times, vec![0.0, 0.0, 10.0, 60.0]);
}

#[test]
fn the_first_matching_policy_governs_and_unmatched_requests_are_unlimited() {
    let fixed = |matchers: Value| json!({"type":"FixedWindowCallRatePolicy","period":"PT30S","call_limit":1,"matchers":matchers});
    let limited = vec![0.0, 30.0, 60.0];
    let unlimited = vec![0.0, 0.0, 0.0];
    for (matchers, expected) in [
        (
            json!([{"method":"get","url_base":"https://api.example.invalid","url_path_pattern":"^/v1/items$"}]),
            &limited,
        ),
        (json!([{"url_path_pattern":"items"}]), &limited),
        (json!([{"method":"POST"}]), &unlimited),
        (
            json!([{"url_base":"https://other.example.invalid"}]),
            &unlimited,
        ),
        (json!([{"url_path_pattern":"^/v2/"}]), &unlimited),
        // Each page value is sent once, so a limit of one never waits.
        (json!([{"params":{"page":"2"}}]), &unlimited),
        (json!([{"headers":{"X-Tenant":"a"}}]), &unlimited),
    ] {
        let (outcome, times) = budget_times(budget(json!([fixed(matchers.clone())])), pages(3));
        outcome.unwrap();
        assert_eq!(&times, expected, "{matchers}");
    }
    // A page parameter matcher governs only the matching page.
    let (_, times) = budget_times(
        budget(
            json!([{"type":"FixedWindowCallRatePolicy","period":"PT30S","call_limit":1,"matchers":[{"params":{"page":"3"}}]}]),
        ),
        pages(3),
    );
    assert_eq!(times, vec![0.0, 0.0, 0.0]);
    // Request headers match case-insensitively by name.
    let (mut source, connection) = with_budget(budget(json!([fixed(
        json!([{"headers":{"X-Tenant":"a"}}])
    )])));
    source["streams"][0]["retriever"]["requester"]["request_headers"] = json!({"x-tenant":"a"});
    let (_, http, _) = run_with(&source, &connection, pages(2), &Limits::default());
    assert_eq!(http.times(), vec![0.0, 30.0]);
    // An earlier unlimited policy shadows a later limit.
    let (_, times) = budget_times(
        budget(
            json!([{"type":"UnlimitedCallRatePolicy","matchers":[{"method":"GET"}]}, fixed(json!([]))]),
        ),
        pages(3),
    );
    assert_eq!(times, unlimited);
}

#[test]
fn a_budget_wait_that_does_not_fit_fails_before_waiting() {
    let (outcome, times) = budget_times(
        budget(
            json!([{"type":"FixedWindowCallRatePolicy","period":"PT1H","call_limit":1,"matchers":[]}]),
        ),
        pages(3),
    );
    assert!(
        outcome.as_ref().err().is_some_and(|error| matches!(
            error.primary_error(),
            ExecutionError::WaitExceedsBudget
        ))
    );
    assert_eq!(times, vec![0.0]);
}

#[test]
fn responses_update_the_matched_policy() {
    let fixed = budget(
        json!([{"type":"FixedWindowCallRatePolicy","period":"PT50S","call_limit":5,"matchers":[]}]),
    );
    let reset = (BASE + 20).to_string();
    // No calls left: the next request waits for the declared reset time.
    let mut replies = pages(2);
    replies[0].1 = vec![
        ("ratelimit-remaining", "0".into()),
        ("ratelimit-reset", reset.clone()),
    ];
    let (outcome, times) = budget_times(fixed.clone(), replies);
    outcome.unwrap();
    assert_eq!(times, vec![0.0, 20.0]);
    // Without a reset header, the window's own end.
    let mut replies = pages(2);
    replies[0].1 = vec![("ratelimit-remaining", "0".into())];
    assert_eq!(budget_times(fixed.clone(), replies).1, vec![0.0, 50.0]);
    // Declared header names and rate-limit statuses.
    let mut custom = fixed.clone();
    custom["ratelimit_remaining_header"] = json!("X-Left");
    custom["status_codes_for_ratelimit_hit"] = json!([503]);
    let mut replies = pages(3);
    replies[0].1 = vec![("x-left", "4".into())];
    replies.insert(1, status(503, vec![]));
    let (outcome, times) = budget_times(custom, replies);
    outcome.unwrap();
    // The 503 empties the window; its retry waits one second, then the window.
    assert_eq!(times, vec![0.0, 0.0, 50.0, 50.0]);
    // A malformed value is ignored.
    let mut replies = pages(2);
    replies[0].1 = vec![
        ("ratelimit-remaining", "CANARY".into()),
        ("ratelimit-reset", "-1".into()),
    ];
    assert_eq!(budget_times(fixed, replies).1, vec![0.0, 0.0]);
    // A 429 fills a moving window.
    let moving = budget(
        json!([{"type":"MovingWindowCallRatePolicy","rates":[{"limit":5,"interval":"PT40S"}],"matchers":[]}]),
    );
    let mut replies = pages(2);
    replies.insert(0, status(429, vec![]));
    let (outcome, times) = budget_times(moving, replies);
    outcome.unwrap();
    assert_eq!(times, vec![0.0, 40.0, 40.0]);
}

#[test]
fn api_budget_validation_and_compilation_agree() {
    let fixed =
        json!({"type":"FixedWindowCallRatePolicy","period":"PT1M","call_limit":10,"matchers":[]});
    let accepted = [
        budget(json!([])),
        budget(
            json!([fixed.clone(), {"type":"UnlimitedCallRatePolicy","matchers":[{"method":"GET"}]}]),
        ),
        // A real manifest names the component on the matcher.
        budget(
            json!([{"type":"UnlimitedCallRatePolicy","matchers":[{"type":"HttpRequestRegexMatcher","url_path_pattern":"^(/api)?/v[12]/"}]}]),
        ),
        // The CDK reads a matcher as text, so one that names a template matches nothing.
        budget(
            json!([{"type":"UnlimitedCallRatePolicy","matchers":[{"params":{"a":"{{ config['factor'] }}"}}]}]),
        ),
        json!({"type":"HTTPAPIBudget","policies":[{"type":"MovingWindowCallRatePolicy",
            "rates":[{"limit":"{{ config['calls'] }}","interval":"P1D"}],
            "matchers":[{"url_base":"https://api.example.invalid/","url_path_pattern":"^/v1/","params":{"a":"b"},"headers":{"X-A":"b"},"weight":2}]}],
            "ratelimit_reset_header":"X-Reset","ratelimit_remaining_header":"X-Left","status_codes_for_ratelimit_hit":[429,503]}),
    ];
    for b in accepted {
        let (source, connection) = with_budget(b);
        assert_agreement(&source, &connection, None);
    }
    let policy = "RNL-API-BUDGET-POLICY-INVALID";
    let matcher = "RNL-API-BUDGET-MATCHER-UNSUPPORTED";
    let with = |key: &str, value: Value| {
        let mut f = fixed.clone();
        f[key] = value;
        budget(json!([f]))
    };
    let rejected = [
        (
            json!({"type":"HTTPAPIBudget","policies":[],"ratelimit_reset_header":"bad header"}),
            "RNL-API-BUDGET-UNSUPPORTED",
        ),
        (
            json!({"type":"HTTPAPIBudget","policies":[],"status_codes_for_ratelimit_hit":[700]}),
            "RNL-API-BUDGET-UNSUPPORTED",
        ),
        (with("call_limit", json!(0)), policy),
        (with("period", json!("P1M")), policy),
        (with("period", json!("PT0S")), policy),
        (with("matchers", json!([{"weight":11}])), policy),
        (
            budget(json!([{"type":"MovingWindowCallRatePolicy","rates":[],"matchers":[]}])),
            policy,
        ),
        (
            budget(
                json!([{"type":"MovingWindowCallRatePolicy","rates":[{"limit":1,"interval":"PT1S","burst":2}],"matchers":[]}]),
            ),
            policy,
        ),
        (
            with(
                "matchers",
                json!([{"url_base":"https://api.example.invalid/v1"}]),
            ),
            matcher,
        ),
        (
            with(
                "matchers",
                json!([{"url_base":"ftp://api.example.invalid"}]),
            ),
            matcher,
        ),
        (with("matchers", json!([{"params":{"a":1}}])), matcher),
        (with("matchers", json!([{"method":"G ET"}])), matcher),
        (with("matchers", json!([{"type":"Other"}])), matcher),
        (with("matchers", json!([{"type":1}])), matcher),
        (
            with("matchers", json!([{"url_path_pattern":"(?<=x)"}])),
            "RNL-API-BUDGET-REGEX-INVALID",
        ),
        (
            budget(
                json!([{"type":"MovingWindowCallRatePolicy","rates":[{"limit":"{{ config['secret_wait'] }}","interval":"PT1S"}],"matchers":[]}]),
            ),
            "RNL-API-BUDGET-TEMPLATE-UNSUPPORTED",
        ),
    ];
    for (b, code) in rejected {
        let (source, connection) = with_budget(b);
        assert_agreement(&source, &connection, Some(code));
    }
}

// The conditional expression is read only by the engine.
#[test]
fn budget_template_reading_a_plain_leaf_of_a_secret_holding_object_renders() {
    // `credentials` holds a secret, so it is a secret read as a whole; its `auth_type` leaf is not.
    let is_secret = |path: &str| path == "credentials" || path == "credentials.client_secret";
    let config = json!({"credentials": {"auth_type": "Service", "client_secret": "CANARY"}});
    let config = config.as_object().unwrap();
    let gmail =
        "{{ 6000 if (config.get('credentials') or {}).get('auth_type') == 'Service' else 15000 }}";
    assert_eq!(
        render_config(gmail, config, &is_secret).as_deref(),
        Some("6000")
    );
    // The same shape that reads the secret leaf stays refused.
    let secret = "{{ 6000 if (config.get('credentials') or {}).get('client_secret') else 15000 }}";
    assert_eq!(render_config(secret, config, &is_secret), None);
}

#[test]
fn token_endpoint_retries_keep_their_constant_one_second_backoff() {
    let rule = token_endpoint_rule();
    assert!(matches!(rule.backoff.as_ref(), [Strategy::Constant(d)] if *d == TOKEN_RETRY_DELAY));
    assert_eq!(rule.retries, 5);
}

// --- review fixes -------------------------------------------------------

#[test]
fn a_retry_filter_without_strategies_uses_the_cdk_default_backoff() {
    let (mut source, connection) = documents(json!([]));
    source["streams"][0]["retriever"]["requester"]["error_handler"]
        .as_object_mut()
        .unwrap()
        .remove("backoff_strategies");
    let (outcome, http, _) = run_with(
        &source,
        &connection,
        vec![status(503, vec![]), status(503, vec![]), ok()],
        &Limits::default(),
    );
    outcome.unwrap();
    assert_eq!(http.times(), vec![0.0, 1.0, 3.0]);
}

#[test]
fn computed_waits_never_drop_below_one_second() {
    for (strategies, header) in [
        (
            json!([{"type":"WaitTimeFromHeader","header":"Retry-After"}]),
            "0.0000000001",
        ),
        (
            json!([{"type":"ExponentialBackoffStrategy","factor":0.0001}]),
            "",
        ),
        (
            json!([{"type":"WaitUntilTimeFromHeader","header":"Retry-After","min_wait":0.001}]),
            "",
        ),
    ] {
        let headers = if header.is_empty() {
            vec![]
        } else {
            vec![("retry-after", header)]
        };
        let (outcome, http, _) = run(
            strategies.clone(),
            vec![status(429, headers.clone()), status(429, headers), ok()],
        );
        outcome.unwrap();
        assert_eq!(http.times(), vec![0.0, 1.0, 2.0], "{strategies}");
    }
}

#[test]
fn header_regexes_search_anywhere_in_the_value() {
    let reset = (BASE + 8).to_string();
    let (_, http, _) = run(
        json!([{"type":"WaitUntilTimeFromHeader","header":"X-Reset","regex":"[0-9]+"}]),
        vec![
            (429, vec![("x-reset", format!("reset={reset}"))], json!({})),
            ok(),
        ],
    );
    assert_eq!(http.times(), vec![0.0, 8.0]);
    let (_, http, _) = run(
        json!([{"type":"WaitTimeFromHeader","header":"X-Wait","regex":"[0-9]+"}]),
        vec![status(429, vec![("x-wait", "wait 4 seconds")]), ok()],
    );
    assert_eq!(http.times(), vec![0.0, 4.0]);
}

#[test]
fn reset_headers_read_small_values_as_delta_seconds_and_ignore_past_ones() {
    let fixed = budget(
        json!([{"type":"FixedWindowCallRatePolicy","period":"PT50S","call_limit":5,"matchers":[]}]),
    );
    for (reset, waited) in [
        // Delta-seconds.
        ("20".to_owned(), 20.0),
        // A past epoch, or zero, leaves the window's own period.
        ((BASE - 30).to_string(), 50.0),
        ("0".to_owned(), 50.0),
    ] {
        let mut replies = pages(2);
        replies[0].1 = vec![
            ("ratelimit-remaining", "0".into()),
            ("ratelimit-reset", reset.clone()),
        ];
        let (outcome, times) = budget_times(fixed.clone(), replies);
        outcome.unwrap();
        assert_eq!(times, vec![0.0, waited], "{reset}");
    }
}

#[test]
fn a_moving_window_hit_waits_for_its_shortest_rate() {
    let moving = budget(json!([{"type":"MovingWindowCallRatePolicy",
        "rates":[{"limit":10,"interval":"PT1S"},{"limit":10000,"interval":"P1D"}],"matchers":[]}]));
    let mut replies = pages(2);
    replies.insert(0, status(429, vec![]));
    let (outcome, times) = budget_times(moving, replies);
    outcome.unwrap();
    // The retry's 1 s backoff already lets the shortest window free.
    assert_eq!(times, vec![0.0, 1.0, 1.0]);
}

#[test]
fn backoff_and_budget_waits_stop_on_cancellation() {
    struct CancelAt(TestClock, f64);
    impl CancellationPort for CancelAt {
        fn is_cancelled(&self) -> bool {
            self.0.elapsed_secs() >= self.1
        }
    }
    let backoff = documents(json!([{"type":"ExponentialBackoffStrategy","factor":10}]));
    let budgeted = with_budget(budget(json!([
        {"type":"FixedWindowCallRatePolicy","period":"PT30S","call_limit":1,"matchers":[]}])));
    let response = documents(
        json!([{"type":"WaitTimeFromResponse", "wait_time_in_seconds":"{{ headers.get('Wait', '20') }}"}]),
    );
    for (source, connection) in [backoff, budgeted, response] {
        let plan = compile(&source, &connection).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![status(503, vec![]), ok(), ok()]);
        let outcome = plan.execute_with_cursor_state(
            &mut http,
            &mut NoSecrets,
            &mut clock.clone(),
            &mut DiscardSink,
            &budget_limits(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            false,
            None,
            Some(&CancelAt(clock.clone(), 5.0)),
        );
        assert!(matches!(outcome, Err(ExecutionError::Cancelled)));
        assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 5.0));
    }
}

#[test]
fn source_failures_retain_status_category_action_and_attempts() {
    let (mut source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    source["streams"][0]["retriever"]["requester"]["error_handler"]["response_filters"] = json!([]);
    for (code, category, action) in [
        (
            400,
            SourceHttpFailureCategory::SystemError,
            SourceHttpAction::Fail,
        ),
        (
            401,
            SourceHttpFailureCategory::ConfigError,
            SourceHttpAction::Fail,
        ),
        (
            403,
            SourceHttpFailureCategory::ConfigError,
            SourceHttpAction::Fail,
        ),
        (
            404,
            SourceHttpFailureCategory::SystemError,
            SourceHttpAction::Fail,
        ),
        (
            405,
            SourceHttpFailureCategory::SystemError,
            SourceHttpAction::Fail,
        ),
        (
            408,
            SourceHttpFailureCategory::TransientError,
            SourceHttpAction::Retry,
        ),
        (
            429,
            SourceHttpFailureCategory::TransientError,
            SourceHttpAction::RateLimited,
        ),
        (
            503,
            SourceHttpFailureCategory::TransientError,
            SourceHttpAction::Retry,
        ),
        (
            409,
            SourceHttpFailureCategory::SystemError,
            SourceHttpAction::Retry,
        ),
        (
            422,
            SourceHttpFailureCategory::SystemError,
            SourceHttpAction::Retry,
        ),
        (
            501,
            SourceHttpFailureCategory::SystemError,
            SourceHttpAction::Retry,
        ),
        (
            599,
            SourceHttpFailureCategory::SystemError,
            SourceHttpAction::Retry,
        ),
    ] {
        let limits = Limits {
            retries: 1,
            ..Limits::default()
        };
        let replies = vec![status(code, vec![("authorization", "CANARY-header")]); 2];
        let (result, http, _) = run_with(&source, &connection, replies, &limits);
        let error = result.err().unwrap();
        let diagnostic = error.source_http_diagnostic().unwrap();
        let exhausted = action != SourceHttpAction::Fail;
        assert_eq!(
            diagnostic,
            &SourceHttpDiagnostic {
                status: Some(code),
                category,
                action,
                attempts: if exhausted { 2 } else { 1 },
                retry_exhausted: exhausted,
                stop_reason: None,
                request_id: None,
            }
        );
        assert_eq!(http.sent.len(), diagnostic.attempts as usize);
        assert!(diagnostic.is_valid());
        let value = serde_json::to_value(diagnostic).unwrap();
        assert!(!value.to_string().contains("CANARY"));
        assert_eq!(
            serde_json::from_value::<SourceHttpDiagnostic>(value).unwrap(),
            *diagnostic
        );
    }
}

#[test]
fn configured_failure_type_only_overrides_fail_and_messages_never_escape() {
    for (action, category) in [
        ("FAIL", SourceHttpFailureCategory::ConfigError),
        ("RETRY", SourceHttpFailureCategory::TransientError),
        ("RATE_LIMITED", SourceHttpFailureCategory::TransientError),
    ] {
        let (mut source, connection) = documents(json!([
            {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
        ]));
        let handler = &mut source["streams"][0]["retriever"]["requester"]["error_handler"];
        handler["max_retries"] = json!(0);
        handler["response_filters"] = json!([{
            "type":"HttpResponseFilter", "http_codes":[429], "action":action,
            "failure_type":"config_error", "error_message":"CANARY-manifest {{ response.token }}"
        }]);
        let (result, _, _) = run_with(
            &source,
            &connection,
            vec![(429, vec![], json!({"token":"CANARY-body"}))],
            &Limits::default(),
        );
        let error = result.err().unwrap();
        assert_eq!(error.source_http_diagnostic().unwrap().category, category);
        assert!(
            !format!(
                "{error:?} {error} {}",
                serde_json::to_string(&error).unwrap()
            )
            .contains("CANARY")
        );
    }
}

#[test]
fn composite_decisions_preserve_continue_actions_first_cap_and_flattened_backoffs() {
    for continued in ["FAIL", "RATE_LIMITED", "REFRESH_TOKEN_THEN_RETRY"] {
        let handler = json!({"type":"CompositeErrorHandler","error_handlers":[
            {"type":"DefaultErrorHandler","max_retries":1,
             "response_filters":[{"type":"HttpResponseFilter","http_codes":[429],"action":continued}],
             "backoff_strategies":[{"type":"WaitTimeFromHeader","header":"x-wait"}]},
            {"type":"DefaultErrorHandler","max_retries":9,
             "response_filters":[{"type":"HttpResponseFilter","http_codes":[429],"action":"RETRY"}],
             "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":2}]}
        ]});
        let compiled = super::rules(&handler, &serde_json::Map::new(), &|_| false).unwrap();
        let response = HttpResponse {
            status: 429,
            headers: BTreeMap::new(),
            body: vec![],
        };
        let resolved =
            super::resolve_response(&compiled, &response, "https://example.invalid/items").unwrap();
        assert_eq!(resolved.action, SourceHttpAction::Retry, "{continued}");
        assert_eq!(resolved.rule.retries, 1);
        assert_eq!(
            resolved
                .rule
                .retry_wait(0, Some(&response), TestClock::default().now())
                .unwrap()
                .0,
            Duration::from_secs(2)
        );
        // A header recognized by the first child wins for a retry selected by the second.
        let response = HttpResponse {
            headers: BTreeMap::from([("x-wait".into(), "3".into())]),
            ..response
        };
        assert_eq!(
            resolved
                .rule
                .retry_wait(0, Some(&response), TestClock::default().now())
                .unwrap()
                .0,
            Duration::from_secs(3)
        );
    }
}

#[test]
fn composite_default_fallback_can_stop_before_a_later_explicit_filter() {
    let handler = json!({"type":"CompositeErrorHandler","error_handlers":[
        {"type":"DefaultErrorHandler"},
        {"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","http_codes":[409,429],"action":"IGNORE"}]}
    ]});
    let compiled = super::rules(&handler, &serde_json::Map::new(), &|_| false).unwrap();
    for (status, expected) in [
        (409, SourceHttpAction::Retry),
        (429, SourceHttpAction::Ignore),
    ] {
        let response = HttpResponse {
            status,
            headers: BTreeMap::new(),
            body: vec![],
        };
        assert_eq!(
            super::resolve_response(&compiled, &response, "https://example.invalid/items")
                .unwrap()
                .action,
            expected
        );
    }
}

#[test]
fn source_diagnostic_rejects_unbounded_persisted_evidence() {
    let mut diagnostic = super::transport_diagnostic(1);
    assert!(diagnostic.is_valid());
    for status in [0, 99, 1000, u16::MAX] {
        diagnostic.status = Some(status);
        assert!(!diagnostic.is_valid());
    }
    diagnostic.status = Some(429);
    for attempts in [0, 10_001, u32::MAX] {
        diagnostic.attempts = attempts;
        assert!(!diagnostic.is_valid());
    }
    diagnostic.attempts = 1;
    for action in [
        SourceHttpAction::Success,
        SourceHttpAction::Ignore,
        SourceHttpAction::ResetPagination,
        SourceHttpAction::ReducePageSize,
        SourceHttpAction::SplitRequestWindow,
    ] {
        diagnostic.action = action;
        assert!(!diagnostic.is_valid());
    }
    assert!(serde_json::from_value::<SourceHttpDiagnostic>(json!({
        "status":429,"category":"provider_supplied","action":"RETRY","attempts":1,"retry_exhausted":false
    })).is_err());
}

#[test]
fn the_shared_retry_attempt_cap_retains_the_current_page_failure() {
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    let limits = Limits {
        retries: 1,
        ..Limits::default()
    };
    let (result, http, _) = run_with(
        &paged(source),
        &connection,
        vec![status(503, vec![]), ok(), status(429, vec![])],
        &limits,
    );
    let error = result.err().unwrap();
    assert_eq!(
        error.source_http_diagnostic(),
        Some(&SourceHttpDiagnostic {
            status: Some(429),
            category: SourceHttpFailureCategory::TransientError,
            action: SourceHttpAction::Retry,
            attempts: 1,
            retry_exhausted: true,
            stop_reason: None,
            request_id: None,
        })
    );
    assert_eq!(http.sent.len(), 3);
}

#[test]
fn a_request_limit_remains_distinct_from_retry_attempt_exhaustion() {
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    let limits = Limits {
        requests: 1,
        retries: 1,
        ..Limits::default()
    };
    let (result, http, _) = run_with(
        &source,
        &connection,
        vec![status(503, vec![]), ok()],
        &limits,
    );
    assert!(
        result
            .as_ref()
            .err()
            .is_some_and(|error| matches!(error.primary_error(), ExecutionError::Budget))
    );
    assert_eq!(http.sent.len(), 1);
}

#[test]
fn explicit_redirect_filters_preserve_manifest_decisions_without_following_urls() {
    for (action, expected) in [
        ("SUCCESS", SourceHttpAction::Success),
        ("IGNORE", SourceHttpAction::Ignore),
        ("RETRY", SourceHttpAction::Retry),
    ] {
        let handler = json!({"type":"DefaultErrorHandler","response_filters":[
            {"type":"HttpResponseFilter","http_codes":[302],"action":action}
        ]});
        let compiled = super::rules(&handler, &serde_json::Map::new(), &|_| false).unwrap();
        let response = HttpResponse {
            status: 302,
            headers: BTreeMap::new(),
            body: vec![],
        };
        assert_eq!(
            super::resolve_response(&compiled, &response, "https://example.invalid/items")
                .unwrap()
                .action,
            expected
        );
    }
}

#[test]
fn default_and_composite_filters_share_one_ordered_backoff_allocation() {
    fn assert_shared(rules: &[super::Rule], expected: &[u64]) {
        assert!(rules.len() > 1);
        let backoff = &rules[0].backoff;
        assert!(
            rules
                .iter()
                .all(|rule| std::sync::Arc::ptr_eq(backoff, &rule.backoff))
        );
        let cloned = rules.to_vec();
        assert!(
            cloned
                .iter()
                .all(|rule| std::sync::Arc::ptr_eq(backoff, &rule.backoff))
        );
        let seconds = backoff
            .iter()
            .map(|strategy| match strategy {
                Strategy::Constant(delay) => delay.as_secs(),
                _ => panic!("the fixture declares only constant strategies"),
            })
            .collect::<Vec<_>>();
        assert_eq!(seconds, expected);
    }
    fn handler(offset: u64) -> Value {
        json!({"type":"DefaultErrorHandler","max_retries":1,
            "response_filters":[
                {"type":"HttpResponseFilter","http_codes":[429],"action":"RETRY"},
                {"type":"HttpResponseFilter","http_codes":[503],"action":"FAIL"},
                {"type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"}
            ],
            "backoff_strategies":[
                {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":offset},
                {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":offset+1}
            ]
        })
    }
    let rules = super::rules(&handler(0), &serde_json::Map::new(), &|_| false).unwrap();
    assert_shared(&rules, &[0, 1]);
    let composite = json!({"type":"CompositeErrorHandler",
        "error_handlers":(0..32).map(|index| handler(index*2)).collect::<Vec<_>>()});
    let rules = super::rules(&composite, &serde_json::Map::new(), &|_| false).unwrap();
    assert_eq!(rules.len(), 32 * 4);
    assert_shared(&rules, &(0..64).collect::<Vec<_>>());
    // Sharing must leave the first usable strategy and first child's cap unchanged.
    assert_eq!(
        rules
            .last()
            .unwrap()
            .retry_wait(0, None, TestClock::default().now())
            .unwrap()
            .0,
        Duration::ZERO
    );
    assert!(rules.iter().all(|rule| rule.retries == 1));
}

#[test]
fn extension_statuses_retry_and_retain_valid_bounded_diagnostics() {
    let (mut source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    source["streams"][0]["retriever"]["requester"]["error_handler"]["response_filters"] = json!([]);
    for code in [600, 999] {
        let (result, http, _) = run_with(
            &source,
            &connection,
            vec![status(code, vec![]), ok()],
            &Limits::default(),
        );
        assert_eq!(result.unwrap().report.records, 1);
        assert_eq!(http.sent.len(), 2);
        let (result, http, _) = run_with(
            &source,
            &connection,
            vec![status(code, vec![])],
            &Limits {
                retries: 0,
                ..Limits::default()
            },
        );
        let error = result.err().unwrap();
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(
            diagnostic,
            &SourceHttpDiagnostic {
                status: Some(code),
                category: SourceHttpFailureCategory::SystemError,
                action: SourceHttpAction::Retry,
                attempts: 1,
                retry_exhausted: true,
                stop_reason: None,
                request_id: None,
            }
        );
        assert!(diagnostic.is_valid());
        assert_eq!(
            serde_json::from_value::<SourceHttpDiagnostic>(
                serde_json::to_value(diagnostic).unwrap()
            )
            .unwrap(),
            *diagnostic
        );
        assert_eq!(http.sent.len(), 1);
    }
}

#[test]
fn bounded_retry_stops_keep_http_context_without_another_effect() {
    for (strategy, limits, primary) in [
        (
            json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}),
            Limits {
                retry_delay: Duration::from_secs(2),
                ..Limits::default()
            },
            ExecutionError::Budget,
        ),
        (
            json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}),
            Limits {
                elapsed: Duration::from_secs(2),
                ..Limits::default()
            },
            ExecutionError::Deadline,
        ),
        (
            json!({"type":"WaitTimeFromHeader","header":"Retry-After"}),
            Limits {
                retry_delay: Duration::from_secs(2),
                ..Limits::default()
            },
            ExecutionError::WaitExceedsBudget,
        ),
        (
            json!({"type":"WaitTimeFromHeader","header":"Retry-After","max_waiting_time_in_seconds":2}),
            Limits::default(),
            ExecutionError::WaitExceedsMaximum,
        ),
    ] {
        let (source, connection) = documents(json!([strategy]));
        let (result, http, clock) = run_with(
            &source,
            &connection,
            vec![
                status(
                    429,
                    vec![("retry-after", "3"), ("authorization", "CANARY-header")],
                ),
                ok(),
            ],
            &limits,
        );
        let error = result.err().unwrap();
        assert_eq!(error.primary_error(), &primary);
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(diagnostic.status, Some(429));
        assert_eq!(diagnostic.action, SourceHttpAction::Retry);
        assert_eq!(diagnostic.attempts, 1);
        assert!(!diagnostic.retry_exhausted);
        assert_eq!(
            diagnostic.stop_reason,
            Some(match primary {
                ExecutionError::Budget => SourceHttpStopReason::Budget,
                ExecutionError::Deadline => SourceHttpStopReason::Deadline,
                ExecutionError::WaitExceedsBudget => SourceHttpStopReason::WaitExceedsBudget,
                ExecutionError::WaitExceedsMaximum => SourceHttpStopReason::WaitExceedsMaximum,
                _ => unreachable!(),
            })
        );
        assert!(diagnostic.is_valid());
        assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 0.0));
        assert!(!format!("{error:?} {error}").contains("CANARY"));
    }
}

#[test]
fn a_completed_retry_wait_preserves_context_at_request_and_byte_bounds() {
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}
    ]));
    for limits in [
        Limits {
            requests: 1,
            ..Limits::default()
        },
        Limits {
            total_bytes: 2,
            ..Limits::default()
        },
    ] {
        let (result, http, clock) = run_with(
            &source,
            &connection,
            vec![status(503, vec![]), ok()],
            &limits,
        );
        let error = result.err().unwrap();
        assert_eq!(error.primary_error(), &ExecutionError::Budget);
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(diagnostic.status, Some(503));
        assert_eq!(diagnostic.attempts, 1);
        assert!(!diagnostic.retry_exhausted);
        assert!(diagnostic.stop_reason.is_some());
        assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 1.0));
    }
}

#[test]
fn a_completed_retry_wait_preserves_context_when_the_clock_reaches_the_deadline() {
    struct LateWake(TestClock);
    impl Clock for LateWake {
        fn now(&self) -> DateTime<Utc> {
            self.0.now()
        }
        fn elapsed(&self) -> Duration {
            self.0.elapsed()
        }
        fn sleep(&mut self, wait: Duration) {
            self.0.sleep(wait + Duration::from_secs(1));
        }
    }
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}
    ]));
    let plan = compile(&source, &connection).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![status(503, vec![]), ok()]);
    let error = plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut LateWake(clock.clone()),
            &mut DiscardSink,
            &Limits {
                elapsed: Duration::from_secs(2),
                ..Limits::default()
            },
            Mode::Extract,
            &BTreeMap::new(),
        )
        .err()
        .unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Deadline);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.status, Some(503));
    assert_eq!(diagnostic.attempts, 1);
    assert!(!diagnostic.retry_exhausted);
    assert!(diagnostic.stop_reason.is_some());
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 2.0));
}

#[test]
fn a_successful_page_discards_retry_context_before_later_budget_stops() {
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    let (result, http, _) = run_with(
        &paged(source),
        &connection,
        vec![status(503, vec![]), ok(), ok()],
        &Limits {
            requests: 2,
            ..Limits::default()
        },
    );
    let error = result.err().unwrap();
    assert_eq!(error, ExecutionError::Budget);
    assert!(error.source_http_diagnostic().is_none());
    assert_eq!(http.sent.len(), 2);
}

#[test]
fn a_bound_before_any_http_attempt_has_no_context() {
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    let (result, http, clock) = run_with(
        &source,
        &connection,
        vec![ok()],
        &Limits {
            elapsed: Duration::ZERO,
            ..Limits::default()
        },
    );
    let error = result.err().unwrap();
    assert!(error.source_http_diagnostic().is_none());
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (0, 0.0));
}

#[test]
fn an_oversized_success_replaces_stale_failure_before_predicates_are_evaluated() {
    let (mut source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    source["streams"][0]["retriever"]["requester"]["error_handler"]["response_filters"] = json!([
        {"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"},
        {"type":"HttpResponseFilter","predicate":"{{ response.get('items', []) }}","action":"FAIL"}
    ]);
    let (result, http, _) = run_with(
        &source,
        &connection,
        vec![status(503, vec![]), ok()],
        &Limits {
            response_bytes: 2,
            ..Limits::default()
        },
    );
    let error = result.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Budget);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.status, Some(200));
    assert_eq!(diagnostic.action, SourceHttpAction::Success);
    assert_eq!(diagnostic.attempts, 2);
    assert!(!diagnostic.retry_exhausted);
    assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Budget));
    assert!(diagnostic.is_valid());
    assert_eq!(http.sent.len(), 2);
}

#[test]
fn a_transport_retry_wait_stop_retains_absent_status_and_actual_attempts() {
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}
    ]));
    let (result, http, clock) = run_with(
        &source,
        &connection,
        vec![],
        &Limits {
            retry_delay: Duration::from_secs(2),
            ..Limits::default()
        },
    );
    let error = result.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Budget);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.status, None);
    assert_eq!(diagnostic.attempts, 1);
    assert_eq!(diagnostic.action, SourceHttpAction::Retry);
    assert!(!diagnostic.retry_exhausted);
    assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Budget));
    assert!(diagnostic.is_valid());
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 0.0));
}

#[test]
fn response_budget_metadata_uses_current_status_and_actual_attempts() {
    struct ResponseBudget(Http, u16);
    impl HttpPort for ResponseBudget {
        fn send(
            &mut self,
            request: &HttpRequest,
            limit: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            match self.0.send(request, limit, timeout) {
                Err(ExecutionError::Http) => {
                    Err(ExecutionError::HttpResponseBudget { status: self.1 })
                }
                other => other,
            }
        }
    }
    let (source, connection) = documents(json!([
        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
    ]));
    let plan = compile(&source, &connection).unwrap();
    for current_status in [200, 503] {
        for earlier_failure in [false, true] {
            let clock = TestClock::default();
            let replies = if earlier_failure {
                vec![status(503, vec![])]
            } else {
                vec![]
            };
            let mut http = ResponseBudget(Http::new(&clock, replies), current_status);
            let error = plan
                .execute(
                    &mut http,
                    &mut NoSecrets,
                    &mut clock.clone(),
                    &mut DiscardSink,
                    &Limits::default(),
                    Mode::Extract,
                    &BTreeMap::new(),
                )
                .err()
                .unwrap();
            assert_eq!(error.primary_error(), &ExecutionError::Budget);
            let diagnostic = error.source_http_diagnostic().unwrap();
            assert_eq!(diagnostic.status, Some(current_status));
            assert_eq!(
                diagnostic.action,
                if current_status == 200 {
                    SourceHttpAction::Success
                } else {
                    SourceHttpAction::Retry
                }
            );
            assert_eq!(diagnostic.attempts, 1 + u32::from(earlier_failure));
            assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Budget));
            assert!(!diagnostic.retry_exhausted);
            assert!(diagnostic.is_valid());
            assert_eq!(http.0.sent.len(), diagnostic.attempts as usize);
            assert_eq!(clock.elapsed_secs(), 0.0);
        }
    }
}
