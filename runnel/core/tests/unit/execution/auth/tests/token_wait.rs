//! The wait between token endpoint attempts: the server's `Retry-After` when it sends one,
//! otherwise the default backoff (1, 2, 4 s and on), inside the run's retry budgets.
use super::*;
use crate::execution::SourceHttpStopReason;

fn headers(name: &str, value: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(name.to_owned(), value.to_owned())])
}

/// A run whose token endpoint answers `replies` (the last one a token, then a page).
fn exchange(
    replies: Vec<(u16, Value)>,
    reply_headers: Vec<BTreeMap<String, String>>,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, Http, TestClock) {
    let clock = TestClock::default();
    let mut http = Http::new(&clock, replies);
    http.reply_headers = reply_headers.into();
    let (outcome, _) = run(
        &plan(refresh_grant(), GRANT_SECRETS),
        &mut http,
        &clock,
        limits,
    );
    (outcome, http, clock)
}

#[test]
fn a_token_endpoint_retry_after_sets_the_wait_not_one_second() {
    for (status, value, wait) in [
        (429, "3", 3),
        (503, "2", 2),
        // Any 5xx the endpoint retries may carry one.
        (502, "5", 5),
        // An HTTP date is a wait too: five seconds past the fake clock's start.
        (429, "Mon, 21 Sep 2026 14:13:25 GMT", 5),
    ] {
        let (outcome, http, clock) = exchange(
            vec![
                (status, json!({})),
                token("CANARY-ACCESS-1", json!(3600)),
                page(1),
            ],
            vec![headers("retry-after", value)],
            &Limits::default(),
        );
        let report = outcome.unwrap().report;
        assert_eq!(
            (report.requests, report.retries),
            (3, 1),
            "{status} {value}"
        );
        assert_eq!(http.sent.len(), 3, "{status} {value}");
        assert_eq!(clock.now.get(), wait, "{status} {value}");
    }
}

#[test]
fn a_token_endpoint_without_retry_after_backs_off_one_two_four_seconds() {
    let (outcome, http, clock) = exchange(
        vec![
            (429, json!({})),
            (429, json!({})),
            (503, json!({})),
            token("CANARY-ACCESS-1", json!(3600)),
            page(1),
        ],
        Vec::new(),
        &Limits::default(),
    );
    let report = outcome.unwrap().report;
    assert_eq!((report.requests, report.retries), (5, 3));
    assert_eq!(http.sent.len(), 5);
    assert_eq!(clock.now.get(), 1 + 2 + 4);
}

#[test]
fn a_token_endpoint_retry_after_past_the_retry_budget_fails_before_sleeping() {
    let (outcome, http, clock) = exchange(
        vec![(429, json!({"error":"CANARY-detail"})); 3],
        vec![headers("retry-after", "60")],
        &Limits::default(),
    );
    let error = outcome.err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::WaitExceedsBudget);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(429), 1));
    assert_eq!(
        diagnostic.stop_reason,
        Some(SourceHttpStopReason::WaitExceedsBudget)
    );
    assert_eq!(http.sent.len(), 1);
    assert_eq!(clock.now.get(), 0);
    assert_clean(&format!("{error} {error:?}"));
    // The same wait fits a budget that holds it.
    let limits = Limits {
        retry_delay: Duration::from_secs(120),
        elapsed: Duration::from_secs(600),
        ..Limits::default()
    };
    let (outcome, _, clock) = exchange(
        vec![
            (429, json!({})),
            token("CANARY-ACCESS-1", json!(3600)),
            page(1),
        ],
        vec![headers("retry-after", "60")],
        &limits,
    );
    outcome.unwrap();
    assert_eq!(clock.now.get(), 60);
}
