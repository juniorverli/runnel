//! The retry policy the owner set on 2026-11-18 (review decisions D-02, D-03 and D-06): a cap on
//! retries per request and another per run, no retry of a failure that cannot recover, `Retry-After`
//! honored by default, and jitter on the default backoff. The fake clock and a scripted source of
//! randomness replace every real wait and every random draw.
use super::status_table_tests::{
    Step, assert_diagnostic, drive, drive_with, error_reply, fast, manifest, ok_step, reply,
};
use super::*;
use SourceHttpAction::{Fail, Retry};
use SourceHttpFailureCategory::{SystemError, TransientError};

// --- D-03: a failure that cannot recover is not retried ---------------------------------------

#[test]
fn d03_410_413_414_and_415_fail_at_once_without_spending_the_retry_budget() {
    for status in [410, 413, 414, 415] {
        let run = drive(Some(fast()), vec![error_reply(status), ok_step()]);
        assert_eq!(
            (run.requests(), run.retries(), run.waited()),
            (1, 0, 0.0),
            "{status}"
        );
        assert_eq!(run.code(), "RNL-SOURCE-HTTP", "{status}");
        assert_diagnostic(&run, Some(status), SystemError, Fail, 1, false);
        assert_eq!(
            run.diagnostic().canonical_message(),
            "Source HTTP request failed.",
            "{status}"
        );
    }
}

#[test]
fn d03_a_manifest_filter_can_still_ask_for_a_retry_of_those_statuses() {
    let handler = json!({"type":"DefaultErrorHandler","max_retries":2,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[410,413,414,415],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]});
    for status in [410, 413, 414, 415] {
        let run = drive(Some(handler.clone()), vec![error_reply(status), ok_step()]);
        assert_eq!(
            (run.requests(), run.retries(), run.waited(), run.records()),
            (2, 1, 1.0, 2),
            "{status}"
        );
    }
}

#[test]
fn d03_a_certificate_error_is_not_retried() {
    // The adapter reports an unknown issuer, an expired certificate or a wrong host name as
    // `HttpCertificate`; each would fail again on the next attempt.
    let run = drive(
        Some(fast()),
        vec![Step::Fail(ExecutionError::HttpCertificate), ok_step()],
    );
    assert_eq!((run.requests(), run.retries(), run.waited()), (1, 0, 0.0));
    assert_eq!(run.code(), "RNL-EXECUTION-HTTP-CERTIFICATE");
    assert!(run.error().source_http_diagnostic().is_none());
}

// --- D-02: five retries per request, twenty per run -------------------------------------------

fn flat(max_retries: u64) -> Value {
    json!({"type":"DefaultErrorHandler","max_retries":max_retries,
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]})
}

#[test]
fn d02_one_request_retries_at_most_five_times_whatever_the_manifest_declares() {
    // 503 for ever: the manifest allows ten retries, the per-request cap is five.
    let steps = || (0..12).map(|_| error_reply(503)).collect::<Vec<_>>();
    let run = drive(Some(flat(10)), steps());
    assert_eq!((run.requests(), run.retries(), run.waited()), (6, 5, 5.0));
    assert_eq!(run.code(), "RNL-SOURCE-HTTP");
    assert_diagnostic(&run, Some(503), TransientError, Retry, 6, true);
    // A manifest that asks for fewer keeps its own number.
    let run = drive(Some(flat(2)), steps());
    assert_eq!((run.requests(), run.retries()), (3, 2));
    // The default handler declares five.
    let run = drive_with(
        manifest(
            Some(json!({"type":"DefaultErrorHandler",
                "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]})),
            false,
        ),
        steps(),
        &Limits::default(),
    );
    assert_eq!((run.requests(), run.retries()), (6, 5));
}

/// A stream of one-record pages: each page is one more request.
fn paged_manifest() -> (Value, Value) {
    let (source, pipeline) = manifest(Some(flat(5)), false);
    (paged(source), pipeline)
}

#[test]
fn d02_a_run_retries_at_most_twenty_times_across_all_its_requests() {
    // Every page needs one retry. With the old run cap of three the fourth page failed.
    let mut steps = Vec::new();
    for _ in 0..25 {
        steps.push(error_reply(503));
        steps.push(reply(200, &[], r#"{"items":[{"id":1}]}"#));
    }
    let run = drive_with(paged_manifest(), steps, &Limits::default());
    // 20 retried pages (40 requests), then the 21st page's first answer cannot be retried.
    assert_eq!(run.requests(), 41);
    assert_eq!(run.waited(), 20.0);
    assert_eq!(run.code(), "RNL-SOURCE-HTTP");
    assert_diagnostic(&run, Some(503), TransientError, Retry, 1, true);
}

#[test]
fn d02_the_run_cap_and_the_delay_budget_stay_configurable() {
    let limits = Limits {
        retries: 2,
        ..Limits::default()
    };
    let mut steps = Vec::new();
    for _ in 0..5 {
        steps.push(error_reply(503));
        steps.push(reply(200, &[], r#"{"items":[{"id":1}]}"#));
    }
    let run = drive_with(paged_manifest(), steps, &limits);
    assert_eq!(run.requests(), 5);
    assert_diagnostic(&run, Some(503), TransientError, Retry, 1, true);
    // The 30-second delay budget still ends a run that waits too long, however few retries it made.
    let handler = json!({"type":"DefaultErrorHandler","max_retries":5,
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":12}]});
    let run = drive(
        Some(handler),
        vec![
            error_reply(503),
            error_reply(503),
            error_reply(503),
            ok_step(),
        ],
    );
    assert_eq!((run.requests(), run.waited()), (3, 24.0));
    assert_eq!(run.code(), "RNL-RUN-BUDGET");
}

// --- D-06: Retry-After by default -------------------------------------------------------------

/// 2026-09-27T00:00:00Z, the fake clock's start, was a Sunday.
const SEVEN_SECONDS_LATER: &str = "Sun, 27 Sep 2026 00:00:07 GMT";

fn waits(run: &super::status_table_tests::Run) -> Vec<f64> {
    run.sent.iter().map(|sent| sent.at).collect()
}

#[test]
fn d06_a_numeric_retry_after_sets_the_wait_for_429_and_503_without_a_declared_strategy() {
    for (status, value, wait) in [
        (429, "3", 3.0),
        (503, "2", 2.0),
        (429, " 4 ", 4.0),
        (503, "2.5", 2.5),
    ] {
        let run = drive(
            None,
            vec![reply(status, &[("retry-after", value)], "{}"), ok_step()],
        );
        assert_eq!(waits(&run), [0.0, wait], "{status} {value}");
        assert_eq!(run.records(), 2);
    }
}

#[test]
fn d06_an_http_date_retry_after_sets_the_wait_too() {
    for status in [429, 503] {
        let run = drive(
            None,
            vec![
                reply(status, &[("retry-after", SEVEN_SECONDS_LATER)], "{}"),
                ok_step(),
            ],
        );
        assert_eq!(waits(&run), [0.0, 7.0], "{status}");
    }
}

#[test]
fn d06_retry_after_does_not_apply_to_other_statuses_and_unusable_values_use_the_default() {
    // Only 429 and 503 carry `Retry-After`: another status keeps the default backoff.
    for status in [500, 502, 504, 408] {
        let run = drive(
            None,
            vec![reply(status, &[("retry-after", "1")], "{}"), ok_step()],
        );
        assert_eq!(waits(&run), [0.0, 1.0], "{status}");
    }
    // A past date, a zero, a negative number and text are not waits: the default decides.
    for value in ["Sat, 26 Sep 2026 23:59:00 GMT", "0", "-3", "soon", ""] {
        let run = drive(
            None,
            vec![reply(503, &[("retry-after", value)], "{}"), ok_step()],
        );
        assert_eq!(waits(&run), [0.0, 1.0], "{value:?}");
    }
}

#[test]
fn d06_a_declared_backoff_strategy_still_wins_over_retry_after() {
    let run = drive(
        Some(fast()),
        vec![reply(503, &[("retry-after", "9")], "{}"), ok_step()],
    );
    assert_eq!(waits(&run), [0.0, 1.0]);
}

#[test]
fn d06_a_retry_after_larger_than_the_remaining_budget_fails_the_request_at_once() {
    // An hour is beyond the 30-second delay budget.
    for value in ["3600", "Sun, 27 Sep 2026 01:00:00 GMT"] {
        let run = drive(
            None,
            vec![reply(429, &[("retry-after", value)], "{}"), ok_step()],
        );
        assert_eq!((run.requests(), run.waited()), (1, 0.0), "{value}");
        assert!(matches!(
            run.error().primary_error(),
            ExecutionError::WaitExceedsBudget
        ));
        let diagnostic = run.diagnostic();
        assert_eq!(diagnostic.status, Some(429));
        assert_eq!(
            diagnostic.stop_reason,
            Some(SourceHttpStopReason::WaitExceedsBudget)
        );
        assert_eq!(
            diagnostic.canonical_message(),
            "Source retry wait does not fit the remaining budget or time."
        );
    }
    // Inside the delay budget but past the run deadline: it still fails before sleeping.
    let limits = Limits {
        elapsed: Duration::from_secs(20),
        ..Limits::default()
    };
    let run = drive_with(
        manifest(None, false),
        vec![reply(503, &[("retry-after", "25")], "{}"), ok_step()],
        &limits,
    );
    assert_eq!((run.requests(), run.waited()), (1, 0.0));
    assert!(matches!(
        run.error().primary_error(),
        ExecutionError::WaitExceedsBudget
    ));
    assert_eq!(run.diagnostic().status, Some(503));
}

// --- H33: the default backoff is 1, 2, 4, 8, 16 seconds ---------------------------

#[test]
fn h33_the_default_backoff_waits_one_two_four_eight_seconds_and_the_next_does_not_fit() {
    // No handler: the default handler. A persistent 503 retries at 1, 2, 4 and 8 s; the fifth
    // wait, 16 s, would take the total to 31 s, past the 30-second budget, so the run stops there.
    let steps = (0..8).map(|_| error_reply(503)).collect::<Vec<_>>();
    let run = drive(None, steps);
    assert_eq!(waits(&run), [0.0, 1.0, 3.0, 7.0, 15.0]);
    assert!(matches!(
        run.error().primary_error(),
        ExecutionError::WaitExceedsBudget
    ));
    assert_eq!(run.diagnostic().status, Some(503));
    // With a budget that holds all five waits (1 + 2 + 4 + 8 + 16 = 31 s), the per-request cap of
    // five retries ends it, and the failure reports exhaustion.
    let limits = Limits {
        retry_delay: Duration::from_secs(40),
        ..Limits::default()
    };
    let steps = (0..8).map(|_| error_reply(503)).collect::<Vec<_>>();
    let run = drive_with(manifest(None, false), steps, &limits);
    assert_eq!(waits(&run), [0.0, 1.0, 3.0, 7.0, 15.0, 31.0]);
    assert_diagnostic(&run, Some(503), TransientError, Retry, 6, true);
}

// --- A manifest may raise the retry-wait budget -----------------------------------------------

#[test]
fn d07_a_manifest_wait_budget_raises_the_default_and_the_pipeline_wins() {
    let handler = |budget: Option<u64>| {
        let mut handler = json!({"type":"DefaultErrorHandler","max_retries":5,
            "backoff_strategies":[{"type":"ExponentialBackoffStrategy","factor":2}]});
        if let Some(seconds) = budget {
            handler["max_total_wait_seconds"] = json!(seconds);
        }
        handler
    };
    let persistent = || (0..8).map(|_| error_reply(503)).collect::<Vec<_>>();
    let limits = |retry_delay: u64| Limits {
        retry_delay: Duration::from_secs(retry_delay),
        elapsed: Duration::from_secs(600),
        ..Limits::default()
    };
    // Factor 2 waits 4, 8, 16, 32 s: with the engine's 30 s only three retries fit (4 + 8 + 16).
    for declared in [None, Some(5)] {
        let run = drive_with(
            manifest(Some(handler(declared)), false),
            persistent(),
            &limits(30),
        );
        assert_eq!(waits(&run), [0.0, 4.0, 12.0, 28.0], "{declared:?}");
        assert!(matches!(
            run.error().primary_error(),
            ExecutionError::WaitExceedsBudget
        ));
    }
    // A manifest that declares 180 s gets all five retries (4 + 8 + 16 + 32 + 64 = 124 s).
    let run = drive_with(
        manifest(Some(handler(Some(180))), false),
        persistent(),
        &limits(30),
    );
    assert_eq!(waits(&run), [0.0, 4.0, 12.0, 28.0, 60.0, 124.0]);
    assert_diagnostic(&run, Some(503), TransientError, Retry, 6, true);
    // A Pipeline that fixes `limits.max_retry_delay_seconds` decides alone, higher or lower.
    let run = drive_with(
        manifest(Some(handler(Some(180))), false),
        persistent(),
        &limits(20),
    );
    assert_eq!(waits(&run), [0.0, 4.0, 12.0]);
    let run = drive_with(
        manifest(Some(handler(Some(180))), false),
        persistent(),
        &limits(200),
    );
    assert_eq!(waits(&run).len(), 6);
    // The server's own wait fits too: a `Retry-After` of 60 s needs the larger budget.
    let mut from_header = handler(Some(120));
    from_header["backoff_strategies"] =
        json!([{"type":"WaitTimeFromHeader","header":"Retry-After"}]);
    let steps = vec![reply(429, &[("retry-after", "60")], "{}"), ok_step()];
    let run = drive_with(manifest(Some(from_header), false), steps, &limits(30));
    assert_eq!(waits(&run), [0.0, 60.0]);
    assert_eq!(run.records(), 2);
}
