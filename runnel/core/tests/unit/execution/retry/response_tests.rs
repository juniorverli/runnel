//! Original 7.45 contract fixtures; all requests and sleeps use synthetic ports.
use super::super::rules;
use super::*;
use serde_json::Map;

fn strategy(expression: &str) -> Value {
    json!({"type":"WaitTimeFromResponse","wait_time_in_seconds":expression})
}

fn rule(strategies: Value, config: Value) -> super::super::Rule {
    rules(
        &json!({"type":"DefaultErrorHandler","backoff_strategies":strategies}),
        config.as_object().unwrap(),
        &|_| false,
    )
    .unwrap()
    .pop()
    .unwrap()
}

fn response(body: &str) -> HttpResponse {
    HttpResponse {
        status: 429,
        headers: BTreeMap::from([("X-Wait".into(), "3.25".into())]),
        body: body.as_bytes().to_vec(),
    }
}

#[test]
fn response_wait_converts_numbers_and_uses_the_shared_sleep_policy() {
    let rule = rule(json!([strategy("{{ response.wait }}")]), json!({}));
    for (value, expected) in [
        (json!(2.25), 2.25),
        (json!(" +2.5e0 "), 2.5),
        (json!("1_0e-1"), 1.0),
        (json!(true), 1.0),
        (json!("True"), 1.0),
        (json!("'2.25'"), 2.25),
        (json!("\"2.25\""), 2.25),
        (json!("0x10"), 16.0),
        (json!("(2)"), 2.0),
        (json!(0.25), 1.0),
    ] {
        let response = response(&json!({"wait": value}).to_string());
        assert_eq!(
            rule.retry_wait(0, Some(&response), TestClock::default().now())
                .unwrap(),
            (Duration::from_secs_f64(expected), false),
            "{value}"
        );
    }
}

#[test]
fn response_wait_invalid_values_and_evaluation_errors_consult_the_next_strategy() {
    let fallback = json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":7});
    let rule = rule(
        json!([strategy("{{ response.wait }}"), fallback]),
        json!({}),
    );
    for body in [
        "{}",
        "{",
        "[]",
        "null",
        "42",
        "{\"wait\":null}",
        "{\"wait\":false}",
        "{\"wait\":\"\"}",
        "{\"wait\":0}",
        "{\"wait\":-1}",
        "{\"wait\":\"NaN\"}",
        "{\"wait\":\"inf\"}",
        "{\"wait\":\"1e999\"}",
        "{\"wait\":{}}",
        "{\"wait\":[]}",
        "{\"wait\":\"CANARY-invalid-wait\"}",
    ] {
        assert_eq!(
            rule.retry_wait(0, Some(&response(body)), TestClock::default().now())
                .unwrap(),
            (Duration::from_secs(7), true),
            "{body}"
        );
    }
    for expression in [
        "{{ 1 / 0 }}",
        "{{ response.wait + 1 }}",
        "{{ response.wait.missing }}",
    ] {
        let rule = self::rule(json!([strategy(expression), fallback]), json!({}));
        assert_eq!(
            rule.retry_wait(
                0,
                Some(&response("{\"wait\":\"bad\"}")),
                TestClock::default().now()
            )
            .unwrap()
            .0,
            Duration::from_secs(7)
        );
    }
    // A failed evaluation has no cache that can poison the next response.
    assert_eq!(
        rule.retry_wait(
            1,
            Some(&response("{\"wait\":4}")),
            TestClock::default().now()
        )
        .unwrap()
        .0,
        Duration::from_secs(4)
    );
    let default = self::rule(json!([strategy("{{ response.missing }}")]), json!({}));
    assert_eq!(
        default
            .retry_wait(1, None, TestClock::default().now())
            .unwrap()
            .0,
        Duration::from_secs(2)
    );
}

#[test]
fn response_wait_reads_headers_config_parameters_and_each_attempt_clock() {
    let mut wait = strategy("{% set h = headers %}{{ h.get(config.header, parameters.fallback) }}");
    wait["$parameters"] = json!({"fallback": 4});
    let rule = rule(json!([wait]), json!({"header":"x-WAIT"}));
    assert!(!rule.reads_body());
    assert_eq!(
        rule.retry_wait(0, Some(&response("not-json")), TestClock::default().now())
            .unwrap()
            .0,
        Duration::from_secs_f64(3.25)
    );
    // Transport errors evaluate with empty dictionaries, rather than skipping the strategy.
    assert_eq!(
        rule.retry_wait(0, None, TestClock::default().now())
            .unwrap()
            .0,
        Duration::from_secs(4)
    );
    let clock = self::rule(
        json!([strategy("{{ now_utc().timestamp() - config.base }}")]),
        json!({"base":BASE - 2}),
    );
    for seconds in [0, 3] {
        assert_eq!(
            clock
                .retry_wait(
                    0,
                    None,
                    DateTime::from_timestamp(BASE + seconds, 0).unwrap()
                )
                .unwrap()
                .0,
            Duration::from_secs((seconds + 2) as u64)
        );
    }
    for (expression, body) in [
        ("{{ response[0] }}", "[2]"),
        ("{{ response }}", "2"),
        (
            "{% set response = response.wait %}{{ response }}",
            "{\"wait\":2}",
        ),
        (
            "{{ headers['X-WAIT'] if response == {} else 9 }}",
            "not-json",
        ),
    ] {
        let rule = self::rule(json!([strategy(expression)]), json!({}));
        assert!(rule.reads_body());
        assert_eq!(
            rule.retry_wait(0, Some(&response(body)), TestClock::default().now())
                .unwrap()
                .0,
            Duration::from_secs_f64(if body == "not-json" { 3.25 } else { 2.0 })
        );
    }
}

#[test]
fn response_wait_maximum_is_inclusive_and_checked_before_sleep_floor() {
    for (wait, maximum, failed, expected) in [
        ("2", 2.0, true, 0.0),
        ("2", 0.0, true, 0.0),
        ("0", 0.0, false, 1.0),
        ("0.25", 0.5, false, 1.0),
    ] {
        let mut strategy = strategy(wait);
        strategy["max_waiting_time_in_seconds"] = json!(maximum);
        let result =
            rule(json!([strategy]), json!({})).retry_wait(0, None, TestClock::default().now());
        if failed {
            assert!(matches!(result, Err(ExecutionError::WaitExceedsMaximum)));
        } else {
            assert_eq!(result.unwrap().0, Duration::from_secs_f64(expected));
        }
    }
    let mut strategy = strategy("{{ parameters.delay }}");
    strategy["$parameters"] = json!({"delay":2,"extra":1});
    strategy["max_waiting_time_in_seconds"] = json!("{{ config.cap + parameters.extra }}");
    assert!(matches!(
        rule(json!([strategy]), json!({"cap":1})).retry_wait(0, None, TestClock::default().now()),
        Err(ExecutionError::WaitExceedsMaximum)
    ));
}

#[test]
fn response_wait_execution_observes_retry_and_delay_budgets() {
    let strategies = json!([strategy("{{ response.wait }}")]);
    let (source, connection) = documents(strategies);
    for (limits, replies, requests, slept) in [
        (
            Limits::default(),
            vec![
                (429, vec![], json!({"wait":2})),
                (429, vec![], json!({"wait":3})),
                ok(),
            ],
            3,
            5.0,
        ),
        (
            Limits {
                retry_delay: Duration::from_secs(4),
                ..Limits::default()
            },
            vec![
                (429, vec![], json!({"wait":3})),
                (429, vec![], json!({"wait":3})),
                ok(),
            ],
            2,
            3.0,
        ),
        (
            Limits::default(),
            vec![(429, vec![], json!({"wait":60,"error":"CANARY"})), ok()],
            1,
            0.0,
        ),
    ] {
        let (outcome, http, clock) = run_with(&source, &connection, replies, &limits);
        if requests == 3 {
            assert_eq!(outcome.unwrap().report.retries, 2);
        } else {
            assert!(matches!(
                outcome.err().unwrap().primary_error(),
                ExecutionError::WaitExceedsBudget
            ));
        }
        assert_eq!((http.sent.len(), clock.elapsed_secs()), (requests, slept));
    }
    let mut source = source;
    source["streams"][0]["retriever"]["requester"]["error_handler"]["max_retries"] = json!(1);
    let (outcome, http, clock) = run_with(
        &source,
        &connection,
        vec![
            (429, vec![], json!({"wait":2})),
            (429, vec![], json!({"wait":2})),
            ok(),
        ],
        &Limits::default(),
    );
    assert!(outcome.is_err());
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (2, 2.0));
}

#[test]
fn response_wait_compilation_and_semantics_agree() {
    let (source, connection) = documents(json!([strategy("{{ response.wait or config.factor }}")]));
    assert_agreement(&source, &connection, None);
    for expression in [
        "{{ config.secret_wait }}",
        "{{ config.secret_wait.missing }}",
        "{{ config.get('secret_wait', {}).get('missing') }}",
        "{{ record.wait }}",
        "{{ attempt_count }}",
        "{{ stream_state.wait }}",
    ] {
        let (source, connection) = documents(json!([strategy(expression)]));
        assert_agreement(
            &source,
            &connection,
            Some("RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED"),
        );
    }
    assert!(rules(&json!({"type":"DefaultErrorHandler","backoff_strategies":[strategy("{{ response.wait }}")]}),
        &Map::new(), &|_|false).is_ok());
}

#[test]
fn response_wait_budget_exhaustion_is_not_an_invalid_json_fallback() {
    let fallback = json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1});
    let rule = rule(
        json!([strategy("{{ response.wait }}"), fallback]),
        json!({}),
    );
    let memory = MemoryBudget::new(32 * 1024);
    let body = json!({"wait":2,"padding":vec![0; 5000]}).to_string();
    assert!(body.len() < Limits::default().response_bytes);
    assert!(matches!(
        rule.retry_wait_in(
            0,
            Some(&response(&body)),
            TestClock::default().now(),
            &memory
        ),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(memory.used(), 0);
    assert!(memory.metrics().peak_bytes <= memory.limit());
    // Malformed JSON still uses the next strategy and releases every permit.
    assert_eq!(
        rule.retry_wait_in(
            0,
            Some(&response("not-json")),
            TestClock::default().now(),
            &memory
        )
        .unwrap()
        .0,
        Duration::from_secs(1)
    );
    assert_eq!(memory.used(), 0);
    // Decoding can fit while the engine copy cannot: this also fails before sleep.
    let memory = MemoryBudget::new(16 * 1024);
    let body = json!({"wait":2,"padding":vec![0; 80]}).to_string();
    assert!(matches!(
        rule.retry_wait_in(
            0,
            Some(&response(&body)),
            TestClock::default().now(),
            &memory
        ),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(memory.used(), 0);
}

#[test]
fn response_wait_run_stops_before_sleep_when_error_json_exceeds_memory() {
    let (source, connection) = documents(json!([strategy("{{ response.wait }}")]));
    let mut plan = compile(&source, &connection).unwrap();
    let memory = MemoryBudget::new(4 * 1024 * 1024);
    plan.share_memory_budget(std::sync::Arc::clone(&memory));
    plan.set_resources(ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_bytes: 16 * 1024,
        record_bytes: 16 * 1024,
        batch_records: 10,
        parent_cache_bytes: 4 * 1024 * 1024,
    })
    .unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (429, vec![], json!({"wait":2,"padding":vec![0;100_000]})),
            ok(),
        ],
    );
    let result = plan.execute(
        &mut http,
        &mut NoSecrets,
        &mut clock.clone(),
        &mut DiscardSink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    assert!(matches!(
        result.err().unwrap().primary_error(),
        ExecutionError::Budget
    ));
    assert_eq!((http.sent.len(), clock.elapsed_secs()), (1, 0.0));
    assert_eq!(memory.used(), 0);
    assert!(memory.metrics().peak_bytes <= memory.limit());
}

#[test]
fn response_wait_maximum_ignores_unreferenced_config_values() {
    for maximum in [json!(60), json!("60"), json!("{{ config.cap }}")] {
        let mut strategy = strategy("2");
        strategy["max_waiting_time_in_seconds"] = maximum;
        let rule = rule(
            json!([strategy]),
            json!({"cap":60,"unrelated_id":9223372036854775808u64}),
        );
        assert_eq!(
            rule.retry_wait(0, None, TestClock::default().now())
                .unwrap()
                .0,
            Duration::from_secs(2)
        );
    }
}

#[test]
fn response_wait_preserves_the_shared_signed_integer_boundary() {
    let rule = rule(
        json!([
            strategy("{{ response.wait }}"),
            json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":7})
        ]),
        json!({}),
    );
    // The shared engine deliberately refuses integers outside i64 rather than rounding.
    assert_eq!(
        rule.retry_wait(
            0,
            Some(&response("{\"wait\":2,\"id\":9223372036854775808}")),
            TestClock::default().now()
        )
        .unwrap()
        .0,
        Duration::from_secs(7)
    );
    assert_eq!(
        rule.retry_wait(
            1,
            Some(&response("{\"wait\":2,\"id\":9223372036854775807}")),
            TestClock::default().now()
        )
        .unwrap()
        .0,
        Duration::from_secs(2)
    );
}

#[test]
fn response_wait_integer_overflow_never_panics() {
    for (expression, expected) in [
        ("{{ response.wait // -1 }}", 7),
        ("{{ response.wait % -1 }}", 7),
        ("{{ 2 if response.wait is divisibleby(-1) else 3 }}", 2),
    ] {
        let rule = rule(
            json!([
                strategy(expression),
                json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":7})
            ]),
            json!({}),
        );
        assert_eq!(
            rule.retry_wait(
                0,
                Some(&response("{\"wait\":-9223372036854775808}")),
                TestClock::default().now()
            )
            .unwrap()
            .0,
            Duration::from_secs(expected)
        );
    }
}

#[test]
fn response_wait_retains_error_bodies_without_disabling_header_only_streaming() {
    struct Streaming(Http, usize, usize);
    impl HttpPort for Streaming {
        fn send(
            &mut self,
            request: &HttpRequest,
            bytes: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            self.1 += 1;
            self.0.send(request, bytes, timeout)
        }
        fn send_streaming(
            &mut self,
            request: &HttpRequest,
            bytes: usize,
            timeout: Duration,
        ) -> Result<HttpStreamResponse> {
            self.2 += 1;
            self.0
                .send(request, bytes, timeout)
                .map(HttpStreamResponse::buffered)
        }
        fn streams_bodies(&self) -> bool {
            true
        }
    }
    for (expression, buffered, streamed) in [
        ("{{ response.wait }}", 2, 0),
        ("{{ headers['x-wait'] }}", 0, 2),
    ] {
        let (source, connection) = documents(json!([strategy(expression)]));
        let plan = compile(&source, &connection).unwrap();
        let clock = TestClock::default();
        let mut http = Streaming(
            Http::new(
                &clock,
                vec![(429, vec![("x-wait", "3".into())], json!({"wait":3})), ok()],
            ),
            0,
            0,
        );
        plan.execute(
            &mut http,
            &mut NoSecrets,
            &mut clock.clone(),
            &mut DiscardSink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!((http.1, http.2), (buffered, streamed));
        assert_eq!(http.0.times(), vec![0.0, 3.0]);
    }
}

#[test]
fn response_wait_on_transport_failure_evaluates_empty_response_and_headers() {
    struct BrokenOnce(Http, bool);
    impl HttpPort for BrokenOnce {
        fn send(
            &mut self,
            request: &HttpRequest,
            bytes: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            if !self.1 {
                self.1 = true;
                return Err(ExecutionError::Http);
            }
            self.0.send(request, bytes, timeout)
        }
    }
    let (source, connection) = documents(json!([strategy(
        "{{ config.factor if response == {} and headers == {} else 9 }}"
    )]));
    let plan = compile(&source, &connection).unwrap();
    let clock = TestClock::default();
    let mut http = BrokenOnce(Http::new(&clock, vec![ok()]), false);
    let outcome = plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut clock.clone(),
            &mut DiscardSink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(outcome.report.retries, 1);
    assert_eq!(clock.elapsed_secs(), 2.0);
}
