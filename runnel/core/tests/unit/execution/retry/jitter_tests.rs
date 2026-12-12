//! Reference: pinned CDK d51a6d9de0f6c5f8ae1c6a1cdbe4a0ddc97cd743,
//! constant_backoff_strategy.py and exponential_backoff_strategy.py.
use super::super::rules;
use super::*;
use serde_json::Map;

#[test]
fn pinned_jitter_is_additive_for_constant_and_exponential_waits() {
    for (strategy, base, constant) in [
        (
            json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0.25,"jitter_range_in_seconds":1.5}),
            0.25,
            true,
        ),
        (
            json!({"type":"ExponentialBackoffStrategy","factor":2,"jitter_range_in_seconds":1.5}),
            8.0,
            false,
        ),
    ] {
        let rule = rules(
            &json!({"type":"DefaultErrorHandler","backoff_strategies":[strategy]}),
            &Map::new(),
            &|_| false,
        )
        .unwrap()
        .pop()
        .unwrap();
        for fraction in [0.0, 0.5, 1.0] {
            let mut calls = 0;
            let result = rule
                .retry_wait_with_jitter(
                    1,
                    None,
                    DateTime::from_timestamp(BASE, 0).unwrap(),
                    &mut || {
                        calls += 1;
                        fraction
                    },
                )
                .unwrap();
            assert_eq!(
                result,
                (Duration::from_secs_f64(base + fraction * 3.0), constant)
            );
            assert_eq!(calls, 1);
        }
    }
}

#[test]
fn no_jitter_and_header_delays_do_not_consume_randomness() {
    let response = HttpResponse {
        status: 429,
        headers: BTreeMap::from([("retry-after".into(), "9".into())]),
        body: Vec::new(),
    };
    for strategy in [
        json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":9,"jitter_range_in_seconds":0}),
        json!({"type":"WaitTimeFromHeader","header":"Retry-After"}),
    ] {
        let rule = rules(
            &json!({"type":"DefaultErrorHandler","backoff_strategies":[strategy]}),
            &Map::new(),
            &|_| false,
        )
        .unwrap()
        .pop()
        .unwrap();
        let wait = rule
            .retry_wait_with_jitter(
                0,
                Some(&response),
                DateTime::from_timestamp(BASE, 0).unwrap(),
                &mut || panic!("no random sample needed"),
            )
            .unwrap()
            .0;
        assert_eq!(wait, Duration::from_secs(9));
    }
}

#[test]
fn jitter_waits_obey_delay_and_deadline_bounds_before_an_extra_request() {
    for strategy in [
        json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3,"jitter_range_in_seconds":1}),
        json!({"type":"ExponentialBackoffStrategy","factor":2,"jitter_range_in_seconds":1}),
    ] {
        let (source, connection) = documents(json!([strategy]));
        for limits in [
            Limits {
                retry_delay: Duration::from_secs(2),
                ..Limits::default()
            },
            Limits {
                elapsed: Duration::from_secs(2),
                ..Limits::default()
            },
        ] {
            let (outcome, http, clock) = run_with(
                &source,
                &connection,
                vec![status(429, vec![]), ok()],
                &limits,
            );
            let error = outcome.err().expect("wait cannot fit");
            assert!(matches!(
                error.primary_error(),
                ExecutionError::Budget
                    | ExecutionError::WaitExceedsBudget
                    | ExecutionError::Deadline
            ));
            assert_eq!(error.source_http_diagnostic().unwrap().status, Some(429));
            assert!(!error.source_http_diagnostic().unwrap().retry_exhausted);
            assert_eq!(http.sent.len(), 1);
            assert_eq!(clock.elapsed_secs(), 0.0);
        }
        let (outcome, http, clock) = run_with(
            &source,
            &connection,
            vec![status(429, vec![]), ok()],
            &Limits::default(),
        );
        assert!(outcome.is_ok());
        assert_eq!(http.sent.len(), 2);
        assert!((3.0..=6.0).contains(&clock.elapsed_secs()));
    }
}
