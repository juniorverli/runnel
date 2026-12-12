//! The polling deadline of an `AsyncRetriever` comes from `polling_job_timeout`, which may read
//! the connection's config.
use super::*;

fn never_finishing_job(
    timeout: Value,
    config: Value,
) -> (Result<ExecutionOutcome>, AsyncHttp, Time) {
    let (mut source, mut connection) = async_documents();
    source["streams"][0]["retriever"]["polling_job_timeout"] = timeout;
    connection["config"] = config;
    let plan = compile(&source, &connection).expect("the timeout compiles");
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut replies = vec![(200, br#"{"id":"job-1"}"#.to_vec())];
    replies.extend((0..40).map(|_| (200, br#"{"status":"RUNNING"}"#.to_vec())));
    let mut http = AsyncHttp::new(replies);
    let mut clock = Time::default();
    let limits = Limits {
        elapsed: Duration::from_secs(3600),
        ..Limits::default()
    };
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut Sink::default(),
        &mut control,
        &limits,
    );
    (outcome, http, clock)
}

#[test]
fn a_literal_timeout_ends_the_polling_after_that_many_minutes() {
    let (outcome, http, clock) = never_finishing_job(json!(1), json!({}));
    assert_eq!(outcome.err(), Some(ExecutionError::Deadline));
    assert_eq!(clock.elapsed(), Duration::from_secs(60));
    // One creation and a poll every five seconds for a minute.
    assert_eq!(http.requests.len(), 13);
}

#[test]
fn a_timeout_read_from_the_config_ends_the_polling_at_the_configured_minutes() {
    for (template, minutes) in [
        ("{{ config['job_minutes'] }}", 2),
        ("{{ config.get('job_minutes', 1) }}", 2),
        ("{{ config.get('missing', 1) }}", 1),
    ] {
        let (outcome, http, clock) =
            never_finishing_job(json!(template), json!({"job_minutes": minutes}));
        let seconds = if template.contains("missing") {
            60
        } else {
            minutes * 60
        };
        assert_eq!(outcome.err(), Some(ExecutionError::Deadline), "{template}");
        assert_eq!(clock.elapsed(), Duration::from_secs(seconds), "{template}");
        assert_eq!(http.requests.len() as u64, 1 + seconds / 5, "{template}");
    }
}

#[test]
fn a_timeout_template_that_is_not_a_whole_number_of_minutes_is_refused() {
    for (template, config) in [
        (
            "{{ config['job_minutes'] }}",
            json!({"job_minutes": "soon"}),
        ),
        ("{{ config['job_minutes'] }}", json!({})),
        ("{{ config['job_minutes'] }}", json!({"job_minutes": 0})),
        ("{{ config['job_minutes'] }}", json!({"job_minutes": 1441})),
    ] {
        let (mut source, mut connection) = async_documents();
        source["streams"][0]["retriever"]["polling_job_timeout"] = json!(template);
        connection["config"] = config;
        assert!(compile(&source, &connection).is_err(), "{template}");
    }
}
