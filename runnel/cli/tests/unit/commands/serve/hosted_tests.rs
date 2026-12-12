//! The process side of a serve project without a socket: the aggregate readiness, the connection
//! selector, the stop flag as a cancellation, and the budget-group counts of the summary.
use super::*;
use crate::commands::serve::readiness::{ReadinessProbes, SystemReadinessClock};

struct Fixed(bool);

impl ReadinessProbes for Fixed {
    fn configuration(&self) -> bool {
        true
    }
    fn secrets(&self, _: Duration) -> bool {
        self.0
    }
    fn control_store(&self, _: Duration) -> bool {
        true
    }
}

fn readiness(ok: bool) -> Readiness {
    Readiness::new(
        Box::new(Fixed(ok)),
        Box::new(SystemReadinessClock),
        readiness::READINESS_CACHE_TTL,
    )
}

#[test]
fn readiness_is_ready_only_when_every_connection_is_and_names_each() {
    let all = HostReadiness::new(vec![
        ("first".into(), readiness(true)),
        ("second".into(), readiness(true)),
    ]);
    let (status, body) = all.report();
    assert_eq!(status, 200);
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["ready"], true);
    assert_eq!(body["connections"]["second"]["checks"]["secrets"], "ok");

    let one_down = HostReadiness::new(vec![
        ("first".into(), readiness(true)),
        ("second".into(), readiness(false)),
    ]);
    let (status, body) = one_down.report();
    assert_eq!(status, 503);
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["ready"], false);
    assert_eq!(body["connections"]["first"]["ready"], true);
    assert_eq!(body["connections"]["second"]["checks"]["secrets"], "fail");
}

#[test]
fn a_target_splits_into_its_path_and_plain_parameters() {
    let (path, parameters) = split_target("/status?run_id=abc&connection=one").unwrap();
    assert_eq!(path, "/status");
    assert_eq!(parameters["connection"], "one");
    assert_eq!(parameters["run_id"], "abc");
    assert_eq!(split_target("/run").unwrap().1.len(), 0);
    assert!(split_target("/run?connection=a&connection=b").is_none());
    assert!(split_target("/run?connection").is_none());
    assert!(split_target("/run?connection=%61").is_none());
}

struct Never;

impl HostedRunner for Never {
    fn run(&self, _: &HostedConnection, _: &str) -> (u16, Vec<u8>) {
        unreachable!("no run starts in these tests")
    }
}

fn hosted(ids: &[&str]) -> Hosted {
    hosted_with_runner(ids, Arc::new(Never))
}

fn hosted_with_runner(ids: &[&str], runner: Arc<dyn HostedRunner>) -> Hosted {
    let host = Host::new(
        ids.iter()
            .map(|id| {
                HostedConnection::new(
                    (*id).to_owned(),
                    project::DEFAULT_CLASS.to_owned(),
                    Duration::from_secs(60),
                )
            })
            .collect(),
        &BTreeMap::from([(project::DEFAULT_CLASS.to_owned(), 1)]),
        1,
        runner,
        Arc::new(SystemWallClock),
        Arc::new(AtomicBool::new(false)),
    );
    Hosted::new(
        Arc::new(host),
        HostReadiness::new(Vec::new()),
        BTreeMap::new(),
    )
}

#[test]
fn a_request_must_name_a_known_connection_and_nothing_else() {
    let hosted = hosted(&["herbarium-surveys", "snipe-it"]);
    let code = |target: &str, allowed: &[&str]| -> Result<String, (u16, String)> {
        let (_, parameters) = split_target(target).unwrap();
        selected(&hosted, &parameters, allowed)
            .map(|connection| connection.id.clone())
            .map_err(|reply| {
                let (status, body) = reply.parts();
                (status, String::from_utf8(body.to_vec()).unwrap())
            })
    };
    assert_eq!(
        code("/run?connection=snipe-it", &["connection"]),
        Ok("snipe-it".to_owned())
    );
    assert_eq!(
        code("/run", &["connection"]),
        Err((400, r#"{"code":"connection_required"}"#.to_owned()))
    );
    assert_eq!(
        code("/run?connection=other", &["connection"]),
        Err((404, r#"{"code":"connection_unknown"}"#.to_owned()))
    );
    assert_eq!(
        code("/run?connection=snipe-it&debug=1", &["connection"]),
        Err((400, r#"{"code":"invalid_request"}"#.to_owned()))
    );
}

#[test]
fn the_stop_flag_cancels_every_run_and_its_workers() {
    let flag = Arc::new(AtomicBool::new(false));
    let cancellation = StopCancellation(Arc::clone(&flag));
    let worker = cancellation.fork_for_worker().unwrap();
    assert!(!cancellation.is_cancelled());
    flag.store(true, Ordering::SeqCst);
    assert!(cancellation.is_cancelled());
    assert!(worker.is_cancelled());
}

#[test]
fn the_summary_counts_each_budget_group_and_names_no_request() {
    let observer = ServeObserver::new(None);
    observer.budget_group_request("example-group");
    observer.budget_group_request("example-group");
    observer.budget_group_waited("example-group", Duration::from_millis(1_500));
    observer.budget_group_request("other-group");
    assert_eq!(
        observer.groups()["example-group"],
        GroupCounts {
            requests: 2,
            waits: 1,
            wait: Duration::from_millis(1_500),
        }
    );
    let hosted = hosted(&["first"]);
    let event = summary_event(&hosted.host, &observer);
    assert_eq!(event["message"], "runnel_serve_summary");
    assert_eq!(event["budget_groups"]["example-group"]["wait_ms"], 1_500);
    assert_eq!(event["budget_groups"]["other-group"]["requests"], 1);
    assert_eq!(event["connections"]["first"]["started"], 0);
}

#[cfg(feature = "otel")]
#[test]
fn a_hosted_run_attaches_its_request_context_on_the_blocking_worker() {
    use opentelemetry::trace::TraceContextExt;

    struct TraceEcho;
    impl HostedRunner for TraceEcho {
        fn run(&self, _: &HostedConnection, _: &str) -> (u16, Vec<u8>) {
            let context = opentelemetry::Context::current();
            let span = context.span();
            let span = span.span_context();
            let body = json!({
                "trace_id": span.trace_id().to_string(),
                "state": span.trace_state().header(),
            });
            (200, serde_json::to_vec(&body).unwrap())
        }
    }

    let hosted = Arc::new(hosted_with_runner(&["one"], Arc::new(TraceEcho)));
    let mut headers = HeaderMap::new();
    headers.insert(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    headers.insert("tracestate", "vendor=http".parse().unwrap());
    let push = br#"{"message":{"attributes":{"traceparent":"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01","tracestate":"vendor=push"}}}"#;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let cases = [
        (
            request_context(&headers, None),
            "4bf92f3577b34da6a3ce929d0e0e4736",
            "vendor=http",
        ),
        (
            request_context(&HeaderMap::new(), Some(push)),
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "vendor=push",
        ),
        (
            request_context(&HeaderMap::new(), None),
            "00000000000000000000000000000000",
            "",
        ),
    ];
    for (context, trace_id, state) in cases {
        let (status, body) = runtime
            .block_on(run_now(&hosted, "one".into(), "invocation".into(), context))
            .unwrap();
        assert_eq!(status, 200);
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["trace_id"], trace_id);
        assert_eq!(value["state"], state);
    }
}
