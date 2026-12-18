use super::*;

#[derive(Clone, Debug, PartialEq)]
enum Event {
    Attempt(String, StatusClass, Duration),
    Retry(String, RetryReason, RetryAttempt),
    Backoff(String, Duration),
}

#[derive(Default)]
struct Observer(Mutex<Vec<Event>>);
impl RequestObserver for Observer {
    fn attempt_finished(&self, stream: &str, status: StatusClass, duration: Duration) {
        self.0
            .lock()
            .unwrap()
            .push(Event::Attempt(stream.into(), status, duration));
    }
    fn retry_scheduled(&self, stream: &str, reason: RetryReason, attempt: RetryAttempt) {
        self.0
            .lock()
            .unwrap()
            .push(Event::Retry(stream.into(), reason, attempt));
    }
    fn backoff_waited(&self, stream: &str, duration: Duration) {
        self.0
            .lock()
            .unwrap()
            .push(Event::Backoff(stream.into(), duration));
    }
}

fn observe(replies: Vec<(u16, Value)>, retry_after: Option<&str>) -> Vec<Event> {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["requester"]["path"] = json!("private?token=query-canary");
    source["streams"][0]["retriever"]["requester"]["request_headers"] =
        json!({"X-Private":"header-canary"});
    let mut plan = compile(&source, &pipeline).unwrap();
    let observer = Arc::new(Observer::default());
    plan.set_request_observer(Some(observer.clone()));
    let mut http = Http::new(replies);
    if let Some(value) = retry_after {
        http.replies
            .front_mut()
            .unwrap()
            .headers
            .insert("retry-after".into(), value.into());
    }
    let _ = plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits {
            retry_delay: Duration::from_secs(60),
            ..Limits::default()
        },
        Mode::Extract,
        &BTreeMap::new(),
    );
    let events = observer.0.lock().unwrap().clone();
    // This exhaustive match describes every field the port can carry. Only the stream is text;
    // status/reason/attempt are closed types and all other fields are durations.
    for event in &events {
        let stream = match event {
            Event::Attempt(stream, _, _)
            | Event::Retry(stream, _, _)
            | Event::Backoff(stream, _) => stream,
        };
        assert_eq!(stream, "items");
    }
    let debug = format!("{events:?}");
    for private in ["https://", "query-canary", "header-canary", "Retry-After"] {
        assert!(!debug.contains(private));
    }
    events
}

#[test]
fn request_observer_success() {
    assert_eq!(
        observe(vec![(200, json!({"items":[]}))], None),
        vec![Event::Attempt(
            "items".into(),
            StatusClass::Success,
            Duration::ZERO
        )]
    );
}

#[cfg(feature = "otel")]
#[test]
fn retries_export_one_request_span_per_transport_attempt() {
    use opentelemetry::global::BoxedTracer;
    use opentelemetry::trace::{TraceContextExt, Tracer, TracerProvider};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("retry-execution-test");
    let context = opentelemetry::Context::new().with_span(tracer.start("run"));
    let context = crate::telemetry::with_phase_tracer(context, BoxedTracer::new(Box::new(tracer)));
    let _guard = context.attach();

    observe(vec![(503, json!({})), (200, json!({"items":[]}))], None);
    let spans = exporter.get_finished_spans().unwrap();
    let requests: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "runnel.request")
        .collect();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].status, opentelemetry::trace::Status::error(""));
    assert_eq!(requests[1].status, opentelemetry::trace::Status::Unset);
    assert!(!format!("{requests:?}").contains("query-canary"));
    assert!(!format!("{requests:?}").contains("header-canary"));
}

#[test]
fn request_observer_retry_after() {
    let events = observe(
        vec![(429, json!({})), (200, json!({"items":[]}))],
        Some("3"),
    );
    assert_eq!(
        events,
        vec![
            Event::Attempt("items".into(), StatusClass::ClientError, Duration::ZERO),
            Event::Retry(
                "items".into(),
                RetryReason::RetryAfter,
                RetryAttempt::new(1)
            ),
            Event::Backoff("items".into(), Duration::from_secs(3)),
            Event::Attempt("items".into(), StatusClass::Success, Duration::ZERO),
        ]
    );
}

#[test]
fn request_observer_status_retries() {
    let events = observe(
        vec![
            (503, json!({})),
            (503, json!({})),
            (200, json!({"items":[]})),
        ],
        None,
    );
    assert_eq!(
        events,
        vec![
            Event::Attempt("items".into(), StatusClass::ServerError, Duration::ZERO),
            Event::Retry("items".into(), RetryReason::Status, RetryAttempt::new(1)),
            Event::Backoff("items".into(), Duration::from_secs(1)),
            Event::Attempt("items".into(), StatusClass::ServerError, Duration::ZERO),
            Event::Retry("items".into(), RetryReason::Status, RetryAttempt::new(2)),
            Event::Backoff("items".into(), Duration::from_secs(2)),
            Event::Attempt("items".into(), StatusClass::Success, Duration::ZERO),
        ]
    );
}

#[test]
fn request_observer_transport_failure_and_bounded_attempt() {
    let events = observe(Vec::new(), None);
    assert!(matches!(
        events.first(),
        Some(Event::Attempt(_, StatusClass::TransportError, _))
    ));
    let retries: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::Retry(_, reason, attempt) => Some((*reason, attempt.get())),
            _ => None,
        })
        .collect();
    assert_eq!(
        retries,
        (1..=5)
            .map(|n| (RetryReason::Transport, n))
            .collect::<Vec<_>>()
    );
    assert_eq!(RetryAttempt::new(usize::MAX).get(), 5);
}

#[test]
fn request_observer_async_requests_and_retries() {
    let (source, pipeline) = async_documents();
    let mut plan = compile(&source, &pipeline).unwrap();
    let observer = Arc::new(Observer::default());
    plan.set_request_observer(Some(observer.clone()));
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (503, b"{}".to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://api.example.com/file"}"#.to_vec(),
        ),
        (200, br#"{"records":[{"id":9}]}"#.to_vec()),
    ]);
    let mut control = AsyncControl {
        run_id: "observer-async".into(),
        ..Default::default()
    };
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    let events = observer.0.lock().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, Event::Attempt(..)))
            .count(),
        4
    );
    assert!(events.contains(&Event::Retry(
        "exports".into(),
        RetryReason::Status,
        RetryAttempt::new(1)
    )));
    assert!(events.contains(&Event::Backoff("exports".into(), Duration::from_secs(1))));
}

#[test]
fn request_observer_measures_each_transport_attempt_with_the_injected_clock() {
    struct TimedHttp {
        inner: Http,
        elapsed: Arc<Mutex<Duration>>,
    }
    impl HttpPort for TimedHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            *self.elapsed.lock().unwrap() += Duration::from_millis(250);
            self.inner.send(request, max_bytes, timeout)
        }
    }
    let (source, pipeline) = documents();
    let mut plan = compile(&source, &pipeline).unwrap();
    let observer = Arc::new(Observer::default());
    plan.set_request_observer(Some(observer.clone()));
    let elapsed = Arc::new(Mutex::new(Duration::ZERO));
    let mut http = TimedHttp {
        inner: Http::new(vec![(503, json!({})), (200, json!({"items":[]}))]),
        elapsed: elapsed.clone(),
    };
    plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut SharedTime(elapsed),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    let events = observer.0.lock().unwrap();
    let durations: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::Attempt(_, _, duration) => Some(*duration),
            _ => None,
        })
        .collect();
    assert_eq!(durations, vec![Duration::from_millis(250); 2]);
    assert!(events.contains(&Event::Backoff("items".into(), Duration::from_secs(1))));
}

#[test]
fn a_transport_failure_reaches_the_observer_with_its_closed_cause_and_never_a_stale_one() {
    #[derive(Default)]
    struct Causes(Mutex<Vec<(StatusClass, Option<TransportCause>)>>);
    impl RequestObserver for Causes {
        fn attempt_finished(&self, _: &str, status: StatusClass, _: Duration) {
            self.0.lock().unwrap().push((status, None));
        }
        fn attempt_failed(&self, _: &str, cause: TransportCause, _: Duration) {
            self.0
                .lock()
                .unwrap()
                .push((StatusClass::TransportError, Some(cause)));
        }
        fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
        fn backoff_waited(&self, _: &str, _: Duration) {}
    }
    // The first attempt fails for a reason the transport names; the second fails without one
    // (the cause of the first was read), and the third is answered.
    struct Flaky(usize);
    impl HttpPort for Flaky {
        fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            self.0 += 1;
            match self.0 {
                1 => {
                    note_transport_cause(TransportCause::Dns);
                    Err(ExecutionError::Http)
                }
                2 => Err(ExecutionError::Http),
                _ => Ok(HttpResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: serde_json::to_vec(&json!({"items": []})).unwrap(),
                }),
            }
        }
    }
    let (source, pipeline) = documents();
    let mut plan = compile(&source, &pipeline).unwrap();
    let observer = Arc::new(Causes::default());
    plan.set_request_observer(Some(observer.clone()));
    plan.execute(
        &mut Flaky(0),
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits {
            retry_delay: Duration::from_secs(60),
            ..Limits::default()
        },
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        *observer.0.lock().unwrap(),
        vec![
            (StatusClass::TransportError, Some(TransportCause::Dns)),
            (StatusClass::TransportError, Some(TransportCause::Other)),
            (StatusClass::Success, None),
        ]
    );
}
