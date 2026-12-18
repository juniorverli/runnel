//! Requester policy propagation at the HTTP boundary and publication boundary.
use super::*;

#[derive(Clone)]
struct Seen {
    url: String,
    transport: HttpTransportOptions,
    total: Duration,
    streaming: bool,
}

struct RecordingPort {
    replies: VecDeque<Result<HttpResponse>>,
    seen: Vec<Seen>,
    supports: bool,
    streaming: bool,
}
impl RecordingPort {
    fn new(replies: Vec<(u16, Value)>) -> Self {
        Self {
            replies: replies
                .into_iter()
                .map(|(status, body)| {
                    Ok(HttpResponse {
                        status,
                        headers: BTreeMap::new(),
                        body: serde_json::to_vec(&body).unwrap(),
                    })
                })
                .collect(),
            seen: Vec::new(),
            supports: true,
            streaming: false,
        }
    }
    fn record(
        &mut self,
        request: &HttpRequest,
        total: Duration,
        streaming: bool,
    ) -> Result<HttpResponse> {
        self.seen.push(Seen {
            url: request.url.clone(),
            transport: request.transport,
            total,
            streaming,
        });
        self.replies
            .pop_front()
            .unwrap_or(Err(ExecutionError::Http))
    }
}
impl HttpPort for RecordingPort {
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.supports || *options == HttpTransportOptions::default()
    }
    fn send(&mut self, request: &HttpRequest, _: usize, total: Duration) -> Result<HttpResponse> {
        self.record(request, total, false)
    }
    fn streams_bodies(&self) -> bool {
        self.streaming
    }
    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        _: usize,
        total: Duration,
    ) -> Result<HttpStreamResponse> {
        self.record(request, total, true)
            .map(HttpStreamResponse::buffered)
    }
}

fn options(connect: u64, read: u64, keepalive: bool) -> HttpTransportOptions {
    HttpTransportOptions {
        connect_timeout: Some(Duration::from_secs(connect)),
        read_timeout: Some(Duration::from_secs(read)),
        tcp_keepalive: Some(keepalive),
        total_timeout: None,
    }
}
fn set_options(requester: &mut Value, connect: u64, read: u64, keepalive: bool) {
    requester["connect_timeout_in_seconds"] = json!(connect);
    requester["read_timeout_in_seconds"] = json!(read);
    requester["use_tcp_keepalive"] = json!(keepalive);
}
fn execute(
    plan: &ExecutionPlan,
    http: &mut impl HttpPort,
    secrets: &mut Secrets,
) -> Result<ExecutionOutcome> {
    plan.execute(
        http,
        secrets,
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Read,
        &BTreeMap::new(),
    )
}

#[test]
fn pagination_retry_retains_policy_and_separate_total_budget() {
    let (mut source, pipeline) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    set_options(&mut retriever["requester"], 3, 9, false);
    retriever["requester"]["error_handler"] = json!({"type":"DefaultErrorHandler","max_retries":1,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]});
    retriever["paginator"] = json!({"type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response.get('next') }}","stop_condition":"{{ not response.get('next') }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}});
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![
        (503, json!({})),
        (200, json!({"items":[{"id":1}],"next":"p2"})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    execute(&plan, &mut http, &mut Secrets::default()).unwrap();
    assert_eq!(http.seen.len(), 3);
    for seen in &http.seen {
        assert_eq!(seen.transport, options(3, 9, false));
        assert!(seen.total > Duration::from_secs(9));
    }
    assert!(http.seen[2].url.contains("page=p2"));
}

#[test]
fn lazy_streaming_receives_the_same_requester_policy() {
    let (mut source, pipeline) = documents();
    set_options(
        &mut source["streams"][0]["retriever"]["requester"],
        2,
        4,
        true,
    );
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![(200, json!({"items":[{"id":1}]}))]);
    http.streaming = true;
    execute(&plan, &mut http, &mut Secrets::default()).unwrap();
    assert_eq!(http.seen[0].transport, options(2, 4, true));
    assert!(http.seen[0].streaming);
}

#[test]
fn unsupported_nested_requester_refuses_before_secrets_and_any_http() {
    let (mut source, mut pipeline) = async_documents();
    let retriever = &mut source["streams"][0]["retriever"];
    set_options(&mut retriever["polling_requester"], 2, 4, true);
    retriever["creation_requester"]["authenticator"] =
        json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}"});
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/7"});
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![]);
    http.supports = false;
    let mut secrets = Secrets::default();
    let result = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut AsyncControl {
            run_id: "unsupported".into(),
            ..Default::default()
        },
        &Limits::default(),
    );
    // The helper owns its secret port, so also directly exercise preflight with observable secrets below.
    assert!(matches!(result, Err(ExecutionError::Unsupported)));
    assert!(http.seen.is_empty());
    let result = execute(&plan, &mut http, &mut secrets);
    assert!(matches!(result, Err(ExecutionError::Unsupported)));
    assert!(secrets.calls.is_empty());
    assert!(http.seen.is_empty());
}

#[test]
fn async_phases_and_deferred_cleanup_keep_their_own_policies() {
    let (mut source, pipeline) = async_documents();
    let r = &mut source["streams"][0]["retriever"];
    set_options(&mut r["creation_requester"], 1, 11, true);
    set_options(&mut r["polling_requester"], 2, 12, false);
    set_options(&mut r["download_requester"], 4, 14, false);
    r["download_target_requester"] =
        json!({"type":"HttpRequester","url":"https://api.example.invalid/target"});
    set_options(&mut r["download_target_requester"], 3, 13, true);
    r["download_target_extractor"] = json!({"type":"DpathExtractor","field_path":["url"]});
    r["delete_requester"] = json!({"type":"HttpRequester","url":"https://api.example.invalid/delete","http_method":"POST","error_handler":handler_for_cleanup_retry()});
    set_options(&mut r["delete_requester"], 5, 15, true);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![
        (200, json!({"id":"job"})),
        (200, json!({"status":"DONE"})),
        (200, json!({"url":"https://files.example.invalid/file"})),
        (200, json!({"records":[{"id":1}]})),
        (503, json!({})),
        (204, json!({})),
    ]);
    let mut clock = Time::default();
    let mut outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut Sink::default(),
        &mut AsyncControl {
            run_id: "phases".into(),
            ..Default::default()
        },
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(
        http.seen.iter().map(|s| s.transport).collect::<Vec<_>>(),
        [
            options(1, 11, true),
            options(2, 12, false),
            options(3, 13, true),
            options(4, 14, false)
        ]
    );
    super::super::runner::run_async_cleanups(
        std::mem::take(&mut outcome.async_cleanup_requests),
        &mut http,
        &crate::insecure_http::InsecureHttpHosts::none(),
        &mut clock,
        &Limits::default(),
        Duration::ZERO,
        outcome.report.requests,
        outcome.report.response_bytes,
        &mut outcome.async_cleanup_retry_delay,
        None,
        outcome.async_cleanup_budget_state.as_mut(),
        Some(&mut outcome.report),
    );
    assert_eq!(http.seen.len(), 6);
    for seen in &http.seen[4..] {
        assert_eq!(seen.transport, options(5, 15, true));
        assert!(seen.total <= Duration::from_secs(2));
    }
}

#[test]
fn async_abort_uses_its_own_requester_policy() {
    let (mut source, pipeline) = async_documents();
    let r = &mut source["streams"][0]["retriever"];
    r["abort_requester"] = json!({"type":"HttpRequester","url":"https://api.example.invalid/abort","http_method":"POST"});
    set_options(&mut r["abort_requester"], 6, 16, false);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![
        (200, json!({"id":"job"})),
        (200, json!({"status":"EXPIRED"})),
        (200, json!({})),
    ]);
    let result = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut AsyncControl {
            run_id: "abort".into(),
            ..Default::default()
        },
        &Limits::default(),
    );
    assert!(result.is_err());
    assert_eq!(http.seen.len(), 3);
    assert_eq!(http.seen[2].transport, options(6, 16, false));
}

#[test]
fn session_login_uses_its_requester_policy_and_oauth_uses_defaults() {
    let (mut source, mut pipeline) = documents();
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    set_options(requester, 1, 2, false);
    requester["authenticator"] = json!({"type":"SessionTokenAuthenticator",
        "login_requester":{"type":"HttpRequester","url":"https://auth.example.invalid/login",
            "connect_timeout_in_seconds":3,"read_timeout_in_seconds":4,"use_tcp_keepalive":true},
        "session_token_path":["token"],"expiration_duration":"PT2M","request_authentication":{"type":"Bearer"}});
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![
        (200, json!({"token":"value"})),
        (200, json!({"items":[]})),
    ]);
    execute(&plan, &mut http, &mut Secrets::default()).unwrap();
    assert_eq!(
        http.seen.iter().map(|s| s.transport).collect::<Vec<_>>(),
        [options(3, 4, true), options(1, 2, false)]
    );

    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({"type":"OAuthAuthenticator",
        "grant_type":"client_credentials","client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}","token_refresh_endpoint":"https://auth.example.invalid/token"});
    pipeline["secrets"] = json!({"client_id":"projects/test/secrets/key/versions/7","client_secret":"projects/test/secrets/key/versions/7"});
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![
        (200, json!({"access_token":"token","expires_in":3600})),
        (200, json!({"items":[]})),
    ]);
    execute(&plan, &mut http, &mut Secrets::default()).unwrap();
    assert_eq!(
        http.seen.iter().map(|s| s.transport).collect::<Vec<_>>(),
        [HttpTransportOptions::default(), options(1, 2, false)]
    );
}

#[test]
fn transport_compile_rejects_invalid_literals_before_effects() {
    let (source, pipeline) = documents();
    for field in ["connect_timeout_in_seconds", "read_timeout_in_seconds"] {
        for value in [
            json!(null),
            json!(0),
            json!(-1),
            json!(1_000_001),
            json!("1"),
            json!(true),
            json!(1e-20),
        ] {
            let mut candidate = source.clone();
            candidate["streams"][0]["retriever"]["requester"][field] = value.clone();
            assert!(compile(&candidate, &pipeline).is_err(), "{field}: {value}");
        }
    }
    for value in [json!(null), json!(1), json!("false")] {
        let mut candidate = source.clone();
        candidate["streams"][0]["retriever"]["requester"]["use_tcp_keepalive"] = value.clone();
        assert!(compile(&candidate, &pipeline).is_err(), "{value}");
    }
}

#[test]
fn unsupported_session_login_refuses_before_source_secret_or_http() {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({"type":"SessionTokenAuthenticator",
        "login_requester":{"type":"HttpRequester","url":"https://auth.example.invalid/login","read_timeout_in_seconds":2},
        "session_token_path":["token"],"expiration_duration":"PT2M","request_authentication":{"type":"Bearer"}});
    // Source authentication may require a secret even though login policy alone is unsupported.
    pipeline["secrets"] = json!({"unused":"projects/test/secrets/key/versions/7"});
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![]);
    http.supports = false;
    let mut secrets = Secrets::default();
    assert!(matches!(
        execute(&plan, &mut http, &mut secrets),
        Err(ExecutionError::Unsupported)
    ));
    assert!(http.seen.is_empty());
    assert!(secrets.calls.is_empty());
}

#[test]
fn read_failure_does_not_publish_new_sync_token_or_output() {
    let (mut source, mut pipeline) = documents();
    source["version"] = json!("7.45.0");
    source["streams"][0]["incremental_sync"] = json!({"type":"SyncTokenCursor","token_path":["meta","sync"],"initial_token":"*",
        "token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"sync"}});
    source["streams"][0]["retriever"]["paginator"] = json!({"type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response.get('next') }}","stop_condition":"{{ not response.get('next') }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}});
    set_options(
        &mut source["streams"][0]["retriever"]["requester"],
        3,
        5,
        true,
    );
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let template = two_stream_plan();
    let mut plan =
        compile_with_mapper(&source, &pipeline, template.mapper, template.destination).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "7.45.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let mut control = CommitStore::default();
    let run = |control: &mut CommitStore, name: &str, http: &mut RecordingPort| {
        plan.execute_and_commit_selected_streams(
            control,
            "test",
            name.into(),
            name.into(),
            "fixture-worker",
            crate::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(30),
                Duration::from_secs(5),
            )
            .unwrap(),
            &NeverCancelled,
            http,
            &mut Secrets::default(),
            &mut Time::default(),
            PairRunSink {
                run_id: name.into(),
                attempt_id: name.into(),
                records: Vec::new(),
                fail_finish: false,
            },
            &Limits::default(),
            &BTreeMap::new(),
        )
    };
    let mut seed = RecordingPort::new(vec![(
        200,
        json!({"items":[{"id":1}],"meta":{"sync":"old"}}),
    )]);
    run(&mut control, "seed", &mut seed).unwrap();
    let pointer = |c: &CommitStore| -> crate::commit::CommitPointer {
        serde_json::from_slice(&c.objects["pipelines/test/commit-pointer.json"].bytes).unwrap()
    };
    let before = pointer(&control);
    let mut interrupted = RecordingPort::new(vec![(
        200,
        json!({"items":[{"id":2}],"next":"p2","meta":{"sync":"early"}}),
    )]);
    // An adapter maps an interrupted buffered body read to Http; exhaustion keeps retries failing.
    interrupted.replies.push_back(Err(ExecutionError::Http));
    assert!(run(&mut control, "interrupted", &mut interrupted).is_err());
    assert!(interrupted.seen.len() >= 2);
    assert!(
        interrupted
            .seen
            .iter()
            .all(|s| s.transport == options(3, 5, true))
    );
    let after = pointer(&control);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.streams, before.streams);
    let mut retry = RecordingPort::new(vec![(
        200,
        json!({"items":[{"id":2}],"meta":{"sync":"new"}}),
    )]);
    run(&mut control, "retry", &mut retry).unwrap();
    assert_eq!(
        pointer(&control)
            .cursor_states
            .values()
            .next()
            .unwrap()
            .value["token"],
        json!("new")
    );
}

#[test]
fn dynamic_schema_requester_preserves_its_own_policy() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["schema_loader"] = json!({"type":"DynamicSchemaLoader",
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/schema",
            "read_timeout_in_seconds":7,"use_tcp_keepalive":false},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
        "schema_type_identifier":{"schema_pointer":["fields"],"key_pointer":["name"],"type_pointer":["kind"],
            "types_mapping":[{"current_type":"whole","target_type":"integer"}]}});
    set_options(
        &mut source["streams"][0]["retriever"]["requester"],
        2,
        3,
        true,
    );
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![
        (
            200,
            json!({"items":[{"fields":[{"name":"id","kind":"whole"}]}]}),
        ),
        (200, json!({"items":[{"id":7}]})),
    ]);
    plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(http.seen.len(), 2);
    assert_eq!(
        http.seen[0].transport,
        HttpTransportOptions {
            connect_timeout: None,
            read_timeout: Some(Duration::from_secs(7)),
            tcp_keepalive: Some(false),
            total_timeout: None,
        }
    );
    assert_eq!(http.seen[1].transport, options(2, 3, true));
}

#[test]
fn a_declared_total_timeout_bounds_each_attempt() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["requester"]["total_timeout_in_seconds"] = json!(20);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![(200, json!({"items":[{"id":1}]}))]);
    execute(&plan, &mut http, &mut Secrets::default()).unwrap();
    assert_eq!(http.seen.len(), 1);
    assert_eq!(
        http.seen[0].transport.total_timeout,
        Some(Duration::from_secs(20))
    );
    assert!(http.seen[0].total <= Duration::from_secs(20));
    // Without one, an attempt may take up to the engine's ceiling.
    let (source, pipeline) = documents();
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![(200, json!({"items":[{"id":1}]}))]);
    execute(&plan, &mut http, &mut Secrets::default()).unwrap();
    assert_eq!(http.seen[0].transport.total_timeout, None);
    assert!(http.seen[0].total > Duration::from_secs(20));
    assert!(http.seen[0].total <= Duration::from_secs(300));
}

#[test]
fn a_total_timeout_above_the_engine_ceiling_is_refused_before_source_effects() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["requester"]["total_timeout_in_seconds"] = json!(301);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = RecordingPort::new(vec![(200, json!({"items":[{"id":1}]}))]);
    assert!(execute(&plan, &mut http, &mut Secrets::default()).is_err());
    assert!(http.seen.is_empty());
}

#[test]
fn unsupported_fork_is_refused_before_source_effects() {
    #[derive(Clone)]
    struct ForkPort {
        worker: bool,
        calls: Arc<AtomicUsize>,
        forks: Arc<AtomicUsize>,
    }
    impl HttpPort for ForkPort {
        fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
            !self.worker || *options == HttpTransportOptions::default()
        }
        fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(ExecutionError::Http)
        }
        fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
            self.forks.fetch_add(1, Ordering::SeqCst);
            Some(Box::new(Self {
                worker: true,
                calls: Arc::clone(&self.calls),
                forks: Arc::clone(&self.forks),
            }))
        }
    }
    let (mut source, mut pipeline) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    set_options(
        &mut source["streams"][0]["retriever"]["requester"],
        1,
        2,
        true,
    );
    source["streams"][0]["retriever"]["requester"]["authenticator"] =
        json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}"});
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/7"});
    pipeline["streams"] = json!([{"name":"items","sync_mode":"full_refresh"},{"name":"other","sync_mode":"full_refresh"}]);
    let plan = compile(&source, &pipeline).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let forks = Arc::new(AtomicUsize::new(0));
    let mut http = ForkPort {
        worker: false,
        calls: Arc::clone(&calls),
        forks: Arc::clone(&forks),
    };
    let mut secrets = Secrets::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut secrets,
        &mut SharedTime(Arc::new(Mutex::new(Duration::ZERO))),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    assert_eq!(result.err(), Some(ExecutionError::Unsupported));
    assert_eq!(forks.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(secrets.calls.is_empty());
}

#[test]
fn unsupported_datetime_window_fork_is_refused_before_source_effects() {
    struct WindowPort {
        worker: bool,
        calls: Arc<AtomicUsize>,
        forks: Arc<AtomicUsize>,
    }
    impl HttpPort for WindowPort {
        fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
            !self.worker || *options == HttpTransportOptions::default()
        }
        fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(ExecutionError::Http)
        }
        fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
            self.forks.fetch_add(1, Ordering::SeqCst);
            Some(Box::new(Self {
                worker: true,
                calls: Arc::clone(&self.calls),
                forks: Arc::clone(&self.forks),
            }))
        }
    }
    let (mut source, mut pipeline) = documents();
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01","end_datetime":"2026-09-06",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["schema_loader"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    set_options(requester, 1, 2, true);
    requester["authenticator"] =
        json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}"});
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/7"});
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let plan = compile(&source, &pipeline).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let forks = Arc::new(AtomicUsize::new(0));
    let mut http = WindowPort {
        worker: false,
        calls: Arc::clone(&calls),
        forks: Arc::clone(&forks),
    };
    let mut secrets = Secrets::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut secrets,
        &mut SharedTime(Arc::new(Mutex::new(Duration::ZERO))),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    assert_eq!(result.err(), Some(ExecutionError::Unsupported));
    assert_eq!(forks.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(secrets.calls.is_empty());
}

#[test]
fn datetime_windows_reuse_preflighted_workers_across_batches() {
    struct WindowPort {
        calls: Arc<AtomicUsize>,
        forks: Arc<AtomicUsize>,
    }
    impl HttpPort for WindowPort {
        fn supports_transport_options(&self, _: &HttpTransportOptions) -> bool {
            true
        }
        fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: br#"{"items":[]}"#.to_vec(),
            })
        }
        fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
            let fork = self.forks.fetch_add(1, Ordering::SeqCst);
            (fork < 2).then(|| {
                Box::new(Self {
                    calls: Arc::clone(&self.calls),
                    forks: Arc::clone(&self.forks),
                }) as Box<dyn HttpPort + Send>
            })
        }
    }
    let (mut source, mut pipeline) = documents();
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01","end_datetime":"2026-09-06",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["schema_loader"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    set_options(
        &mut source["streams"][0]["retriever"]["requester"],
        1,
        2,
        true,
    );
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let plan = compile(&source, &pipeline).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let forks = Arc::new(AtomicUsize::new(0));
    let mut http = WindowPort {
        calls: Arc::clone(&calls),
        forks: Arc::clone(&forks),
    };
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut SharedTime(Arc::new(Mutex::new(Duration::ZERO))),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    )
    .unwrap();
    assert_eq!(forks.load(Ordering::SeqCst), 2);
    assert!(calls.load(Ordering::SeqCst) > 2);
}

#[test]
fn omitted_controls_and_fractional_seconds_reach_the_port() {
    let (mut source, pipeline) = documents();
    let mut http = RecordingPort::new(vec![(200, json!({"items":[]}))]);
    execute(
        &compile(&source, &pipeline).unwrap(),
        &mut http,
        &mut Secrets::default(),
    )
    .unwrap();
    assert_eq!(http.seen[0].transport, HttpTransportOptions::default());
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    requester["connect_timeout_in_seconds"] = json!(1.5);
    requester["read_timeout_in_seconds"] = json!(0.125);
    requester["use_tcp_keepalive"] = json!(false);
    let mut http = RecordingPort::new(vec![(200, json!({"items":[]}))]);
    execute(
        &compile(&source, &pipeline).unwrap(),
        &mut http,
        &mut Secrets::default(),
    )
    .unwrap();
    assert_eq!(
        http.seen[0].transport,
        HttpTransportOptions {
            connect_timeout: Some(Duration::from_millis(1500)),
            read_timeout: Some(Duration::from_millis(125)),
            tcp_keepalive: Some(false),
            total_timeout: None,
        }
    );
}
