//! Synthetic sync-token passes through the ordinary Rust runner and commit protocol.
use super::*;

fn fixture() -> (Value, Value) {
    let (mut source, mut pipeline) = documents();
    source["version"] = json!("7.45.0");
    source["streams"][0]["cursor_sync"] = json!({
        "type":"TokenCursor", "token_path":["meta", "sync"], "initial_token":"*",
        "token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"sync"}
    });
    source["streams"][0]["reader"]["paging_rule"] = json!({
        "type":"Paginator",
        "paging_mode":{"type":"CursorPaging","cursor_value":"{{ response.get('next') }}",
            "stop_condition":"{{ not response.get('next') }}"},
        "paging_token":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
    });
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    (source, pipeline)
}

fn committed_plan(source: &Value, pipeline: &Value) -> ExecutionPlan {
    let template = two_stream_plan();
    let mut plan =
        compile_with_mapper(source, pipeline, template.mapper, template.destination).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "7.45.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    plan
}

fn execute(
    plan: &ExecutionPlan,
    control: &mut impl crate::commit::CommitControlPort,
    name: &str,
    http: &mut Http,
    fail_finish: bool,
    limits: &Limits,
) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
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
            fail_finish,
        },
        limits,
        &BTreeMap::new(),
    )
}

fn pointer(control: &CommitStore) -> crate::commit::CommitPointer {
    serde_json::from_slice(&control.objects["pipelines/test/commit-pointer.json"].bytes).unwrap()
}

fn token(pointer: &crate::commit::CommitPointer) -> &Value {
    &pointer.cursor_states.values().next().unwrap().value
}

fn query(request: &HttpRequest) -> BTreeMap<String, String> {
    url::Url::parse(&request.url)
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect()
}

#[test]
fn two_committed_passes_freeze_the_saved_token_until_the_terminal_page() {
    let (mut source, pipeline) = fixture();
    source["streams"][0]["cursor_sync"]["cursor_field"] = json!("id");
    let plan = committed_plan(&source, &pipeline);
    let mut control = CommitStore::default();
    let mut first = Http::new(vec![
        (
            200,
            json!({"items":[{"id":99}],"next":"p2","meta":{"sync":"misleading"}}),
        ),
        (200, json!({"items":[{"id":1}],"meta":{"sync":"z"}})),
    ]);
    let result = execute(
        &plan,
        &mut control,
        "first",
        &mut first,
        false,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(result.outcome.report.records, 2);
    assert_eq!(query(&first.requests[0])["sync"], "*");
    assert_eq!(query(&first.requests[1])["sync"], "*");
    assert_eq!(query(&first.requests[1])["page"], "p2");
    let saved = pointer(&control);
    assert_eq!(token(&saved)["state_type"], "sync_token");
    assert_eq!(token(&saved)["token"], "z");
    assert_eq!(
        serde_json::to_value(saved.cursor_states.values().next().unwrap().kind).unwrap(),
        "sync_token"
    );

    let mut second = Http::new(vec![
        (
            200,
            json!({"items":[{"id":0}],"next":"p3","meta":{"sync":"other"}}),
        ),
        (200, json!({"items":[],"meta":{"sync":"a"}})),
    ]);
    execute(
        &plan,
        &mut control,
        "second",
        &mut second,
        false,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(query(&second.requests[0])["sync"], "z");
    assert_eq!(query(&second.requests[1])["sync"], "z");
    assert_eq!(query(&second.requests[1])["page"], "p3");
    assert_eq!(token(&pointer(&control))["token"], "a");
}

#[test]
fn failed_passes_keep_the_published_token_and_retry_with_it() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut control = CommitStore::default();
    execute(
        &plan,
        &mut control,
        "seed",
        &mut Http::new(vec![(
            200,
            json!({"items":[{"id":1}],"meta":{"sync":"old"}}),
        )]),
        false,
        &Limits::default(),
    )
    .unwrap();
    let before = pointer(&control);
    let pages = || {
        vec![
            (
                200,
                json!({"items":[{"id":2}],"next":"p2","meta":{"sync":"early"}}),
            ),
            (200, json!({"items":[{"id":3}],"meta":{"sync":"new"}})),
        ]
    };
    for (name, replies, fail_finish, limits) in [
        (
            "page-error",
            vec![(200, pages()[0].1.clone()), (400, json!({}))],
            false,
            Limits::default(),
        ),
        (
            "page-budget",
            pages(),
            false,
            Limits {
                pages: 1,
                ..Limits::default()
            },
        ),
        ("sink-error", pages(), true, Limits::default()),
    ] {
        let mut http = Http::new(replies);
        assert!(
            execute(&plan, &mut control, name, &mut http, fail_finish, &limits).is_err(),
            "{name}"
        );
        assert_eq!(query(&http.requests[0])["sync"], "old");
        let after = pointer(&control);
        assert_eq!(after.cursor_states, before.cursor_states, "{name}");
        assert_eq!(after.streams, before.streams, "{name}");
    }
    let mut retry = Http::new(pages());
    execute(
        &plan,
        &mut control,
        "retry",
        &mut retry,
        false,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(query(&retry.requests[0])["sync"], "old");
    assert_eq!(query(&retry.requests[1])["sync"], "old");
    assert_eq!(token(&pointer(&control))["token"], "new");
}

#[test]
fn completion_and_missing_tokens_retain_saved_state_or_create_an_empty_marker() {
    let (mut source, pipeline) = fixture();
    source["streams"][0]["cursor_sync"]["completion_condition"] =
        json!("{{ response.get('done', false) }}");
    let plan = compile(&source, &pipeline).unwrap();
    let prior = json!({"state_type":"sync_token","token":"old"});
    for response in [
        json!({"items":[{"id":1}],"done":false,"meta":{"sync":{"invalid":true}}}),
        json!({"items":[{"id":1}],"done":true}),
        json!({"items":[{"id":1}],"done":true,"meta":{"sync":null}}),
        json!({"items":[{"id":1}],"done":true,"meta":{"sync":""}}),
    ] {
        let mut http = Http::new(vec![(200, response)]);
        let (records, next) = read_with_state(&plan, &mut http, Some(prior.clone()));
        assert_eq!(records, vec![json!({"id":1})]);
        assert_eq!(next.unwrap()["token"], "old");
    }
    let mut http = Http::new(vec![(200, json!({"items":[],"done":false}))]);
    let (_, next) = read_with_state(&plan, &mut http, None);
    let marker = next.unwrap();
    assert_eq!(marker["state_type"], "sync_token");
    assert!(marker.get("token").is_none());
    assert_eq!(query(&http.requests[0])["sync"], "*");
}

#[test]
fn request_options_send_the_same_opaque_value_in_all_four_locations() {
    for location in ["request_parameter", "header", "body_json", "body_data"] {
        let (mut source, pipeline) = fixture();
        let requester = &mut source["streams"][0]["reader"]["request"];
        requester["http_method"] = json!("POST");
        if location == "body_json" {
            requester["request_body_json"] = json!({"kept":true});
        }
        source["streams"][0]["cursor_sync"]["token_option"] = if location == "body_json" {
            json!({"type":"RequestOption","inject_into":location,"field_path":["nested","sync"]})
        } else {
            json!({"type":"RequestOption","inject_into":location,"field_name":"sync"})
        };
        let plan = compile(&source, &pipeline).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[],"meta":{"sync":"next"}}))]);
        let (_, next) = read_with_state(
            &plan,
            &mut http,
            Some(json!({"state_type":"sync_token","token":"a+b /?"})),
        );
        assert_eq!(next.unwrap()["token"], "next");
        let request = &http.requests[0];
        match location {
            "request_parameter" => assert_eq!(query(request)["sync"], "a+b /?"),
            "header" => assert_eq!(request.headers["sync"], "a+b /?"),
            "body_json" => assert_eq!(
                serde_json::from_slice::<Value>(request.body.as_ref().unwrap()).unwrap(),
                json!({"kept":true,"nested":{"sync":"a+b /?"}})
            ),
            "body_data" => {
                let form: BTreeMap<_, _> =
                    url::form_urlencoded::parse(request.body.as_ref().unwrap())
                        .into_owned()
                        .collect();
                assert_eq!(form["sync"], "a+b /?");
            }
            _ => unreachable!(),
        }
    }
}

#[derive(Default)]
struct PublicationFault {
    inner: CommitStore,
    fail: bool,
    fail_pointer_writes: usize,
    prepared_during_fault: bool,
    rejected_pointer_writes: usize,
}
impl crate::commit::CommitControlPort for PublicationFault {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> std::result::Result<Option<crate::commit::VersionedObject>, crate::commit::CommitError>
    {
        self.inner.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<u64, crate::commit::CommitError> {
        if self.fail && path.contains("commits/test/") {
            return Err(crate::commit::CommitError::StoreFailure);
        }
        let result = self.inner.create_immutable(path, bytes, timeout);
        if result.is_ok() && self.fail_pointer_writes > 0 && path.contains("commits/test/") {
            self.prepared_during_fault = true;
        }
        result
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<crate::commit::CasResult, crate::commit::CommitError> {
        if self.prepared_during_fault
            && self.fail_pointer_writes > 0
            && path.ends_with("commit-pointer.json")
        {
            self.fail_pointer_writes -= 1;
            self.rejected_pointer_writes += 1;
            return Err(crate::commit::CommitError::StoreFailure);
        }
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        timeout: Duration,
    ) -> std::result::Result<(), crate::commit::CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

#[test]
fn failed_publication_never_exposes_a_new_token_or_output() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut store = PublicationFault::default();
    let page = |value| {
        Http::new(vec![(
            200,
            json!({"items":[{"id":1}],"meta":{"sync":value}}),
        )])
    };
    execute(
        &plan,
        &mut store,
        "seed",
        &mut page("old"),
        false,
        &Limits::default(),
    )
    .unwrap();
    let before = pointer(&store.inner);
    store.fail = true;
    let mut failed = page("new");
    assert!(
        execute(
            &plan,
            &mut store,
            "failure",
            &mut failed,
            false,
            &Limits::default()
        )
        .is_err()
    );
    let after = pointer(&store.inner);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.streams, before.streams);
    store.fail = false;
    let mut retry = page("new");
    execute(
        &plan,
        &mut store,
        "retry",
        &mut retry,
        false,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(query(&retry.requests[0])["sync"], "old");
    assert_eq!(token(&pointer(&store.inner))["token"], "new");
}

fn try_read(
    plan: &ExecutionPlan,
    state: Option<Value>,
    response: Value,
) -> (Result<ExecutionOutcome>, Http, Secrets) {
    let mut http = Http::new(vec![(200, response)]);
    let mut secrets = Secrets::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut secrets,
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        state.into_iter().map(|value| (0, value)).collect(),
        true,
        None,
        None,
    );
    (result, http, secrets)
}

#[test]
fn token_values_are_opaque_exact_strings_or_integers_and_invalid_types_fail_safely() {
    let (source, pipeline) = fixture();
    let plan = compile(&source, &pipeline).unwrap();
    for (value, expected) in [
        (json!("  z+/?  "), "  z+/?  "),
        (json!(0), "0"),
        (json!(-42), "-42"),
        (
            serde_json::from_str::<Value>("184467440737095516160000").unwrap(),
            "184467440737095516160000",
        ),
    ] {
        let mut http = Http::new(vec![(200, json!({"items":[],"meta":{"sync":value}}))]);
        let (_, state) = read_with_state(&plan, &mut http, None);
        assert_eq!(state.unwrap()["token"], expected);
    }
    for value in [
        json!(true),
        json!(1.5),
        json!([]),
        json!({}),
        json!("x".repeat(16_385)),
    ] {
        let (result, _, _) = try_read(&plan, None, json!({"items":[],"meta":{"sync":value}}));
        let error = result.err().expect("invalid token must fail");
        assert!(!format!("{error:?}").contains("xxxxx"));
    }
}

#[test]
fn malformed_native_state_is_refused_before_http_or_secret_access() {
    let (mut source, mut pipeline) = fixture();
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    source["streams"][0]["reader"]["request"]["request_auth"] = json!({
        "type":"ApiKeyAuth", "api_token":"{{ config['api_key'] }}", "header":"Authorization"
    });
    let plan = compile(&source, &pipeline).unwrap();
    for state in [
        json!("bad"),
        json!({}),
        json!({"state_type":"datetime","token":"old"}),
        json!({"state_type":"sync_token","token":""}),
        json!({"state_type":"sync_token","token":42}),
        json!({"state_type":"sync_token","token":"x".repeat(16_385)}),
        json!({"state_type":"sync_token","extra":"x"}),
    ] {
        let (result, http, secrets) = try_read(&plan, Some(state), json!({"items":[]}));
        assert!(result.is_err());
        assert!(http.requests.is_empty());
        assert!(secrets.calls.is_empty());
    }
}

#[test]
fn config_templates_and_completion_context_are_used_without_exposing_initial_state() {
    let (mut source, mut pipeline) = fixture();
    pipeline["config"] =
        json!({"envelope":"meta", "initial":"start", "field":"id", "enabled":true});
    let cursor = &mut source["streams"][0]["cursor_sync"];
    cursor["token_path"] = json!(["{{ config.envelope }}", "sync"]);
    cursor["initial_token"] = json!("{{ config.initial }}");
    cursor["cursor_field"] = json!("{{ config.field }}");
    cursor["$params"] = json!({"expected":"yes"});
    cursor["completion_condition"] = json!(
        "{{ config.enabled and response.done and headers['x-complete'] == parameters.expected and stream_slice == {} }}"
    );
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[],"done":true,"meta":{"sync":"ok"}}),
    )]);
    http.replies[0]
        .headers
        .insert("x-complete".into(), "yes".into());
    let (_, state) = read_with_state(&plan, &mut http, None);
    assert_eq!(query(&http.requests[0])["sync"], "start");
    assert_eq!(state.unwrap()["token"], "ok");
    assert_eq!(
        plan.discover_streams()[0].cursor_field.as_deref(),
        Some("id")
    );

    source["streams"][0]["cursor_sync"]
        .as_object_mut()
        .unwrap()
        .remove("initial_token");
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[],"done":false}))]);
    let (_, state) = read_with_state(&plan, &mut http, None);
    assert!(!query(&http.requests[0]).contains_key("sync"));
    assert!(state.unwrap().get("token").is_none());
}

#[test]
fn sync_and_pagination_options_cannot_collide() {
    let (mut source, pipeline) = fixture();
    source["streams"][0]["cursor_sync"]["token_option"]["field_name"] = json!("page");
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn checkpoint_kind_mismatch_starts_the_stream_again_and_says_so() {
    let _ = crate::schema_drift::take_refused();
    let (mut source, mut pipeline) = fixture();
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    source["streams"][0]["reader"]["request"]["request_auth"] = json!({
        "type":"ApiKeyAuth", "api_token":"{{ config['api_key'] }}", "header":"Authorization"
    });
    let plan = committed_plan(&source, &pipeline);
    let mut store = CommitStore::default();
    execute(
        &plan,
        &mut store,
        "seed-kind",
        &mut Http::new(vec![(200, json!({"items":[],"meta":{"sync":"saved"}}))]),
        false,
        &Limits::default(),
    )
    .unwrap();
    let mut corrupted = pointer(&store);
    let checkpoint = corrupted.cursor_states.values_mut().next().unwrap();
    checkpoint.kind = crate::commit::CursorStateKind::Datetime;
    checkpoint.value = json!("2026-09-27");
    store
        .objects
        .get_mut("pipelines/test/commit-pointer.json")
        .unwrap()
        .bytes = serde_json::to_vec(&corrupted).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[],"meta":{"sync":"again"}}))]);
    let mut secrets = Secrets::default();
    let result = plan.execute_and_commit_selected_streams(
        &mut store,
        "test",
        "bad-kind".into(),
        "bad-kind".into(),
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
        &mut http,
        &mut secrets,
        &mut Time::default(),
        PairRunSink {
            run_id: "bad-kind".into(),
            attempt_id: "bad-kind".into(),
            records: Vec::new(),
            fail_finish: false,
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    // A stored value of another kind does not read: the stream starts again from its start, the
    // run says so, and what the first run committed stays.
    assert!(result.is_ok(), "{:?}", result.err());
    assert_eq!(http.requests.len(), 1);
    assert_eq!(query(&http.requests[0])["sync"], "*");
    let warned = crate::schema_drift::take_refused();
    assert_eq!(warned.len(), 1);
    assert_eq!(warned[0].code, "RNL-STATE-IDENTITY-MISMATCH");
    assert_eq!(warned[0].outcome, "restarted");
}

#[test]
fn sync_token_uses_buffered_response_even_when_http_supports_streaming() {
    struct StreamingPort {
        inner: Http,
        streamed: usize,
    }
    impl HttpPort for StreamingPort {
        fn send(
            &mut self,
            request: &HttpRequest,
            max: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            self.inner.send(request, max, timeout)
        }
        fn streams_bodies(&self) -> bool {
            true
        }
        fn send_streaming(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<crate::execution::HttpStreamResponse> {
            self.streamed += 1;
            Err(ExecutionError::Http)
        }
    }
    let (mut source, pipeline) = fixture();
    source["streams"][0]["reader"]
        .as_object_mut()
        .unwrap()
        .remove("paging_rule");
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = StreamingPort {
        inner: Http::new(vec![
            (200, json!({"items":[{"id":1}],"meta":{"sync":"saved"}})),
            (200, json!({"items":[{"id":2}],"meta":{"sync":"next"}})),
        ]),
        streamed: 0,
    };
    let mut state = BTreeMap::new();
    for expected in ["saved", "next"] {
        let outcome = plan
            .execute_with_cursor_state(
                &mut http,
                &mut Secrets::default(),
                &mut Time::default(),
                &mut Sink::default(),
                &Limits::default(),
                Mode::Extract,
                &BTreeMap::new(),
                state,
                true,
                None,
                None,
            )
            .unwrap();
        state = outcome.next_cursor_states;
        assert_eq!(state[&0]["token"], expected);
    }
    assert_eq!(http.streamed, 0);
    assert_eq!(query(&http.inner.requests[0])["sync"], "*");
    assert_eq!(query(&http.inner.requests[1])["sync"], "saved");
}

#[test]
fn failed_final_pointer_publication_preserves_visible_outputs_and_token() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut store = PublicationFault::default();
    let page = |value| {
        Http::new(vec![(
            200,
            json!({"items":[{"id":1}],"meta":{"sync":value}}),
        )])
    };
    execute(
        &plan,
        &mut store,
        "cas-seed",
        &mut page("old"),
        false,
        &Limits::default(),
    )
    .unwrap();
    let before = pointer(&store.inner);
    store.fail_pointer_writes = 2;
    let mut failed = page("new");
    assert!(
        execute(
            &plan,
            &mut store,
            "cas-failure",
            &mut failed,
            false,
            &Limits::default()
        )
        .is_err()
    );
    assert!(
        store.prepared_during_fault,
        "a prepared commit record must already exist"
    );
    assert_eq!(store.rejected_pointer_writes, 2);
    let after = pointer(&store.inner);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.streams, before.streams);
    let mut retry = page("new");
    execute(
        &plan,
        &mut store,
        "cas-retry",
        &mut retry,
        false,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(query(&retry.requests[0])["sync"], "old");
    assert_eq!(token(&pointer(&store.inner))["token"], "new");
}

#[test]
fn records_and_an_empty_marker_commit_together_before_initial_token_is_reused() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut store = CommitStore::default();
    let mut first = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let result = execute(
        &plan,
        &mut store,
        "marker-first",
        &mut first,
        false,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(result.outcome.report.records, 1);
    let saved = pointer(&store);
    assert_eq!(token(&saved), &json!({"state_type":"sync_token"}));
    assert_eq!(saved.streams.values().next().unwrap().objects[0].records, 1);
    let mut second = Http::new(vec![(200, json!({"items":[],"meta":{"sync":"next"}}))]);
    execute(
        &plan,
        &mut store,
        "marker-second",
        &mut second,
        false,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(query(&second.requests[0])["sync"], "*");
    assert_eq!(token(&pointer(&store))["token"], "next");
}

#[test]
fn request_options_separate_query_and_body_but_refuse_overlapping_body_paths() {
    for sync_in_body in [false, true] {
        let (mut source, pipeline) = fixture();
        source["streams"][0]["reader"]["request"]["http_method"] = json!("POST");
        source["streams"][0]["cursor_sync"]["token_option"] = json!({
            "type":"RequestOption", "inject_into":if sync_in_body {"body_json"} else {"request_parameter"}, "field_name":"cursor"
        });
        source["streams"][0]["reader"]["paging_rule"]["paging_token"] = json!({
            "type":"RequestOption", "inject_into":if sync_in_body {"request_parameter"} else {"body_json"}, "field_name":"cursor"
        });
        let plan = compile(&source, &pipeline).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":"page-two"})),
            (200, json!({"items":[],"meta":{"sync":"new"}})),
        ]);
        read_with_state(
            &plan,
            &mut http,
            Some(json!({"state_type":"sync_token","token":"saved"})),
        );
        let second = &http.requests[1];
        let body: Value = serde_json::from_slice(second.body.as_ref().unwrap()).unwrap();
        if sync_in_body {
            assert_eq!(body["cursor"], "saved");
            assert_eq!(query(second)["cursor"], "page-two");
        } else {
            assert_eq!(query(second)["cursor"], "saved");
            assert_eq!(body["cursor"], "page-two");
        }
    }
    for (sync_path, page_path, page_field) in [
        (vec!["cursor"], vec!["cursor"], "paging_token"),
        (vec!["nested"], vec!["nested", "cursor"], "paging_token"),
        (vec!["nested", "cursor"], vec!["nested"], "paging_size"),
    ] {
        let (mut source, pipeline) = fixture();
        source["streams"][0]["reader"]["request"]["http_method"] = json!("POST");
        source["streams"][0]["cursor_sync"]["token_option"] =
            json!({"type":"RequestOption","inject_into":"body_json","field_path":sync_path});
        source["streams"][0]["reader"]["paging_rule"]["paging_mode"] =
            json!({"type":"PageNumberPaging","page_size":2,"start_from_page":1});
        source["streams"][0]["reader"]["paging_rule"][page_field] =
            json!({"type":"RequestOption","inject_into":"body_json","field_path":page_path});
        assert!(compile(&source, &pipeline).is_err());
    }
    let (mut source, pipeline) = fixture();
    source["streams"][0]["reader"]["request"]["http_method"] = json!("POST");
    source["streams"][0]["cursor_sync"]["token_option"] =
        json!({"type":"RequestOption","inject_into":"body_data","field_name":"sync"});
    source["streams"][0]["reader"]["paging_rule"]["paging_token"] =
        json!({"type":"RequestOption","inject_into":"body_json","field_name":"page"});
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn unsupported_sync_token_decoder_is_refused_offline() {
    let (mut source, pipeline) = fixture();
    source["streams"][0]["reader"]["decoder"] = json!({"type":"JsonlDecode"});
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn saved_header_token_with_newline_is_rejected_before_http_or_secret_access() {
    let (mut source, mut pipeline) = fixture();
    source["streams"][0]["cursor_sync"]["token_option"] =
        json!({"type":"RequestOption","inject_into":"header","field_name":"x-sync"});
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    source["streams"][0]["reader"]["request"]["request_auth"] = json!({
        "type":"ApiKeyAuth", "api_token":"{{ config['api_key'] }}", "header":"Authorization"
    });
    let plan = compile(&source, &pipeline).unwrap();
    for token in ["bad\rvalue", "bad\nvalue"] {
        let (result, http, secrets) = try_read(
            &plan,
            Some(json!({"state_type":"sync_token","token":token})),
            json!({"items":[]}),
        );
        assert!(result.is_err());
        assert!(http.requests.is_empty());
        assert!(secrets.calls.is_empty());
    }
}

#[test]
fn token_capture_timestamp_uses_the_clock_after_the_terminal_response() {
    struct MovingClock(Rc<Cell<i64>>);
    impl Clock for MovingClock {
        fn now(&self) -> DateTime<Utc> {
            parse_datetime("2026-09-27T00:00:00Z").unwrap()
                + chrono::Duration::seconds(self.0.get())
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {}
    }
    struct AdvancingHttp {
        inner: Http,
        seconds: Rc<Cell<i64>>,
    }
    impl HttpPort for AdvancingHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            max: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            self.seconds.set(self.seconds.get() + 10);
            self.inner.send(request, max, timeout)
        }
    }
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let seconds = Rc::new(Cell::new(0));
    let mut clock = MovingClock(Rc::clone(&seconds));
    let mut http = AdvancingHttp {
        seconds,
        inner: Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":"p2"})),
            (200, json!({"items":[],"meta":{"sync":"final"}})),
        ]),
    };
    let mut control = CommitStore::default();
    plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "clock".into(),
        "clock".into(),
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
        &mut http,
        &mut Secrets::default(),
        &mut clock,
        PairRunSink {
            run_id: "clock".into(),
            attempt_id: "clock".into(),
            records: Vec::new(),
            fail_finish: false,
        },
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        token(&pointer(&control))["committed_at"],
        "2026-09-27T00:00:20.000Z"
    );
}
