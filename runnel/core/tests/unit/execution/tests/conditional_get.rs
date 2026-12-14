//! A stream that declares `conditional_get`, through the ordinary Rust runner and commit protocol:
//! the validators of a `200` are stored with its cursor, the next run sends them back, a `304`
//! ends the read with no record and leaves the checkpoint as it was, and the compiler refuses
//! the streams that are not one request of an incrementing cursor.
use super::*;

const ETAG: &str = "\"snapshot-1\"";
const MODIFIED: &str = "Sun, 13 Dec 2026 04:00:00 GMT";

/// A scripted server whose replies carry headers.
struct Server {
    replies: VecDeque<HttpResponse>,
    requests: Vec<HttpRequest>,
}

impl Server {
    fn new() -> Self {
        Self {
            replies: VecDeque::new(),
            requests: Vec::new(),
        }
    }

    /// Queue a reply. A `304` has no body.
    fn reply(mut self, status: u16, headers: &[(&str, &str)], body: Value) -> Self {
        self.replies.push_back(HttpResponse {
            status,
            headers: headers
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            body: if status == 304 {
                Vec::new()
            } else {
                serde_json::to_vec(&body).unwrap()
            },
        });
        self
    }
}

impl HttpPort for Server {
    fn send(&mut self, r: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.requests.push(HttpRequest {
            url: r.url.clone(),
            method: r.method,
            headers: r.headers.clone(),
            body: r.body.clone(),
            json_rpc_id: r.json_rpc_id.clone(),
            transport: r.transport,
        });
        self.replies.pop_front().ok_or(ExecutionError::Http)
    }
}

/// One incremental stream of one request over an incrementing cursor, asking for conditional
/// requests.
fn fixture() -> (Value, Value) {
    let (mut source, mut pipeline) = documents();
    source["version"] = json!("7.45.0");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"IncrementingCountCursor", "cursor_field":"id", "start_value":0
    });
    source["streams"][0]["retriever"]["conditional_get"] = json!(true);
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
    });
    plan
}

fn execute(
    plan: &ExecutionPlan,
    control: &mut impl crate::commit::CommitControlPort,
    name: &str,
    http: &mut Server,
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
            fail_finish: false,
        },
        &Limits::default(),
        &BTreeMap::new(),
    )
}

fn checkpoint(control: &CommitStore) -> crate::commit::CursorCheckpoint {
    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["pipelines/test/commit-pointer.json"].bytes)
            .unwrap();
    pointer.cursor_states.into_values().next().unwrap()
}

fn sent(request: &HttpRequest, header: &str) -> Option<String> {
    request.headers.get(header).cloned()
}

#[test]
fn a_200_stores_its_validators_and_the_next_run_sends_them_and_a_304_changes_nothing() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut control = CommitStore::default();

    // The first run has no validators: an ordinary request. The response's are stored with the
    // cursor, bound to the URL they answered.
    let mut first = Server::new().reply(
        200,
        &[("etag", ETAG), ("last-modified", MODIFIED)],
        json!({"items":[{"id":5}]}),
    );
    let result = execute(&plan, &mut control, "first", &mut first).unwrap();
    assert_eq!(result.outcome.report.records, 1);
    assert!(result.outcome.report.not_modified.is_empty());
    assert_eq!(sent(&first.requests[0], "if-none-match"), None);
    assert_eq!(sent(&first.requests[0], "if-modified-since"), None);
    let stored = checkpoint(&control);
    assert_eq!(
        stored.http_validators,
        Some(crate::commit::HttpValidators {
            etag: Some(ETAG.into()),
            last_modified: Some(MODIFIED.into()),
            url_sha256: crate::digest::sha256_hex(&first.requests[0].url),
        })
    );
    assert!(take_not_modified().is_empty());

    // The second run sends them, gets a 304 and reads no record. The checkpoint, validators
    // included, is the one the first run wrote, and the run says which stream was not modified.
    let mut second = Server::new().reply(304, &[("etag", ETAG)], json!(null));
    let result = execute(&plan, &mut control, "second", &mut second).unwrap();
    assert_eq!(second.requests.len(), 1);
    assert_eq!(
        sent(&second.requests[0], "if-none-match").as_deref(),
        Some(ETAG)
    );
    assert_eq!(
        sent(&second.requests[0], "if-modified-since").as_deref(),
        Some(MODIFIED)
    );
    assert_eq!(result.outcome.report.records, 0);
    assert_eq!(
        result
            .outcome
            .report
            .not_modified
            .iter()
            .collect::<Vec<_>>(),
        ["items"]
    );
    assert_eq!(take_not_modified(), ["items"]);
    assert_eq!(checkpoint(&control), stored);

    // A changed snapshot answers 200 to the same validators: its records and its new validators
    // replace the old ones in one commit.
    let mut third = Server::new().reply(
        200,
        &[("etag", "\"snapshot-2\"")],
        json!({"items":[{"id":9}]}),
    );
    execute(&plan, &mut control, "third", &mut third).unwrap();
    assert_eq!(
        sent(&third.requests[0], "if-none-match").as_deref(),
        Some(ETAG)
    );
    let replaced = checkpoint(&control);
    assert_ne!(replaced.value, stored.value);
    assert_eq!(
        replaced.http_validators.as_ref().unwrap().etag.as_deref(),
        Some("\"snapshot-2\"")
    );
    assert_eq!(replaced.http_validators.unwrap().last_modified, None);
}

#[test]
fn a_200_without_validators_leaves_the_stream_to_ordinary_requests() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut control = CommitStore::default();
    let mut first = Server::new().reply(200, &[("etag", ETAG)], json!({"items":[{"id":5}]}));
    execute(&plan, &mut control, "first", &mut first).unwrap();
    assert!(checkpoint(&control).http_validators.is_some());

    // The server stops sending validators: the new checkpoint carries none.
    let mut second = Server::new().reply(200, &[], json!({"items":[{"id":7}]}));
    execute(&plan, &mut control, "second", &mut second).unwrap();
    assert_eq!(
        sent(&second.requests[0], "if-none-match").as_deref(),
        Some(ETAG)
    );
    assert_eq!(checkpoint(&control).http_validators, None);

    let mut third = Server::new().reply(200, &[], json!({"items":[]}));
    execute(&plan, &mut control, "third", &mut third).unwrap();
    assert_eq!(sent(&third.requests[0], "if-none-match"), None);
    assert_eq!(sent(&third.requests[0], "if-modified-since"), None);
}

#[test]
fn a_validator_the_checkpoint_would_refuse_is_not_stored() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut control = CommitStore::default();
    // One byte over the longest validator a checkpoint keeps (512).
    let too_long = "x".repeat(513);
    let mut first = Server::new().reply(
        200,
        &[("etag", too_long.as_str())],
        json!({"items":[{"id":5}]}),
    );
    execute(&plan, &mut control, "first", &mut first).unwrap();
    assert_eq!(checkpoint(&control).http_validators, None);
}

#[test]
fn a_304_to_a_request_without_validators_is_a_failure() {
    let (source, pipeline) = fixture();
    let plan = committed_plan(&source, &pipeline);
    let mut control = CommitStore::default();
    let mut first = Server::new().reply(304, &[], json!(null));
    assert!(execute(&plan, &mut control, "first", &mut first).is_err());
    assert!(take_not_modified().is_empty());
}

#[test]
fn a_run_with_no_commit_sends_no_validators() {
    // `execute` without a lease supervisor (a sample, `runnel read`) has no stored validators to
    // send and no commit to store the response's for.
    let (source, pipeline) = fixture();
    let plan = compile(&source, &pipeline).unwrap();
    let mut server = Server::new().reply(200, &[("etag", ETAG)], json!({"items":[{"id":5}]}));
    let mut sink = Sink::default();
    plan.execute(
        &mut server,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Sample { pages: 1 },
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(sent(&server.requests[0], "if-none-match"), None);
}

#[test]
fn the_compiler_refuses_a_conditional_stream_that_is_not_one_request_of_an_incrementing_cursor() {
    let (source, pipeline) = fixture();
    assert!(compile(&source, &pipeline).is_ok());
    let refused = |edit: &dyn Fn(&mut Value, &mut Value)| {
        let (mut source, mut pipeline) = fixture();
        pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
        edit(&mut source, &mut pipeline);
        assert_eq!(
            compile(&source, &pipeline).err(),
            Some(ExecutionError::Unsupported)
        );
    };
    // A page after the first.
    refused(&|source, _| {
        source["streams"][0]["retriever"]["paginator"] = json!({
            "type":"DefaultPaginator",
            "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response.get('next') }}",
                "stop_condition":"{{ not response.get('next') }}"},
            "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
        });
    });
    // A request that is not a GET.
    refused(&|source, _| {
        source["streams"][0]["retriever"]["requester"]["http_method"] = json!("POST");
    });
    // Any cursor but the incrementing one.
    refused(&|source, _| {
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01"
        });
    });
    refused(&|source, _| {
        source["streams"][0]
            .as_object_mut()
            .unwrap()
            .remove("incremental_sync");
    });
    // A secret in the URL, which the digest of the URL would hold.
    refused(&|source, _| {
        source["streams"][0]["retriever"]["requester"]["path"] =
            json!("items?key={{ config['api_key'] }}");
    });
    // A credential the request carries in its query.
    refused(&|source, _| {
        source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
            "type":"ApiKeyAuthenticator",
            "api_token":"{{ config['api_key'] }}",
            "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"key"}
        });
    });
}

#[test]
fn a_header_credential_is_allowed_and_the_flag_must_be_a_boolean() {
    let (mut source, mut pipeline) = fixture();
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"ApiKeyAuthenticator",
        "api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"header","field_name":"x-api-key"}
    });
    assert!(compile(&source, &pipeline).is_ok());
    source["streams"][0]["retriever"]["conditional_get"] = json!("yes");
    assert_eq!(
        compile(&source, &pipeline).err(),
        Some(ExecutionError::Configuration)
    );
    // `false` is the absence of the flag.
    source["streams"][0]["retriever"]["conditional_get"] = json!(false);
    assert!(compile(&source, &pipeline).is_ok());
}
