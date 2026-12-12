#[path = "tests/async_download_origin.rs"]
mod async_download_origin;
#[path = "tests/async_paged_download.rs"]
mod async_paged_download;
#[path = "tests/async_polling.rs"]
mod async_polling;
#[path = "tests/async_resume.rs"]
mod async_resume;
#[path = "tests/budget_group.rs"]
mod budget_group;
#[path = "tests/client_lookback.rs"]
mod client_lookback;
#[path = "tests/continuation.rs"]
mod continuation;
#[path = "tests/control_metadata.rs"]
mod control_metadata;
#[path = "tests/freshness.rs"]
mod freshness;
#[path = "tests/hidden_parent_reuse.rs"]
mod hidden_parent_reuse;
#[path = "tests/idle_runs.rs"]
mod idle_runs;
#[path = "tests/insecure_http.rs"]
mod insecure_http;
#[path = "tests/nested_auth.rs"]
mod nested_auth;
#[path = "tests/neutral_storage.rs"]
mod neutral_storage;
#[path = "tests/page_size_reduction.rs"]
mod page_size_reduction;
#[path = "tests/parallel_capacity.rs"]
pub(super) mod parallel_capacity;
#[path = "tests/parallel_delivery.rs"]
mod parallel_delivery;
#[path = "tests/parent_rows.rs"]
mod parent_rows;
#[path = "tests/partition_composition_selection.rs"]
mod partition_composition_selection;
#[path = "tests/preparation.rs"]
mod preparation;
#[path = "tests/repair_run.rs"]
mod repair_run;
#[path = "tests/request_observer.rs"]
mod request_observer;
#[path = "tests/request_url.rs"]
mod request_url;
#[path = "tests/requester_transport.rs"]
mod requester_transport;
#[path = "tests/schema_observations.rs"]
mod schema_observations;
#[path = "tests/split_replay.rs"]
mod split_replay;
#[path = "tests/streamed_pages.rs"]
mod streamed_pages;
#[path = "tests/sync_token.rs"]
mod sync_token;
use super::compile::compile;
use super::cursor::duration;
use super::*;
use crate::expression::parse_datetime;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::Rc;
use std::sync::{
    Arc, Barrier, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

struct Http {
    replies: VecDeque<HttpResponse>,
    requests: Vec<HttpRequest>,
}
impl Http {
    fn new(replies: Vec<(u16, Value)>) -> Self {
        Self {
            replies: replies
                .into_iter()
                .map(|(status, v)| HttpResponse {
                    status,
                    headers: BTreeMap::new(),
                    body: serde_json::to_vec(&v).unwrap(),
                })
                .collect(),
            requests: Vec::new(),
        }
    }
}
impl HttpPort for Http {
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
#[derive(Default)]
struct Secrets {
    calls: Vec<String>,
}
impl SecretPort for Secrets {
    fn access(&mut self, r: &str, _: Duration) -> Result<SecretValue> {
        self.calls.push(r.into());
        Ok(SecretValue {
            version: "projects/test/secrets/key/versions/7".into(),
            value: "SECRET-canary".into(),
        })
    }
}
#[derive(Default)]
struct Sink {
    pages: Vec<(usize, Vec<Value>)>,
    refusals: Vec<crate::execution::BudgetRefusal>,
}
impl RecordSink for Sink {
    fn page(&mut self, i: usize, r: &[Value]) -> Result<()> {
        self.pages.push((i, r.to_vec()));
        Ok(())
    }
    fn budget_refused(&mut self, _: usize, refusal: &crate::execution::BudgetRefusal) {
        self.refusals.push(refusal.clone());
    }
}
impl crate::execution::DestinationRecordSink for Sink {
    type Input = Vec<(usize, Vec<Value>)>;

    fn finish_selected(
        self,
        _: &BTreeMap<usize, crate::commit::CursorCheckpoint>,
    ) -> Result<Self::Input> {
        Ok(self.pages)
    }
}
#[derive(Default)]
struct Time(Duration);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, d: Duration) {
        self.0 += d;
    }
}

#[derive(Clone)]
struct ParallelHttp {
    rendezvous: Arc<Barrier>,
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
    fail_other: bool,
}

impl HttpPort for ParallelHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.maximum.fetch_max(active, Ordering::AcqRel);
        self.rendezvous.wait();
        self.active.fetch_sub(1, Ordering::AcqRel);
        let id = if request.url.ends_with("/items") {
            1
        } else {
            2
        };
        Ok(HttpResponse {
            // 400: a failure the CDK's default error mapping does not retry.
            status: if self.fail_other && id == 2 { 400 } else { 200 },
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items":[{"id":id}]})).unwrap(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

#[derive(Clone)]
struct SharedTime(Arc<Mutex<Duration>>);

impl Clock for SharedTime {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
    }
    fn elapsed(&self) -> Duration {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    fn sleep(&mut self, duration: Duration) {
        let mut elapsed = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *elapsed += duration;
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(self.clone()))
    }
}

struct AdvancingTime(Cell<usize>);
impl Clock for AdvancingTime {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
    }
    fn elapsed(&self) -> Duration {
        if self.0.get() == 0 {
            self.0.set(1);
            Duration::ZERO
        } else {
            Duration::from_secs(26)
        }
    }
    fn sleep(&mut self, _: Duration) {}
}

#[derive(Default)]
struct AsyncControl {
    records: BTreeMap<String, (u64, Vec<u8>)>,
    generation: u64,
    run_id: String,
    timeout_bound: Option<Duration>,
}
impl LeaseSupervisor for AsyncControl {
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
        Ok(())
    }
    fn bound_timeout(&self, _: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        Ok(self
            .timeout_bound
            .map_or(timeout, |bound| timeout.min(bound)))
    }
    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<()> {
        Ok(())
    }
    fn source_job_run_id(&self) -> Option<&str> {
        Some(&self.run_id)
    }
    fn read_source_job_record(
        &mut self,
        key: &str,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        Ok(self.records.get(key).cloned())
    }
    fn compare_and_swap_source_job_record(
        &mut self,
        key: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<u64> {
        if expected != self.records.get(key).map(|(generation, _)| *generation) {
            return Err(ExecutionError::SourceJobControl);
        }
        self.generation += 1;
        self.records.insert(key.into(), (self.generation, bytes));
        Ok(self.generation)
    }
}

type AsyncRequest = (
    String,
    HttpMethod,
    BTreeMap<String, String>,
    Option<Vec<u8>>,
);

struct AsyncHttp {
    replies: VecDeque<HttpResponse>,
    requests: Vec<AsyncRequest>,
}
impl AsyncHttp {
    fn new(responses: Vec<(u16, Vec<u8>)>) -> Self {
        Self {
            replies: responses
                .into_iter()
                .map(|(status, body)| HttpResponse {
                    status,
                    headers: BTreeMap::new(),
                    body,
                })
                .collect(),
            requests: Vec::new(),
        }
    }
}
impl HttpPort for AsyncHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.requests.push((
            request.url.clone(),
            request.method,
            request.headers.clone(),
            request.body.clone(),
        ));
        let reply = self.replies.pop_front().ok_or(ExecutionError::Http)?;
        Ok(reply)
    }
}

pub(super) fn async_documents() -> (Value, Value) {
    (
        json!({
            "type":"DeclarativeSource",
            "version":"0.1.0",
            "check":{"type":"CheckStream","stream_names":["exports"]},
            "streams":[{
                "type":"DeclarativeStream",
                "name":"exports",
                "retriever":{
                    "type":"AsyncRetriever",
                    "creation_requester":{"type":"HttpRequester","url":"https://api.example.invalid/exports","http_method":"POST","request_body_json":{"kind":"daily"}},
                    "polling_requester":{"type":"HttpRequester","url":"https://api.example.invalid/exports/{{ creation_response.id }}"},
                    "status_mapping":{"type":"AsyncJobStatusMap","running":["RUNNING"],"completed":["DONE"],"failed":["ERROR"],"timeout":["EXPIRED"],"skipped":["EMPTY"]},
                    "status_extractor":{"type":"DpathExtractor","field_path":["status"]},
                    "download_target_extractor":{"type":"DpathExtractor","field_path":["download_url"]},
                    "download_extractor":{"type":"DpathExtractor","field_path":["records"]},
                    "download_requester":{"type":"HttpRequester","url":"https://example.invalid/","request_headers":{"x-download-mode":"export-file"}},
                    "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["records"]}},
                    "download_decoder":{"type":"JsonDecoder"}
                }
            }]
        }),
        json!({"id":"test","streams":[{"name":"exports","sync_mode":"full_refresh"}]}),
    )
}

fn execute_async_fixture(
    plan: &ExecutionPlan,
    http: &mut impl HttpPort,
    clock: &mut impl Clock,
    sink: &mut Sink,
    control: &mut AsyncControl,
    limits: &Limits,
) -> Result<ExecutionOutcome> {
    plan.execute_with_cursor_state(
        http,
        &mut Secrets::default(),
        clock,
        sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        Some(control),
        None,
    )
}

#[test]
fn async_retriever_does_not_evaluate_templates_in_a_provider_supplied_download_target() {
    let (source, mut connection) = async_documents();
    connection["config"] = json!({"marker": "CONFIG-VALUE-MUST-NOT-LEAK"});
    let plan = compile(&source, &connection).unwrap();
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/f.json?k={{ config['marker'] }}"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
    ]);
    let _ = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut control,
        &Limits::default(),
    );
    assert!(
        http.requests
            .iter()
            .all(|request| !request.0.contains("CONFIG-VALUE-MUST-NOT-LEAK")),
        "a provider-controlled URL must never receive configuration values: {:?}",
        http.requests.iter().map(|r| &r.0).collect::<Vec<_>>()
    );
}

#[test]
fn an_async_job_whose_request_the_manifest_ignores_yields_no_data() {
    // app-store-connect ignores a 404 on every request of a job: no report, no records.
    let (mut source, connection) = async_documents();
    let ignore = json!({"type":"DefaultErrorHandler","response_filters":[
        {"type":"HttpResponseFilter","action":"IGNORE","http_codes":[404]}]});
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["creation_requester"]["error_handler"] = ignore;
    let plan = compile(&source, &connection).expect("an ignored status on a job compiles");
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![(404, br#"{"message":"no such report"}"#.to_vec())]);
    let mut sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(http.requests.len(), 1);
    assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
    let job =
        super::source_job::SourceJobRecord::decode(&control.records.values().next().unwrap().1)
            .unwrap();
    assert_eq!(job.status, super::source_job::SourceJobStatus::Skipped);
    assert!(job.provider_job_id.is_none());
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(
        http.requests.len(),
        1,
        "resuming an explicit ignore performs no HTTP"
    );
}

#[test]
fn ignored_async_poll_and_download_are_terminal_across_resume() {
    for requester in [
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        let (mut source, connection) = async_documents();
        if requester == "download_target_requester" {
            source["streams"][0]["retriever"][requester] = json!({
                "type":"HttpRequester", "url":"https://api.example.invalid/exports/target"
            });
        }
        source["streams"][0]["retriever"][requester]["error_handler"] = json!({
            "type":"DefaultErrorHandler", "response_filters":[
                {"type":"HttpResponseFilter","action":"IGNORE","http_codes":[404]}
            ]
        });
        let plan = compile(&source, &connection).unwrap();
        let mut control = AsyncControl {
            run_id: "run-1".into(),
            ..Default::default()
        };
        let mut replies = vec![(200, br#"{"id":"job-1"}"#.to_vec())];
        if requester != "polling_requester" {
            replies.push((
                200,
                br#"{"status":"DONE","download_url":"https://files.example.invalid/f.json"}"#
                    .to_vec(),
            ));
        }
        replies.push((404, br#"{"message":"no report"}"#.to_vec()));
        let expected_requests = replies.len();
        let mut http = AsyncHttp::new(replies);
        for _ in 0..2 {
            let mut sink = Sink::default();
            execute_async_fixture(
                &plan,
                &mut http,
                &mut Time::default(),
                &mut sink,
                &mut control,
                &Limits::default(),
            )
            .unwrap();
            assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
            assert_eq!(http.requests.len(), expected_requests, "{requester}");
            let job = super::source_job::SourceJobRecord::decode(
                &control.records.values().next().unwrap().1,
            )
            .unwrap();
            assert_eq!(job.status, super::source_job::SourceJobStatus::Skipped);
            assert_eq!(job.provider_job_id.as_deref(), Some("job-1"));
            assert!(job.download_target.is_none());
        }
    }
}

#[test]
fn ambiguous_async_creation_sends_once_and_resume_never_recreates() {
    struct AmbiguousCreateHttp {
        lose_first_response: bool,
        inner: AsyncHttp,
    }
    impl HttpPort for AmbiguousCreateHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            if std::mem::take(&mut self.lose_first_response) {
                self.inner.requests.push((
                    request.url.clone(),
                    request.method,
                    request.headers.clone(),
                    request.body.clone(),
                ));
                return Err(ExecutionError::Http);
            }
            self.inner.send(request, max_bytes, timeout)
        }
    }
    for lose_first_response in [false, true] {
        let (source, connection) = async_documents();
        let plan = compile(&source, &connection).unwrap();
        let mut control = AsyncControl {
            run_id: "run-ambiguous-create".into(),
            ..Default::default()
        };
        let mut replies = Vec::new();
        if !lose_first_response {
            replies.push((
                503,
                br#"{"error":"provider may already have created the export"}"#.to_vec(),
            ));
        }
        // Retrying the create would appear to succeed and conceal a duplicate job.
        replies.extend([
            (200, br#"{"id":"duplicate-job"}"#.to_vec()),
            (
                200,
                br#"{"status":"DONE","download_url":"https://files.example.invalid/f.json"}"#
                    .to_vec(),
            ),
            (200, br#"{"records":[{"id":1}]}"#.to_vec()),
        ]);
        let mut http = AmbiguousCreateHttp {
            lose_first_response,
            inner: AsyncHttp::new(replies),
        };
        let mut clock = Time::default();
        let mut sink = Sink::default();
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut sink,
            &mut control,
            &Limits::default(),
        )
        .err()
        .unwrap();
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(
            diagnostic.status,
            if lose_first_response { None } else { Some(503) }
        );
        assert_eq!(diagnostic.attempts, 1);
        assert!(!diagnostic.retry_exhausted);
        assert!(diagnostic.stop_reason.is_none());
        assert_eq!(http.inner.requests.len(), 1);
        assert_eq!(http.inner.requests[0].1, HttpMethod::Post);
        assert_eq!(
            clock.elapsed(),
            Duration::ZERO,
            "no retry wait after ambiguous create"
        );
        assert_eq!(
            http.inner.replies.len(),
            3,
            "would-succeed retry remains unused"
        );
        assert!(sink.pages.is_empty());
        let job =
            super::source_job::SourceJobRecord::decode(&control.records.values().next().unwrap().1)
                .unwrap();
        assert_eq!(job.status, super::source_job::SourceJobStatus::Creating);
        assert!(job.provider_job_id.is_none());
        assert!(matches!(
            execute_async_fixture(
                &plan,
                &mut http,
                &mut clock,
                &mut sink,
                &mut control,
                &Limits::default()
            ),
            Err(ExecutionError::SourceJobControl)
        ));
        assert_eq!(
            http.inner.requests.len(),
            1,
            "same identity cannot create again"
        );
    }
}

#[test]
fn an_ignored_async_job_ends_only_its_own_window() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "end_datetime":"2026-09-02",
        "step":"P1D",
        "cursor_granularity":"P1D"
    });
    // As real reports do, each window's job asks for its own day.
    source["streams"][0]["retriever"]["creation_requester"]["request_body_json"] =
        json!({"kind":"daily","day":"{{ stream_interval.start_time }}"});
    source["streams"][0]["retriever"]["creation_requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","action":"IGNORE","http_codes":[404]}]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (
            404,
            br#"{"message":"no report for the first day"}"#.to_vec(),
        ),
        (200, br#"{"id":"job-2"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/f.json"}"#.to_vec(),
        ),
        (
            200,
            br#"{"records":[{"id":2,"date":"2026-09-02"}]}"#.to_vec(),
        ),
    ]);
    let mut sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(http.requests.len(), 4, "the second day's job still runs");
    assert_eq!(
        sink.pages,
        vec![(0, vec![json!({"id":2,"date":"2026-09-02"})])]
    );
}

#[test]
fn an_async_job_needs_no_creation_response_when_its_polling_reads_the_partition() {
    let (mut source, connection) = async_documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["polling_requester"]["url"] = json!("https://api.example.invalid/exports/fixed");
    let plan = compile(&source, &connection).expect("a job with no creation id compiles");
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"started":true}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/f.json"}"#.to_vec(),
        ),
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
    ]);
    let mut sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1})])]);
}

#[test]
fn an_async_job_may_authenticate_its_requesters_with_oauth() {
    // amazon-ads and app-store-connect: the creation and polling requesters carry an OAuth
    // authenticator. The tokens are fetched before the job starts and set on each request.
    let (mut source, mut connection) = async_documents();
    let oauth = json!({
        "type":"OAuthAuthenticator",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "refresh_token":"{{ config['refresh_token'] }}",
        "grant_type":"refresh_token",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    });
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["creation_requester"]["authenticator"] = oauth.clone();
    retriever["polling_requester"]["authenticator"] = oauth;
    connection["secrets"] = json!({
        "client_id":"projects/test/secrets/key/versions/7",
        "client_secret":"projects/test/secrets/key/versions/7",
        "refresh_token":"projects/test/secrets/key/versions/7"
    });
    let plan = compile(&source, &connection).expect("an OAuth authenticator on the job compiles");
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let token = |value: &str| {
        (
            200,
            format!(r#"{{"access_token":"{value}","expires_in":3600}}"#).into_bytes(),
        )
    };
    let mut http = AsyncHttp::new(vec![
        token("TOKEN-A"),
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job-1.json"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":1,"name":"Ada"}]}"#.to_vec()),
    ]);
    let mut sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    let bearer = |index: usize| {
        http.requests[index]
            .2
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(_, value)| value.clone())
    };
    // Identical auxiliary declarations share one grant, followed by creation/poll/download.
    assert!(http.requests[0].0.contains("auth.example.invalid"));
    assert_eq!(http.requests.len(), 4);
    assert_eq!(bearer(1).as_deref(), Some("Bearer TOKEN-A"));
    assert_eq!(bearer(2).as_deref(), Some("Bearer TOKEN-A"));
    assert_eq!(bearer(3), None, "the download target takes no credential");
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1,"name":"Ada"})])]);
}

#[test]
fn async_retriever_creates_polls_downloads_decodes_and_resumes_by_logical_run() {
    let (source, connection) = async_documents();
    #[cfg(feature = "airbyte-import")]
    {
        let (_, schema) = crate::components::schema_validator().unwrap();
        let schema_errors = crate::components::validate_source_schema(&source, schema);
        assert!(
            schema_errors.is_empty(),
            "{schema_errors:?}: {:?}",
            schema
                .iter_errors(&source)
                .map(|error| error.to_string())
                .collect::<Vec<_>>()
        );
    }
    let mut diagnostics = Vec::new();
    crate::components::inspect_components(&source, "", &mut diagnostics);
    crate::components::validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        connection["config"]
            .as_object()
            .unwrap_or(&serde_json::Map::new()),
        &mut diagnostics,
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let plan = compile(&source, &connection).expect("supported AsyncRetriever compiles");
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let download_body = br#"{"records":[{"id":1,"name":"Ada"}]}"#.to_vec();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (200, br#"{"status":"RUNNING"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job-1.json"}"#
                .to_vec(),
        ),
        (200, download_body.clone()),
    ]);
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(outcome.report.requests, 4);
    assert_eq!(outcome.report.records, 1);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1,"name":"Ada"})])]);
    assert_eq!(
        http.requests[1].0,
        "https://api.example.invalid/exports/job-1"
    );
    assert_eq!(
        http.requests[3].0,
        "https://files.example.invalid/job-1.json"
    );
    assert_eq!(http.requests[3].1, HttpMethod::Get);
    assert_eq!(
        http.requests[3]
            .2
            .get("x-download-mode")
            .map(String::as_str),
        Some("export-file")
    );

    // A later attempt of the same logical run reuses the completed record and
    // downloads again so output can be rebuilt after an uncommitted attempt.
    let mut resume_http = AsyncHttp::new(vec![(200, download_body)]);
    let mut resumed_sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut resume_http,
        &mut clock,
        &mut resumed_sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(resume_http.requests.len(), 1);
    assert_eq!(
        resume_http.requests[0].0,
        "https://files.example.invalid/job-1.json"
    );

    // A running job that exhausts this attempt's poll budget resumes its
    // stored provider ID on the next attempt and never creates a replacement.
    control.run_id = "run-resume".into();
    let one_poll = Limits {
        pages: 1,
        ..Limits::default()
    };
    let mut first_attempt_http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-resume"}"#.to_vec()),
        (200, br#"{"status":"RUNNING"}"#.to_vec()),
    ]);
    let mut first_attempt_sink = Sink::default();
    assert_eq!(
        execute_async_fixture(
            &plan,
            &mut first_attempt_http,
            &mut clock,
            &mut first_attempt_sink,
            &mut control,
            &one_poll,
        )
        .err(),
        Some(ExecutionError::Budget)
    );
    assert!(first_attempt_sink.pages.is_empty());
    let mut resumed_running_http = AsyncHttp::new(vec![
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/resumed.json"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":3}]}"#.to_vec()),
    ]);
    let mut resumed_running_sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut resumed_running_http,
        &mut clock,
        &mut resumed_running_sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(resumed_running_http.requests.len(), 2);
    assert_eq!(
        resumed_running_http.requests[0].0,
        "https://api.example.invalid/exports/job-resume"
    );
    assert_eq!(resumed_running_sink.pages[0].1, vec![json!({"id":3})]);

    // A distinct logical run gets a distinct control key and creates a new job.
    control.run_id = "run-2".into();
    let mut next_run_http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-2"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job-2.json"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":2}]}"#.to_vec()),
    ]);
    let mut next_sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut next_run_http,
        &mut clock,
        &mut next_sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(next_run_http.requests.len(), 3);
    assert_eq!(
        next_run_http.requests[0].0,
        "https://api.example.invalid/exports"
    );
}

#[test]
fn async_retriever_retries_reported_failed_jobs_after_the_configured_cooldown() {
    let (mut source, mut connection) = async_documents();
    source["streams"][0]["retriever"]["failed_retry_wait_time_in_seconds"] =
        json!("{{ config['retry_wait_seconds'] }}");
    connection["config"] = json!({"retry_wait_seconds":2});
    let plan = compile(&source, &connection).expect("failed-job retry compiles");
    for invalid_wait in [
        json!(0),
        json!(86_401),
        json!("{{ response.status }}"),
        json!("{{ config['retry_wait_seconds'] }} seconds"),
    ] {
        let mut invalid_source = source.clone();
        invalid_source["streams"][0]["retriever"]["failed_retry_wait_time_in_seconds"] =
            invalid_wait;
        assert!(
            compile(&invalid_source, &connection).is_err(),
            "invalid retry cooldown must fail offline"
        );
    }
    let mut control = AsyncControl {
        run_id: "run-failed-retry".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-failed"}"#.to_vec()),
        (200, br#"{"status":"ERROR"}"#.to_vec()),
        (200, br#"{"id":"job-retry"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/retried.json"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":7}]}"#.to_vec()),
    ]);

    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .expect("a failed provider job is retried");

    assert_eq!(outcome.report.requests, 5);
    assert_eq!(outcome.report.records, 1);
    assert_eq!(clock.elapsed(), Duration::from_secs(2));
    assert_eq!(http.requests[0].0, "https://api.example.invalid/exports");
    assert_eq!(
        http.requests[1].0,
        "https://api.example.invalid/exports/job-failed"
    );
    assert_eq!(http.requests[2].0, "https://api.example.invalid/exports");
    assert_eq!(
        http.requests[3].0,
        "https://api.example.invalid/exports/job-retry"
    );
    assert_eq!(
        http.requests[4].0,
        "https://files.example.invalid/retried.json"
    );
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":7})])]);
    assert_eq!(
        control.records.len(),
        2,
        "each job attempt has its own durable record"
    );
}

#[test]
fn async_retriever_applies_requester_retries_to_polling_and_download() {
    let (mut source, connection) = async_documents();
    let handler = json!({
        "type":"DefaultErrorHandler",
        "max_retries":1,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[429,503],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]
    });
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["creation_requester"]["error_handler"] = handler.clone();
    retriever["polling_requester"]["error_handler"] = handler.clone();
    retriever["download_requester"]["error_handler"] = handler;
    let plan = compile(&source, &connection).expect("bounded requester error handlers compile");
    let mut control = AsyncControl {
        run_id: "run-async-request-retries".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-retry-http"}"#.to_vec()),
        (503, br#"{"error":"poll again"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/retried-http.json"}"#.to_vec(),
        ),
        (503, br#"{"error":"download again"}"#.to_vec()),
        (200, br#"{"records":[{"id":8}]}"#.to_vec()),
    ]);
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .expect("polling and download honor their compiled retry rules");
    assert_eq!(outcome.report.requests, 5);
    assert_eq!(outcome.report.retries, 2);
    assert_eq!(clock.elapsed(), Duration::from_secs(2));
    assert_eq!(outcome.report.records, 1);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":8})])]);

    let (mut unsupported_source, unsupported_connection) = async_documents();
    unsupported_source["streams"][0]["retriever"]["delete_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/delete",
        "http_method":"POST",
        "error_handler":handler_for_cleanup_retry()
    });
    assert!(compile(&unsupported_source, &unsupported_connection).is_ok());
}

fn handler_for_cleanup_retry() -> Value {
    json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]
    })
}

#[test]
fn async_retriever_defers_delete_request_until_after_successful_publication_hook() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["delete_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/delete",
        "http_method":"POST",
        "error_handler":handler_for_cleanup_retry()
    });
    let plan = compile(&source, &connection).expect("delete requester compiles");
    let mut control = AsyncControl {
        run_id: "run-delete".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-delete"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.json"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
        (503, br#"{"error":"retry cleanup"}"#.to_vec()),
        (204, Vec::new()),
    ]);

    let mut outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(http.requests.len(), 3, "extraction must not delete the job");
    assert_eq!(outcome.async_cleanup_requests.len(), 1);

    super::runner::run_async_cleanups(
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
    assert_eq!(http.requests.len(), 5);
    assert_eq!(
        http.requests[4].0,
        "https://api.example.invalid/exports/job-delete/delete"
    );
    assert_eq!(http.requests[4].1, HttpMethod::Post);
    assert_eq!(outcome.report.async_jobs_deleted, 1);
    assert_eq!(outcome.report.async_job_delete_failures, 0);
    assert_eq!(outcome.report.retries, 1);
    assert_eq!(clock.elapsed(), Duration::from_secs(1));
}

#[test]
fn source_adapter_read_deletes_async_job_after_successful_extraction() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["delete_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/delete",
        "http_method":"POST",
        "error_handler":handler_for_cleanup_retry()
    });
    let plan = compile(&source, &connection).expect("delete requester compiles");
    let selected_streams = plan.selected_stream_descriptors();
    let mut control = AsyncControl {
        run_id: "run-delete".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut secrets = Secrets::default();
    let mut prepare_http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-delete"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.json"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
    ]);
    let mut prepare_sink = Sink::default();
    let prepared = execute_async_fixture(
        &plan,
        &mut prepare_http,
        &mut clock,
        &mut prepare_sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap_or_else(|error| {
        panic!(
            "preparation failed: {error:?}; requests: {:?}; jobs: {:?}",
            prepare_http.requests,
            control
                .records
                .values()
                .filter_map(|(_, bytes)| super::source_job::SourceJobRecord::decode(bytes).ok())
                .collect::<Vec<_>>()
        )
    });
    assert_eq!(prepared.async_cleanup_requests.len(), 1);

    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
        (204, Vec::new()),
    ]);
    let limits = Limits::default();
    let outcome = crate::sources::SourceAdapter::execute(
        &plan,
        crate::sources::SourceRunContext {
            config: plan.source_config(),
            secret_references: plan.secret_references(),
            selected_streams,
            adapter_plan: plan.source_adapter_plan(),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Read,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut http,
            secrets: &mut secrets,
            clock: &mut clock,
            sink: &mut sink,
            lease_supervisor: Some(&mut control),
            cancellation: None,
        },
    )
    .expect("read succeeds and runs best-effort cleanup");

    assert_eq!(http.requests.len(), 2);
    assert_eq!(
        http.requests[1].0,
        "https://api.example.invalid/exports/job-delete/delete"
    );
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1})])]);
    assert_eq!(outcome.report.async_jobs_deleted, 1);
    assert_eq!(outcome.report.async_job_delete_failures, 0);
    assert!(outcome.async_cleanup_requests.is_empty());
}

#[test]
fn source_adapter_read_failure_keeps_async_job_available_for_recovery() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["delete_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/delete",
        "http_method":"POST"
    });
    let plan = compile(&source, &connection).expect("delete requester compiles");
    let mut control = AsyncControl {
        run_id: "run-source-read-failure".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut secrets = Secrets::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-read-failure"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.json"}"#
                .to_vec(),
        ),
        // A download the CDK would not retry.
        (400, Vec::new()),
    ]);
    let limits = Limits::default();
    let result = crate::sources::SourceAdapter::execute(
        &plan,
        crate::sources::SourceRunContext {
            config: plan.source_config(),
            secret_references: plan.secret_references(),
            selected_streams: plan.selected_stream_descriptors(),
            adapter_plan: plan.source_adapter_plan(),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Read,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut http,
            secrets: &mut secrets,
            clock: &mut clock,
            sink: &mut sink,
            lease_supervisor: Some(&mut control),
            cancellation: None,
        },
    );

    let error = result.err().unwrap();
    assert_eq!(error.source_http_diagnostic().unwrap().status, Some(400));
    assert_eq!(http.requests.len(), 3, "the delete request must not run");
    assert!(sink.pages.is_empty());
    let job = control
        .records
        .values()
        .filter_map(|(_, bytes)| super::source_job::SourceJobRecord::decode(bytes).ok())
        .next()
        .expect("the provider job is durably resumable");
    assert_eq!(job.status, super::source_job::SourceJobStatus::Completed);
    assert_eq!(job.provider_job_id.as_deref(), Some("job-read-failure"));
}

#[test]
fn async_retriever_delete_failure_is_best_effort_after_data_is_ready() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["delete_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/delete",
        "http_method":"POST"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut control = AsyncControl {
        run_id: "run-delete-failure".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-delete-failure"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.json"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
        (500, Vec::new()),
    ]);
    let mut outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    super::runner::run_async_cleanups(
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
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1})])]);
    assert_eq!(outcome.report.async_jobs_deleted, 0);
    assert_eq!(outcome.report.async_job_delete_failures, 1);
}

#[test]
fn async_retriever_uses_xml_decoder_for_creation_and_poll_responses() {
    let (mut source, connection) = async_documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["decoder"] = json!({"type":"XmlDecoder"});
    retriever["polling_requester"]["url"] =
        json!("https://api.example.invalid/exports/{{ creation_response.job.id }}");
    retriever["status_extractor"]["field_path"] = json!(["response", "status"]);
    retriever["download_target_extractor"]["field_path"] = json!(["response", "download_url"]);
    let plan = compile(&source, &connection).expect("XML management decoder compiles");
    let mut control = AsyncControl {
        run_id: "run-xml".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, b"<job><id>job-xml</id></job>".to_vec()),
        (
            200,
            b"<response><status>DONE</status><download_url>https://files.example.invalid/job-xml.json</download_url></response>".to_vec(),
        ),
        (200, br#"{"records":[{"id":7}]}"#.to_vec()),
    ]);

    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .expect("XML creation and poll responses are decoded");

    assert_eq!(outcome.report.requests, 3);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":7})])]);
    assert_eq!(
        http.requests[1].0,
        "https://api.example.invalid/exports/job-xml"
    );
}

#[test]
fn async_retriever_uses_gzip_json_decoder_for_management_responses() {
    fn gzip(body: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(body).unwrap();
        encoder.finish().unwrap()
    }

    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["decoder"] = json!({
        "type":"GzipDecoder",
        "decoder":{"type":"JsonDecoder"}
    });
    let plan = compile(&source, &connection).expect("gzip JSON management decoder compiles");
    let mut control = AsyncControl {
        run_id: "run-gzip-json".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, gzip(br#"{"id":"job-gzip"}"#)),
        (
            200,
            gzip(br#"{"status":"DONE","download_url":"https://files.example.invalid/job-gzip.json"}"#),
        ),
        (200, br#"{"records":[{"id":8}]}"#.to_vec()),
    ]);

    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .expect("gzip JSON management responses are expanded and decoded");

    assert_eq!(outcome.report.requests, 3);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":8})])]);
    assert_eq!(
        http.requests[1].0,
        "https://api.example.invalid/exports/job-gzip"
    );
}

#[test]
fn a_download_requester_may_take_its_whole_url_from_the_download_target() {
    for spelling in ["{{download_target}}", "{{ download_target }}"] {
        let (mut source, connection) = async_documents();
        let download = &mut source["streams"][0]["retriever"]["download_requester"];
        download.as_object_mut().unwrap().remove("url");
        download["url_base"] = json!(spelling);
        let plan = compile(&source, &connection).unwrap_or_else(|e| panic!("{spelling}: {e:?}"));
        let mut http = AsyncHttp::new(vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (
                200,
                br#"{"status":"DONE","download_url":"https://files.example.invalid/job-1.json"}"#
                    .to_vec(),
            ),
            (200, br#"{"records":[{"id":9}]}"#.to_vec()),
        ]);
        let mut control = AsyncControl {
            run_id: "run-target-url".into(),
            ..Default::default()
        };
        let mut sink = Sink::default();
        execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut sink,
            &mut control,
            &Limits::default(),
        )
        .unwrap();
        assert_eq!(sink.pages[0].1, vec![json!({"id":9})]);
        assert_eq!(
            http.requests.last().map(|r| r.0.as_str()),
            Some("https://files.example.invalid/job-1.json")
        );
    }
    // Only the download requester may read it.
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["creation_requester"]["url"] = json!("{{ download_target }}");
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn async_retriever_download_requester_supports_post_json_bodies() {
    let (mut source, mut connection) = async_documents();
    source["streams"][0]["retriever"]["download_requester"]["http_method"] = json!("POST");
    source["streams"][0]["retriever"]["download_requester"]["request_body_json"] =
        json!({"export_id":"{{ config['export_id'] }}","format":"csv"});
    connection["config"] = json!({"export_id":"job-post"});
    let plan = compile(&source, &connection).expect("POST download requester compiles");
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-post"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job-post.csv"}"#
                .to_vec(),
        ),
        (200, br#"{"records":[{"id":9}]}"#.to_vec()),
    ]);
    let mut control = AsyncControl {
        run_id: "run-post-download".into(),
        ..Default::default()
    };
    let mut sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();

    assert_eq!(http.requests.len(), 3);
    let download = &http.requests[2];
    assert_eq!(download.0, "https://files.example.invalid/job-post.csv");
    assert_eq!(download.1, HttpMethod::Post);
    let body: Value = serde_json::from_slice(download.3.as_ref().unwrap()).unwrap();
    assert_eq!(body, json!({"export_id":"job-post","format":"csv"}));
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":9})])]);
}

#[test]
fn async_retriever_uses_download_extractor_before_record_selector_transforms() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["schema_loader"] = json!({
        "type": "InlineSchemaLoader",
        "schema": {"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}}
    });
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] =
        json!(["ignored_record_selector_path"]);
    source["streams"][0]["retriever"]["download_extractor"] = json!({
        "type":"CombinedExtractor",
        "mode":"union",
        "extractors":[
            {"type":"DpathExtractor","field_path":["records"]},
            {"type":"DpathExtractor","field_path":["extra"]}
        ]
    });
    let plan = compile(&source, &connection).expect("download extractor compiles");
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-extractor"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.json"}"#
                .to_vec(),
        ),
        (
            200,
            br#"{"records":[{"id":11}],"extra":[{"id":12}]}"#.to_vec(),
        ),
    ]);
    let mut control = AsyncControl {
        run_id: "run-download-extractor".into(),
        ..Default::default()
    };
    let mut sink = Sink::default();
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();

    assert_eq!(outcome.report.records, 2);
    assert_eq!(outcome.report.source_schema_observations.len(), 1);
    assert_eq!(
        outcome.report.source_schema_observations[&0],
        SourceSchemaObservation {
            examined: 2,
            matching: 2,
            mismatching: 0
        }
    );
    assert_eq!(
        sink.pages,
        vec![(0, vec![json!({"id":11}), json!({"id":12})])]
    );
}

#[test]
fn async_retriever_obeys_api_budget_across_create_poll_target_and_download() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["download_target_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/target",
        "http_method":"POST",
        "request_body_json":{"target_id":"{{ polling_response.target_id }}"}
    });
    source["streams"][0]["retriever"]["download_target_extractor"] = json!({
        "type":"DpathExtractor","field_path":["url"]
    });
    source["streams"][0]["retriever"]["delete_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/delete",
        "http_method":"POST"
    });
    source["api_budget"] = json!({
        "type":"HTTPAPIBudget",
        "policies":[{
            "type":"FixedWindowCallRatePolicy",
            "period":"PT2S",
            "call_limit":1,
            "matchers":[]
        }]
    });
    let plan = compile(&source, &connection).expect("async API budget compiles");
    let mut control = AsyncControl {
        run_id: "run-budgeted-async".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (200, br#"{"status":"RUNNING"}"#.to_vec()),
        (200, br#"{"status":"DONE","target_id":"file-1"}"#.to_vec()),
        (
            200,
            br#"{"url":"https://files.example.invalid/job-1.json"}"#.to_vec(),
        ),
        (200, br#"{"records":[{"id":1,"name":"Ada"}]}"#.to_vec()),
        (204, Vec::new()),
    ]);
    let mut outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .expect("async phases wait for each fixed call window");

    assert_eq!(outcome.report.requests, 5);
    assert_eq!(clock.elapsed(), Duration::from_secs(10));
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1,"name":"Ada"})])]);
    super::runner::run_async_cleanups(
        std::mem::take(&mut outcome.async_cleanup_requests),
        &mut http,
        &crate::insecure_http::InsecureHttpHosts::none(),
        &mut clock,
        &Limits::default(),
        Duration::ZERO,
        outcome.report.requests,
        outcome.report.response_bytes,
        &mut outcome.async_cleanup_retry_delay,
        plan.budget.as_ref(),
        outcome.async_cleanup_budget_state.as_mut(),
        Some(&mut outcome.report),
    );
    assert_eq!(outcome.report.requests, 6);
    assert_eq!(outcome.report.async_jobs_deleted, 1);
    assert_eq!(clock.elapsed(), Duration::from_secs(12));
}

#[test]
fn async_retriever_terminal_skip_and_invalid_results_never_emit_records() {
    let (source, connection) = async_documents();
    let plan = compile(&source, &connection).unwrap();
    for (status, target, expected) in [
        ("ERROR", None, Some(ExecutionError::Response)),
        ("EXPIRED", None, Some(ExecutionError::Response)),
        ("EMPTY", None, None),
        (
            "DONE",
            Some("ftp://unsafe.example.invalid/result"),
            Some(ExecutionError::Response),
        ),
    ] {
        let mut poll = serde_json::json!({"status":status});
        if let Some(target) = target {
            poll["download_url"] = Value::String(target.into());
        }
        let replies = if status == "ERROR" {
            (0..=3)
                .flat_map(|attempt| {
                    [
                        (
                            200,
                            format!(r#"{{"id":"job-terminal-{attempt}"}}"#).into_bytes(),
                        ),
                        (200, serde_json::to_vec(&poll).unwrap()),
                    ]
                })
                .collect()
        } else {
            vec![
                (200, br#"{"id":"job-terminal"}"#.to_vec()),
                (200, serde_json::to_vec(&poll).unwrap()),
            ]
        };
        let mut http = AsyncHttp::new(replies);
        let mut control = AsyncControl {
            run_id: format!("run-{status}"),
            ..Default::default()
        };
        let mut clock = Time::default();
        let mut sink = Sink::default();
        let result = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut sink,
            &mut control,
            &Limits::default(),
        );
        assert_eq!(result.err(), expected, "provider state {status}");
        assert!(sink.pages.is_empty(), "provider state {status}");
        assert_eq!(
            http.requests.len(),
            if status == "ERROR" { 8 } else { 2 },
            "provider state {status}"
        );
    }
}

#[test]
fn async_retriever_aborts_a_provider_timed_out_job_before_failing() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["abort_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/abort",
        "http_method":"POST"
    });
    let plan = compile(&source, &connection).expect("abort requester compiles");
    let mut control = AsyncControl {
        run_id: "run-abort".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-timeout"}"#.to_vec()),
        (200, br#"{"status":"EXPIRED"}"#.to_vec()),
        (200, b"{}".to_vec()),
    ]);

    let result = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits::default(),
    );

    assert_eq!(result.err(), Some(ExecutionError::Response));
    assert_eq!(http.requests.len(), 3);
    assert_eq!(
        http.requests[2].0,
        "https://api.example.invalid/exports/job-timeout/abort"
    );
    assert_eq!(http.requests[2].1, HttpMethod::Post);
    assert!(sink.pages.is_empty());
}

#[test]
fn async_retriever_aborts_after_configured_job_timeout_when_run_time_remains() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["polling_job_timeout"] = json!(1);
    source["streams"][0]["retriever"]["abort_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/abort",
        "http_method":"POST"
    });
    let plan = compile(&source, &connection).expect("bounded timeout and abort requester compile");
    let mut control = AsyncControl {
        run_id: "run-local-timeout".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let mut replies = vec![(200, br#"{"id":"job-local-timeout"}"#.to_vec())];
    replies.extend((0..12).map(|_| (200, br#"{"status":"RUNNING"}"#.to_vec())));
    replies.push((204, Vec::new()));
    let mut http = AsyncHttp::new(replies);
    let limits = Limits {
        elapsed: Duration::from_secs(65),
        ..Limits::default()
    };

    let result = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &limits,
    );

    assert_eq!(result.err(), Some(ExecutionError::Deadline));
    assert_eq!(clock.elapsed(), Duration::from_secs(60));
    assert_eq!(http.requests.len(), 14);
    assert_eq!(
        http.requests.last().unwrap().0,
        "https://api.example.invalid/exports/job-local-timeout/abort"
    );
    assert!(sink.pages.is_empty());
    let record =
        super::source_job::SourceJobRecord::decode(&control.records.values().next().unwrap().1)
            .unwrap();
    assert_eq!(record.status, super::source_job::SourceJobStatus::Expired);
}

#[test]
fn async_retriever_decodes_csv_downloads_with_the_declared_download_decoder() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["download_decoder"] = json!({
        "type":"CsvDecoder",
        "delimiter":",",
        "set_values_to_none":[]
    });
    source["streams"][0]["retriever"]["download_extractor"] =
        json!({"type":"DpathExtractor","field_path":[]});
    let plan = compile(&source, &connection).expect("CSV async download compiles");
    let mut control = AsyncControl {
        run_id: "run-csv".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-csv"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.csv"}"#.to_vec(),
        ),
        (200, b"id,name\n7,Bea\n".to_vec()),
    ]);
    let mut sink = Sink::default();
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(outcome.report.records, 1);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":"7","name":"Bea"})])]);
}

#[test]
fn async_retriever_response_to_file_extractor_parses_csv_and_obeys_na_policy() {
    for (preserve_na_values, expected_names, expected_null_tokens) in [
        (
            false,
            vec![Value::Null, Value::String("Bea".into())],
            vec![Value::Null, Value::Null],
        ),
        (
            true,
            vec![Value::String("NA".into()), Value::String("Bea".into())],
            vec![Value::Null, Value::String("NULL".into())],
        ),
    ] {
        let (mut source, connection) = async_documents();
        source["streams"][0]["retriever"]["download_extractor"] = json!({
            "type":"ResponseToFileExtractor",
            "preserve_na_values":preserve_na_values
        });
        let plan = compile(&source, &connection).expect("bounded response-to-file CSV compiles");
        let mut http = AsyncHttp::new(vec![
            (200, br#"{"id":"job-response-to-file"}"#.to_vec()),
            (
                200,
                br#"{"status":"DONE","download_url":"https://files.example.invalid/job.csv"}"#
                    .to_vec(),
            ),
            (200, b"id,name,note\n1,NA,\n2,Bea,NULL\n".to_vec()),
        ]);
        let mut control = AsyncControl {
            run_id: format!("run-response-to-file-{preserve_na_values}"),
            ..Default::default()
        };
        let mut sink = Sink::default();
        execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut sink,
            &mut control,
            &Limits::default(),
        )
        .unwrap();

        assert_eq!(
            sink.pages,
            vec![(
                0,
                vec![
                    json!({"id":"1","name":expected_names[0],"note":expected_null_tokens[0]}),
                    json!({"id":"2","name":expected_names[1],"note":expected_null_tokens[1]})
                ]
            )]
        );
    }
}

#[test]
fn native_csv_job_download_obeys_its_missing_value_policy() {
    for (preserve_na_values, expected_names, expected_null_tokens) in [
        (
            false,
            vec![Value::Null, Value::String("Bea".into())],
            vec![Value::Null, Value::Null],
        ),
        (
            true,
            vec![Value::String("NA".into()), Value::String("Bea".into())],
            vec![Value::Null, Value::String("NULL".into())],
        ),
    ] {
        let (_, connection) = async_documents();
        let native = json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "test", "version": "0.1.0",
            "streams": [{"name": "exports", "job": {
                "create": {"url": "https://api.example.invalid/exports", "method": "POST"},
                "poll": {
                    "request": {"url": "https://api.example.invalid/exports/{{ creation_response.id }}"},
                    "status_path": ["status"],
                    "statuses": {"running": ["RUNNING"], "completed": ["DONE"], "failed": [], "timeout": []}
                },
                "target_path": ["download_url"],
                "download": {
                    "request": {"url": "https://files.example.invalid/"},
                    "csv_result": {"preserve_na_values": preserve_na_values}
                }
            }}]
        });
        let source = crate::native_manifest::lower(&native).unwrap();
        let plan = compile(&source, &connection).expect("native CSV job compiles");
        let mut http = AsyncHttp::new(vec![
            (200, br#"{"id":"job-response-to-file"}"#.to_vec()),
            (
                200,
                br#"{"status":"DONE","download_url":"https://files.example.invalid/job.csv"}"#
                    .to_vec(),
            ),
            (200, b"id,name,note\n1,NA,\n2,Bea,NULL\n".to_vec()),
        ]);
        let mut control = AsyncControl {
            run_id: format!("run-response-to-file-{preserve_na_values}"),
            ..Default::default()
        };
        let mut sink = Sink::default();
        execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut sink,
            &mut control,
            &Limits::default(),
        )
        .unwrap();

        assert_eq!(
            sink.pages,
            vec![(
                0,
                vec![
                    json!({"id":"1","name":expected_names[0],"note":expected_null_tokens[0]}),
                    json!({"id":"2","name":expected_names[1],"note":expected_null_tokens[1]})
                ]
            )]
        );
    }
}

#[test]
fn async_retriever_decodes_xml_downloads_with_the_declared_download_decoder() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["download_decoder"] = json!({"type":"XmlDecoder"});
    source["streams"][0]["retriever"]["download_extractor"] =
        json!({"type":"DpathExtractor","field_path":["exports", "records", "item"]});
    let plan = compile(&source, &connection).expect("XML async download compiles");
    let mut control = AsyncControl {
        run_id: "run-xml".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-xml"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.xml"}"#.to_vec(),
        ),
        (
            200,
            b"<exports><records><item><id>7</id><name>Bea</name></item></records></exports>"
                .to_vec(),
        ),
    ]);
    let mut sink = Sink::default();
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(outcome.report.records, 1);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":"7","name":"Bea"})])]);
}

#[test]
fn async_retriever_uses_download_target_requester_and_rejects_unsafe_contexts() {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["download_target_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://api.example.invalid/exports/target",
        "http_method":"POST",
        "request_body_json":{"target_id":"{{ polling_response.target_id }}"}
    });
    source["streams"][0]["retriever"]["download_target_extractor"] = json!({
        "type":"DpathExtractor","field_path":["url"]
    });
    let plan = compile(&source, &connection).expect("target requester subset compiles");
    let mut control = AsyncControl {
        run_id: "run-target-requester".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-target"}"#.to_vec()),
        (200, br#"{"status":"RUNNING"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","target_id":"file-target"}"#.to_vec(),
        ),
        (
            200,
            br#"{"url":"https://files.example.invalid/target.json"}"#.to_vec(),
        ),
        (200, br#"{"records":[{"id":7,"name":"Bea"}]}"#.to_vec()),
    ]);
    let mut sink = Sink::default();
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(outcome.report.requests, 5);
    assert_eq!(outcome.report.records, 1);
    assert_eq!(
        http.requests[3].0,
        "https://api.example.invalid/exports/target"
    );
    assert_eq!(http.requests[3].1, HttpMethod::Post);
    assert_eq!(
        http.requests[3].3.as_deref(),
        Some(br#"{"target_id":"file-target"}"#.as_slice())
    );
    assert_eq!(
        http.requests[4].0,
        "https://files.example.invalid/target.json"
    );
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":7,"name":"Bea"})])]);

    source["streams"][0]["retriever"]
        .as_object_mut()
        .unwrap()
        .remove("download_target_extractor");
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Configuration)
    ));

    // Dynamic token refresh is still unsupported, while response-filter
    // retries are compiled into the async phase's bounded direct sender.
    for requester in [
        "creation_requester",
        "polling_requester",
        "download_requester",
    ] {
        let (mut source, connection) = async_documents();
        source["streams"][0]["retriever"][requester]["error_handler"] = json!({
            "type":"DefaultErrorHandler",
            "response_filters":[{"type":"HttpResponseFilter","http_codes":[429],"action":"RETRY"}],
            "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]
        });
        assert!(
            compile(&source, &connection).is_ok(),
            "async requester {requester}"
        );
    }

    let (mut source, _) = async_documents();
    source["streams"][0]["retriever"]["polling_requester"]["url"] =
        "https://api.example.invalid/exports/{{ polling_response.next }}".into();
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));
}
fn stream(name: &str) -> Value {
    json!({"type":"DeclarativeStream","name":name,"retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":name},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},"schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}})
}
pub(super) fn documents() -> (Value, Value) {
    (
        json!({"type":"DeclarativeSource","version":"original-version","check":{"type":"CheckStream","stream_names":["items"]},"streams":[stream("items")]}),
        json!({"id":"test","streams":[{"name":"items","sync_mode":"full_refresh"}]}),
    )
}

#[test]
fn concurrency_level_reads_the_workers_option_with_its_manifest_default() {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    source["concurrency_level"] = json!({
        "type":"ConcurrencyLevel",
        "default_concurrency":"{{ config.get('num_workers', 5) }}",
        "max_concurrency":16
    });
    // The manifest default applies when the option is absent...
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 5);
    // ...and the user's value wins when present, within the declared maximum.
    connection["config"] = json!({"num_workers": 3});
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 3);
    connection["config"] = json!({"num_workers": 17});
    assert!(
        compile(&source, &connection).is_err(),
        "above max_concurrency"
    );
}

#[test]
fn max_concurrent_async_job_count_caps_stream_concurrency_and_rejects_bad_values() {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":4});
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    connection["config"] = json!({"jobs": 2});
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 4);

    source["max_concurrent_async_job_count"] = json!(1);
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 1);

    source["max_concurrent_async_job_count"] = json!("{{ config['jobs'] }}");
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 2);

    // Without a declared concurrency the cap never raises it above one.
    source.as_object_mut().unwrap().remove("concurrency_level");
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 1);

    for bad in [
        json!(0),
        json!(33),
        json!(-1),
        json!(true),
        json!("{{ config['missing'] }}"),
    ] {
        source["max_concurrent_async_job_count"] = bad.clone();
        assert!(compile(&source, &connection).is_err(), "{bad}");
    }
    connection["secrets"] = json!({"jobs_secret":"projects/p/secrets/s/versions/1"});
    source["max_concurrent_async_job_count"] = json!("{{ config['jobs_secret'] }}");
    assert!(
        compile(&source, &connection).is_err(),
        "a secret must not set the cap"
    );
}

#[test]
fn concurrency_level_resolves_static_and_configured_defaults() {
    let (mut source, mut connection) = documents();
    source["concurrency_level"] = json!({
        "type": "ConcurrencyLevel",
        "default_concurrency": "{{ config['workers'] or 2 }}",
        "max_concurrency": 4
    });
    connection["config"] = json!({"workers": 3});
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 3);

    source["concurrency_level"]["default_concurrency"] = json!(1);
    assert_eq!(compile(&source, &connection).unwrap().concurrency_level, 1);
}

#[test]
fn top_level_schemas_resolve_for_discovery_and_do_not_gate_extracted_records() {
    let (mut source, connection) = documents();
    source["schemas"]["items"] = json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}}
    });
    source["streams"][0]["schema_loader"] = json!({
        "type": "InlineSchemaLoader",
        "schema": "#/schemas/items"
    });

    let resolved = crate::manifest::resolve(&source).unwrap();
    let plan = compile(&resolved, &connection).unwrap();
    assert_eq!(
        plan.discover_streams()[0].json_schema.as_ref(),
        Some(&source["schemas"]["items"])
    );

    let mut http = Http::new(vec![(200, json!({"items": [{"id": "not-an-integer"}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_ok());
    assert_eq!(sink.pages[0].1, vec![json!({"id": "not-an-integer"})]);
}

#[test]
fn concurrency_runs_independent_streams_concurrently_and_flushes_pages_in_manifest_order() {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["concurrency_level"] = json!({
        "type": "ConcurrencyLevel",
        "default_concurrency": 2
    });
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let http = ParallelHttp {
        rendezvous: Arc::new(Barrier::new(2)),
        active: Arc::new(AtomicUsize::new(0)),
        maximum: Arc::new(AtomicUsize::new(0)),
        fail_other: false,
    };
    let maximum = Arc::clone(&http.maximum);
    let mut http = http;
    let mut secrets = Secrets::default();
    let mut clock = SharedTime(Arc::new(Mutex::new(Duration::ZERO)));
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut secrets,
            &mut clock,
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();

    assert_eq!(maximum.load(Ordering::Acquire), 2);
    assert_eq!(outcome.report.records, 2);
    assert_eq!(
        sink.pages,
        vec![(0, vec![json!({"id":1})]), (1, vec![json!({"id":2})])]
    );
}

#[test]
fn stream_groups_assign_shared_exclusion_to_declared_stream_members() {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    source["stream_groups"] = json!({
        "shared_api": {
            "streams": [{"$ref":"#/streams/0"}, {"$ref":"#/streams/1"}],
            "action": {"type":"BlockSimultaneousSyncsAction"}
        }
    });
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);

    let resolved = crate::manifest::resolve(&source).unwrap();
    let plan = compile(&resolved, &connection).unwrap();
    assert_eq!(plan.stream_group_indices, vec![Some(0), Some(0)]);
}

#[test]
fn stream_groups_reject_unknown_and_duplicate_memberships_during_compile() {
    let (mut source, connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["stream_groups"] = json!({
        "shared_api": {
            "streams": [{"type":"DeclarativeStream","name":"missing"}],
            "action": {"type":"BlockSimultaneousSyncsAction"}
        }
    });
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Configuration)
    ));

    source["stream_groups"]["shared_api"]["streams"] = json!([
        {"type":"DeclarativeStream","name":"items"},
        {"type":"DeclarativeStream","name":"other"}
    ]);
    source["stream_groups"]["another"] = json!({
        "streams":[{"type":"DeclarativeStream","name":"items"}],
        "action":{"type":"BlockSimultaneousSyncsAction"}
    });
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Configuration)
    ));

    source["stream_groups"] = json!({
        "shared_api": {
            "streams": [{"type":"DeclarativeStream","name":"items"}],
            "action": {"type":"UnknownAction"}
        }
    });
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));
}

#[test]
fn stream_group_rejects_a_stream_and_its_parent_in_the_same_group() {
    let (mut source, connection) = documents();
    let parent = stream("items");
    let mut child = stream("child");
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig",
            "stream":parent,
            "parent_key":"id",
            "partition_field":"item_id"
        }]
    });
    source["streams"] = json!([parent.clone(), child]);
    source["stream_groups"] = json!({
        "shared_api": {
            "streams": [{"type":"DeclarativeStream","name":"items"}, {"type":"DeclarativeStream","name":"child"}],
            "action": {"type":"BlockSimultaneousSyncsAction"}
        }
    });
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn failed_concurrent_stream_only_stages_an_ordered_prefix_before_failure() {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["concurrency_level"] = json!({
        "type": "ConcurrencyLevel",
        "default_concurrency": 2
    });
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = ParallelHttp {
        rendezvous: Arc::new(Barrier::new(2)),
        active: Arc::new(AtomicUsize::new(0)),
        maximum: Arc::new(AtomicUsize::new(0)),
        fail_other: true,
    };
    let mut secrets = Secrets::default();
    let mut clock = SharedTime(Arc::new(Mutex::new(Duration::ZERO)));
    let mut sink = Sink::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut secrets,
        &mut clock,
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );

    assert!(
        matches!(&result, Err(ExecutionError::SourceHttp(diagnostic)) if diagnostic.status == Some(400)),
        "unexpected failure: {:?}",
        result.as_ref().err()
    );
    // Streaming delivery may stage the earlier stream before its peer fails.
    // The failed stream never contributes records and the HTTP cause survives.
    assert!(sink.pages.iter().all(|(index, _)| *index == 0));
    assert!(sink_ids(&sink).iter().all(|id| *id == 1));
}

#[derive(Clone)]
struct CountingHttp {
    sent: Arc<AtomicUsize>,
    panic_on_other: bool,
    /// Keep each send in flight so concurrent workers overlap.
    delay: Duration,
}

impl HttpPort for CountingHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.sent.fetch_add(1, Ordering::AcqRel);
        std::thread::sleep(self.delay);
        if self.panic_on_other && request.url.ends_with("/other") {
            panic!("a worker transport failed");
        }
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items":[{"id":1}]})).unwrap(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

fn two_concurrent_streams() -> ExecutionPlan {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    compile(&source, &connection).unwrap()
}

fn run_two_concurrent_streams(
    http: &mut CountingHttp,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, Sink) {
    let plan = two_concurrent_streams();
    let mut sink = Sink::default();
    let result = plan.execute_with_cursor_state(
        http,
        &mut Secrets::default(),
        &mut SharedTime(Arc::new(Mutex::new(Duration::ZERO))),
        &mut sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    (result, sink)
}

#[test]
fn tight_total_bytes_do_not_fail_concurrent_streams_that_fit_when_run_one_at_a_time() {
    let mut http = CountingHttp {
        sent: Arc::new(AtomicUsize::new(0)),
        panic_on_other: false,
        delay: Duration::from_millis(300),
    };
    // Each response is a few dozen bytes; 1 MiB is ample for both streams.
    let limits = Limits {
        response_bytes: 1024 * 1024,
        total_bytes: 1024 * 1024,
        ..Limits::default()
    };
    let (result, _) = run_two_concurrent_streams(&mut http, &limits);
    assert!(
        result.is_ok(),
        "a peer's unused byte reservation must not fail a stream: {:?}",
        result.err()
    );
}

#[test]
fn a_panicking_stream_worker_becomes_a_concurrency_error_and_only_stages_a_prefix() {
    let mut http = CountingHttp {
        sent: Arc::new(AtomicUsize::new(0)),
        panic_on_other: true,
        delay: Duration::ZERO,
    };
    let (result, sink) = run_two_concurrent_streams(&mut http, &Limits::default());
    assert_eq!(result.err(), Some(ExecutionError::Concurrency));
    assert!(sink.pages.iter().all(|(index, _)| *index == 0));
    assert!(sink_ids(&sink).len() <= 1);
}

#[test]
fn the_request_budget_is_shared_by_concurrent_streams() {
    let sent = Arc::new(AtomicUsize::new(0));
    let mut http = CountingHttp {
        sent: Arc::clone(&sent),
        panic_on_other: false,
        delay: Duration::ZERO,
    };
    let limits = Limits {
        requests: 1,
        ..Limits::default()
    };
    let (result, sink) = run_two_concurrent_streams(&mut http, &limits);
    assert_eq!(result.err(), Some(ExecutionError::Budget));
    assert!(
        sent.load(Ordering::Acquire) <= 1,
        "both workers sent a request against a budget of one"
    );
    assert!(sink.pages.iter().all(|(index, _)| *index == 0));
    assert!(sink_ids(&sink).len() <= 1);
}

fn two_parent_source(parents: Value) -> (Value, Value) {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs": parents
    });
    source["streams"]
        .as_array_mut()
        .unwrap()
        .extend([stream("parent_a"), stream("parent_b")]);
    (source, connection)
}

fn parent_config(name: &str, key: &str, field: &str) -> Value {
    json!({
        "type":"ParentStreamConfig","stream":stream(name),"parent_key":key,
        "partition_field":field,
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"parent"}
    })
}

#[test]
fn a_child_stream_reads_every_parent_in_order_and_may_declare_an_incremental_dependency() {
    let mut first = parent_config("parent_a", "id", "parent_id");
    first["incremental_dependency"] = json!(true);
    let mut second = parent_config("parent_b", "id", "parent_id");
    second["incremental_dependency"] = json!(true);
    let (source, connection) = two_parent_source(json!([first, second]));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[{"id":7}]})),
        (200, json!({"items":[{"id":101}]})),
        (200, json!({"items":[{"id":102}]})),
        (200, json!({"items":[{"id":103}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(urls.len(), 5, "{urls:?}");
    // Parent one, then parent two, then a child request per parent record, in that order.
    assert!(
        urls[0].contains("parent_a") && urls[1].contains("parent_b"),
        "{urls:?}"
    );
    for (url, value) in urls[2..].iter().zip(["1", "2", "7"]) {
        assert!(url.contains(&format!("parent={value}")), "{url}");
    }
    assert_eq!(sink.pages.len(), 3);
}

#[test]
fn a_whole_url_may_read_the_partition_after_a_literal_origin_only() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter","values":["inbox","drafts"],"cursor_field":"folder"
    });
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    requester.as_object_mut().unwrap().remove("url_base");
    requester.as_object_mut().unwrap().remove("path");
    requester["url"] = json!("https://example.invalid/folders/{{ stream_partition['folder'] }}");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        http.requests[0].url,
        "https://example.invalid/folders/inbox"
    );
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/folders/drafts"
    );
    // The partition may not choose the host.
    source["streams"][0]["retriever"]["requester"]["url"] =
        json!("https://{{ stream_partition['folder'] }}.example.invalid/x");
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn a_list_router_may_write_its_values_in_the_manifest() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter","values":["inbox","drafts",3],"cursor_field":"folder",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"folder"}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
        (200, json!({"items":[{"id":3}]})),
    ]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(urls.len(), 3);
    for (url, value) in urls.iter().zip(["inbox", "drafts", "3"]) {
        assert!(url.contains(&format!("folder={value}")), "{url}");
    }
    // A value that is a list or an object is not a partition.
    source["streams"][0]["retriever"]["partition_router"]["values"] = json!([["a"]]);
    assert!(compile(&source, &connection).is_err());
    source["streams"][0]["retriever"]["partition_router"]["values"] = json!([{"a":1}]);
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn a_request_template_reads_the_page_token_as_the_cdk_names_it() {
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    s["streams"][0]["retriever"]["requester"]["request_parameters"] =
        json!({"start": "{{ (next_page_token.next_page_token or 0) + 1 }}"});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    // The first page has no token; the second reads the page number the paginator sends (2), so `start` is 3.
    assert!(
        http.requests[0].url.contains("start=1"),
        "{}",
        http.requests[0].url
    );
    assert!(
        http.requests[1].url.contains("start=3"),
        "{}",
        http.requests[1].url
    );
}

#[test]
fn a_record_filter_may_be_a_template_of_statements_ending_in_one_expression() {
    // amazon-ads: `{% set %}` blocks, then `{{ ... }}`, rendered to the text `True` or `False`.
    let (mut s, mut c) = documents();
    s["streams"][0]["retriever"]["record_selector"]["record_filter"] = json!({
        "condition": "{%- set wanted = config.get('ids', []) -%} {%- set has = wanted | length > 0 -%} {{ (record['id'] | string) in wanted if has else True }}"
    });
    c["config"] = json!({"ids": ["2"]});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(sink.pages[0].1, vec![json!({"id":2})]);
    c["config"] = json!({});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(sink.pages[0].1.len(), 2);
}

#[test]
fn an_absent_or_falsy_dpath_value_is_an_empty_page_as_in_the_cdk() {
    let (source, connection) = documents();
    let plan = compile(&source, &connection).unwrap();
    for body in [
        json!({}),
        json!({"items": null}),
        json!({"items": ""}),
        json!({"items": 0}),
        json!({"items": false}),
        json!({"items": []}),
    ] {
        let mut http = Http::new(vec![(200, body)]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
    }
    let mut http = Http::new(vec![(200, json!({"items": "text"}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.err(), Some(ExecutionError::Response));
}

#[test]
fn a_dpath_wildcard_walks_every_item_and_a_missing_branch_matches_nothing() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] =
        json!(["data", "*", "data"]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"data":[{"data":{"id":1}},{"other":true},{"data":{"id":2}}]}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(sink.pages[0].1, vec![json!({"id":1}), json!({"id":2})]);
    // Over an object it walks the values; with no match there are no records.
    let mut http = Http::new(vec![(
        200,
        json!({"data":{"a":{"data":{"id":3}},"b":{"data":{"id":4}}}}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(sink.pages[0].1, vec![json!({"id":3}), json!({"id":4})]);
    let mut http = Http::new(vec![(200, json!({"nothing":[]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
    // Only a lone `*` is a wildcard.
    for path in [
        json!(["data", "a*"]),
        json!(["data", "?"]),
        json!(["data", "[0]"]),
    ] {
        source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] = path;
        assert!(compile(&source, &connection).is_err());
    }
}

#[test]
fn a_base_url_may_come_whole_from_a_nested_config_value_when_it_is_https() {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["url_base"] =
        json!("{{ config['region']['url_base'] }}");
    source["streams"][0]["retriever"]["requester"]["path"] = json!("items");
    connection["config"]["region"] = json!({"url_base":"https://eu.example.invalid/v3/"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert!(
        http.requests[0]
            .url
            .starts_with("https://eu.example.invalid/v3/"),
        "{}",
        http.requests[0].url
    );
    // Not https, not a URL, or missing: refused before any request.
    for value in [
        json!("http://eu.example.invalid/"),
        json!("ftp://x/"),
        json!("not a url"),
        json!(null),
    ] {
        connection["config"]["region"]["url_base"] = value;
        assert!(compile(&source, &connection).is_err());
    }
    connection["config"]
        .as_object_mut()
        .unwrap()
        .remove("region");
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn an_empty_json_body_sends_no_body_on_any_method() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert!(http.requests[0].body.is_none());
    // A non-empty body on a GET is sent, as the CDK sends it (calendly, close-com, dremio).
    source["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({"a":1});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(http.requests[0].body.as_ref().unwrap()).unwrap(),
        json!({"a":1})
    );
}

#[test]
fn a_cursor_paginator_without_a_token_option_reads_one_page_and_never_repeats_a_request() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{
            "type":"CursorPagination","page_size":100,
            "cursor_value":"{{ response.get('next', {}) }}",
            "stop_condition":"{{ response.get('hasNext', {}) == False }}"
        }
    });
    let plan = compile(&source, &connection).unwrap();
    // The stop condition ends it after the page: one request.
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1}],"hasNext":false,"next":"x"}),
    )]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(http.requests.len(), 1);
    // No next token ends it too.
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(http.requests.len(), 1);
    // A second page would be the same request again: the run fails instead of repeating it.
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"hasNext":true,"next":"x"})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_err());
    assert_eq!(http.requests.len(), 1, "no repeated request");
    // An increment may leave it out too, as the CDK does (see
    // `an_increment_paginator_may_name_no_page_token_option`).
    source["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":10}
    });
    assert!(compile(&source, &connection).is_ok());
}

#[test]
fn a_filter_can_shape_a_header_a_query_value_a_url_or_a_path_but_never_with_a_secret() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"token":"abc","sub":"acme"});
    fn requester(source: &mut Value) -> &mut Value {
        &mut source["streams"][0]["retriever"]["requester"]
    }
    requester(&mut source)["request_headers"] = json!({"X-Id":"{{ config['sub'] | upper }}"});
    requester(&mut source)["request_parameters"] = json!({"q":"{{ 'v-' ~ config['sub'] }}"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert!(
        http.requests[0].url.contains("q=v-acme"),
        "{}",
        http.requests[0].url
    );
    assert_eq!(
        http.requests[0].headers.get("x-id").map(String::as_str),
        Some("ACME")
    );
    // A URL or a path may be computed too, as in the CDK; the rendered URL is still checked
    // whole, and a secret key in it is still refused.
    for (field, value) in [
        (
            "url_base",
            "https://{{ config['sub'] | lower }}.example.invalid/",
        ),
        (
            "url_base",
            "https://{{ 'a' ~ config['sub'] }}.example.invalid/",
        ),
        ("path", "/{{ config['sub'] | upper }}"),
        ("path", "/{{ 'a' ~ config['sub'] }}"),
    ] {
        let (mut source, connection) = (source.clone(), connection.clone());
        requester(&mut source)[field] = json!(value);
        compile(&source, &connection).unwrap_or_else(|e| panic!("{field}: {value}: {e:?}"));
    }
    for (field, value) in [
        (
            "url_base",
            "https://{{ config['token'] | lower }}.example.invalid/",
        ),
        ("path", "/{{ config['token'] | upper }}"),
    ] {
        let (mut source, mut connection) = (source.clone(), connection.clone());
        connection["secrets"] = json!({"token":"projects/p/secrets/t/versions/1"});
        connection["config"] = json!({"sub":"acme"});
        requester(&mut source)[field] = json!(value);
        assert!(compile(&source, &connection).is_err(), "{field}: {value}");
    }
}

#[test]
fn use_cache_is_a_boolean_that_changes_nothing() {
    let (mut source, connection) = documents();
    for flag in [json!(true), json!(false)] {
        source["streams"][0]["retriever"]["requester"]["use_cache"] = flag;
        compile(&source, &connection).unwrap();
    }
    source["streams"][0]["retriever"]["requester"]["use_cache"] = json!("yes");
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn grouped_partitions_collect_the_keys_of_every_parent_before_grouping() {
    let (mut source, connection) = two_parent_source(json!([]));
    let mut first = parent_config("parent_a", "id", "parent_id");
    let mut second = parent_config("parent_b", "id", "parent_id");
    for parent in [&mut first, &mut second] {
        parent.as_object_mut().unwrap().remove("request_option");
    }
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"GroupingPartitionRouter","group_size":2,
        "underlying_partition_router":{
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[first, second]
        }
    });
    source["streams"][0]["retriever"]["requester"]["request_parameters"] =
        json!({"ids": "{{ stream_slice['parent_id'] | join(',') }}"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[{"id":7}]})),
        (200, json!({"items":[{"id":101}]})),
        (200, json!({"items":[{"id":102}]})),
    ]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(urls.len(), 4, "{urls:?}");
    // Parent one's keys, then parent two's, in groups of two across the parents.
    assert!(
        urls[2].contains("ids=1%2C2") || urls[2].contains("ids=1,2"),
        "{}",
        urls[2]
    );
    assert!(urls[3].contains("ids=7"), "{}", urls[3]);
}

#[test]
fn a_parent_extra_field_is_readable_in_the_child_slice_but_is_not_its_identity() {
    let (mut source, mut connection) = documents();
    let parent = stream("parent_a");
    let mut config = parent_config("parent_a", "id", "parent_id");
    config["extra_fields"] = json!([["name"], ["owner", "id"], ["missing"]]);
    config["stream"] = parent.clone();
    source["streams"][0]["retriever"]["requester"]["path"] = json!(
        "child/{{ stream_slice.extra_fields.name }}/{{ stream_slice.extra_fields['owner.id'] }}/{{ stream_partition.parent_id }}"
    );
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[config]
    });
    source["streams"].as_array_mut().unwrap().push(parent);
    connection["streams"] = json!([{"name":"items","sync_mode":"full_refresh"}]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"name":"Alpha","owner":{"id":9}}]}),
        ),
        (200, json!({"items":[{"id":101}]})),
    ]);
    let (outcome, _sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/child/Alpha/9/1?parent=1"
    );
    // The slice's identity is the partition key alone: the same key with other extra values
    // is the same partition, so its stored state is still found.
    let plain = serde_json::Map::from_iter([("parent_id".to_owned(), json!(1))]);
    let with_extras = serde_json::Map::from_iter([
        ("parent_id".to_owned(), json!(1)),
        ("extra_fields".to_owned(), json!({"name":"Beta"})),
    ]);
    assert_eq!(
        super::cursor::partition_state_key(&plain).unwrap(),
        super::cursor::partition_state_key(&with_extras).unwrap()
    );
    assert_eq!(outcome.report.partitions, 2);
}

#[test]
fn a_parent_is_read_in_full_even_when_it_has_a_committed_cursor() {
    // `incremental_dependency` is not stored, so a parent is read from its start date each run
    // (the CDK without the flag does the same); a committed cursor of the parent's own,
    // from when it was selected itself, must not narrow what the child's partitions are.
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[parent_config("parent_a", "id", "parent_id")]
    });
    let mut parent = stream("parent_a");
    parent["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(parent.clone());
    source["streams"][0]["retriever"]["partition_router"]["parent_stream_configs"][0]["stream"] =
        parent;
    connection["streams"] = json!([{"name":"items","sync_mode":"full_refresh"}]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"date":"2026-09-02"}]})),
        (200, json!({"items":[{"id":101}]})),
    ]);
    let mut sink = Sink::default();
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        // A committed cursor for stream 1, the parent.
        BTreeMap::from([(1, json!("2026-09-20"))]),
        true,
        None,
        None,
    )
    .unwrap();
    assert!(
        http.requests[0].url.contains("start=2026-09-01"),
        "{}",
        http.requests[0].url
    );
}

#[test]
fn an_incremental_child_reads_a_partition_once_even_when_two_parents_list_it() {
    let (mut source, mut connection) = two_parent_source(json!([
        parent_config("parent_a", "id", "parent_id"),
        parent_config("parent_b", "id", "parent_id")
    ]));
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[{"id":2},{"id":3}]})),
        (200, json!({"items":[{"id":101,"date":"2026-09-02"}]})),
        (200, json!({"items":[{"id":102,"date":"2026-09-02"}]})),
        (200, json!({"items":[{"id":103,"date":"2026-09-02"}]})),
    ]);
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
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
    // Parent one, parent two, then one request per distinct partition: 1, 2, 3.
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(urls.len(), 5, "{urls:?}");
    for (url, value) in urls[2..].iter().zip(["1", "2", "3"]) {
        assert!(url.contains(&format!("parent={value}")), "{url}");
    }
}

#[test]
fn a_legacy_state_migration_needs_exactly_one_parent() {
    let (mut source, mut connection) = two_parent_source(json!([
        parent_config("parent_a", "id", "parent_id"),
        parent_config("parent_b", "id", "parent_id")
    ]));
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01"
    });
    source["streams"][0]["state_migrations"] =
        json!([{"type":"LegacyToPerPartitionStateMigration"}]);
    assert!(compile(&source, &connection).is_err());
}

fn list_router(field: &str, values: Value) -> Value {
    json!({
        "type":"ListPartitionRouter","values":values,"cursor_field":field,
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":field}
    })
}

#[test]
fn a_list_of_partition_routers_is_their_cross_product_in_declaration_order() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!([
        list_router("action", json!(["sent", "opened"])),
        {
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[parent_config("parent_a", "id", "campaign")]
        }
    ]);
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("parent_a"));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[{"id":201}]})),
        (200, json!({"items":[{"id":202}]})),
        (200, json!({"items":[{"id":203}]})),
        (200, json!({"items":[{"id":204}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(urls.len(), 5, "{urls:?}");
    // The parent once, then the first router's value outermost, the second innermost.
    let combos: Vec<(&str, &str)> = [
        ("sent", "1"),
        ("sent", "2"),
        ("opened", "1"),
        ("opened", "2"),
    ]
    .into_iter()
    .collect();
    for (url, (action, campaign)) in urls[1..].iter().zip(combos) {
        assert!(
            url.contains(&format!("action={action}"))
                && url.contains(&format!("parent={campaign}")),
            "{url}"
        );
    }
}

#[test]
fn a_cross_product_refuses_what_would_collide_or_run_away() {
    let (mut source, connection) = documents();
    let same_field = json!([
        list_router("action", json!(["a"])),
        list_router("action", json!(["b"]))
    ]);
    source["streams"][0]["retriever"]["partition_router"] = same_field;
    assert!(
        compile(&source, &connection).is_err(),
        "two routers on one field"
    );
    let many: Vec<Value> = (0..5)
        .map(|i| list_router(&format!("f{i}"), json!(["x"])))
        .collect();
    source["streams"][0]["retriever"]["partition_router"] = Value::Array(many);
    assert!(
        compile(&source, &connection).is_err(),
        "more routers than the bound"
    );
    source["streams"][0]["retriever"]["partition_router"] = json!([
        list_router("a", json!(["x"])),
        {"type":"GroupingPartitionRouter","group_size":2,"underlying_partition_router":list_router("b", json!(["x"]))}
    ]);
    assert!(
        compile(&source, &connection).is_err(),
        "a grouping router inside a product"
    );
    // The product of two long lists is bounded by the partition limit at run time.
    let big: Vec<Value> = (0..200).map(Value::from).collect();
    source["streams"][0]["retriever"]["partition_router"] = json!([
        list_router("a", Value::Array(big.clone())),
        list_router("b", Value::Array(big))
    ]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![]);
    let limits = Limits {
        partitions: 1000,
        ..Limits::default()
    };
    assert_eq!(
        run(&plan, &mut http, Mode::Extract, &limits).0.err(),
        Some(ExecutionError::Budget)
    );
    assert!(http.requests.is_empty());
}

#[test]
fn several_parents_must_agree_on_where_the_partition_goes() {
    let a = parent_config("parent_a", "id", "parent_id");
    // A different partition field, or a different request option, is refused.
    let b = parent_config("parent_b", "id", "other_field");
    let (source, connection) = two_parent_source(json!([a.clone(), b]));
    assert!(compile(&source, &connection).is_err());
    let mut c = parent_config("parent_b", "id", "parent_id");
    c["request_option"]["field_name"] = json!("different");
    let (source, connection) = two_parent_source(json!([a.clone(), c]));
    assert!(compile(&source, &connection).is_err());
    // A non-boolean dependency flag is refused; more parents than the bound too.
    let mut d = parent_config("parent_b", "id", "parent_id");
    d["incremental_dependency"] = json!("yes");
    let (source, connection) = two_parent_source(json!([a.clone(), d]));
    assert!(compile(&source, &connection).is_err());
    let many: Vec<Value> = (0..9).map(|_| a.clone()).collect();
    let (source, connection) = two_parent_source(Value::Array(many));
    assert!(compile(&source, &connection).is_err());
    // The same parent twice, or none, is not a substream.
    let (source, connection) = two_parent_source(json!([]));
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn a_parent_cycle_through_several_parents_is_refused() {
    // `items` has parent_a; make parent_a a child of `items`: items -> parent_a -> items.
    let a = parent_config("parent_a", "id", "parent_id");
    let (mut source, connection) = two_parent_source(json!([a]));
    let items = source["streams"][0].clone();
    source["streams"][1]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[
            {"type":"ParentStreamConfig","stream":items,"parent_key":"id","partition_field":"p"},
            parent_config("parent_b", "id", "p")
        ]
    });
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn a_stream_that_cannot_run_as_a_worker_makes_the_run_read_one_stream_at_a_time() {
    // `items` reads its parent first, so with a pool the selected streams run in order instead
    // of the run being refused.
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig","stream":stream("parent"),"parent_key":"id",
            "partition_field":"parent",
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"parent"}
        }]
    });
    source["streams"]
        .as_array_mut()
        .unwrap()
        .extend([stream("parent"), stream("other")]);
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":2});
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":7}]})),
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let mut sink = Sink::default();
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    )
    .unwrap();
    assert!(http.requests[0].url.ends_with("/parent"));
    assert!(http.requests[1].url.contains("parent=7"));
    assert!(http.requests[2].url.ends_with("/other"));
    assert_eq!(sink.pages.len(), 2);
}

#[test]
fn execution_plan_retains_airbyte_primary_key_paths_and_ignores_unsupported_forms() {
    let (mut source, connection) = documents();
    source["streams"][0]["primary_key"] = json!([["tenant", "id"], ["record_id"]]);
    let plan = compile(&source, &connection).unwrap();
    assert_eq!(
        plan.primary_key_paths(0),
        Some(
            &vec![
                vec!["tenant".to_owned(), "id".to_owned()],
                vec!["record_id".to_owned()]
            ][..]
        )
    );
    assert_eq!(
        plan.selected_stream_descriptors(),
        vec![super::SelectedStreamDescriptor {
            source_index: 0,
            stream_key: "[null,\"items\"]".into(),
            source_mode: crate::commit::SourceSyncMode::FullRefresh,
            primary_key_paths: vec![
                vec!["tenant".to_owned(), "id".to_owned()],
                vec!["record_id".to_owned()]
            ],
            cursor_field: None,
        }]
    );

    // Unsupported or empty forms compile as "no key"; dedup modes fail closed
    // in validation and in the deduplicator instead of breaking every plan.
    for unsupported in [json!(["id", ["tenant"]]), json!([""]), json!([])] {
        source["streams"][0]["primary_key"] = unsupported;
        let plan = compile(&source, &connection).unwrap();
        assert_eq!(plan.primary_key_paths(0), Some(&[][..]));
    }
}

#[test]
fn unselected_stream_with_unsupported_primary_key_does_not_fail_compilation() {
    let (mut source, connection) = documents();
    let mut odd = stream("odd");
    odd["primary_key"] = json!([""]);
    source["streams"].as_array_mut().unwrap().push(odd);
    source["streams"][0]["primary_key"] = json!("id");
    let plan = compile(&source, &connection).unwrap();
    assert_eq!(
        plan.primary_key_paths(0),
        Some(&[vec!["id".to_owned()]][..])
    );
    assert_eq!(plan.primary_key_paths(1), Some(&[][..]));
}

#[test]
fn generated_mapping_metadata_uses_stream_scoped_record_ordinals() {
    let (mut source, mut connection) = documents();
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other"));
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let schema = json!({
        "type":"object",
        "required":["id"],
        "properties":{"id":{"type":"integer"}}
    });
    let make_mapper = || crate::mapping::Mapper::compile_with_metadata(&schema, "avro").unwrap();
    let plan = super::compile::compile_with_mapper(&source, &connection, Some(make_mapper()), None)
        .unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let mut sink = Sink::default();
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    )
    .unwrap();

    let expected = make_mapper()
        .map_record_with_metadata(
            1,
            0,
            &json!({"id":2}),
            parse_datetime("2026-09-27T00:00:00Z").unwrap(),
            &[],
        )
        .unwrap();
    assert_eq!(sink.pages[1].1[0], expected);
}

#[test]
fn system_clock_worker_forks_share_the_run_deadline_origin() {
    let clock = SystemClock::default();
    let before = clock.elapsed();
    let worker = clock.fork_for_worker().expect("worker clock");
    let elapsed = std::thread::spawn(move || worker.elapsed()).join().unwrap();
    let after = clock.elapsed();
    assert!(before <= elapsed && elapsed <= after);
}

#[test]
fn selected_cursor_checkpoints_use_plan_identity_and_reject_wrong_streams() {
    use crate::commit::{CursorIdentity, SourceSyncMode};

    let (mut source, mut connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01"
    });
    connection["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &connection).unwrap();
    plan.set_cursor_identity(CursorIdentity {
        manifest_version: "0.1.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let value = json!({"date":"2026-09-29"});
    let mut outcome = ExecutionOutcome::new();
    outcome
        .set_cursor_candidate(0, crate::commit::CursorStateKind::Datetime, value.clone())
        .unwrap();
    assert_eq!(outcome.next_cursor_state, Some(value.clone()));
    assert_eq!(
        outcome.set_cursor_candidate(
            0,
            crate::commit::CursorStateKind::Datetime,
            json!("replacement")
        ),
        Err(ExecutionError::Collision)
    );
    let checkpoints = plan.selected_cursor_checkpoints(&outcome).unwrap();
    assert_eq!(checkpoints.len(), 1);
    assert_eq!(checkpoints[&0].sync_mode, SourceSyncMode::Incremental);
    assert_eq!(checkpoints[&0].value, value);
    assert_eq!(checkpoints[&0].identity.manifest_sha256, "a".repeat(64));

    let mut wrong_stream = outcome;
    wrong_stream.next_cursor_states = BTreeMap::from([(7, json!("bad"))]);
    assert_eq!(
        plan.selected_cursor_checkpoints(&wrong_stream),
        Err(ExecutionError::Configuration)
    );
}

fn paginator(kind: &str) -> Value {
    // Only `PageIncrement` declares `start_from_page` in the pinned schema.
    let mut strategy = json!({"type":kind,"page_size":2,"inject_on_first_request":true});
    if kind == "PageIncrement" {
        strategy["start_from_page"] = json!(1);
    }
    json!({"type":"DefaultPaginator","pagination_strategy":strategy,"page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"},"page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"limit"}})
}
#[test]
fn a_page_size_option_named_by_an_absent_config_key_sends_no_page_size() {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["page_size_option"]["field_name"] =
        json!("{{ config['nothing'] }}");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let (outcome, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    // The page token is still sent; no parameter carries the page size.
    assert!(
        !http.requests[0].url.contains("limit"),
        "{}",
        http.requests[0].url
    );
    // A key the connection does set names a real parameter, which a template cannot do.
    connection["config"] = json!({"nothing": "size"});
    assert!(compile(&source, &connection).is_err());
}
fn run(
    plan: &ExecutionPlan,
    http: &mut Http,
    mode: Mode,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, Sink) {
    let mut sink = Sink::default();
    let outcome = plan.execute(
        http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        limits,
        mode,
        &BTreeMap::new(),
    );
    (outcome, sink)
}

#[test]
fn native_nested_object_promotion_renames_the_emitted_fields() {
    let native = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "test", "version": "0.1.0",
        "base_url": "https://api.example.invalid/",
        "streams": [{"name": "items", "path": "items", "records_path": ["items"],
            "transformations": {"flatten_object": {
                "path": ["details"], "prefix": "detail_", "suffix": "_value", "remove_original": true
            }}
        }]
    });
    let (_, connection) = documents();
    let source = crate::native_manifest::lower(&native).unwrap();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items": [{"id": 7, "details": {"name": "A"}}]}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        sink.pages,
        vec![(0, vec![json!({"id": 7, "detail_name_value": "A"})])]
    );
}

#[test]
fn record_transformations_emit_the_declared_results() {
    let cases = [
        (
            json!({"type":"AddFields","fields":[{"type":"AddedFieldDefinition","path":["nested","copy"],"value":"{{ record['id'] }}","value_type":"integer"}]}),
            json!({"id":7}),
            json!({"id":7,"nested":{"copy":7}}),
        ),
        // Airbyte CDK 7.32.0 (the pinned release): `KeysToLower` renames the
        // record's own keys only, `KeysToSnakeCase` and `KeysReplace` also
        // descend into nested objects, and none of them enters an array.
        (
            json!({"type":"KeysToLower"}),
            json!({"ID":7,"Nested":{"UserName":"A"}}),
            json!({"id":7,"nested":{"UserName":"A"}}),
        ),
        (
            json!({"type":"KeysToSnakeCase"}),
            json!({"Items":[{"FirstName":"A"}]}),
            json!({"items":[{"FirstName":"A"}]}),
        ),
        (
            json!({"type":"KeysReplace","old":"-","new":"_"}),
            json!({"a-b":1,"nested":{"c-d":2},"list":[{"e-f":3}]}),
            json!({"a_b":1,"nested":{"c_d":2},"list":[{"e-f":3}]}),
        ),
        (
            json!({"type":"KeysToSnakeCase"}),
            json!({"FirstName":"A","Nested":{"ZIPCode":123}}),
            json!({"first_name":"A","nested":{"zip_code":123}}),
        ),
        (
            json!({"type":"KeysReplace","old":"-","new":"_"}),
            json!({"first-name":"A"}),
            json!({"first_name":"A"}),
        ),
        (
            json!({"type":"RemoveFields","field_pointers":[["nested","discard"]]}),
            json!({"id":7,"nested":{"keep":true,"discard":"x"}}),
            json!({"id":7,"nested":{"keep":true}}),
        ),
        (
            json!({"type":"RemoveFields","field_pointers":[["items","0","private"],["items","1"],["items","99"],["items","missing"]]}),
            json!({"items":[{"id":1,"private":"hidden"},{"id":2},{"id":3}]}),
            json!({"items":[{"id":1},null,{"id":3}]}),
        ),
        (
            json!({"type":"FlattenFields","flatten_lists":true}),
            json!({"id":7,"nested":{"name":"A","items":["x","y"]}}),
            json!({"id":7,"nested.name":"A","nested.items.0":"x","nested.items.1":"y"}),
        ),
        (
            json!({"type":"DpathFlattenFields","field_path":["nested"],"delete_origin_value":true,"key_transformation":{"type":"KeyTransformation","prefix":"p_","suffix":"_x"}}),
            json!({"id":7,"nested":{"name":"A"}}),
            json!({"id":7,"p_name_x":"A"}),
        ),
        (
            json!({"type":"DpathFlattenFields","field_path":["nested"],"delete_origin_value":true,"key_transformation":{"type":"KeyTransformation","prefix":"p_","suffix":"_x"}}),
            json!({"id":7,"p_name_x":"existing","nested":{"name":"A"}}),
            json!({"id":7,"p_name_x":"existing","nested":{"name":"A"}}),
        ),
    ];

    for (transformation, record, expected) in cases {
        let (mut source, connection) = documents();
        source["streams"][0]
            .as_object_mut()
            .unwrap()
            .remove("schema_loader");
        source["streams"][0]["transformations"] = json!([transformation]);
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[record]}))]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        assert_eq!(sink.pages, vec![(0, vec![expected])]);
    }
}

#[test]
fn the_cursor_is_observed_after_filtering_and_transforming() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01"
    });
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_loader");
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] = json!({
        "type":"RecordFilter",
        "condition":"{{ record['Keep'] == true }}"
    });
    // `Date` becomes the cursor field `date` only after the transformation.
    source["streams"][0]["transformations"] = json!([{"type":"KeysToLower"}]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[
            {"id":1,"Date":"2026-09-28","Keep":true},
            {"id":2,"Date":"2026-09-30","Keep":false}
        ]}),
    )]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(sink.pages[0].1.len(), 1);
    assert_eq!(
        outcome.next_cursor_states[&0],
        json!("2026-09-28"),
        "a filtered record must not advance the cursor"
    );
}

#[test]
fn record_expander_emits_bounded_nested_items_with_parent_context() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["record_selector"]["extractor"] = json!({
        "type":"DpathExtractor",
        "field_path":["items"],
        "record_expander":{
            "type":"RecordExpander",
            "expand_records_from_field":["batch","entries"],
            "merge_parent":true,
            "remain_original_record":true
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let parent = json!({"id":7,"keep":true,"batch":{"entries":[{"line":1},{"id":8,"line":2}]}});
    let mut http = Http::new(vec![(200, json!({"items":[parent.clone()]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        sink.pages,
        vec![(
            0,
            vec![
                json!({"id":7,"keep":true,"batch":{},"line":1,"original_record":parent}),
                json!({"id":8,"keep":true,"batch":{},"line":2,"original_record":parent})
            ]
        )]
    );

    let tight_limits = Limits {
        records: 1,
        ..Limits::default()
    };
    let mut http = Http::new(vec![(200, json!({"items":[parent]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &tight_limits);
    assert_eq!(result.err(), Some(ExecutionError::Budget));
    assert!(sink.pages.is_empty());
}

#[test]
fn record_expander_handles_empty_values_and_rejects_unimplemented_forms_offline() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["record_selector"]["extractor"] = json!({
        "type":"DpathExtractor",
        "field_path":["items"],
        "record_expander":{
            "type":"RecordExpander",
            "expand_records_from_field":["lines"],
            "on_no_records":"emit_parent"
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let parent = json!({"id":7,"lines":[]});
    let mut http = Http::new(vec![(200, json!({"items":[parent.clone()]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(sink.pages, vec![(0, vec![parent])]);

    source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"]
        .as_object_mut()
        .unwrap()
        .remove("type");
    assert!(compile(&source, &connection).is_ok());

    source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"]["expand_records_from_field"] =
        json!(["lines", "*"]);
    assert_eq!(
        compile(&source, &connection).err().unwrap(),
        ExecutionError::Unsupported
    );
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"]["expand_records_from_field"] =
        json!(["lines"]);
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"]["parent_fields"] =
        json!([]);
    assert_eq!(
        compile(&source, &connection).err().unwrap(),
        ExecutionError::Unsupported
    );
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"]["parent_fields"] =
        json!([{"type":"ParentFieldPath","parent_path":["url"],"record_path":["pull_request_url"]}]);
    assert!(compile(&source, &connection).is_ok());
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"]["parent_fields"] = json!([{"type":"ParentFieldPath","parent_path":["url"],"record_path":["x"],"$parameters":{}}]);
    assert_eq!(
        compile(&source, &connection).err().unwrap(),
        ExecutionError::Unsupported
    );
}

#[test]
fn key_transformations_reject_data_dependent_collisions_before_emitting_records() {
    let cases = [
        (json!({"type":"KeysToLower"}), json!({"ID":1,"id":2})),
        (
            json!({"type":"KeysToSnakeCase"}),
            json!({"firstName":1,"first_name":2}),
        ),
        (
            json!({"type":"KeysReplace","old":"-","new":"_"}),
            json!({"first-name":1,"first_name":2}),
        ),
        (
            json!({"type":"FlattenFields","flatten_lists":false}),
            json!({"nested":{"name":"A"},"nested.name":"B"}),
        ),
    ];

    for (transformation, record) in cases {
        let (mut source, connection) = documents();
        source["streams"][0]
            .as_object_mut()
            .unwrap()
            .remove("schema_loader");
        source["streams"][0]["transformations"] = json!([transformation]);
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[record]}))]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert!(
            result.is_err(),
            "collision was accepted by {transformation}"
        );
        assert!(
            sink.pages.is_empty(),
            "partial record escaped from {transformation}"
        );
    }
}

#[test]
fn a_record_filter_that_is_not_a_boolean_keeps_the_record_unless_it_is_empty_or_null() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] = json!({
        "type":"RecordFilter","condition":"{{ record.get('level') }}"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[
            {"id":1,"level":"create"},
            {"id":2,"level":null},
            {"id":3},
            {"id":4,"level":""},
            {"id":5,"level":0},
            {"id":6,"level":"read"}
        ]}),
    )]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    let kept: Vec<_> = sink.pages.iter().flat_map(|(_, records)| records).collect();
    assert_eq!(
        kept.iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [1, 6]
    );
}

#[test]
fn record_filter_runs_before_transformations_and_unsupported_templates_fail_offline() {
    let (mut source, connection) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_loader");
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] = json!({
        "type":"RecordFilter",
        "condition":"{{ record['keep'] == true }}"
    });
    source["streams"][0]["transformations"] = json!([{
        "type":"AddFields",
        "fields":[{
            "type":"AddedFieldDefinition",
            "path":["copied_id"],
            "value":"{{ record['id'] }}",
            "value_type":"integer"
        }]
    }]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[
            {"id":100,"keep":false},
            {"id":2,"keep":true}
        ]}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 1);
    assert_eq!(
        sink.pages,
        vec![(0, vec![json!({"id":2,"keep":true,"copied_id":2})])]
    );

    source["streams"][0]["retriever"]["record_selector"]["transform_before_filtering"] =
        json!(true);
    source["streams"][0]["retriever"]["record_selector"]["record_filter"]["condition"] =
        "{{ record['copied_id'] == 2 }}".into();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[
            {"id":100,"keep":false},
            {"id":2,"keep":true}
        ]}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 1);
    assert_eq!(
        sink.pages,
        vec![(0, vec![json!({"id":2,"keep":true,"copied_id":2})])]
    );

    source["streams"][0]["retriever"]["record_selector"]["record_filter"]["condition"] =
        "{{ response.items[0].keep }}".into();
    assert!(compile(&source, &connection).is_err());
    source["streams"][0]["retriever"]["record_selector"]["record_filter"]["condition"] =
        "{{ record['keep'] | nosuchfilter }}".into();
    assert!(compile(&source, &connection).is_err());
    source["streams"][0]["retriever"]["record_selector"]["record_filter"]["condition"] =
        "{{ record['keep'] | upper }}".into();
    assert!(compile(&source, &connection).is_ok());
}

#[test]
fn schema_normalization_recurses_before_validation_and_keeps_failed_or_ambiguous_values() {
    let (mut source, connection) = documents();
    source["streams"][0]["schema_loader"]["schema"] = json!({
        "type":"object",
        "definitions":{"amount":{"type":"number"}},
        "properties": {
            "id":{"type":"integer"},
            "nested":{"type":"object","properties":{"active":{"type":"boolean"}}},
            "rows":{"type":"array","items":{"type":"object","properties":{"amount":{"$ref":"#/definitions/amount"}}}},
            "ambiguous":{"type":["integer","string"]}
        }
    });
    source["streams"][0]["retriever"]["record_selector"]["schema_normalization"] = "Default".into();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{
            "id":"42", "nested":{"active":" YES "}, "rows":[{"amount":"2.5"}],
            "ambiguous":"keep"
        }]}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_ok());
    assert_eq!(
        sink.pages[0].1[0],
        json!({
            "id":42, "nested":{"active":true}, "rows":[{"amount":2.5}],
            "ambiguous":"keep"
        })
    );

    source["streams"][0]["retriever"]["record_selector"]["schema_normalization"] = "Nope".into();
    assert!(compile(&source, &connection).is_err());

    let mut values = json!({"failed":"not-an-int", "ambiguous":"leave-as-string"});
    let schema = json!({"type":"object","properties":{
        "failed":{"type":"integer"},
        "ambiguous":{"type":["integer","string"]}
    }});
    super::transform::normalize_record(&mut values, &schema);
    assert_eq!(
        values,
        json!({"failed":"not-an-int", "ambiguous":"leave-as-string"})
    );
}

#[test]
fn schema_normalization_is_disabled_when_omitted_and_filtering_precedes_transformation_by_default()
{
    let (mut source, mut connection) = documents();
    let plan = compile(&source, &connection).unwrap();
    assert_eq!(
        plan.streams[0].schema_normalization,
        super::plan::SchemaNormalization::None
    );
    assert!(!plan.streams[0].transform_before_filtering);
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date", "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01"
    });
    connection["streams"][0]["sync_mode"] = "incremental".into();
    let plan = compile(&source, &connection).unwrap();
    // A server-side incremental stream filters before transforming, as in the
    // pinned CDK; only an explicit `true` reorders.
    assert!(!plan.streams[0].transform_before_filtering);
    source["streams"][0]["retriever"]["record_selector"]["transform_before_filtering"] =
        true.into();
    let plan = compile(&source, &connection).unwrap();
    assert!(plan.streams[0].transform_before_filtering);
    source["streams"][0]["retriever"]["record_selector"]["transform_before_filtering"] =
        false.into();
    let plan = compile(&source, &connection).unwrap();
    assert!(!plan.streams[0].transform_before_filtering);
    source["streams"][0]["retriever"]["record_selector"]["schema_normalization"] = "None".into();
    source["streams"][0]["schema_loader"]["schema"] = json!({
        "type":"object",
        "properties":{"id":{"type":"integer"}}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":"42"}]}))]);
    let (result, _) = run(
        &plan,
        &mut http,
        Mode::Sample { pages: 1 },
        &Limits::default(),
    );
    assert!(
        result.is_ok(),
        "a record the schema rejects is still emitted"
    );
}

#[test]
fn mapping_is_page_atomic_before_the_sink_receives_records() {
    let (mut source, connection) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_loader");
    let mapper = crate::mapping::Mapper::compile(
        &json!({
            "type": "object",
            "required": ["id"],
            "properties": {"id": {"type": "integer"}}
        }),
        "avro",
    )
    .unwrap();
    let plan = compile_with_mapper(&source, &connection, Some(mapper), None).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1},{"id":"secret-canary"}]}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("mapping should reject the page"),
    };
    assert!(
        matches!(error, ExecutionError::Mapping(ref error) if error.code() == "RNL-MAPPING-INCOMPATIBLE" && error.record_index() == 1 && error.path() == "/id")
    );
    assert!(sink.pages.is_empty());
    assert!(!error.to_string().contains("secret-canary"));
}

#[test]
fn json_rpc_posts_a_typed_envelope_and_selects_result_records() {
    let (mut source, mut connection) = documents();
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    requester["http_method"] = json!("POST");
    requester["request_body"] = json!({
        "type": "RequestBodyJsonObject",
        "value": {
            "jsonrpc": "2.0",
            "method": "listItems",
            "params": {"limit": "{{ config['limit'] }}"},
            "id": 7
        }
    });
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] =
        json!(["result", "items"]);
    connection["config"] = json!({"limit": 25});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"jsonrpc":"2.0","result":{"items":[{"id":3}]},"id":7}),
    )]);

    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());

    assert!(result.is_ok());
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":3})])]);
    let request = &http.requests[0];
    assert_eq!(request.method, HttpMethod::Post);
    assert_eq!(request.headers["content-type"], "application/json");
    assert_eq!(
        serde_json::from_slice::<Value>(request.body.as_ref().unwrap()).unwrap(),
        json!({"jsonrpc":"2.0","method":"listItems","params":{"limit":25},"id":7})
    );
    assert_eq!(request.json_rpc_id, Some(json!(7)));
}

#[test]
fn typed_graphql_form_and_plain_text_bodies_match_the_offline_conformance_cases() {
    let cases = [
        (
            json!({"type":"RequestBodyGraphQL","value":{"query":"query Items { items }","variables":{"limit":2}}}),
            b"{\"query\":\"query Items { items }\",\"variables\":{\"limit\":2}}".as_slice(),
            "application/json",
        ),
        (
            json!({"type":"RequestBodyUrlEncodedForm","value":{"grant_type":"client credentials","scope":"read/write"}}),
            b"grant_type=client+credentials&scope=read%2Fwrite".as_slice(),
            "application/x-www-form-urlencoded",
        ),
        (
            json!({"type":"RequestBodyPlainText","value":"hello {{ config['name'] }}"}),
            b"hello world".as_slice(),
            "text/plain; charset=utf-8",
        ),
    ];

    for (body, expected_body, expected_content_type) in cases {
        let (mut source, mut connection) = documents();
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["http_method"] = json!("POST");
        requester["request_body"] = body;
        connection["config"] = json!({"name":"world"});
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[]}))]);

        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());

        assert!(result.is_ok());
        assert_eq!(http.requests.len(), 1);
        assert_eq!(http.requests[0].body.as_deref(), Some(expected_body));
        assert_eq!(
            http.requests[0].headers["content-type"],
            expected_content_type
        );
    }
}

#[test]
fn a_compact_graphql_query_with_closing_braces_is_sent_as_written() {
    for (query, expected) in [
        ("{viewer{login}}", "{viewer{login}}"),
        (
            "query { items(first: {{ config['page'] }}) {id}}",
            "query { items(first: 5) {id}}",
        ),
    ] {
        let (mut source, mut connection) = documents();
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["http_method"] = json!("POST");
        requester["request_body"] = json!({"type":"RequestBodyGraphQL","value":{"query":query}});
        connection["config"] = json!({"page": 5});
        let plan = compile(&source, &connection).unwrap_or_else(|error| {
            panic!("the query {query:?} must compile: {error:?}");
        });
        let mut http = Http::new(vec![(200, json!({"items":[]}))]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        let body: Value = serde_json::from_slice(http.requests[0].body.as_ref().unwrap()).unwrap();
        assert_eq!(body["query"], expected);
    }
}

#[test]
fn typed_request_body_conflicts_fail_before_http_effects() {
    let (mut source, connection) = documents();
    {
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["http_method"] = json!("POST");
        requester["request_body"] = json!({"type":"RequestBodyPlainText","value":"text"});
        requester["request_body_json"] = json!({"value":"json"});
    }
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Configuration)
    );

    source["streams"][0]["retriever"]["requester"]
        .as_object_mut()
        .unwrap()
        .remove("request_body_json");
    source["streams"][0]["retriever"]["requester"]["request_headers"] =
        json!({"Content-Type":"application/json"});
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Configuration)
    );
}

#[test]
fn body_content_type_header_is_case_insensitive_and_not_duplicated() {
    let (mut source, connection) = documents();
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    requester["http_method"] = json!("POST");
    requester["request_body"] = json!({
        "type":"RequestBodyPlainText", "value":"plain body"
    });
    requester["request_headers"] = json!({"Content-Type":"text/plain; charset=utf-8"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_ok());
    assert_eq!(http.requests[0].headers.len(), 1);
    assert_eq!(
        http.requests[0].headers["content-type"],
        "text/plain; charset=utf-8"
    );
}

#[test]
fn form_request_bodies_accept_cursor_tokens_before_url_encoding() {
    let (mut source, connection) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["requester"]["http_method"] = json!("POST");
    retriever["requester"]["request_body"] = json!({
        "type":"RequestBodyUrlEncodedForm",
        "value":{"query":"all"}
    });
    retriever["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response.meta.next }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"body_json","field_name":"after"}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"meta":{"next":"page 2"}})),
        (200, json!({"items":[{"id":2}],"meta":{"next":null}})),
    ]);

    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());

    assert!(result.is_ok());
    assert_eq!(http.requests.len(), 2);
    assert_eq!(
        http.requests[0].body.as_deref(),
        Some(b"query=all".as_slice())
    );
    assert_eq!(
        http.requests[1].body.as_deref(),
        Some(b"after=page+2&query=all".as_slice())
    );
}

#[test]
fn json_rpc_errors_and_mismatched_response_ids_never_emit_records() {
    for response in [
        json!({"jsonrpc":"2.0","error":{"code":-1,"message":"private detail"},"id":7}),
        json!({"jsonrpc":"2.0","result":{"items":[{"id":3}]},"id":8}),
    ] {
        let (mut source, mut connection) = documents();
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["http_method"] = json!("POST");
        requester["request_body_json"] =
            json!({"jsonrpc":"2.0","method":"listItems","params":{},"id":7});
        source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] =
            json!(["result", "items"]);
        connection["config"] = json!({});
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, response)]);

        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());

        assert_eq!(result.err(), Some(ExecutionError::Response));
        assert!(sink.pages.is_empty());
    }
}

#[test]
fn json_rpc_retry_reuses_request_id_and_secret_bodies_fail_preflight() {
    let (mut source, mut connection) = documents();
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    requester["http_method"] = json!("POST");
    requester["request_body"] = json!({
        "type": "RequestBodyJsonObject",
        "value": {"jsonrpc":"2.0","method":"listItems","params":{},"id":"request-7"}
    });
    requester["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}],
        "max_retries":1
    });
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] =
        json!(["result", "items"]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (503, json!({"error":"transient"})),
        (
            200,
            json!({"jsonrpc":"2.0","result":{"items":[]},"id":"request-7"}),
        ),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_ok());
    assert_eq!(http.requests.len(), 2);
    assert_eq!(http.requests[0].body, http.requests[1].body);
    assert_eq!(http.requests[0].json_rpc_id, Some(json!("request-7")));
    assert_eq!(http.requests[1].json_rpc_id, Some(json!("request-7")));

    let body = &mut source["streams"][0]["retriever"]["requester"]["request_body"]["value"];
    body["params"] = json!({"token":"{{ config['private_token'] }}"});
    connection["secrets"] = json!({"private_token":"projects/p/secrets/t/versions/1"});
    // A secret read into the body goes only to a host the manifest fixes (owner decision
    // 2026-10-13); where the host comes from the config, it is refused.
    assert!(compile(&source, &connection).is_ok());
    connection["config"] = json!({"host":"api"});
    source["streams"][0]["retriever"]["requester"]["url_base"] =
        json!("https://{{ config['host'] }}.example.invalid/");
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::UnsafeRequest)
    );
}

#[test]
fn extract_requires_one_full_refresh_stream_before_any_effect() {
    let (source, mut connection) = documents();
    let plan = compile_with_mapper(&source, &connection, None, None).unwrap();
    assert_eq!(plan.validate_single_full_refresh_commit(), Ok(0));

    connection["streams"][0]["sync_mode"] = json!("incremental");
    let incremental = compile_with_mapper(&source, &connection, None, None).unwrap();
    let mut http = Http::new(vec![]);
    let (result, sink) = run(&incremental, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.err(), Some(ExecutionError::FullRefreshRequired));
    assert!(http.requests.is_empty());
    assert!(sink.pages.is_empty());

    let mut multi_source = source;
    multi_source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other"));
    let multi_connection = json!({
        "id":"test",
        "streams":[
            {"name":"items","sync_mode":"full_refresh"},
            {"name":"other","sync_mode":"full_refresh"}
        ]
    });
    let multi = compile_with_mapper(&multi_source, &multi_connection, None, None).unwrap();
    let mut http = Http::new(vec![]);
    let (result, sink) = run(&multi, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(
        result.err(),
        Some(ExecutionError::SingleStreamCommitRequired)
    );
    assert!(http.requests.is_empty());
    assert!(sink.pages.is_empty());
}

#[test]
fn commit_identity_preflight_reads_pointer_before_source_execution() {
    use crate::commit::{
        CasResult, CommitControlPort, CommitError, CommitPointer, StreamView, VersionedObject,
    };

    struct Control(Option<VersionedObject>);
    impl CommitControlPort for Control {
        fn read(
            &mut self,
            _: &str,
            _: Duration,
        ) -> std::result::Result<Option<VersionedObject>, CommitError> {
            Ok(self.0.clone())
        }
        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            _: Duration,
        ) -> std::result::Result<u64, CommitError> {
            panic!("preflight must not write")
        }
        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            _: Duration,
        ) -> std::result::Result<CasResult, CommitError> {
            panic!("preflight must not write")
        }
    }

    let (source, connection) = documents();
    let mapper = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap();
    let identity = mapper.identity();
    let plan = compile_with_mapper(
        &source,
        &connection,
        Some(mapper),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "bucket".into(),
            prefix: "data".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Append,
            schema: json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap();
    let stream_key = serde_json::to_string(&(None::<String>, "items")).unwrap();
    let mut pointer = CommitPointer::empty();
    pointer.streams.insert(
        stream_key,
        StreamView {
            identity: crate::mapping::OutputIdentity {
                schema: "different-schema".into(),
                format: identity.format,
            },
            objects: vec![],
            segments: vec![],
            previous_identities: Vec::new(),
            identity_reset: false,
        },
    );
    let mut control = Control(Some(VersionedObject {
        bytes: serde_json::to_vec(&pointer).unwrap(),
        generation: 4,
    }));
    assert_eq!(
        plan.preflight_single_stream_commit(&mut control, "test", Duration::from_secs(1)),
        Err(CommitError::AppendIdentityMismatch)
    );
}

#[test]
fn source_check_does_not_apply_destination_mapping() {
    let (mut source, connection) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_loader");
    let mapper = crate::mapping::Mapper::compile(
        &json!({
            "type": "object",
            "required": ["destination_id"],
            "properties": {"destination_id": {"type": "integer"}}
        }),
        "avro",
    )
    .unwrap();
    let plan = compile_with_mapper(&source, &connection, Some(mapper), None).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Check, &Limits::default());
    assert_eq!(result.unwrap().report.checked_streams, 1);
    assert!(sink.pages.is_empty());
}

#[test]
fn check_dynamic_stream_uses_bounded_stream_count() {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["check"] = json!({"type":"CheckDynamicStream","stream_count":1});
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Check, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!(report.checked_streams, 1);
    assert_eq!(http.requests.len(), 1);
    assert!(http.requests[0].url.ends_with("/items"));
    assert!(sink.pages.is_empty());
}

#[test]
fn check_dynamic_stream_can_skip_availability_requests() {
    let (mut source, connection) = documents();
    source["check"] = json!({
        "type":"CheckDynamicStream",
        "stream_count":1,
        "use_check_availability":false
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![]);
    let (result, sink) = run(&plan, &mut http, Mode::Check, &Limits::default());
    assert_eq!(result.unwrap().report.checked_streams, 0);
    assert!(http.requests.is_empty());
    assert!(sink.pages.is_empty());
}

#[test]
fn source_check_overrides_apply_only_to_check_and_require_declared_fields() {
    let (mut source, mut connection) = documents();
    source["spec"] = json!({
        "connection_specification": {
            "type":"object",
            "properties":{"host":{"type":"string"}},
            "required":["host"],
            "additionalProperties":false
        }
    });
    source["check"]["config_overrides"] = json!({"host":"check.example.invalid"});
    source["streams"][0]["retriever"]["requester"]["url_base"] =
        "https://{{ config['host'] }}/".into();
    connection["config"] = json!({"host":"sync.example.invalid"});
    let plan = compile(&source, &connection).unwrap();
    let mut check_http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut check_http, Mode::Check, &Limits::default())
        .0
        .unwrap();
    assert!(check_http.requests[0].url.contains("check.example.invalid"));
    let mut read_http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut read_http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert!(read_http.requests[0].url.contains("sync.example.invalid"));

    source["check"]["config_overrides"] = json!({"__airbyte_secret":"blocked"});
    assert!(compile(&source, &connection).is_err());
    source["check"]["config_overrides"] = json!({"undeclared":"blocked"});
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn check_dynamic_stream_empty_slice_succeeds_but_empty_catalog_fails_offline() {
    let (mut source, connection) = documents();
    source["check"] = json!({"type":"CheckDynamicStream","stream_count":0});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![]);
    let (result, _) = run(&plan, &mut http, Mode::Check, &Limits::default());
    assert!(result.is_ok());
    assert!(http.requests.is_empty());
    source["streams"] = json!([]);
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn abm_page_and_offset_sequences_emit_complete_pages() {
    for kind in ["PageIncrement", "OffsetIncrement"] {
        let (mut s, c) = documents();
        s["streams"][0]["retriever"]["paginator"] = paginator(kind);
        let plan = compile(&s, &c).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1},{"id":2}]})),
            (200, json!({"items":[{"id":3}]})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let report = result.unwrap().report;
        assert_eq!((report.requests, report.pages, report.records), (2, 2, 3));
        assert_eq!(sink.pages.len(), 2);
        let first = if kind == "OffsetIncrement" { "0" } else { "1" };
        assert!(http.requests[0].url.contains(&format!("page={first}")));
        assert!(http.requests[1].url.contains("page=2"));
        assert!(http.requests[0].url.contains("limit=2"));
    }
}

#[test]
fn pagination_reset_restarts_from_the_last_datetime_cursor_without_duplicates() {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-25",
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = json!(1);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"RESET_PAGINATION"}]
    });
    source["streams"][0]["retriever"]["pagination_reset"] = json!({
        "type":"PaginationReset",
        "action":"SPLIT_USING_CURSOR"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"date":"2026-09-26"}]})),
        (400, json!({"error":"pagination window rejected"})),
        (
            200,
            json!({"items":[
                {"id":1,"date":"2026-09-26"},
                {"id":2,"date":"2026-09-27"}
            ]}),
        ),
        (200, json!({"items":[]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!((report.requests, report.records), (4, 2));
    let records: Vec<_> = sink
        .pages
        .into_iter()
        .flat_map(|(_, records)| records)
        .collect();
    assert_eq!(
        records,
        vec![
            json!({"id":1,"date":"2026-09-26"}),
            json!({"id":2,"date":"2026-09-27"})
        ]
    );
    assert!(http.requests[0].url.contains("start=2026-09-25"));
    assert!(http.requests[2].url.contains("start=2026-09-26"));
}

#[test]
fn pagination_reset_keeps_a_record_at_the_floor_that_was_not_read_before_the_reset() {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-25",
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = json!(2);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"RESET_PAGINATION"}]
    });
    source["streams"][0]["retriever"]["pagination_reset"] = json!({
        "type":"PaginationReset",
        "action":"SPLIT_USING_CURSOR"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-25"},{"id":2,"date":"2026-09-26"}]}),
        ),
        (400, json!({"error":"pagination window rejected"})),
        // The restart at 2026-09-26 sends id 2 again and id 3, which shares its date
        // but was never read.
        (
            200,
            json!({"items":[{"id":2,"date":"2026-09-26"},{"id":3,"date":"2026-09-26"}]}),
        ),
        (200, json!({"items":[{"id":4,"date":"2026-09-27"}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let ids: Vec<i64> = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|r| r["id"].as_i64().unwrap()))
        .collect();
    assert_eq!(ids, vec![1, 2, 3, 4], "no record is lost or emitted twice");
    assert!(http.requests[2].url.contains("start=2026-09-26"));
}

fn split_reset_source(reset: Value) -> (Value, Value) {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-25",
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = json!(2);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"RESET_PAGINATION"}]
    });
    source["streams"][0]["retriever"]["pagination_reset"] = reset;
    (source, connection)
}

#[test]
fn pagination_reset_drops_only_as_many_identical_records_as_it_emitted() {
    // Report rows with no id can repeat. One copy was read before the reset; the second
    // copy, re-sent beside it, is still emitted.
    let (source, connection) =
        split_reset_source(json!({"type":"PaginationReset","action":"SPLIT_USING_CURSOR"}));
    let plan = compile(&source, &connection).unwrap();
    let row = json!({"value":9,"date":"2026-09-26"});
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"value":1,"date":"2026-09-25"}, row.clone()]}),
        ),
        (400, json!({"error":"pagination window rejected"})),
        (200, json!({"items":[row.clone(), row.clone()]})),
        (200, json!({"items":[]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let values: Vec<i64> = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|r| r["value"].as_i64().unwrap()))
        .collect();
    assert_eq!(values, vec![1, 9, 9]);
}

#[test]
fn a_reset_limit_smaller_than_the_records_at_one_cursor_value_fails_as_the_cdk_does() {
    // The CDK's tracker counts the re-sent records too; a restart that cannot move past
    // the floor raises, and so does Runnel.
    let (source, connection) = split_reset_source(json!({
        "type":"PaginationReset",
        "action":"SPLIT_USING_CURSOR",
        "limits":{"type":"PaginationResetLimits","number_of_records":2}
    }));
    let plan = compile(&source, &connection).unwrap();
    let page = json!({"items":[{"id":1,"date":"2026-09-26"},{"id":2,"date":"2026-09-26"}]});
    let mut http = Http::new(vec![(200, page.clone()), (200, page)]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(
        result.err(),
        Some(ExecutionError::PaginationResetNoProgress)
    );
    assert_eq!(http.requests.len(), 2);
}

#[test]
fn pagination_reset_restarts_from_the_last_cursor_of_an_epoch_millisecond_cursor() {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"sent","datetime_format":"%ms",
        "cursor_datetime_formats":["%ms"],
        "start_datetime":"2026-09-25T00:00:00Z",
        "end_datetime":"{{ now_utc().strftime('%Y-%m-%dT%H:%M:%SZ') }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = json!(1);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler","max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"RESET_PAGINATION"}]
    });
    source["streams"][0]["retriever"]["pagination_reset"] =
        json!({"type":"PaginationReset","action":"SPLIT_USING_CURSOR"});
    let plan = compile(&source, &connection).unwrap();
    let first = 1_790_380_800_000_u64; // 2026-09-26T00:00:00Z
    let second = 1_790_467_200_000_u64; // 2026-09-27T00:00:00Z
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"sent":first}]})),
        (400, json!({"error":"window rejected"})),
        (
            200,
            json!({"items":[{"id":1,"sent":first},{"id":2,"sent":second}]}),
        ),
        (200, json!({"items":[]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let ids: Vec<i64> = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|r| r["id"].as_i64().unwrap()))
        .collect();
    assert_eq!(ids, vec![1, 2]);
    assert!(
        http.requests[2].url.contains(&format!("start={first}")),
        "{}",
        http.requests[2].url
    );
}

#[test]
fn a_min_max_datetime_may_not_use_the_epoch_millisecond_format() {
    // Start and end dates are read as dates or epoch seconds; `%ms` there would be read as
    // seconds and push the window thousands of years out, so it is refused.
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"sent","datetime_format":"%ms",
        "start_datetime":{"type":"MinMaxDatetime","datetime":"1788220800000","datetime_format":"%ms"}
    });
    assert!(compile(&source, &connection).is_err());
    source["streams"][0]["incremental_sync"]["start_datetime"]["datetime_format"] =
        json!("%Y-%m-%dT%H:%M:%SZ");
    source["streams"][0]["incremental_sync"]["start_datetime"]["datetime"] =
        json!("2026-09-01T00:00:00Z");
    assert!(compile(&source, &connection).is_ok());
}

#[test]
fn pagination_reset_without_a_paginator_fails_compilation_and_a_reset_rule_defaults_to_the_cdks_tracker()
 {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["pagination_reset"] = json!({
        "type":"PaginationReset",
        "action":"RESET"
    });
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );

    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"RESET_PAGINATION"}]
    });
    source["streams"][0]["retriever"]
        .as_object_mut()
        .unwrap()
        .remove("pagination_reset");
    // The CDK's default `PaginationTracker` resets to the first page, so a `RESET_PAGINATION` rule
    // needs no `pagination_reset` beside it; without a paginator there is nothing to reset.
    assert!(compile(&source, &connection).is_ok());
    source["streams"][0]["retriever"]
        .as_object_mut()
        .unwrap()
        .remove("paginator");
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );
}

#[test]
fn pagination_reset_limit_splits_datetime_windows_and_plain_reset_is_bounded() {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-25",
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = json!(1);
    source["streams"][0]["retriever"]["pagination_reset"] = json!({
        "type":"PaginationReset",
        "action":"SPLIT_USING_CURSOR",
        "limits":{"type":"PaginationResetLimits","number_of_records":1}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"date":"2026-09-26"}]})),
        (
            200,
            json!({"items":[
                {"id":1,"date":"2026-09-26"},
                {"id":2,"date":"2026-09-27"}
            ]}),
        ),
        (200, json!({"items":[]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 2);
    assert_eq!(http.requests.len(), 3);
    let records: Vec<_> = sink
        .pages
        .into_iter()
        .flat_map(|(_, records)| records)
        .collect();
    assert_eq!(
        records,
        vec![
            json!({"id":1,"date":"2026-09-26"}),
            json!({"id":2,"date":"2026-09-27"})
        ]
    );

    let (mut reset_source, reset_connection) = documents();
    reset_source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    reset_source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"RESET_PAGINATION"}]
    });
    reset_source["streams"][0]["retriever"]["pagination_reset"] = json!({
        "type":"PaginationReset","action":"RESET"
    });
    let reset_plan = compile(&reset_source, &reset_connection).unwrap();
    let mut reset_http = Http::new(vec![
        (400, json!({"error":"restart"})),
        (200, json!({"items":[{"id":1}]})),
    ]);
    let (result, sink) = run(
        &reset_plan,
        &mut reset_http,
        Mode::Extract,
        &Limits::default(),
    );
    assert_eq!(result.unwrap().report.records, 1);
    assert_eq!(reset_http.requests.len(), 2);
    assert_eq!(reset_http.requests[0].url, reset_http.requests[1].url);
    assert_eq!(sink.pages.len(), 1);
}

#[test]
fn request_window_splitting_retries_disjoint_datetime_windows_in_order() {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "end_datetime":"2026-09-04",
        "step":"P4D",
        "cursor_granularity":"P1D",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["retriever"]["request_window_splitting"] = json!({
        "type":"RequestWindowSplitting"
    });
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"SPLIT_REQUEST_WINDOW"}]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (400, json!({"error":"window too large"})),
        (200, json!({"items":[{"id":1,"date":"2026-09-01"}]})),
        (400, json!({"error":"window too large"})),
        (200, json!({"items":[{"id":2,"date":"2026-09-03"}]})),
        (200, json!({"items":[{"id":3,"date":"2026-09-04"}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!((report.requests, report.records), (5, 3));
    assert!(http.requests[0].url.contains("start=2026-09-01"));
    assert!(http.requests[0].url.contains("end=2026-09-04"));
    assert!(http.requests[1].url.contains("start=2026-09-01"));
    assert!(http.requests[1].url.contains("end=2026-09-02"));
    assert!(http.requests[2].url.contains("start=2026-09-03"));
    assert!(http.requests[2].url.contains("end=2026-09-04"));
    assert!(http.requests[3].url.contains("start=2026-09-03"));
    assert!(http.requests[3].url.contains("end=2026-09-03"));
    let records: Vec<_> = sink
        .pages
        .into_iter()
        .flat_map(|(_, records)| records)
        .collect();
    assert_eq!(records.len(), 3);
}

fn splitting_source(start: &str, end: &str, step: &str) -> (Value, Value) {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":start,
        "end_datetime":end,
        "step":step,
        "cursor_granularity":"P1D",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["retriever"]["request_window_splitting"] =
        json!({"type":"RequestWindowSplitting"});
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"SPLIT_REQUEST_WINDOW"}]
    });
    (source, connection)
}

#[test]
fn a_window_of_one_cursor_unit_cannot_be_split_and_fails_without_a_message() {
    let (source, connection) = splitting_source("2026-09-01", "2026-09-01", "P1D");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(400, json!({"error":"rejected"}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(
        result.err(),
        Some(ExecutionError::RequestWindowSplitNoProgress(None))
    );
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn request_budget_bounds_window_splitting() {
    let (source, connection) = splitting_source("2010-01-01", "2013-12-31", "P1500D");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(
        (0..40)
            .map(|_| (400, json!({"error":"rejected"})))
            .collect(),
    );
    let limits = Limits {
        requests: 3,
        ..Limits::default()
    };
    let (result, _) = run(&plan, &mut http, Mode::Extract, &limits);
    assert_eq!(result.err(), Some(ExecutionError::Budget));
    assert!(http.requests.len() <= 3, "{}", http.requests.len());
}

#[test]
fn request_window_splitting_stops_at_depth_ten() {
    // About 1,460 days halve ten times and still have days left, so only the
    // depth bound stops the splitting.
    let (source, connection) = splitting_source("2010-01-01", "2013-12-31", "P1500D");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(
        (0..40)
            .map(|_| (400, json!({"error":"rejected"})))
            .collect(),
    );
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(
        result.err(),
        Some(ExecutionError::RequestWindowSplitNoProgress(None))
    );
    // The first request plus one for each of the ten successive left halves.
    assert_eq!(http.requests.len(), 11);
}

#[test]
fn a_partition_value_can_build_the_request_path_and_now_utc_can_end_a_window() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"locations":["a","b"]});
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter",
        "values":"{{ config['locations'] }}",
        "cursor_field":"location"
    });
    source["streams"][0]["retriever"]["requester"]["path"] =
        json!("/places/{{ stream_partition['location'] }}/items");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert!(
        http.requests[0].url.ends_with("/places/a/items"),
        "{}",
        http.requests[0].url
    );
    assert!(
        http.requests[1].url.ends_with("/places/b/items"),
        "{}",
        http.requests[1].url
    );

    // The `stream_slice` spelling builds the same path.
    source["streams"][0]["retriever"]["requester"]["path"] =
        json!("/places/{{ stream_slice.location }}/items");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]})), (200, json!({"items":[]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert!(http.requests[0].url.ends_with("/places/a/items"));

    // `now_utc().strftime(...)` ends a datetime window at the run's clock.
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%dT%H:%M:%SZ",
        "start_datetime":"2026-09-26T00:00:00Z",
        "end_datetime":"{{ now_utc().strftime('%Y-%m-%dT%H:%M:%SZ') }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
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
    assert!(
        http.requests[0]
            .url
            .contains("end=2026-09-27T00%3A00%3A00Z"),
        "{}",
        http.requests[0].url
    );
}

#[test]
fn a_path_may_read_a_config_key_nobody_set_and_the_cdk_renders_it_empty() {
    // The fixture omits the configured variety, so the query value renders as empty.
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["path"] =
        json!("/seedlings?variety={{config['unknown_variety']}}");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert!(
        http.requests[0].url.ends_with("/seedlings?variety="),
        "{}",
        http.requests[0].url
    );
}

#[test]
fn a_list_of_one_partition_router_is_that_router_and_a_longer_list_is_their_product() {
    let router = |key: &str, field: &str| {
        json!({
            "type":"ListPartitionRouter","values":format!("{{{{ config['{key}'] }}}}"),"cursor_field":field,
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":field}
        })
    };
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"letters":["a","b"],"digits":["x"]});
    source["streams"][0]["retriever"]["partition_router"] = router("letters", "letter");
    let urls = |source: &Value| {
        let plan = compile(source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[]})), (200, json!({"items":[]}))]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        http.requests
            .iter()
            .map(|request| request.url.clone())
            .collect::<Vec<_>>()
    };
    let single = urls(&source);
    source["streams"][0]["retriever"]["partition_router"] = json!([router("letters", "letter")]);
    let listed = urls(&source);
    assert_eq!(single, listed);
    assert!(listed[0].contains("letter=a") && listed[1].contains("letter=b"));

    // A longer list is their cross product (see `a_list_of_partition_routers_is_their_cross_product_in_declaration_order`).
    source["streams"][0]["retriever"]["partition_router"] =
        json!([router("letters", "letter"), router("digits", "digit")]);
    let crossed = urls(&source);
    assert_eq!(crossed.len(), 2);
    assert!(crossed[0].contains("letter=a") && crossed[0].contains("digit=x"));
    assert!(crossed[1].contains("letter=b") && crossed[1].contains("digit=x"));
}

#[test]
fn a_datetime_cursor_reads_and_writes_the_formats_real_manifests_use() {
    for (format, start, record_date, expected_start, expected_resume) in [
        (
            "%Y-%m-%d %H:%M:%S",
            "2026-09-26 08:30:00",
            "2026-09-26 18:15:30",
            "start=2026-09-26+08%3A30%3A00",
            "start=2026-09-26+18%3A15%3A30",
        ),
        (
            "%Y-%m-%dT%H:%M:%S.%fZ",
            "2026-09-26T08:30:00.000000Z",
            "2026-09-26T18:15:30.250000Z",
            "start=2026-09-26T08%3A30%3A00.000000Z",
            "start=2026-09-26T18%3A15%3A30.250000Z",
        ),
    ] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor","cursor_field":"date",
            "datetime_format":format,"cursor_datetime_formats":[format],
            "start_datetime":start,
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
        });
        let plan = compile(&source, &connection).unwrap_or_else(|e| panic!("{format}: {e:?}"));
        let run_once = |states: BTreeMap<usize, Value>, body: Value| {
            let mut http = Http::new(vec![(200, body)]);
            let outcome = plan
                .execute_with_cursor_state(
                    &mut http,
                    &mut Secrets::default(),
                    &mut Time::default(),
                    &mut Sink::default(),
                    &Limits::default(),
                    Mode::Extract,
                    &BTreeMap::new(),
                    states,
                    true,
                    None,
                    None,
                )
                .unwrap_or_else(|e| panic!("{format}: {e:?}"));
            (http.requests[0].url.clone(), outcome)
        };
        let (url, first) = run_once(
            BTreeMap::new(),
            json!({"items":[{"id":1,"date":record_date}]}),
        );
        assert!(url.contains(expected_start), "{format}: {url}");
        assert_eq!(first.next_cursor_states[&0], json!(record_date), "{format}");
        // The stored cursor is read back as the next window's start.
        let (url, _) = run_once(first.next_cursor_states.clone(), json!({"items":[]}));
        assert!(url.contains(expected_resume), "{format}: {url}");
    }
}

#[test]
fn zoned_and_suffixed_cursor_formats_are_read_as_utc_and_written_back() {
    // (format, start, a record's cursor value, the same instant as written back)
    for (format, start, record_date, written_back) in [
        (
            "%Y-%m-%dT%H:%M:%S",
            "2026-09-26T08:30:00",
            "2026-09-26T18:15:30",
            "2026-09-26T18%3A15%3A30",
        ),
        (
            "%Y-%m-%dT%H:%M:%S+0000",
            "2026-09-26T08:30:00+0000",
            "2026-09-26T18:15:30+0000",
            "2026-09-26T18%3A15%3A30%2B0000",
        ),
        (
            "%Y-%m-%dT%H:%M:%S%z",
            "2026-09-26T08:30:00+0000",
            // 20:15:30 at +02:00 is 18:15:30 UTC.
            "2026-09-26T20:15:30+0200",
            "2026-09-26T18%3A15%3A30%2B0000",
        ),
        (
            "%Y-%m-%dT%H:%M:%S.%f%z",
            "2026-09-26T08:30:00.000000+0000",
            "2026-09-26T13:15:30.250000-0500",
            "2026-09-26T18%3A15%3A30.250000%2B0000",
        ),
        (
            // Python's `%z` also reads a trailing `Z` as UTC.
            "%Y-%m-%dT%H:%M:%S%z",
            "2026-09-26T08:30:00+0000",
            "2026-09-26T18:15:30Z",
            "2026-09-26T18%3A15%3A30%2B0000",
        ),
    ] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor","cursor_field":"date",
            "datetime_format":format,"cursor_datetime_formats":[format],
            "start_datetime":start,
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
        });
        let plan = compile(&source, &connection).unwrap_or_else(|e| panic!("{format}: {e:?}"));
        let run_once = |states: BTreeMap<usize, Value>, body: Value| {
            let mut http = Http::new(vec![(200, body)]);
            let outcome = plan
                .execute_with_cursor_state(
                    &mut http,
                    &mut Secrets::default(),
                    &mut Time::default(),
                    &mut Sink::default(),
                    &Limits::default(),
                    Mode::Extract,
                    &BTreeMap::new(),
                    states,
                    true,
                    None,
                    None,
                )
                .unwrap_or_else(|e| panic!("{format}: {e:?}"));
            (http.requests[0].url.clone(), outcome)
        };
        let (_, first) = run_once(
            BTreeMap::new(),
            json!({"items":[{"id":1,"date":record_date}]}),
        );
        assert_eq!(first.next_cursor_states[&0], json!(record_date), "{format}");
        let (url, _) = run_once(first.next_cursor_states.clone(), json!({"items":[]}));
        assert!(
            url.contains(&format!("start={written_back}")),
            "{format}: {url}"
        );
    }
}

#[test]
fn a_record_cursor_may_carry_a_literal_utc_offset_suffix() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    let record_date = "2026-09-26 18:15:30.250000+00:00";
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d %H:%M:%S","%Y-%m-%d %H:%M:%S.%f+00:00"],
        "start_datetime":"2026-09-26",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1,"date":record_date}]}))]);
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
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
    assert_eq!(outcome.next_cursor_states[&0], json!(record_date));
    // The suffix is a reading format only: a request never writes it.
    source["streams"][0]["incremental_sync"]["datetime_format"] =
        json!("%Y-%m-%d %H:%M:%S.%f+00:00");
    assert!(compile(&source, &connection).is_err());
}

/// A stream whose API cannot filter by the cursor: the client keeps the records that fall
/// in the window from the previous cursor (or the start date) to the end date (or now).
fn client_side_source() -> (Value, Value) {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-20","is_client_side_incremental":true
    });
    (source, connection)
}

fn read_with_state(
    plan: &ExecutionPlan,
    http: &mut Http,
    state: Option<Value>,
) -> (Vec<Value>, Option<Value>) {
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            state.into_iter().map(|state| (0, state)).collect(),
            true,
            None,
            None,
        )
        .unwrap();
    (
        sink.pages
            .into_iter()
            .flat_map(|(_, records)| records)
            .collect(),
        outcome.next_cursor_states.get(&0).cloned(),
    )
}

#[test]
fn a_data_feed_drops_records_before_its_cursor_and_stops_paging_at_them() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-03","is_data_feed":true
    });
    source["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination",
            "cursor_value":"{{ response.get('next') }}",
            "stop_condition":"{{ not response.get('next') }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
    });
    let plan = compile(&source, &connection).unwrap();
    // Newest first: the second page ends before the start date, so there is no third request.
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-10"},{"id":2,"date":"2026-09-05"}],"next":"p2"}),
        ),
        (
            200,
            json!({"items":[{"id":3,"date":"2026-09-04"},{"id":4,"date":"2026-09-01"}],"next":"p3"}),
        ),
        (200, json!({"items":[{"id":5,"date":"2026-08-01"}]})),
    ]);
    let (records, _) = read_with_state(&plan, &mut http, None);
    assert_eq!(
        records
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2, 3],
        "records before the cursor are dropped"
    );
    assert_eq!(
        http.requests.len(),
        2,
        "paging stops at a page that ends before the cursor"
    );
    // A committed cursor moves the window: only the first page is newer than it.
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-10"},{"id":2,"date":"2026-09-05"}],"next":"p2"}),
        ),
        (
            200,
            json!({"items":[{"id":3,"date":"2026-09-04"}],"next":"p3"}),
        ),
    ]);
    let (records, _) = read_with_state(&plan, &mut http, Some(json!("2026-09-08")));
    assert_eq!(records.len(), 1);
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn day_first_and_month_first_cursor_formats_read_and_write() {
    for (format, start, inside, outside) in [
        (
            "%d/%m/%Y",
            "20/09/2026",
            ["24/09/2026", "25/09/2026"],
            "19/09/2026",
        ),
        (
            "%m/%d/%Y",
            "09/20/2026",
            ["09/24/2026", "09/25/2026"],
            "09/19/2026",
        ),
        (
            "%m-%d-%Y",
            "09-20-2026",
            ["09-24-2026", "09-25-2026"],
            "09-19-2026",
        ),
        ("%Y%m%d", "20260920", ["20260924", "20260925"], "20260919"),
        (
            "%d/%m/%Y %H:%M",
            "20/09/2026 00:00",
            ["24/09/2026 10:30", "25/09/2026 01:00"],
            "19/09/2026 23:59",
        ),
        (
            "%Y-%m-%d %H:%M",
            "2026-09-20 00:00",
            ["2026-09-24 10:30", "2026-09-25 01:00"],
            "2026-09-19 23:59",
        ),
        ("%Y-%m", "2026-01", ["2026-03", "2026-04"], "2025-12"),
        (
            "%Y%m%d%H",
            "2026092000",
            ["2026092410", "2026092501"],
            "2026091923",
        ),
        (
            "%Y-%m-%dT%H:%M:%S+00:00",
            "2026-09-20T00:00:00+00:00",
            ["2026-09-24T10:30:00+00:00", "2026-09-25T01:00:00+00:00"],
            "2026-09-19T23:59:59+00:00",
        ),
        (
            "%Y-%m-%d %H:%M:%S+00:00",
            "2026-09-20 00:00:00+00:00",
            ["2026-09-24 10:30:00+00:00", "2026-09-25 01:00:00+00:00"],
            "2026-09-19 23:59:59+00:00",
        ),
        (
            "%Y-%m-%dT%H:%M:%S.%f",
            "2026-09-20T00:00:00.000000",
            ["2026-09-24T10:30:00.123456", "2026-09-25T01:00:00.000001"],
            "2026-09-19T23:59:59.999999",
        ),
    ] {
        let (mut source, connection) = client_side_source();
        source["streams"][0]["incremental_sync"]["datetime_format"] = json!(format);
        source["streams"][0]["incremental_sync"]["start_datetime"] =
            json!({"type":"MinMaxDatetime","datetime":start,"datetime_format":format});
        let plan = compile(&source, &connection).unwrap_or_else(|e| panic!("{format}: {e:?}"));
        let mut http = Http::new(vec![(
            200,
            json!({"items":[
                {"id":1,"date":outside},
                {"id":2,"date":inside[0]},
                {"id":3,"date":inside[1]}
            ]}),
        )]);
        let (records, _) = read_with_state(&plan, &mut http, None);
        assert_eq!(
            records
                .iter()
                .map(|r| r["id"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            [2, 3],
            "{format}"
        );
    }
}
#[test]
fn client_side_incremental_keeps_only_records_inside_the_window() {
    let (source, connection) = client_side_source();
    let plan = compile(&source, &connection).unwrap();
    let page = json!({"items":[
        {"id":1,"date":"2026-09-24"},
        {"id":2,"date":"2026-09-25"},
        {"id":3,"date":"2026-09-26"},
        {"id":4,"date":"2026-09-28"}
    ]});
    // With a committed cursor the window starts there, inclusive; the clock is the end.
    let mut http = Http::new(vec![(200, page.clone())]);
    let (records, state) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    let ids: Vec<_> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![2, 3]);
    assert_eq!(
        http.requests.len(),
        1,
        "one request: no step, no window requests"
    );
    assert!(
        !http.requests[0].url.contains("2026-09"),
        "{}",
        http.requests[0].url
    );
    assert_eq!(state, Some(json!("2026-09-26")));
    // Without one, the start date is the lower bound.
    let mut http = Http::new(vec![(200, page)]);
    let (records, _) = read_with_state(&plan, &mut http, None);
    let ids: Vec<_> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![1, 2, 3]);
    // The filter keeps a record it cannot place in the window, as the CDK does, and the
    // record is synced without moving the cursor.
    let mut http = Http::new(vec![(200, json!({"items":[{"id":5}]}))]);
    let mut sink = Sink::default();
    let outcome = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    outcome.unwrap();
    assert_eq!(
        sink.pages
            .iter()
            .flat_map(|(_, records)| records.iter().map(|record| record["id"].as_i64().unwrap()))
            .collect::<Vec<_>>(),
        [5]
    );
}

#[test]
fn a_start_date_is_held_between_its_minimum_and_maximum() {
    // The CDK raises a date below `min_datetime` to it and lowers one above `max_datetime`.
    for (datetime, min, max, expected) in [
        (
            "2026-01-01",
            Some("2026-03-01"),
            None,
            "2026-03-01T00:00:00Z",
        ),
        (
            "2026-05-01",
            Some("2026-03-01"),
            None,
            "2026-05-01T00:00:00Z",
        ),
        (
            "2026-09-01",
            None,
            Some("2026-06-01"),
            "2026-06-01T00:00:00Z",
        ),
        (
            "2026-01-01",
            Some("2026-03-01"),
            Some("2026-02-01"),
            "2026-02-01T00:00:00Z",
        ),
    ] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        let mut start = json!({"type":"MinMaxDatetime","datetime":datetime,"datetime_format":"%Y-%m-%d","min_datetime_format":"%Y-%m-%d"});
        if let Some(min) = min {
            start["min_datetime"] = json!(min);
        }
        if let Some(max) = max {
            start["max_datetime"] = json!(max);
        }
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor","cursor_field":"updated","datetime_format":"%Y-%m-%dT%H:%M:%SZ",
            "start_datetime":start,
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since"}
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[]}))]);
        plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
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
        assert!(
            http.requests[0].url.contains(&format!("since={expected}"))
                || http.requests[0]
                    .url
                    .contains(&format!("since={}", expected.replace(':', "%3A"))),
            "{} {}",
            expected,
            http.requests[0].url
        );
    }
}

#[test]
fn an_epoch_millisecond_cursor_reads_writes_and_filters_in_milliseconds() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"sent","datetime_format":"%ms",
        "cursor_datetime_formats":["%ms"],
        "start_datetime":{"type":"MinMaxDatetime","datetime":"2026-09-01T00:00:00Z","datetime_format":"%Y-%m-%dT%H:%M:%SZ"},
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"sent"}
    });
    let plan = compile(&source, &connection).unwrap();
    // 2026-09-01T00:00:00Z is 1788220800000 ms; a record's value is read in milliseconds.
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"sent":1788307200000_u64},{"id":2,"sent":"1788393600123"}]}),
    )]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert!(
        http.requests[0].url.contains("sent=1788220800000"),
        "{}",
        http.requests[0].url
    );
    assert_eq!(sink.pages[0].1.len(), 2);
    // The next cursor is the greatest value, as it was written by the source.
    assert_eq!(outcome.next_cursor_states[&0], json!("1788393600123"));
    // It resumes from there, in milliseconds.
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":3,"sent":1788480000000_u64}]}),
    )]);
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::from([(0, json!("1788393600123"))]),
        true,
        None,
        None,
    )
    .unwrap();
    assert!(
        http.requests[0].url.contains("sent=1788393600123"),
        "{}",
        http.requests[0].url
    );
    // `%ms` is the CDK's own format for epoch milliseconds, and `format_datetime` writes it too.
    assert!(
        crate::expression::Template::parse("{{ format_datetime('2010-01-01T00:00:00Z', '%ms') }}")
            .is_ok()
    );
}

#[test]
fn the_cursor_format_is_always_a_format_the_cursor_reads() {
    // The CDK appends `datetime_format` to `cursor_datetime_formats`: a state it wrote itself
    // reads back even when the records come in another format.
    let (mut source, connection) = client_side_source();
    source["streams"][0]["incremental_sync"]["datetime_format"] = json!("%Y-%m-%dT%H:%M:%SZ");
    source["streams"][0]["incremental_sync"]["cursor_datetime_formats"] = json!(["%Y-%m-%d"]);
    let plan = compile(&source, &connection).unwrap();
    let page = json!({"items":[
        {"id":1,"date":"2026-09-24"},
        {"id":2,"date":"2026-09-26"},
        {"id":3,"date":"2026-09-26T05:00:00Z"}
    ]});
    let mut http = Http::new(vec![(200, page)]);
    let (records, _) = read_with_state(&plan, &mut http, Some(json!("2026-09-25T00:00:00Z")));
    assert_eq!(
        records
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
}

#[test]
fn an_epoch_cursor_reads_a_float_the_way_python_truncates_it() {
    let (mut source, connection) = client_side_source();
    source["streams"][0]["incremental_sync"]["datetime_format"] = json!("%s");
    source["streams"][0]["incremental_sync"]["start_datetime"] = json!("1700000000");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"date":1700000000.5},{"id":2,"date":1699999999.9}]}),
    )]);
    let (records, _) = read_with_state(&plan, &mut http, Some(json!(1700000000)));
    // 1700000000.5 truncates to the committed second (kept); 1699999999.9 to the one before.
    assert_eq!(
        records
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        vec![1]
    );
}

#[test]
fn client_side_incremental_filters_after_the_transformations_by_default() {
    let (mut source, connection) = client_side_source();
    source["streams"][0]["transformations"] = json!([{
        "type":"AddFields",
        "fields":[{"type":"AddedFieldDefinition","path":["date"],"value":"{{ record['raw'] }}"}]
    }]);
    let page = json!({"items":[{"id":1,"raw":"2026-09-21"},{"id":2,"raw":"2026-09-26"}]});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, page.clone())]);
    let (records, _) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    assert_eq!(
        records
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        vec![2]
    );
    // Asked to filter first, the cursor field does not exist yet: the record is kept.
    source["streams"][0]["retriever"]["record_selector"]["transform_before_filtering"] =
        json!(false);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, page)]);
    let (records, _) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    assert_eq!(records.len(), 2);
}

#[test]
fn client_side_incremental_refuses_what_it_cannot_do_faithfully() {
    let (mut source, connection) = client_side_source();
    // A step with no request option would request the same data once per window and filter against
    // one window: one window is fine (app-store-connect's `P100Y`), several are refused.
    source["streams"][0]["incremental_sync"]["step"] = json!("P1D");
    source["streams"][0]["incremental_sync"]["cursor_granularity"] = json!("P1D");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]})); 64]);
    let mut sink = Sink::default();
    let refused = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::from([(0, json!("2026-09-20"))]),
        true,
        None,
        None,
    );
    assert_eq!(refused.err(), Some(ExecutionError::Unsupported));
    source["streams"][0]["incremental_sync"]["step"] = json!("P100Y");
    source["streams"][0]["incremental_sync"]["cursor_granularity"] = json!("P1D");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    read_with_state(&plan, &mut http, Some(json!("2026-09-20")));
    let (mut source, connection) = client_side_source();
    source["streams"][0]["incremental_sync"]["is_client_side_incremental"] = json!("yes");
    assert!(compile(&source, &connection).is_err());
    // False is the default.
    let (mut source, connection) = client_side_source();
    source["streams"][0]["incremental_sync"]["is_client_side_incremental"] = json!(false);
    assert!(compile(&source, &connection).is_ok());
}

#[test]
fn an_added_field_can_hold_the_run_clock() {
    let (mut source, connection) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_loader");
    source["streams"][0]["transformations"] = json!([{
        "type":"AddFields",
        "fields":[
            {"type":"AddedFieldDefinition","path":["stamp"],"value":"{{ now_utc() }}"},
            {"type":"AddedFieldDefinition","path":["day"],"value":"{{ now_utc().strftime('%Y-%m-%d') }}"}
        ]
    }]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let records = &sink.pages[0].1;
    assert_eq!(records.len(), 2);
    for record in records {
        // As the CDK writes a datetime: `str(datetime)` of the run clock.
        let stamp = record["stamp"].as_str().unwrap();
        assert_eq!(&stamp[10..11], " ", "{stamp}");
        assert_eq!(
            chrono::DateTime::parse_from_rfc3339(stamp).unwrap(),
            Time::default().now()
        );
        assert_eq!(record["day"].as_str().map(str::len), Some(10));
    }
    assert_eq!(
        records[0]["stamp"], records[1]["stamp"],
        "one clock per run"
    );
}

#[test]
fn a_rate_limited_response_is_retried_and_the_retry_budget_bounds_it() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":2,
        "response_filters":[{
            "type":"HttpResponseFilter","http_codes":[429],"action":"RATE_LIMITED"
        }]
    });
    let plan = compile(&source, &connection).unwrap();
    // One 429, then the data: the request is sent again and its records arrive.
    let mut http = Http::new(vec![
        (429, json!({"error":"slow down"})),
        (200, json!({"items":[{"id":1}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        http.requests.len(),
        2,
        "the rate-limited request is retried"
    );
    assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);

    // A source that keeps answering 429 does not retry forever: the rule's two
    // retries (three requests in all) end the run, with no records emitted.
    let mut http = Http::new(
        (0..10)
            .map(|_| (429, json!({"error":"slow down"})))
            .collect(),
    );
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_err());
    assert_eq!(http.requests.len(), 3, "bounded by max_retries");
    assert!(sink.pages.is_empty());
}

#[test]
fn ignore_is_refused_where_dropping_a_response_would_lose_columns() {
    let (mut source, connection) = documents();
    let ignore_404 = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"}]
    });
    source["streams"][0]["retriever"]["requester"]["error_handler"] = ignore_404.clone();
    assert!(
        compile(&source, &connection).is_ok(),
        "plain IGNORE compiles"
    );

    // With the properties split into chunks, ignoring one chunk's response would
    // leave records without that chunk's columns.
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields":{
            "type":"QueryProperties",
            "property_list":["first","second"],
            "always_include_properties":["id"],
            "property_chunking":{
                "type":"PropertyChunking",
                "property_limit_type":"property_count",
                "property_limit":1,
                "record_merge_strategy":{"type":"GroupByKeyMergeStrategy","key":"id"}
            }
        }
    });
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );
}

#[test]
fn a_record_filter_tests_membership_in_a_parameter_list() {
    let (mut source, connection) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_loader");
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] = json!({
        "type":"RecordFilter",
        "condition":"{{ record['kind'] in ['a', 'c'] and record['kind'] in parameters.kinds }}",
        "$parameters":{"kinds":["a","b"]}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"kind":"a"},{"id":2,"kind":"c"},{"id":3,"kind":"b"}]}),
    )]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let ids: Vec<i64> = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|r| r["id"].as_i64().unwrap()))
        .collect();
    assert_eq!(ids, vec![1]);
}

#[test]
fn a_response_filter_message_is_inert_for_every_action() {
    for action in ["FAIL", "RETRY", "RATE_LIMITED"] {
        let (mut source, connection) = documents();
        source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
            "type":"DefaultErrorHandler",
            "max_retries":1,
            "response_filters":[{
                "type":"HttpResponseFilter","http_codes":[429],"action":action,
                "error_message":"Rate limits has been hit"
            }]
        });
        compile(&source, &connection).unwrap_or_else(|e| panic!("{action}: {e:?}"));
        // A template is plain text here: it is never rendered, matched or emitted.
        let set = |source: &mut Value, key: &str, value: Value| {
            source["streams"][0]["retriever"]["requester"]["error_handler"]["response_filters"]
                [0][key] = value;
        };
        set(
            &mut source,
            "error_message",
            json!("{{ response.get('error', 'x') }}\nsecond line"),
        );
        set(&mut source, "failure_type", json!("config_error"));
        compile(&source, &connection).unwrap_or_else(|e| panic!("{action}: {e:?}"));
        for rejected in [json!("x".repeat(4097)), json!("bell\u{7}"), json!(1)] {
            set(&mut source, "error_message", rejected);
            assert!(compile(&source, &connection).is_err(), "{action}");
        }
        set(&mut source, "error_message", json!("ok"));
        set(&mut source, "failure_type", json!("other_error"));
        assert!(compile(&source, &connection).is_err(), "{action}");
    }
}

fn predicate_source(filters: Value) -> (Value, Value) {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler","max_retries":0,"response_filters":filters
    });
    (source, connection)
}

#[test]
fn a_response_filter_may_match_by_a_predicate_over_the_body_and_headers() {
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","predicate":"{{ 'message' in response }}","action":"IGNORE"},
        {"type":"HttpResponseFilter","http_codes":[404],
            "predicate":"{{ 'gone' in response.detail }}","action":"IGNORE"}
    ]));
    let plan = compile(&source, &connection).unwrap();
    for (status, body, ignored) in [
        // The predicate alone matches, whatever the status.
        (400, json!({"message":"x"}), true),
        (500, json!({"message":"x"}), true),
        // The status alone matches the second filter; so does its predicate.
        (404, json!({"other":1}), true),
        (410, json!({"detail":"it is gone"}), true),
        // Neither matches: the response fails the run.
        (400, json!({"other":1}), false),
        (410, json!({"detail":"here"}), false),
        // A body that is not an object reads as `{}` for the predicate.
        (400, json!("plain text"), false),
        (400, json!(null), false),
    ] {
        let mut http = Http::new(vec![(status, body.clone())]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.is_ok(), ignored, "{status} {body}");
        assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
    }
    // A header is readable too.
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","predicate":"{{ headers['x-reason'] == 'quota' }}","action":"IGNORE"}
    ]));
    compile(&source, &connection).unwrap();
}

#[test]
fn an_ignore_rule_never_drops_a_successful_response() {
    // The CDK parses a response whose status is 2xx whatever the filter says: IGNORE only
    // applies to a failure, so a predicate cannot make a good page disappear.
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","predicate":"{{ response['note'] == 'partial' }}","action":"IGNORE"}
    ]));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}],"note":"partial"}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);
    // The same predicate on a failure still ignores it.
    let mut http = Http::new(vec![(500, json!({"note":"partial"}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
}

#[test]
fn a_predicate_reads_a_false_looking_string_as_false_like_the_cdk() {
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","predicate":"{{ response['flag'] }}","action":"IGNORE"}
    ]));
    let plan = compile(&source, &connection).unwrap();
    for (flag, ignored) in [
        (json!("false"), false),
        (json!("False"), false),
        (json!("0"), false),
        (json!("None"), false),
        (json!("[]"), false),
        (json!(""), false),
        (json!(false), false),
        (json!(null), false),
        (json!("yes"), true),
        (json!(true), true),
        (json!(1), true),
    ] {
        let mut http = Http::new(vec![(400, json!({"flag":flag.clone()}))]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.is_ok(), ignored, "{flag}");
    }
}

#[test]
fn an_unknown_action_is_refused_even_on_a_filter_with_no_condition() {
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","action":"EXPLODE"}
    ]));
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn an_empty_partition_router_list_is_no_router() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!([]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn an_incremental_child_reads_a_repeated_list_value_once() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01"
    });
    source["streams"][0]["retriever"]["partition_router"] =
        list_router("folder", json!(["x", "y", "x"]));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"date":"2026-09-02"}]})),
        (200, json!({"items":[{"id":2,"date":"2026-09-02"}]})),
    ]);
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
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
    assert_eq!(http.requests.len(), 2);
}

#[test]
fn a_response_filter_with_no_condition_never_matches_and_a_bad_predicate_is_refused() {
    // The CDK builds such a filter and it matches nothing.
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","action":"IGNORE","error_message":"{{ response.code == 2401 }}"}
    ]));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(400, json!({"code":2401}))]);
    assert!(
        run(&plan, &mut http, Mode::Extract, &Limits::default())
            .0
            .is_err()
    );
    // A predicate may read only the response and its headers, and must be a template.
    for predicate in [
        json!("{{ config['x'] }}"),
        json!("{{ stream_partition['x'] }}"),
        json!("{{ response.a }} and {{ response.b }}"),
        json!("{{ now_utc() }}"),
        json!(1),
        json!("x".repeat(1100)),
    ] {
        let (source, connection) = predicate_source(json!([
            {"type":"HttpResponseFilter","predicate":predicate,"action":"IGNORE"}
        ]));
        assert!(compile(&source, &connection).is_err(), "{predicate}");
    }
}

#[test]
fn an_ignored_response_yields_no_records_and_the_next_window_still_runs() {
    let (mut source, connection) = splitting_source("2026-09-01", "2026-09-04", "P2D");
    source["streams"][0]["retriever"]
        .as_object_mut()
        .unwrap()
        .remove("request_window_splitting");
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{
            "type":"HttpResponseFilter",
            "http_codes":[404],
            "action":"IGNORE",
            "error_message":"No data for the window."
        }]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (404, json!({"error":"no data"})),
        (200, json!({"items":[{"id":7,"date":"2026-09-03"}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        http.requests.len(),
        2,
        "the window after the ignored one runs"
    );
    let ids: Vec<i64> = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|r| r["id"].as_i64().unwrap()))
        .collect();
    assert_eq!(ids, vec![7]);

    // Only the filtered status is ignored; any other failure still fails the run.
    let mut http = Http::new(vec![(500, json!({"error":"down"}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_err());
}

#[test]
fn request_window_splitting_rejects_unsupported_cursors_and_orphan_actions() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"SPLIT_REQUEST_WINDOW"}]
    });
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );

    source["streams"][0]["retriever"]["requester"]
        .as_object_mut()
        .unwrap()
        .remove("error_handler");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"IncrementingCountCursor",
        "cursor_field":"id"
    });
    source["streams"][0]["retriever"]["request_window_splitting"] = json!({
        "type":"RequestWindowSplitting"
    });
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );
}

#[test]
fn request_window_splitting_stops_at_minimum_window_with_declared_message() {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "end_datetime":"2026-09-04",
        "step":"P4D",
        "cursor_granularity":"P1D",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["retriever"]["request_window_splitting"] = json!({
        "type":"RequestWindowSplitting",
        "min_split_window":"P2D",
        "failure_message":"API rejected the minimum window"
    });
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"SPLIT_REQUEST_WINDOW"}]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (400, json!({"error":"window too large"})),
        (400, json!({"error":"minimum window rejected"})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(
        result.err(),
        Some(ExecutionError::RequestWindowSplitNoProgress(Some(
            "API rejected the minimum window".to_owned(),
        )))
    );
    assert_eq!(http.requests.len(), 2);
}

#[test]
fn api_key_request_parameter_is_injected_into_the_url() {
    let (mut s, mut c) = documents();
    c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    s["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"ApiKeyAuthenticator",
        "api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"api_key"}
    });
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert!(http.requests[0].url.contains("api_key=SECRET-canary"));
    assert!(http.requests[0].headers.is_empty());
}

#[test]
fn an_api_key_token_may_hold_literal_text_around_the_secret() {
    for (token, header) in [
        (
            "Token token={{ config.api_key }}",
            "Token token=SECRET-canary",
        ),
        ("token {{ config['api_key'] }}", "token SECRET-canary"),
        ("{{ config[\"api_key\"] }};v1", "SECRET-canary;v1"),
    ] {
        let (mut s, mut c) = documents();
        c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
        s["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
            "type":"ApiKeyAuthenticator","api_token":token,"header":"Authorization"
        });
        let plan = compile(&s, &c).unwrap_or_else(|e| panic!("{token}: {e:?}"));
        let mut http = Http::new(vec![(200, json!({"items":[]}))]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        assert_eq!(
            http.requests[0]
                .headers
                .get("authorization")
                .map(String::as_str),
            Some(header),
            "{token}"
        );
    }
    // Anything but literal text and plain secret reads is refused (a filter, a statement, a read
    // of a key that is no secret), so the credential only ever reaches the credential header.
    for token in [
        "{{ config['api_key'] | upper }}",
        "x{{ config['api_key'] }}{% if true %}y{% endif %}",
        "Token {{ config['not_a_secret'] }}",
    ] {
        let (mut s, mut c) = documents();
        c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
        s["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
            "type":"ApiKeyAuthenticator","api_token":token,"header":"Authorization"
        });
        assert!(compile(&s, &c).is_err(), "{token}");
    }
}

#[test]
fn request_options_may_inject_into_the_json_body() {
    let body_of = |http: &Http, index: usize| -> Value {
        serde_json::from_slice(http.requests[index].body.as_ref().unwrap()).unwrap()
    };
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["requester"]["http_method"] = json!("POST");
    s["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({"q":"x"});
    s["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":2,"start_from_page":1,"inject_on_first_request":true},
        "page_size_option":{"type":"RequestOption","inject_into":"body_json","field_name":"limit"},
        "page_token_option":{"type":"RequestOption","inject_into":"body_json","field_path":["page","number"]}
    });
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[{"id":3}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    // The page size is a number, the page a number at its path, and the configured body stays.
    assert_eq!(
        body_of(&http, 0),
        json!({"q":"x","limit":2,"page":{"number":1}})
    );
    assert_eq!(
        body_of(&http, 1),
        json!({"q":"x","limit":2,"page":{"number":2}})
    );

    // A field the body already has, a body that is not JSON, and a header are refused.
    let (mut clash, c) = documents();
    clash["streams"][0]["retriever"]["requester"]["http_method"] = json!("POST");
    clash["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({"limit":1});
    clash["streams"][0]["retriever"]["paginator"] =
        s["streams"][0]["retriever"]["paginator"].clone();
    assert!(compile(&clash, &c).is_err());
    let (mut bad, c) = documents();
    bad["streams"][0]["retriever"]["paginator"] = s["streams"][0]["retriever"]["paginator"].clone();
    bad["streams"][0]["retriever"]["paginator"]["page_size_option"]["field_path"] = json!([]);
    assert!(compile(&bad, &c).is_err());
}
#[test]
fn request_options_may_inject_into_a_form_body() {
    let (mut s, c) = documents();
    // As the CDK sends it, even for a GET (gutendex, k6-cloud, secoda): a form-encoded body.
    s["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":2,"start_from_page":1,"inject_on_first_request":true},
        "page_size_option":{"type":"RequestOption","inject_into":"body_data","field_name":"page_size"},
        "page_token_option":{"type":"RequestOption","inject_into":"body_data","field_name":"page"}
    });
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[{"id":3}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let form = |index: usize| {
        String::from_utf8(http.requests[index].body.clone().unwrap().to_vec()).unwrap()
    };
    // Fields are written in key order, which a form does not care about.
    assert_eq!(form(0), "page=1&page_size=2");
    assert_eq!(form(1), "page=2&page_size=2");
    assert_eq!(
        http.requests[0]
            .headers
            .get("content-type")
            .map(String::as_str),
        Some("application/x-www-form-urlencoded")
    );

    // A form field never mixes with a JSON body or a JSON field.
    let (mut json_body, c) = documents();
    json_body["streams"][0]["retriever"]["requester"]["http_method"] = json!("POST");
    json_body["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({"q":"x"});
    json_body["streams"][0]["retriever"]["paginator"] =
        s["streams"][0]["retriever"]["paginator"].clone();
    let refused = |source: &Value, connection: &Value| match compile(source, connection) {
        Err(_) => true,
        Ok(plan) => {
            let mut http = Http::new(vec![(200, json!({"items":[]}))]);
            run(&plan, &mut http, Mode::Extract, &Limits::default())
                .0
                .is_err()
        }
    };
    assert!(refused(&json_body, &c));
    let (mut mixed, c) = documents();
    mixed["streams"][0]["retriever"]["paginator"] =
        s["streams"][0]["retriever"]["paginator"].clone();
    mixed["streams"][0]["retriever"]["paginator"]["page_token_option"]["inject_into"] =
        json!("body_json");
    assert!(refused(&mixed, &c));

    // A form field takes one name, not a path.
    let (mut path, c) = documents();
    path["streams"][0]["retriever"]["paginator"] =
        s["streams"][0]["retriever"]["paginator"].clone();
    path["streams"][0]["retriever"]["paginator"]["page_size_option"]["field_path"] = json!(["a"]);
    assert!(compile(&path, &c).is_err());
}
#[test]
fn a_page_size_pasted_into_a_request_option_is_ignored_as_the_cdk_ignores_it() {
    let sized = |stray: Value| {
        let (mut s, c) = documents();
        s["streams"][0]["retriever"]["paginator"] = json!({
            "type":"DefaultPaginator",
            "pagination_strategy":{"type":"PageIncrement","page_size":2},
            "page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"count","page_size":stray},
            "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
        });
        compile(&s, &c).is_ok()
    };
    assert!(sized(json!(1)));
    // Only a plain number: a template or text could carry a value the CDK would evaluate.
    assert!(!sized(json!("{{ config['x'] }}")));
    assert!(!sized(json!("1")));
}
#[test]
fn an_initial_token_written_in_a_cursor_strategy_is_ignored_as_the_cdk_ignores_it() {
    let with = |token: Value| {
        let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
        s["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["initial_token"] = token;
        compile(&s, &c).is_ok()
    };
    assert!(with(json!("0")));
    assert!(with(json!(0)));
    assert!(!with(json!("{{ config['x'] }}")));
    assert!(!with(json!({"a": 1})));
}
#[test]
fn an_increment_paginator_may_name_no_page_token_option() {
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":2},
        "page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"limit"}
    });
    let plan = compile(&s, &c).unwrap();
    // A short page is the last one: one request, with the size and no page count.
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 1);
    assert!(http.requests[0].url.contains("limit=2"));
    assert!(!http.requests[0].url.contains("page"));
    // A full page would ask for a second one that is the same request: the run fails instead.
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_err());
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn a_record_filter_may_read_the_interval_start_through_stream_slice() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"updated","cursor_granularity":"P1D",
        "cursor_datetime_formats":["%Y-%m-%d"],"datetime_format":"%Y-%m-%d","step":"P30D",
        "start_datetime":{"type":"MinMaxDatetime","datetime":"2026-09-01","datetime_format":"%Y-%m-%d"},
        "end_datetime":{"type":"MinMaxDatetime","datetime":"2026-09-10","datetime_format":"%Y-%m-%d"}
    });
    // close-com: `stream_slice['start_time']`, the bracket form of `stream_slice.start_time`.
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] = json!({
        "type":"RecordFilter",
        "condition":"{{ record['updated'] >= stream_slice['start_time'] }}"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"updated":"2026-08-30"},{"id":2,"updated":"2026-09-02"}]}),
    )]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(outcome.report.records, 1);
    assert_eq!(
        sink.pages,
        vec![(0, vec![json!({"id":2,"updated":"2026-09-02"})])]
    );
}

#[test]
fn a_transformation_may_add_the_interval_start_of_its_slice() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"updated","cursor_granularity":"P1D",
        "cursor_datetime_formats":["%Y-%m-%d"],"datetime_format":"%Y-%m-%d","step":"P30D",
        "start_datetime":{"type":"MinMaxDatetime","datetime":"2026-09-01","datetime_format":"%Y-%m-%d"},
        "end_datetime":{"type":"MinMaxDatetime","datetime":"2026-09-10","datetime_format":"%Y-%m-%d"}
    });
    // acuity-scheduling: `insert_date` is the start of the slice the record came from.
    source["streams"][0]["transformations"] = json!([{
        "type":"AddFields",
        "fields":[{"type":"AddedFieldDefinition","path":["insert_date"],"value":"{{ stream_slice.start_time }}"}]
    }]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"updated":"2026-09-02"}]}),
    )]);
    let mut sink = Sink::default();
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        sink.pages,
        vec![(
            0,
            vec![json!({"id":1,"updated":"2026-09-02","insert_date":"2026-09-01"})]
        )]
    );
}

#[test]
fn a_cursor_may_name_its_slice_bounds_by_their_default_or_leave_them_empty() {
    let compiled = |start: Value, end: Value| {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor","cursor_field":"updated","cursor_granularity":"P1D",
            "cursor_datetime_formats":["%Y-%m-%d"],"datetime_format":"%Y-%m-%d","step":"P1D",
            "start_datetime":"2026-09-01","end_datetime":"2026-09-03",
            "partition_field_start":start,"partition_field_end":end
        });
        compile(&source, &connection).is_ok()
    };
    // claude, dust and mntn write an empty text: the CDK reads `"" or "start_time"`.
    assert!(compiled(json!(""), json!("")));
    assert!(compiled(json!("start_time"), json!("end_time")));
    // Another name would rename what a template reads: refused, not guessed.
    assert!(!compiled(json!("from"), json!("")));
    assert!(!compiled(json!(""), json!("to")));
    assert!(!compiled(json!(1), json!("")));
}

#[test]
fn a_header_or_request_parameters_pasted_into_an_authenticator_are_ignored_as_the_cdk_ignores_them()
{
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    connection["config"] = json!({"workspace_id":"w1"});
    let build = |source: &mut Value, authenticator: Value| {
        source["streams"][0]["retriever"]["requester"]["authenticator"] = authenticator;
        compile(source, &connection)
    };
    // twitter: `header: apikey` beside a bearer token; the request still carries `Authorization`.
    let plan = build(
        &mut source,
        json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}","header":"apikey"}),
    )
    .unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        http.requests[0].headers["authorization"],
        "Bearer SECRET-canary"
    );
    assert!(!http.requests[0].headers.contains_key("apikey"));
    // lemlist: the requester's `request_parameters` pasted into an API-key authenticator.
    assert!(
        build(
            &mut source,
            json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}",
                "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"access_token"},
                "request_parameters":{"limit":100}}),
        )
        .is_ok()
    );
    // clockify: a stream's `path` pasted into the authenticator may read the config; nothing
    // evaluates it, so it sends nothing and names no value.
    let pasted_path = |path: &str| {
        json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}",
            "inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X-Api-Key"},"path":path})
    };
    let plan = build(
        &mut source,
        pasted_path("workspaces/{{ config['workspace_id'] }}/users"),
    )
    .unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(http.requests.len(), 1);
    assert_eq!(http.requests[0].headers["x-api-key"], "SECRET-canary");
    assert!(!http.requests[0].url.contains("workspaces"));
    // A key named like a credential or the clock is not accepted.
    assert!(
        build(
            &mut source,
            pasted_path("workspaces/{{ config['api_key'] }}/users")
        )
        .is_err()
    );
    // A stray path nothing evaluates may name the slice (opsgenie writes one on a stream).
    assert!(build(&mut source, pasted_path("{{ stream_partition.x }}")).is_ok());
    // Only plain literals: a template could name a credential, a header with braces is not a name.
    assert!(
        build(
            &mut source,
            json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}","header":"{{ config['api_key'] }}"}),
        )
        .is_err()
    );
    assert!(
        build(
            &mut source,
            json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}",
                "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"access_token"},
                "request_parameters":{"limit":"{{ config['api_key'] }}"}}),
        )
        .is_err()
    );
}

#[test]
fn a_request_parameter_that_reads_a_list_repeats_its_key_as_requests_does() {
    // google-pagespeed: `category: "{{ config['categories'] }}"` over an array option.
    let url_with = |config: Value| {
        let (mut source, mut connection) = documents();
        connection["config"] = config;
        source["streams"][0]["retriever"]["requester"]["request_parameters"] =
            json!({"category":"{{ config['c'] }}"});
        let plan = compile(&source, &connection).ok()?;
        let mut http = Http::new(vec![(200, json!({"items":[]}))]);
        run(&plan, &mut http, Mode::Extract, &Limits::default())
            .0
            .ok()?;
        Some(http.requests[0].url.clone())
    };
    assert_eq!(
        url_with(json!({"c":["a","b"]})).as_deref(),
        Some("https://example.invalid/items?category=a&category=b")
    );
    assert_eq!(
        url_with(json!({"c":["a",2,true]})).as_deref(),
        Some("https://example.invalid/items?category=a&category=2&category=True")
    );
    // An empty list and an absent key send nothing.
    assert_eq!(
        url_with(json!({"c":[]})).as_deref(),
        Some("https://example.invalid/items")
    );
    assert_eq!(
        url_with(json!({})).as_deref(),
        Some("https://example.invalid/items")
    );
    // A list of lists or maps is not a list of values, and a runaway list is bounded.
    assert_eq!(url_with(json!({"c":[["a"]]})), None);
    assert_eq!(url_with(json!({"c":[{"a":1}]})), None);
    assert_eq!(
        url_with(json!({"c": (0..65).map(|n| n.to_string()).collect::<Vec<_>>()})),
        None
    );
}

#[test]
fn a_spec_may_carry_a_changelog_url_and_the_legacy_auth_specification() {
    // lever-hiring: neither is in the pinned `Spec`, the CDK drops both; the compiler must too.
    let compiled = |extra: (&str, Value)| {
        let (mut source, connection) = documents();
        source["spec"] = json!({"type":"Spec","connection_specification":{"type":"object"}});
        source["spec"][extra.0] = extra.1;
        compile(&source, &connection).is_ok()
    };
    assert!(compiled((
        "changelog_url",
        json!("https://docs.example.invalid/changelog")
    )));
    assert!(compiled((
        "authSpecification",
        json!({"auth_type":"oauth2.0"})
    )));
    assert!(compiled((
        "documentationUrl",
        json!("https://docs.example.invalid/spec")
    )));
    // The old protocol flags some specs still write (rd-station-marketing, monday, youtube).
    for flag in [
        "supportsIncremental",
        "supports_normalization",
        "supports_dbt",
    ] {
        assert!(compiled((flag, json!(true))), "{flag}");
    }
    assert!(!compiled(("unknown_field", json!("x"))));
}

#[test]
fn a_schema_that_is_not_valid_json_schema_does_not_stop_the_stream() {
    // freshbooks writes `["null", "null"]`, bunny-inc writes `int` and `timestamp_without_timezone`
    // as types: the CDK passes the schema on and never validates a record against it.
    for (label, id_type) in [
        ("repeated type", json!(["integer", "integer"])),
        ("unknown type", json!(["int", "null"])),
        (
            "airbyte type",
            json!(["timestamp_without_timezone", "null"]),
        ),
    ] {
        let (mut source, connection) = documents();
        source["streams"][0]["schema_loader"] = json!({
            "type":"InlineSchemaLoader",
            "schema":{"type":"object","properties":{"id":{"type":id_type}}}
        });
        let plan = compile(&source, &connection).unwrap_or_else(|e| panic!("{label}: {e:?}"));
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.unwrap().report.records, 1, "{label}");
        assert_eq!(sink.pages[0].1[0]["id"], json!(1), "{label}");
    }
}

/// A secret port that hands every reference the same value.
struct FixedSecret(&'static str);
impl SecretPort for FixedSecret {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue> {
        Ok(SecretValue {
            version: "projects/test/secrets/key/versions/7".into(),
            value: self.0.into(),
        })
    }
}

#[test]
fn a_secret_may_sit_in_the_path_when_its_value_is_one_url_component() {
    // A query parameter may carry a secret read (for example `/webfonts?key={{ config['api_key'] }}`),
    // the key the spec marks `secret`; the owner chose to allow it in the path and the query.
    let build = |path: &str, references: Value| {
        let (mut source, mut connection) = documents();
        connection["secrets"] = references;
        source["streams"][0]["retriever"]["requester"]["path"] = json!(path);
        compile(&source, &connection)
    };
    let run_with = |plan: &ExecutionPlan, value: &'static str| {
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
        let result = plan.execute(
            &mut http,
            &mut FixedSecret(value),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        );
        (result, http.requests.first().map(|r| r.url.clone()))
    };
    let key = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    let plan = build("/webfonts?key={{ config['api_key'] }}&sort=a", key.clone()).unwrap();
    let (result, url) = run_with(&plan, "AIza-key_123");
    result.unwrap();
    assert_eq!(
        url.as_deref(),
        Some("https://example.invalid/webfonts?key=AIza-key_123&sort=a")
    );
    // A value that could reshape the path is refused, and the error names no value.
    for unsafe_value in ["a/b", "a?b=c", "a#b", "a b", "a@b", "a%2Fb", "a\\b"] {
        let (result, url) = run_with(&plan, unsafe_value);
        let error = result.err().expect(unsafe_value);
        assert_eq!(error, ExecutionError::UnsafeRequest, "{unsafe_value}");
        assert!(!format!("{error:?}").contains(unsafe_value), "{error:?}");
        assert!(url.is_none(), "{unsafe_value}: no request was sent");
    }
    // A nested leaf works the same way.
    let nested = json!({"credentials.api_key":"projects/test/secrets/key/versions/latest"});
    let plan = build("/v/{{ config['credentials']['api_key'] }}", nested.clone()).unwrap();
    assert_eq!(
        run_with(&plan, "tok123").1.as_deref(),
        Some("https://example.invalid/v/tok123")
    );
    // The object that holds the leaf, a filter, an alternative and the host stay refused.
    assert!(build("/v/{{ config['credentials'] }}", nested.clone()).is_err());
    assert!(build("/v/{{ config['api_key'] | upper }}", key.clone()).is_err());
    assert!(build("/v/{{ config['api_key'] or 'x' }}", key.clone()).is_err());
    assert!(build("/v/{{ 'p-' ~ config['api_key'] }}", key.clone()).is_err());
    // The URL itself: a secret after a literal `https://host/` is
    // a path; in the host, or with no literal host in front, it is refused.
    let url_with = |field: &str, url: &str| {
        let (mut source, mut connection) = documents();
        connection["secrets"] = key.clone();
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        if field == "url" {
            // The whole URL replaces the base and the path.
            let object = requester.as_object_mut().unwrap();
            object.remove("url_base");
            object.remove("path");
        }
        requester[field] = json!(url);
        compile(&source, &connection)
    };
    for (field, expected) in [
        ("url_base", "https://x.example.invalid/api/tok-9/items"),
        ("url", "https://x.example.invalid/api/tok-9/"),
    ] {
        let plan = url_with(
            field,
            "https://x.example.invalid/api/{{ config['api_key'] }}/",
        )
        .unwrap_or_else(|e| panic!("{field}: {e:?}"));
        let (result, url) = run_with(&plan, "tok-9");
        result.unwrap();
        assert_eq!(url.as_deref(), Some(expected), "{field}");
        // A host that comes from the config fixes the origin too, when the secret follows.
        let (mut source, mut connection) = documents();
        connection["secrets"] = key.clone();
        connection["config"] = json!({"host":"https://x.example.invalid"});
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        let object = requester.as_object_mut().unwrap();
        object.remove("url_base");
        object.remove("path");
        requester["url"] = json!("{{ config['host'] }}/api/{{ config['api_key'] }}/rows");
        assert!(compile(&source, &connection).is_ok(), "{field}");
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["url"] = json!("{{ config['api_key'] }}/api/");
        assert!(compile(&source, &connection).is_err(), "{field}");
        for refused in [
            "https://{{ config['api_key'] }}.example.invalid/",
            "{{ config['api_key'] }}/api/",
            "https://x.example.invalid{{ config['api_key'] }}",
            "https://a@{{ config['api_key'] }}/",
            "https://x.example.invalid/{{ config['api_key'] | lower }}/",
        ] {
            assert!(url_with(field, refused).is_err(), "{field}: {refused}");
        }
    }
}

#[test]
fn a_block_over_plain_config_may_sit_beside_a_plain_secret_read_in_a_path() {
    // A path may combine a `{% if 'share_type' in config %}` block with a plain secret read.
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    connection["config"] = json!({"share_type":"email"});
    let build = |source: &mut Value, path: &str| {
        source["streams"][0]["retriever"]["requester"]["path"] = json!(path);
        compile(source, &connection)
    };
    assert!(
        build(
            &mut source,
            "/shared/{{ config['api_key'] }}{% if 'share_type' in config %}/{{ config['share_type'] }}{% endif %}.json"
        )
        .is_ok()
    );
    // The same block around the secret is a read nothing can vouch for.
    assert!(
        build(
            &mut source,
            "/shared{% if 'api_key' in config %}/{{ config['api_key'] }}{% endif %}.json"
        )
        .is_err()
    );
}

#[test]
fn request_body_data_is_the_older_form_body() {
    // bing-ads, ebay, keka, pardot, senseforce write the CDK's older `request_body_data`.
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"region":"eu"});
    fn requester(source: &mut Value) -> &mut Value {
        &mut source["streams"][0]["retriever"]["requester"]
    }
    requester(&mut source)["http_method"] = json!("POST");
    requester(&mut source)["request_body_data"] =
        json!({"grant":"read","region":"{{ config['region'] }}","limit":50,"all":true});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        String::from_utf8(http.requests[0].body.clone().unwrap().to_vec()).unwrap(),
        // `requests` form-encodes a Python boolean as `str()` gives it.
        "all=True&grant=read&limit=50&region=eu"
    );
    assert_eq!(
        http.requests[0].headers["content-type"],
        "application/x-www-form-urlencoded"
    );
    // An empty map sends no body; a nested value, a second body and a secret are refused (a
    // string is sent as written: see `a_string_request_body_data_is_sent_as_written_once_rendered`).
    requester(&mut source)["request_body_data"] = json!({});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert!(http.requests[0].body.is_none());
    for refused in [json!({"a":{"b":1}}), json!({"a":["x"]})] {
        requester(&mut source)["request_body_data"] = refused.clone();
        assert!(compile(&source, &connection).is_err(), "{refused}");
    }
    requester(&mut source)["request_body_data"] = json!({"a":"b"});
    requester(&mut source)["request_body_json"] = json!({"c":"d"});
    assert!(compile(&source, &connection).is_err());
    requester(&mut source)
        .as_object_mut()
        .unwrap()
        .remove("request_body_json");
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    // A secret in a form field goes to the fixed host, as a header's would.
    requester(&mut source)["request_body_data"] = json!({"k":"{{ config['api_key'] }}"});
    assert!(compile(&source, &connection).is_ok());
}

#[test]
fn no_auth_sends_no_credentials_and_never_resolves_secrets() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({"type":"NoAuth"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let mut secrets = Secrets::default();
    let mut sink = Sink::default();
    let result = plan.execute(
        &mut http,
        &mut secrets,
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    result.unwrap();
    assert_eq!(http.requests.len(), 1);
    assert!(http.requests[0].headers.is_empty());
    assert!(secrets.calls.is_empty());
    assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
}

#[test]
fn basic_auth_uses_only_secret_references_and_emits_standard_authorization() {
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({
        "username":"projects/test/secrets/key/versions/latest",
        "password":"projects/test/secrets/key/versions/latest"
    });
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"BasicHttpAuthenticator",
        "username":"{{ config['username'] }}",
        "password":"{{ config['password'] }}"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        http.requests[0]
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("Basic U0VDUkVULWNhbmFyeTpTRUNSRVQtY2FuYXJ5")
    );
}

#[test]
fn basic_auth_takes_a_plain_user_name_and_a_one_character_placeholder_password() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"user":"alice"});
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    let authenticator = |username: &str, password: &str| json!({"type":"BasicHttpAuthenticator","username":username,"password":password});
    // A plain config value names the user; `x` is the placeholder beside an API key as the user.
    for (username, password, expected) in [
        (
            "{{ config['user'] }}",
            "{{ config['api_key'] }}",
            "alice:SECRET-canary",
        ),
        ("{{ config['api_key'] }}", "x", "SECRET-canary:x"),
        ("{{ config['user'] }}", "x", "alice:x"),
    ] {
        source["streams"][0]["retriever"]["requester"]["authenticator"] =
            authenticator(username, password);
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[]}))]);
        run(&plan, &mut http, Mode::Extract, &Limits::default())
            .0
            .unwrap();
        assert_eq!(
            http.requests[0].headers["authorization"],
            format!("Basic {}", {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD.encode(expected)
            })
        );
    }
    // A password is a secret reference unless it is that one character; a user name is a
    // config read that resolves to a value.
    for (username, password) in [
        ("{{ config['user'] }}", "literal-password"),
        ("{{ config['user'] }}", "xy"),
        ("{{ config['user'] }}", "{{ config['user'] }}"),
        ("{{ config['missing'] }}", "x"),
        ("alice", "x"),
    ] {
        source["streams"][0]["retriever"]["requester"]["authenticator"] =
            authenticator(username, password);
        assert!(
            compile(&source, &connection).is_err(),
            "{username} {password}"
        );
    }
}

#[test]
fn basic_auth_reads_a_password_from_an_undefined_key_as_empty() {
    use base64::Engine as _;
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"user":"alice"});
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    // A Basic password reading an undeclared key (such as `password: "{{ config['nothing'] }}"`)
    // renders in the CDK as empty text, so only the API key is sent.
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"BasicHttpAuthenticator",
        "username":"{{ config['api_key'] }}",
        "password":"{{ config['nothing'] }}"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        http.requests[0].headers["authorization"],
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("SECRET-canary:")
        )
    );
    // A key the connection sets is a credential: it needs its mapping, as before.
    source["streams"][0]["retriever"]["requester"]["authenticator"]["password"] =
        json!("{{ config['user'] }}");
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn basic_auth_may_name_the_user_in_the_manifest_beside_a_secret_password() {
    use base64::Engine as _;
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({"private_key":"projects/test/secrets/key/versions/latest"});
    let authenticator = |username: &str, password: &str| json!({"type":"BasicHttpAuthenticator","username":username,"password":password});
    // A literal username such as `api` may sit beside a secret password.
    source["streams"][0]["retriever"]["requester"]["authenticator"] =
        authenticator("api", "{{ config['private_key'] }}");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        http.requests[0].headers["authorization"],
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("api:SECRET-canary")
        )
    );
    // A user name is text without a template or the `:` that ends it, and it needs a secret
    // password beside it: two literals, or a template, are no credential.
    for (username, password) in [
        ("api", "x"),
        ("api", "literal-password"),
        ("a:pi", "{{ config['private_key'] }}"),
        ("{{ config['missing'] }}", "{{ config['private_key'] }}"),
        ("", "{{ config['private_key'] }}"),
    ] {
        source["streams"][0]["retriever"]["requester"]["authenticator"] =
            authenticator(username, password);
        assert!(
            compile(&source, &connection).is_err(),
            "{username:?} {password}"
        );
    }
}

#[test]
fn stream_fields_pasted_into_a_component_are_inert_literals_and_nothing_else_is() {
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({"access_token":"projects/test/secrets/key/versions/latest"});
    let mut bearer =
        json!({"type":"BearerAuthenticator","api_token":"{{ config['access_token'] }}"});
    source["streams"][0]["retriever"]["requester"]["authenticator"] = bearer.clone();
    for (field, value) in [
        ("name", json!("jobs")),
        ("primary_key", json!("id")),
        ("primary_key", json!(["id", "kind"])),
        ("path", json!("/spi/v3/jobs")),
        ("field_path", json!(["jobs"])),
    ] {
        bearer[field] = value;
    }
    source["streams"][0]["retriever"]["requester"]["authenticator"] = bearer.clone();
    assert!(compile(&source, &connection).is_ok());
    // A template, a credential-shaped value, a wrong shape or another name is not inert.
    for (field, value) in [
        ("path", json!("{{ config['access_token'] }}")),
        ("name", json!("{{ config['access_token'] }}")),
        ("field_path", json!([{"a":1}])),
        ("primary_key", json!(5)),
        ("password", json!("hunter2")),
        ("timeout", json!(5)),
    ] {
        let mut changed = bearer.clone();
        changed[field] = value;
        source["streams"][0]["retriever"]["requester"]["authenticator"] = changed;
        assert!(compile(&source, &connection).is_err(), "{field}");
    }
}

#[test]
fn bearer_auth_emits_the_standard_authorization_header() {
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({
        "access_token":"projects/test/secrets/key/versions/latest"
    });
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"BearerAuthenticator",
        "api_token":"{{ config['access_token'] }}"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        http.requests[0]
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("Bearer SECRET-canary")
    );
}

#[test]
fn explicit_no_pagination_makes_one_request() {
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["paginator"] = json!({"type":"NoPagination"});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!((report.requests, report.pages, report.records), (1, 1, 1));
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn static_request_options_and_dpath_list_indexes_are_applied() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"region":"eu"});
    let requester = &mut source["streams"][0]["retriever"]["requester"];
    requester["request_parameters"] = json!({"region":"{{ config['region'] }}"});
    requester["request_headers"] = json!({"X-Mode":"fixture"});
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] =
        json!(["items", "1"]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 1);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":2})])]);
    assert!(http.requests[0].url.ends_with("region=eu"));
    assert_eq!(http.requests[0].headers["x-mode"], "fixture");
}

#[test]
fn explicit_success_filters_admit_the_matching_response() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[202],"action":"SUCCESS"}]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(202, json!({"items":[{"id":1}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 1);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1})])]);
}

#[test]
fn composite_error_handlers_continue_after_a_child_fail() {
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"CompositeErrorHandler",
        "error_handlers":[
            {"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","http_codes":[429],"action":"FAIL"}],"backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}]},
            {"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","http_codes":[429],"action":"RETRY"}],"backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}]}
        ]
    });
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(429, json!({})), (200, json!({"items":[{"id":1}]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 1);
    assert_eq!(http.requests.len(), 2);
}

#[test]
fn malformed_max_retries_never_falls_back_to_a_more_permissive_default() {
    for invalid in [
        json!(-1),
        json!(1.5),
        json!("{{ config['retry_count'] }}"),
        serde_json::from_str::<Value>("18446744073709551616").unwrap(),
    ] {
        let (mut source, connection) = documents();
        source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
            "type":"DefaultErrorHandler",
            "max_retries":invalid,
            "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
            "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}]
        });
        assert!(compile(&source, &connection).is_err());
    }
}

#[test]
fn retry_attempt_and_total_delay_budgets_are_enforced() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler", "max_retries":1,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut exhausted = Http::new(vec![(503, json!({})), (503, json!({}))]);
    assert!(
        run(&plan, &mut exhausted, Mode::Extract, &Limits::default())
            .0
            .is_err()
    );
    assert_eq!(exhausted.requests.len(), 2);

    let mut over_delay = Http::new(vec![(503, json!({}))]);
    let limits = Limits {
        retry_delay: Duration::from_millis(500),
        ..Limits::default()
    };
    assert!(matches!(
        run(&plan, &mut over_delay, Mode::Extract, &limits)
            .0
            .err()
            .unwrap()
            .primary_error(),
        ExecutionError::Budget
    ));
    assert_eq!(over_delay.requests.len(), 1);

    let mut before_deadline = Http::new(vec![(503, json!({}))]);
    let limits = Limits {
        elapsed: Duration::from_secs(1),
        retry_delay: Duration::from_secs(1),
        ..Limits::default()
    };
    assert!(matches!(
        run(&plan, &mut before_deadline, Mode::Extract, &limits)
            .0
            .err()
            .unwrap()
            .primary_error(),
        ExecutionError::Deadline
    ));
    assert_eq!(before_deadline.requests.len(), 1);
}

#[derive(Default)]
struct CommitStore {
    objects: HashMap<String, crate::commit::VersionedObject>,
    generation: u64,
    cas_calls: usize,
    /// Reads of the commit pointer: each is a round trip to the control store in a process.
    pointer_reads: usize,
}
impl crate::commit::CommitControlPort for CommitStore {
    fn read(
        &mut self,
        path: &str,
        _: Duration,
    ) -> std::result::Result<Option<crate::commit::VersionedObject>, crate::commit::CommitError>
    {
        if path.ends_with("commit-pointer.json") {
            self.pointer_reads += 1;
        }
        Ok(self.objects.get(path).cloned())
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> std::result::Result<u64, crate::commit::CommitError> {
        self.generation += 1;
        let generation = self.generation;
        if self.objects.contains_key(path) {
            return Err(crate::commit::CommitError::StoreFailure);
        }
        self.objects.insert(
            path.into(),
            crate::commit::VersionedObject { bytes, generation },
        );
        Ok(generation)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> std::result::Result<crate::commit::CasResult, crate::commit::CommitError> {
        self.cas_calls += 1;
        if self.objects.get(path).map(|object| object.generation) != expected_generation {
            return Ok(crate::commit::CasResult::Conflict);
        }
        self.generation += 1;
        let generation = self.generation;
        self.objects.insert(
            path.into(),
            crate::commit::VersionedObject { bytes, generation },
        );
        Ok(crate::commit::CasResult::Written { generation })
    }

    fn verify_output(
        &mut self,
        _: &crate::commit::ObjectRef,
        _: Duration,
    ) -> std::result::Result<(), crate::commit::CommitError> {
        // The completing sinks in these tests model immutable object writes
        // and return synthetic generation/digest references.
        Ok(())
    }
}

struct CompletingSink {
    finished: Rc<Cell<bool>>,
    page_count: Rc<Cell<usize>>,
    pages: Vec<Vec<Value>>,
}
impl RecordSink for CompletingSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.page_count.set(self.page_count.get() + 1);
        self.pages.push(records.to_vec());
        Ok(())
    }
}
impl CompletingRecordSink for CompletingSink {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        self.finished.set(true);
        Ok(vec![crate::commit::ObjectRef {
            path: "staging/test/run-failed/attempt-failed/part.avro".into(),
            generation: 99,
            sha256: "c".repeat(64),
            bytes: 10,
            records: 1,
        }])
    }
}

struct MultiCompletingSink {
    finished: Rc<Cell<bool>>,
    pages: Vec<(usize, Vec<Value>)>,
    run_id: String,
    attempt_id: String,
}
impl RecordSink for MultiCompletingSink {
    fn page(&mut self, index: usize, records: &[Value]) -> Result<()> {
        self.pages.push((index, records.to_vec()));
        Ok(())
    }
}
impl CompletingRecordSink for MultiCompletingSink {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        self.finished.set(true);
        Ok((0..2)
            .map(|index| crate::commit::ObjectRef {
                path: format!(
                    "staging/test/{}/{}/stream-{index:05}/part.avro",
                    self.run_id, self.attempt_id
                ),
                generation: 10 + index as u64,
                sha256: "c".repeat(64),
                bytes: 10,
                records: self
                    .pages
                    .iter()
                    .filter(|(stream, _)| *stream == index)
                    .map(|(_, page)| page.len() as u64)
                    .sum(),
            })
            .collect())
    }
}

struct PairRunSink {
    run_id: String,
    attempt_id: String,
    records: Vec<Value>,
    fail_finish: bool,
}
impl RecordSink for PairRunSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.records.extend_from_slice(records);
        Ok(())
    }
}
impl CompletingRecordSink for PairRunSink {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        if self.fail_finish {
            return Err(ExecutionError::Sink);
        }
        Ok(vec![crate::commit::ObjectRef {
            path: format!(
                "staging/test/{}/{}/stream-00000/part.avro",
                self.run_id, self.attempt_id
            ),
            generation: 99,
            sha256: "c".repeat(64),
            bytes: self.records.len() as u64 * 10,
            records: self.records.len() as u64,
        }])
    }
}

struct FamilyCommitAdapter;

impl crate::sources::SourceAdapter for FamilyCommitAdapter {
    fn source_type(&self) -> &'static str {
        "test-family-commit"
    }

    fn execute(&self, context: crate::sources::SourceRunContext<'_>) -> Result<ExecutionOutcome> {
        if context.config.get("test_wrapped_cancel") == Some(&json!(true)) {
            return Err(ExecutionError::WithOriginReadCause {
                primary: Box::new(ExecutionError::Cancelled),
                cause: crate::commit::CommitError::Cancelled,
            });
        }
        if context
            .config
            .get("test_fail_source")
            .and_then(Value::as_bool)
            == Some(true)
        {
            return Err(ExecutionError::Unsupported);
        }
        let stream_index = context
            .selected_streams
            .first()
            .ok_or(ExecutionError::Configuration)?
            .source_index;
        if context
            .adapter_plan
            .and_then(|plan| plan.get("query"))
            .and_then(Value::as_str)
            != Some("select id, updated_at from orders")
        {
            return Err(ExecutionError::Configuration);
        }
        context
            .sink
            .page(stream_index, &[json!({"id":1,"updated_at":"2026-10-04"})])?;
        let mut outcome = ExecutionOutcome::new();
        outcome.report.records = 1;
        outcome.set_cursor_candidate(
            stream_index,
            crate::commit::CursorStateKind::Datetime,
            json!("2026-10-04T00:00:00Z"),
        )?;
        Ok(outcome)
    }
}

#[test]
fn family_neutral_source_plan_uses_the_shared_fenced_commit_and_cursor_path() {
    use crate::commit::{CursorIdentity, SourceSyncMode};

    crate::sources::register(Arc::new(FamilyCommitAdapter)).unwrap();
    let schema = json!({
        "type":"object",
        "required":["id","updated_at"],
        "properties":{"id":{"type":"integer"},"updated_at":{"type":"string"}}
    });
    let mapper = crate::mapping::Mapper::compile(&schema, "avro").unwrap();
    let output_identity = mapper.identity();
    let plan = crate::sources::SourceDocumentPlan {
        adapter_plan: json!({"query":"select id, updated_at from orders"}),
        streams: vec![crate::sources::SourceStreamDefinition {
            name: "orders".into(),
            namespace: None,
            json_schema: Some(schema.clone()),
            supported_sync_modes: vec![SyncMode::Incremental],
            primary_key: vec![vec!["id".into()]],
            cursor_field: Some("updated_at".into()),
            cursor_kind: Some(crate::sources::SourceCursorKind::Datetime),
            partitioned_cursor_state: false,
        }],
        selected_streams: vec![crate::sources::SelectedSourceStream {
            source_index: 0,
            sync_mode: SyncMode::Incremental,
        }],
    };
    let mut plan = ExecutionPlan::from_source_document_plan(
        plan,
        serde_json::Map::new(),
        crate::execution::SecretRefs::from_map(BTreeMap::new()),
        Some(mapper),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "data".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Append,
            schema,
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
        Some(output_identity),
        vec![crate::commit::WriteMode::Append],
    )
    .unwrap();
    plan.set_cursor_identity(CursorIdentity {
        manifest_version: "test-family:1".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    plan.set_source_type("test-family-commit".into());
    let inputs = crate::commit::ManifestInputs {
        schema_version: crate::commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        connection_sha256: "c".repeat(64),
        connection_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some("test-family-commit".into()),
        destination_type: "gcs".into(),
        destination_bucket: "test-bucket".into(),
        selected_streams: 1,
        selected_stream_names: plan.selected_stream_keys().to_vec(),
        runtime_execution_id: None,
    };
    plan.set_manifest_inputs(inputs);

    let mut control = CommitStore::default();
    let mut http = Http::new(Vec::new());
    let committed = plan
        .execute_and_commit_selected_streams(
            &mut control,
            "test",
            "family-run".into(),
            "family-attempt".into(),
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
            &mut Time::default(),
            PairRunSink {
                run_id: "family-run".into(),
                attempt_id: "family-attempt".into(),
                records: Vec::new(),
                fail_finish: false,
            },
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(committed.outcome.report.records, 1);
    assert_eq!(
        committed.outcome.next_cursor_state,
        Some(json!("2026-10-04T00:00:00Z"))
    );
    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(pointer.cursor_states.len(), 1);
    assert_eq!(
        pointer.cursor_states.values().next().unwrap().value,
        "2026-10-04T00:00:00Z"
    );
    let prepared: crate::commit::PreparedCommitRecord =
        serde_json::from_slice(&control.objects[&committed.commit.prepared_path].bytes).unwrap();
    assert_eq!(
        prepared.manifest_inputs.source_type.as_deref(),
        Some("test-family-commit")
    );
    assert_eq!(
        pointer.cursor_states.values().next().unwrap().sync_mode,
        SourceSyncMode::Incremental
    );

    // Adapter failures and cancellation after a successful run must leave the
    // prior published view and cursor as the authoritative connection state.
    let previous_streams = pointer.streams.clone();
    let previous_cursors = pointer.cursor_states.clone();
    plan.config.insert("test_fail_source".into(), json!(true));
    let source_failure = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "family-failed-run".into(),
        "family-failed-attempt".into(),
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
        &mut Time::default(),
        PairRunSink {
            run_id: "family-failed-run".into(),
            attempt_id: "family-failed-attempt".into(),
            records: Vec::new(),
            fail_finish: false,
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        source_failure,
        Err(crate::execution::CommittedExecutionError::Execution(
            ExecutionError::Unsupported
        ))
    ));
    let after_failure: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(after_failure.streams, previous_streams);
    assert_eq!(after_failure.cursor_states, previous_cursors);

    plan.config.remove("test_fail_source");
    plan.config
        .insert("test_wrapped_cancel".into(), json!(true));
    let wrapped_cancel = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "family-wrapped-cancel-run".into(),
        "family-wrapped-cancel-attempt".into(),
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
        &mut Time::default(),
        PairRunSink {
            run_id: "family-wrapped-cancel-run".into(),
            attempt_id: "family-wrapped-cancel-attempt".into(),
            records: Vec::new(),
            fail_finish: false,
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(
        matches!(wrapped_cancel, Err(CommittedExecutionError::Execution(ref error))
        if error.primary_error() == &ExecutionError::Cancelled)
    );
    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    let outcome: crate::commit::TerminalOutcome = serde_json::from_slice(
        &control.objects[&pointer.terminal_outcomes.last().unwrap().path].bytes,
    )
    .unwrap();
    assert_eq!(outcome.status, crate::commit::TerminalStatus::Cancelled);
    assert_eq!(pointer.streams, previous_streams);
    assert_eq!(pointer.cursor_states, previous_cursors);
    plan.config.remove("test_wrapped_cancel");

    // Cancel only after the adapter has staged a page under its claimed lease.
    let staged = Rc::new(Cell::new(false));
    plan.config.remove("test_fail_source");
    let cancelled = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "family-cancelled-run".into(),
        "family-cancelled-attempt".into(),
        "fixture-worker",
        crate::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap(),
        &CancelWhenPageStaged(staged.clone()),
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        CancelAfterStaging {
            inner: PairRunSink {
                run_id: "family-cancelled-run".into(),
                attempt_id: "family-cancelled-attempt".into(),
                records: Vec::new(),
                fail_finish: false,
            },
            staged: staged.clone(),
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        cancelled,
        Err(crate::execution::CommittedExecutionError::Execution(
            ExecutionError::Cancelled
        ))
    ));
    assert!(staged.get());
    let after_cancellation: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(after_cancellation.streams, previous_streams);
    assert_eq!(after_cancellation.cursor_states, previous_cursors);
    assert!(after_cancellation.active_run.is_none());
    let cancelled_outcome: crate::commit::TerminalOutcome = serde_json::from_slice(
        &control.objects[&after_cancellation.terminal_outcomes.last().unwrap().path].bytes,
    )
    .unwrap();
    assert_eq!(
        cancelled_outcome.status,
        crate::commit::TerminalStatus::Cancelled
    );

    let destination_failure = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "family-destination-failed-run".into(),
        "family-destination-failed-attempt".into(),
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
        &mut Time::default(),
        PairRunSink {
            run_id: "family-destination-failed-run".into(),
            attempt_id: "family-destination-failed-attempt".into(),
            records: Vec::new(),
            fail_finish: true,
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        destination_failure,
        Err(crate::execution::CommittedExecutionError::Execution(
            ExecutionError::Sink
        ))
    ));
    let after_destination_failure: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(after_destination_failure.streams, previous_streams);
    assert_eq!(after_destination_failure.cursor_states, previous_cursors);
}

#[test]
fn incremental_commit_uses_generation_after_secret_version_pin() {
    use crate::commit::{CursorIdentity, SourceSyncMode};

    let (mut source, mut full_refresh_connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01"
    });
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"ApiKeyAuthenticator",
        "api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X-API-Key"}
    });
    full_refresh_connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/7"});

    let schema = json!({
        "type":"object",
        "required":["id", "date"],
        "properties":{"id":{"type":"integer"}, "date":{"type":"string"}}
    });
    let destination = || DestinationConfig {
        date_partitioning: None,
        bucket: "test-bucket".into(),
        prefix: "data".into(),
        format: DestinationFormat::Avro,
        write_mode: WriteMode::Append,
        schema: schema.clone(),
        stream_schemas: Default::default(),
        stream_overrides: Default::default(),
        stream_dirs: Default::default(),
        compact_every_runs: 1,
        incremental_merge: false,
        compression: crate::execution::Compression::Default,
        reject_empty_overwrite: false,
    };
    let mapper = || crate::mapping::Mapper::compile(&schema, "avro").unwrap();
    let full_refresh = compile_with_mapper(
        &source,
        &full_refresh_connection,
        Some(mapper()),
        Some(destination()),
    )
    .unwrap();

    let mut incremental_connection = full_refresh_connection.clone();
    incremental_connection["streams"][0]["sync_mode"] = json!("incremental");
    let mut incremental = compile_with_mapper(
        &source,
        &incremental_connection,
        Some(mapper()),
        Some(destination()),
    )
    .unwrap();
    incremental.set_cursor_identity(CursorIdentity {
        manifest_version: "original-version".into(),
        manifest_sha256: "d".repeat(64),
        cursor_definition_sha256: "e".repeat(64),
    });

    let mut control = CommitStore::default();
    for (plan, run_id, sync_mode) in [
        (
            &full_refresh,
            "pair-full-refresh",
            SourceSyncMode::FullRefresh,
        ),
        (
            &incremental,
            "pair-incremental",
            SourceSyncMode::Incremental,
        ),
    ] {
        let attempt_id = format!("attempt-{run_id}");
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1,"date":"2026-09-27"}]}))]);
        let result = plan.execute_and_commit_selected_streams(
            &mut control,
            "test",
            run_id.into(),
            attempt_id.clone(),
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
            &mut Time::default(),
            PairRunSink {
                run_id: run_id.into(),
                attempt_id,
                records: Vec::new(),
                fail_finish: false,
            },
            &Limits::default(),
            &BTreeMap::new(),
        );
        let committed = result.unwrap();
        assert_eq!(committed.outcome.report.records, 1);
        assert_eq!(
            committed.outcome.next_cursor_state,
            (sync_mode == SourceSyncMode::Incremental).then_some(json!("2026-09-27"))
        );
    }

    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(pointer.history.len(), 2);
    assert_eq!(pointer.cursor_states.len(), 1);
    assert_eq!(
        pointer.cursor_states.values().next().unwrap().value,
        json!("2026-09-27")
    );
}

fn two_stream_plan() -> ExecutionPlan {
    let (mut source, _) = documents();
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other"));
    source["check"]["stream_names"] = json!(["items", "other"]);
    let connection = json!({
        "id":"test",
        "streams":[
            {"name":"items","sync_mode":"full_refresh"},
            {"name":"other","sync_mode":"full_refresh"}
        ]
    });
    let schema = json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
    let mapper = crate::mapping::Mapper::compile(&schema, "avro").unwrap();
    compile_with_mapper(
        &source,
        &connection,
        Some(mapper),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "data".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Append,
            schema,
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap()
}

fn staged_two_stream_sink(
    run_id: &str,
    attempt_id: &str,
    finished: Rc<Cell<bool>>,
) -> MultiCompletingSink {
    MultiCompletingSink {
        finished,
        pages: Vec::new(),
        run_id: run_id.into(),
        attempt_id: attempt_id.into(),
    }
}

#[test]
fn selected_stream_execution_publishes_both_views_with_one_cas() {
    let plan = two_stream_plan();
    assert!(ExecutionPlan::output_object_is_for_stream(
        "base/staging/test/run-many/attempt-many/stream-00000/part.avro",
        "test",
        "run-many",
        "attempt-many",
        "stream-00000",
    ));
    assert!(!ExecutionPlan::output_object_is_for_stream(
        "base/staging/test/run-many/attempt-many/stream-00000/part.avro",
        "test",
        "run-many",
        "attempt-many",
        "stream-00001",
    ));
    let mut control = CommitStore::default();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let finished = Rc::new(Cell::new(false));
    let committed = plan
        .execute_and_commit_selected_streams(
            &mut control,
            "test",
            "run-many".into(),
            "attempt-many".into(),
            "worker-a",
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
            &mut Time::default(),
            staged_two_stream_sink("run-many", "attempt-many", finished.clone()),
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(committed.outcome.report.records, 2);
    assert!(finished.get());
    assert_eq!(control.cas_calls, 2); // one lease claim and one publication CAS
    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(pointer.streams.len(), 2);
    assert_eq!(
        pointer.streams[&plan.selected_stream_keys[0]].objects[0].path,
        "staging/test/run-many/attempt-many/stream-00000/part.avro"
    );
    assert_eq!(
        pointer.streams[&plan.selected_stream_keys[1]].objects[0].path,
        "staging/test/run-many/attempt-many/stream-00001/part.avro"
    );
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.terminal_outcomes.len(), 1);
    assert_eq!(pointer.history.len(), 2);
}

#[test]
fn run_deadline_includes_claim_and_preflight_time() {
    let plan = two_stream_plan();
    let mut control = CommitStore::default();
    let mut http = Http::new(vec![]);
    let finished = Rc::new(Cell::new(false));
    let result = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-deadline".into(),
        "attempt-deadline".into(),
        "worker-a",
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
        &mut AdvancingTime(Cell::new(0)),
        staged_two_stream_sink("run-deadline", "attempt-deadline", finished.clone()),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(ExecutionError::Deadline))
    ));
    assert!(http.requests.is_empty());
    assert!(!finished.get());
    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert!(pointer.active_run.is_none());
    let outcome: crate::commit::TerminalOutcome =
        serde_json::from_slice(&control.objects[&pointer.terminal_outcomes[0].path].bytes).unwrap();
    assert_eq!(outcome.status, crate::commit::TerminalStatus::Failed);
}

/// A two-stream committed plan whose first stream retries a 503 after an
/// exponential backoff of `factor * 2` seconds.
fn backoff_commit_plan(factor: u64) -> ExecutionPlan {
    strategy_commit_plan(json!({"type":"ExponentialBackoffStrategy","factor":factor}))
}

fn strategy_commit_plan(strategy: Value) -> ExecutionPlan {
    let (mut source, _) = documents();
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other"));
    source["check"]["stream_names"] = json!(["items", "other"]);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        "backoff_strategies":[strategy]
    });
    let connection = json!({"id":"test","streams":[
        {"name":"items","sync_mode":"full_refresh"},{"name":"other","sync_mode":"full_refresh"}]});
    let schema = json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
    compile_with_mapper(
        &source,
        &connection,
        Some(crate::mapping::Mapper::compile(&schema, "avro").unwrap()),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "data".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Append,
            schema,
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap()
}

fn backoff_replies() -> Http {
    Http::new(vec![
        (503, json!({})),
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ])
}

/// A committed run's waits fit the run deadline minus the reserved
/// commit tail. A 26-second backoff fits the 30-second deadline but not the 25
/// seconds the 5-second tail leaves, so it fails before waiting; 12 seconds fits.
#[test]
fn server_directed_waits_fit_the_deadline_minus_the_commit_tail() {
    for (factor, fits) in [(13, false), (6, true)] {
        for plan in [
            backoff_commit_plan(factor),
            strategy_commit_plan(
                json!({"type":"WaitTimeFromResponse","wait_time_in_seconds":(factor * 2).to_string()}),
            ),
        ] {
            let mut control = CommitStore::default();
            let mut http = backoff_replies();
            let mut time = Time::default();
            let result = plan.execute_and_commit_selected_streams(
                &mut control,
                "test",
                "run-tail".into(),
                "attempt-tail".into(),
                "worker-a",
                crate::commit::LeasePolicy::new(
                    Duration::from_secs(600),
                    Duration::from_secs(5),
                    Duration::from_secs(1),
                    Duration::from_secs(30),
                    Duration::from_secs(5),
                )
                .unwrap(),
                &NeverCancelled,
                &mut http,
                &mut Secrets::default(),
                &mut time,
                staged_two_stream_sink("run-tail", "attempt-tail", Rc::new(Cell::new(false))),
                &Limits::default(),
                &BTreeMap::new(),
            );
            if fits {
                result.unwrap();
                assert_eq!((http.requests.len(), time.0), (3, Duration::from_secs(12)));
            } else {
                assert!(matches!(
                    result,
                    Err(CommittedExecutionError::Execution(error))
                        if matches!(error.primary_error(), ExecutionError::WaitExceedsBudget)
                ));
                assert_eq!((http.requests.len(), time.0), (1, Duration::ZERO));
            }
        }
    }
}

/// A clock whose wall time advances with its elapsed time, shared with
/// [`CancelAt`].
#[derive(Clone, Default)]
struct WallTime(Rc<Cell<Duration>>);
impl Clock for WallTime {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
            + chrono::Duration::from_std(self.0.get()).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0.get()
    }
    fn sleep(&mut self, d: Duration) {
        self.0.set(self.0.get() + d);
    }
}

/// Cancelled once the shared clock reaches `at`.
struct CancelAt(Rc<Cell<Duration>>, Duration);
impl CancellationPort for CancelAt {
    fn is_cancelled(&self) -> bool {
        self.0.get() >= self.1
    }
}

/// Review fix (1, 7): a wait longer than the lease renewal interval is checked
/// against the deadline minus the commit tail, not the renewal point, and
/// sleeps in slices that renew the lease and observe cancellation.
#[test]
fn long_waits_renew_the_lease_and_stop_on_cancellation() {
    // TTL 60 s renews every 20 s; the 26 s wait fits 300 s minus a 5 s tail.
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(300),
        Duration::from_secs(5),
    )
    .unwrap();
    let limits = Limits {
        elapsed: Duration::from_secs(300),
        ..Limits::default()
    };
    for strategy in [
        json!({"type":"ExponentialBackoffStrategy","factor":13}),
        json!({"type":"WaitTimeFromResponse","wait_time_in_seconds":"26"}),
    ] {
        let run = |cancel_at: Duration| {
            let plan = strategy_commit_plan(strategy.clone());
            let mut control = CommitStore::default();
            let mut http = backoff_replies();
            let clock = WallTime::default();
            let result = plan.execute_and_commit_selected_streams(
                &mut control,
                "test",
                "run-lease".into(),
                "attempt-lease".into(),
                "worker-a",
                policy,
                &CancelAt(clock.0.clone(), cancel_at),
                &mut http,
                &mut Secrets::default(),
                &mut clock.clone(),
                staged_two_stream_sink("run-lease", "attempt-lease", Rc::new(Cell::new(false))),
                &limits,
                &BTreeMap::new(),
            );
            (
                result,
                control.cas_calls,
                http.requests.len(),
                clock.0.get(),
            )
        };
        let (result, cas_calls, requests, elapsed) = run(Duration::MAX);
        result.unwrap();
        assert_eq!((requests, elapsed), (3, Duration::from_secs(26)));
        // Claim, one renewal 20 s into the wait, and the commit.
        assert_eq!(cas_calls, 3);
        // Cancelled 10 s into the wait: it stops at the next slice.
        let (result, _, requests, elapsed) = run(Duration::from_secs(10));
        assert!(matches!(
            result,
            Err(CommittedExecutionError::Execution(
                ExecutionError::Cancelled
            ))
        ));
        assert_eq!((requests, elapsed), (1, Duration::from_secs(10)));
    }
}

#[test]
fn later_selected_stream_failure_keeps_every_old_view_and_skips_sink_finish() {
    let plan = two_stream_plan();
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut control = CommitStore::default();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-before".into(),
        "attempt-before".into(),
        "worker-a",
        policy,
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        staged_two_stream_sink("run-before", "attempt-before", Rc::new(Cell::new(false))),
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    let pointer_path = "connections/test/commit-pointer.json";
    let before: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects[pointer_path].bytes).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":9}]})), (400, json!({}))]);
    let finished = Rc::new(Cell::new(false));
    let result = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-fails".into(),
        "attempt-fails".into(),
        "worker-b",
        policy,
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        staged_two_stream_sink("run-fails", "attempt-fails", finished.clone()),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(
            ExecutionError::SourceHttp(_)
        ))
    ));
    assert!(!finished.get());
    assert_eq!(http.requests.len(), 2);
    let after: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects[pointer_path].bytes).unwrap();
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert!(after.active_run.is_none());
    assert_eq!(after.terminal_outcomes.len(), 2);
}

struct CancelImmediately;
impl CancellationPort for CancelImmediately {
    fn is_cancelled(&self) -> bool {
        true
    }
}

/// Signals cancellation only after a sink accepts records under a claimed run.
struct CancelWhenPageStaged(Rc<Cell<bool>>);
impl CancellationPort for CancelWhenPageStaged {
    fn is_cancelled(&self) -> bool {
        self.0.get()
    }
}

struct CancelAfterStaging<S> {
    inner: S,
    staged: Rc<Cell<bool>>,
}
impl<S: RecordSink> RecordSink for CancelAfterStaging<S> {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<()> {
        self.inner.page(stream, records)?;
        self.staged.set(true);
        Ok(())
    }
}
impl<S: CompletingRecordSink> CompletingRecordSink for CancelAfterStaging<S> {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        self.inner.finish()
    }
}

struct CancelWhenSinkFinished(Rc<Cell<bool>>);
impl CancellationPort for CancelWhenSinkFinished {
    fn is_cancelled(&self) -> bool {
        self.0.get()
    }
}

#[test]
fn cancellation_after_sink_finalization_still_prevents_pointer_publication() {
    let plan = two_stream_plan();
    let mut control = CommitStore::default();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let finished = Rc::new(Cell::new(false));
    let result = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-late-cancel".into(),
        "attempt-late-cancel".into(),
        "worker-a",
        crate::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap(),
        &CancelWhenSinkFinished(finished.clone()),
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        staged_two_stream_sink("run-late-cancel", "attempt-late-cancel", finished.clone()),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(
            ExecutionError::Cancelled
        ))
    ));
    assert!(finished.get());
    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert!(pointer.streams.is_empty());
    assert!(pointer.cursor_states.is_empty());
    let outcome: crate::commit::TerminalOutcome =
        serde_json::from_slice(&control.objects[&pointer.terminal_outcomes[0].path].bytes).unwrap();
    assert_eq!(outcome.status, crate::commit::TerminalStatus::Cancelled);
}

#[test]
fn cancellation_publishes_a_fenced_cancelled_outcome_without_visible_outputs() {
    let plan = two_stream_plan();
    let mut control = CommitStore::default();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let finished = Rc::new(Cell::new(false));
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();

    // An already-cancelled run never claims a lease or writes history objects.
    let early = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-cancelled-early".into(),
        "attempt-cancelled-early".into(),
        "worker-a",
        policy,
        &CancelImmediately,
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        staged_two_stream_sink(
            "run-cancelled-early",
            "attempt-cancelled-early",
            finished.clone(),
        ),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        early,
        Err(CommittedExecutionError::Execution(
            ExecutionError::Cancelled
        ))
    ));
    assert!(control.objects.is_empty());
    assert_eq!(control.cas_calls, 0);
    assert!(http.requests.is_empty());
    assert!(!finished.get());

    // Cancellation during the claimed run must publish its fenced terminal outcome.
    let staged = Rc::new(Cell::new(false));
    let result = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-cancelled".into(),
        "attempt-cancelled".into(),
        "worker-a",
        policy,
        &CancelWhenPageStaged(staged.clone()),
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        CancelAfterStaging {
            inner: staged_two_stream_sink("run-cancelled", "attempt-cancelled", finished.clone()),
            staged: staged.clone(),
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Execution(
            ExecutionError::Cancelled
        ))
    ));
    assert_eq!(http.requests.len(), 1);
    assert!(staged.get());
    assert!(!finished.get());
    let pointer: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
            .unwrap();
    assert!(pointer.streams.is_empty());
    assert!(pointer.cursor_states.is_empty());
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.terminal_outcomes.len(), 1);
    let outcome: crate::commit::TerminalOutcome =
        serde_json::from_slice(&control.objects[&pointer.terminal_outcomes[0].path].bytes).unwrap();
    assert_eq!(outcome.status, crate::commit::TerminalStatus::Cancelled);
}

#[test]
fn later_page_retry_exhaustion_never_publishes_prior_pages_or_cursor() {
    use crate::commit::{
        CURSOR_STATE_SCHEMA_VERSION, CommitPointer, CursorCheckpoint, CursorIdentity, ObjectRef,
        POINTER_SCHEMA_VERSION, PreparedStream, SourceSyncMode,
    };

    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01"
    });
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = json!(1);
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler", "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}]
    });
    let mapper = crate::mapping::Mapper::compile(
        &json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap();
    let output_identity = mapper.identity();
    let mut plan = compile_with_mapper(
        &source, &connection, Some(mapper),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(), prefix: "data".into(),
            format: DestinationFormat::Avro, write_mode: WriteMode::Append,
            schema: json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    ).unwrap();
    let cursor_identity = CursorIdentity {
        manifest_version: "original-version".into(),
        manifest_sha256: "d".repeat(64),
        cursor_definition_sha256: "e".repeat(64),
    };
    plan.set_cursor_identity(cursor_identity.clone());
    let stream_key = serde_json::to_string(&(None::<String>, &"items".to_owned())).unwrap();
    let checkpoint = CursorCheckpoint {
        boundary_records: Default::default(),
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind: crate::commit::CursorStateKind::Datetime,
        identity: cursor_identity,
        sync_mode: SourceSyncMode::Incremental,
        value: json!("2026-09-24"),
    };
    let initial = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    }
    .prepare_incremental(PreparedStream {
        source_schema_observation: None,
        connection_id: "test".into(),
        run_id: "seed".into(),
        attempt_id: "attempt".into(),
        stream: stream_key.clone(),
        identity: output_identity,
        mode: crate::commit::WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        cursor_checkpoint: Some(checkpoint.clone()),
        expected_pointer_generation: None,
        objects: vec![ObjectRef {
            path: "staging/test/seed/attempt/old.avro".into(),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 10,
            records: 1,
        }],
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    })
    .unwrap();
    let pointer_path = "connections/test/commit-pointer.json";
    let mut store = CommitStore {
        generation: 7,
        ..CommitStore::default()
    };
    store.objects.insert(
        pointer_path.into(),
        crate::commit::VersionedObject {
            bytes: serde_json::to_vec(&initial).unwrap(),
            generation: 7,
        },
    );
    let before = store.objects[pointer_path].clone();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"date":"2026-09-25"}]})),
        (503, json!({})),
    ]);
    let finished = Rc::new(Cell::new(false));
    let page_count = Rc::new(Cell::new(0));
    let result = plan.execute_and_commit_selected_streams(
        &mut store,
        "test",
        "run-failed".into(),
        "attempt-failed".into(),
        "worker-test",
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
        &mut Time::default(),
        CompletingSink {
            finished: finished.clone(),
            page_count: page_count.clone(),
            pages: Vec::new(),
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    let diagnostic = match result {
        Err(CommittedExecutionError::Execution(error)) => {
            error.source_http_diagnostic().unwrap().clone()
        }
        _ => panic!("a failed HTTP page must stop the commit"),
    };
    assert_eq!(
        diagnostic,
        SourceHttpDiagnostic {
            status: Some(503),
            category: SourceHttpFailureCategory::TransientError,
            action: SourceHttpAction::Retry,
            attempts: 1,
            retry_exhausted: true,
            stop_reason: None,
            request_id: None,
        }
    );
    assert_eq!(http.requests.len(), 2);
    assert_eq!(page_count.get(), 1);
    assert!(!finished.get());
    assert_eq!(store.cas_calls, 2);
    assert_ne!(store.objects[pointer_path], before);
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert_eq!(pointer.cursor_states[&stream_key], checkpoint);
    assert_eq!(pointer.streams, initial.streams);
    assert_eq!(pointer.terminal_outcomes.len(), 1);
    let terminal: crate::commit::TerminalOutcome =
        serde_json::from_slice(&store.objects[&pointer.terminal_outcomes[0].path].bytes).unwrap();
    assert_eq!(terminal.http_error.as_ref(), Some(&diagnostic));
    assert_eq!(
        terminal.safe_error_code.as_deref(),
        Some("execution_failed")
    );
    let manifest =
        crate::commit::read_run_manifest(&mut store, "test", "run-failed", Duration::from_secs(1))
            .unwrap();
    assert_eq!(manifest.http_error.as_ref(), Some(&diagnostic));
}

#[test]
fn response_directed_retry_delay_is_rejected_during_compilation() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],
        // Response-directed waits are supported; a field outside the
        // pinned schema's subset still rejects the strategy.
        "backoff_strategies":[{"type":"WaitTimeFromHeader","header":"Retry-After","jitter_range_in_seconds":1}]
    });
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));
}
#[test]
fn abm_auth_retry_and_recovery_reuse_one_concrete_version() {
    let (mut s, mut c) = documents();
    c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    s["streams"][0]["retriever"]["requester"]["authenticator"] = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X-Key"}});
    s["streams"][0]["retriever"]["requester"]["error_handler"] = json!({"type":"CompositeErrorHandler","error_handlers":[{"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","http_codes":[429,503],"action":"RETRY"}],"backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":2}]}]});
    let plan = compile(&s, &c).unwrap();
    let mut pins = BTreeMap::new();
    for expected in ["latest", "7"] {
        let mut http = Http::new(vec![(429, json!({})), (200, json!({"items":[{"id":7}]}))]);
        let mut secrets = Secrets::default();
        let mut time = Time::default();
        let mut sink = Sink::default();
        let outcome = plan
            .execute(
                &mut http,
                &mut secrets,
                &mut time,
                &mut sink,
                &Limits::default(),
                Mode::Extract,
                &pins,
            )
            .unwrap();
        assert_eq!(
            secrets.calls,
            vec![format!("projects/test/secrets/key/versions/{expected}")]
        );
        assert_eq!(http.requests[0].headers, http.requests[1].headers);
        assert_eq!(http.requests[0].headers["x-key"], "SECRET-canary");
        assert_eq!(time.0, Duration::from_secs(2));
        assert_eq!(outcome.report.retries, 1);
        assert!(
            !serde_json::to_string(&outcome.report)
                .unwrap()
                .contains("canary")
        );
        pins = outcome.secret_pins;
    }
}
#[test]
fn abm_list_partitions_and_parent_dependency_order() {
    let (mut s, mut c) = documents();
    c["config"] = json!({"country_ids":["a","b"]});
    s["streams"][0]["retriever"]["partition_router"] = json!({"type":"ListPartitionRouter","values":"{{ config.country_ids }}","cursor_field":"country","request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"country"}});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]})), (200, json!({"items":[]}))]);
    assert_eq!(
        run(&plan, &mut http, Mode::Extract, &Limits::default())
            .0
            .unwrap()
            .report
            .partitions,
        2
    );
    assert!(http.requests[0].url.ends_with("country=a"));
    assert!(http.requests[1].url.ends_with("country=b"));

    let (mut s, mut c) = documents();
    let parent = stream("parent");
    s["streams"][0]["retriever"]["partition_router"] = json!({"type":"SubstreamPartitionRouter","parent_stream_configs":[{"type":"ParentStreamConfig","stream":parent,"parent_key":"id","partition_field":"parent","request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"parent"}}]});
    s["streams"].as_array_mut().unwrap().push(parent);
    c["streams"] = json!([{"name":"items","sync_mode":"full_refresh"}]);
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":9}]})),
        (200, json!({"items":[{"id":10}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert!(http.requests[0].url.ends_with("/parent"));
    assert!(http.requests[1].url.ends_with("parent=9"));
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":10})])]);
}

#[test]
fn grouping_partition_router_batches_and_deduplicates_within_each_group() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"country_ids":["a","a","b","c"]});
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"GroupingPartitionRouter",
        "group_size":2,
        "underlying_partition_router":{
            "type":"ListPartitionRouter",
            "values":"{{ config.country_ids }}",
            "cursor_field":"country",
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"country"}
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]})), (200, json!({"items":[]}))]);
    let outcome = run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(outcome.report.partitions, 2);
    // Airbyte batches first and removes duplicate keys only inside each
    // current group: [a, a] becomes [a], while the next group remains [b, c].
    assert!(http.requests[0].url.ends_with("country=a"));
    assert!(http.requests[1].url.ends_with("country=b&country=c"));
}

#[test]
fn a_grouped_slice_carries_each_extra_field_as_the_list_of_its_values() {
    // gong: a parent's `extra_fields` under a grouping router read as lists over the group.
    let (mut source, mut connection) = documents();
    let parent = stream("parent");
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"GroupingPartitionRouter",
        "group_size":2,
        "underlying_partition_router":{
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[{
                "type":"ParentStreamConfig",
                "stream":parent,
                "parent_key":"id",
                "partition_field":"parent_id",
                "extra_fields":[["started"]],
                "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"parent_id"}
            }]
        }
    });
    source["streams"][0]["retriever"]["requester"]["request_parameters"] =
        json!({"started":"{{ stream_slice.extra_fields['started'] | join(',') }}"});
    source["streams"].as_array_mut().unwrap().push(parent);
    connection["streams"] = json!([{"name":"items","sync_mode":"full_refresh"}]);
    let plan = compile(&source, &connection).expect("grouped extra fields compile");
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"started":"t1"},{"id":2,"started":"t2"},{"id":3,"started":"t3"}]}),
        ),
        (200, json!({"items":[]})),
        (200, json!({"items":[]})),
    ]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert!(
        http.requests[1].url.contains("started=t1%2Ct2"),
        "{}",
        http.requests[1].url
    );
    assert!(
        http.requests[2].url.contains("started=t3"),
        "{}",
        http.requests[2].url
    );
}

#[test]
fn grouping_partition_router_batches_substream_values() {
    let (mut source, mut connection) = documents();
    let parent = stream("parent");
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"GroupingPartitionRouter",
        "group_size":3,
        "underlying_partition_router":{
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[{
                "type":"ParentStreamConfig",
                "stream":parent,
                "parent_key":"id",
                "partition_field":"parent_id",
                "request_option":{
                    "type":"RequestOption",
                    "inject_into":"request_parameter",
                    "field_name":"parent_id"
                }
            }]
        }
    });
    source["streams"].as_array_mut().unwrap().push(parent);
    connection["streams"] = json!([{"name":"items","sync_mode":"full_refresh"}]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":1},{"id":2},{"id":3}]})),
        (200, json!({"items":[]})),
        (200, json!({"items":[]})),
    ]);
    let outcome = run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(outcome.report.partitions, 3);
    assert!(http.requests[1].url.ends_with("parent_id=1&parent_id=2"));
    assert!(http.requests[2].url.ends_with("parent_id=3"));
}

#[test]
fn combined_extractor_unions_in_order_and_first_match_skips_empty_records() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["record_selector"]["extractor"] = json!({
        "type":"CombinedExtractor",
        "mode":"union",
        "extractors":[
            {"type":"DpathExtractor","field_path":["first"]},
            {"type":"DpathExtractor","field_path":["second"]}
        ]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({
            "first":[{"id":1}],
            "second":[{"id":2}]
        }),
    )]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    assert_eq!(sink.pages[0].1, vec![json!({"id":1}), json!({"id":2})]);

    source["streams"][0]["retriever"]["record_selector"]["extractor"] = json!({
        "type":"CombinedExtractor",
        "mode":"first_match",
        "skip_empty_records":true,
        "extractors":[
            {"type":"DpathExtractor","field_path":["empty"]},
            {"type":"DpathExtractor","field_path":["second"]}
        ]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({
            "empty":[null,{},""],
            "second":[{"id":3}]
        }),
    )]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    assert_eq!(sink.pages[0].1, vec![json!({"id":3})]);
}

#[test]
fn static_query_properties_become_repeated_bounded_query_parameters() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields":{
            "type":"QueryProperties",
            "property_list":["id","name"],
            "always_include_properties":["updated_at","name"]
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (outcome, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    assert!(
        http.requests[0]
            .url
            .ends_with("fields=updated_at&fields=name&fields=id&fields=name")
    );

    source["streams"][0]["retriever"]["requester"]["request_parameters"]["fields"]["property_chunking"] = json!({
        "type":"PropertyChunking",
        "property_limit_type":"property_count",
        "property_limit":2
    });
    assert!(compile(&source, &connection).is_ok());
}

#[test]
fn query_property_selector_filters_catalog_fields_after_transformations() {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields": {
            "type": "QueryProperties",
            "property_list": ["id", "name", "email"],
            "property_selector": {
                "type": "JsonSchemaPropertySelector",
                "transformations": [
                    {"type": "KeysToLower"},
                    {"type": "RemoveFields", "field_pointers": [["email"]]}
                ]
            }
        }
    });
    connection["streams"][0]["configured_schema_properties"] = json!({
        "ID": {"type": "integer"},
        "Email": {"type": "string"},
        "unused": {"type": "boolean"}
    });
    crate::manifest::audit(
        &source,
        "",
        connection["config"]
            .as_object()
            .unwrap_or(&serde_json::Map::new()),
        &BTreeSet::new(),
    )
    .expect("the selector and its transformations pass offline manifest audit");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items": [{"id": 1}]}))]);
    let (outcome, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    assert!(http.requests[0].url.ends_with("fields=id"));
}

#[test]
fn endpoint_query_properties_are_fetched_once_and_chunked_before_data_reads() {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields": {
            "type": "QueryProperties",
            "property_list": {
                "type": "PropertiesFromEndpoint",
                "property_field_path": ["name"],
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://example.invalid/",
                        "path": "fields"
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {
                            "type": "DpathExtractor",
                            "field_path": ["items"]
                        }
                    }
                }
            },
            "always_include_properties": ["id"],
            "property_selector": {"type": "JsonSchemaPropertySelector"},
            "property_chunking": {
                "type": "PropertyChunking",
                "property_limit_type": "property_count",
                "property_limit": 1
            }
        }
    });
    connection["streams"][0]["configured_schema_properties"] = json!({"name": {"type": "string"}});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"name":"name"},{"name":"updated_at"}]}),
        ),
        (200, json!({"items":[{"id":1,"name":"Ada"}]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();

    assert_eq!(http.requests.len(), 2);
    assert!(http.requests[0].url.ends_with("/fields"));
    assert!(http.requests[1].url.ends_with("fields=id&fields=name"));
    assert_eq!(sink.pages.len(), 1);
    assert_eq!(sink.pages[0].1, vec![json!({"id":1,"name":"Ada"})]);
}

#[test]
fn dynamic_schema_loader_uses_one_bounded_sample_before_data_and_validates_rows() {
    let (mut source, connection) = documents();
    source["streams"][0]["schema_loader"] = json!({
        "type":"DynamicSchemaLoader",
        "retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"schema"},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
        },
        "schema_type_identifier":{
            "schema_pointer":["fields"],
            "key_pointer":["name"],
            "type_pointer":["kind"],
            "types_mapping":[{"current_type":"whole","target_type":"integer"}]
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"fields":[{"name":"id","kind":"whole"},{"name":"label","kind":"string"}]}]}),
        ),
        (200, json!({"items":[{"id":7,"label":"Ada"}]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(
        http.requests
            .iter()
            .map(|request| request.url.as_str())
            .collect::<Vec<_>>(),
        [
            "https://example.invalid/schema",
            "https://example.invalid/items"
        ]
    );
    assert_eq!(sink.pages[0].1, vec![json!({"id":7,"label":"Ada"})]);
    assert_eq!(outcome.report.schemas_validated, 1);

    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"fields":[{"name":"id","kind":"whole"}]}]}),
        ),
        (200, json!({"items":[{"id":"not-an-integer"}]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    // The CDK never validates records against the schema, so a mismatching row is emitted.
    let outcome = outcome.unwrap();
    assert_eq!(sink.pages[0].1, vec![json!({"id":"not-an-integer"})]);
    assert_eq!(outcome.report.schemas_validated, 0);
}

#[test]
fn source_schema_observations_precede_destination_field_layout() {
    let (mut source, connection) = documents();
    source["streams"][0]["schema_loader"]["schema"] = json!({
        "type":"object", "required":["id"], "properties":{"id":{"type":"integer"}}
    });
    let destination_schema = json!({"type":"object","additionalProperties":true});
    let plan = compile_with_mapper(
        &source,
        &connection,
        Some(crate::mapping::Mapper::compile(&destination_schema, "avro").unwrap()),
        None,
    )
    .unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":7},{"id":8},{"id":"wrong"}]}),
    )]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = outcome.unwrap().report;
    assert_eq!(
        report.source_schema_observations[&0],
        SourceSchemaObservation {
            examined: 3,
            matching: 2,
            mismatching: 1
        }
    );
    assert_eq!(
        report.records, 3,
        "every source record is emitted, the mismatching one included"
    );
    assert_eq!(
        report.schemas_validated, 2,
        "the source-valid records are observed before the destination layout"
    );
    assert!(
        sink.pages[0]
            .1
            .iter()
            .all(|record| record.get("id").is_none())
    );
    assert_eq!(sink.pages[0].1[0]["_runnel_data_json"], json!("{\"id\":7}"));
}

#[test]
fn discover_resolves_a_dynamic_schema_with_one_request_and_emits_no_records() {
    let (mut source, connection) = documents();
    source["streams"][0]["schema_loader"] = json!({
        "type":"DynamicSchemaLoader",
        "retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"schema"},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
        },
        "schema_type_identifier":{
            "schema_pointer":["fields"],
            "key_pointer":["name"],
            "type_pointer":["kind"],
            "types_mapping":[{"current_type":"whole","target_type":"integer"}]
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"fields":[{"name":"id","kind":"whole"},{"name":"label","kind":"string"}]}]}),
    )]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Discover, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(http.requests.len(), 1, "discovery reads only the schema");
    assert!(http.requests[0].url.ends_with("/schema"));
    assert!(sink.pages.is_empty(), "discovery must not emit records");
    let schema = &outcome.discovered_schemas[&0];
    assert_eq!(
        schema["properties"]["id"]["type"],
        json!(["null", "integer"])
    );
    assert_eq!(
        schema["properties"]["label"]["type"],
        json!(["null", "string"])
    );
}

#[test]
fn discover_fails_when_the_schema_request_fails_or_returns_no_fields() {
    let (mut source, connection) = documents();
    source["streams"][0]["schema_loader"] = json!({
        "type":"DynamicSchemaLoader",
        "retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"schema"},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
        },
        "schema_type_identifier":{
            "schema_pointer":["fields"], "key_pointer":["name"], "type_pointer":["kind"]
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut failing = Http::new(vec![(500, json!({"error":"down"}))]);
    let (outcome, _) = run(&plan, &mut failing, Mode::Discover, &Limits::default());
    assert!(
        outcome.is_err(),
        "a failed schema request must fail discovery"
    );
    let mut empty = Http::new(vec![(200, json!({"items":[]}))]);
    let (outcome, sink) = run(&plan, &mut empty, Mode::Discover, &Limits::default());
    assert!(sink.pages.is_empty());
    if let Ok(outcome) = outcome {
        // An empty sample yields no declared fields rather than invented ones.
        let schema = &outcome.discovered_schemas[&0];
        assert!(
            schema["properties"]
                .as_object()
                .is_none_or(|p| p.is_empty()),
            "{schema}"
        );
    }
}

#[test]
fn dynamic_schema_loader_rejects_unsupported_transformations_and_duplicate_keys() {
    let (mut source, connection) = documents();
    source["streams"][0]["schema_loader"] = json!({
        "type":"DynamicSchemaLoader",
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/schema"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
        "schema_type_identifier":{"schema_pointer":["fields"],"key_pointer":["name"]},
        "schema_filter":{"type":"RecordFilter","condition":"{{ record.keep }}"}
    });
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));

    let plan = super::compile_properties::dynamic_schema_loader(
        &json!({
            "type":"DynamicSchemaLoader",
            "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/schema"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "schema_type_identifier":{"schema_pointer":["fields"],"key_pointer":["name"]}
        }),
        &source,
        &connection,
        0,
    )
    .unwrap();
    assert_eq!(
        build_schema(&json!({"fields":[{"name":"id"},{"name":"id"}]}), &plan),
        Err(ExecutionError::Response)
    );
}

/// `build_dynamic_schema` with an empty configuration, as a loader with no config reads it.
fn build_schema(record: &Value, plan: &super::plan::DynamicSchemaPlan) -> super::Result<Value> {
    let config = serde_json::Map::new();
    let empty = serde_json::Map::new();
    let context = crate::expression::Context {
        config: &config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: crate::expression::parse_datetime("2026-09-27T12:34:56Z").unwrap(),
    };
    super::compile_properties::build_dynamic_schema(Some(record), plan, &context)
}

#[test]
fn dynamic_schema_loader_builds_bounded_nested_complex_types() {
    let (source, connection) = documents();
    let plan = super::compile_properties::dynamic_schema_loader(
        &json!({
            "type":"DynamicSchemaLoader",
            "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/schema"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "schema_type_identifier":{"schema_pointer":["fields"],"key_pointer":["name"],"type_pointer":["kind"],"types_mapping":[{"current_type":["tags","labels"],"target_type":{"field_type":"array","items":{"field_type":"array","items":"string"}}}]}
        }),
        &source,
        &connection,
        0,
    )
    .unwrap();
    let schema = build_schema(&json!({"fields":[{"name":"tags","kind":"tags"}]}), &plan).unwrap();
    assert_eq!(
        schema.pointer("/properties/tags"),
        Some(&json!({
            "type":["null","array"],
            "items":{"type":["null","array"],"items":{"type":["null","string"]}}
        }))
    );

    let (source, connection) = documents();
    let mut nested = json!("string");
    for _ in 0..33 {
        nested = json!({"field_type":"array","items":nested});
    }
    let too_deep = json!({
        "type":"DynamicSchemaLoader",
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/schema"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
        "schema_type_identifier":{"schema_pointer":["fields"],"key_pointer":["name"],"type_pointer":["kind"],"types_mapping":[{"current_type":"tags","target_type":nested}]}
    });
    let plan = super::compile_properties::dynamic_schema_loader(&too_deep, &source, &connection, 0);
    assert!(matches!(plan, Err(ExecutionError::Configuration)));
}

#[test]
fn dynamic_schema_loader_picks_the_first_conditional_type_and_transforms_the_properties() {
    let (source, connection) = documents();
    let loader = json!({
        "type":"DynamicSchemaLoader",
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/schema"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
        "schema_type_identifier":{
            "schema_pointer":["fields"],"key_pointer":["name"],"type_pointer":["type"],
            "types_mapping":[
                {"type":"TypesMap","current_type":"createdTime","target_type":"timestamp_with_timezone",
                 "condition":"{{ raw_schema['options']['result']['type'] == 'dateTime' }}"},
                {"type":"TypesMap","current_type":"createdTime","target_type":"date",
                 "condition":"{{ raw_schema['options']['result']['type'] == 'date' }}"},
                {"type":"TypesMap","current_type":"createdTime","target_type":["string","number"],
                 "condition":"{{ raw_schema['options']['result'] == None }}"},
                {"type":"TypesMap","current_type":"rollup","target_type":{"field_type":"array","items":"number"}}
            ]
        },
        "schema_transformations":[
            {"type":"KeysToLower"},
            {"type":"KeysReplace","old":" ","new":"_"},
            {"type":"AddFields","fields":[{"type":"AddedFieldDefinition","path":["_airtable_id"],"value":"{{ {'type': ['null', 'string']} }}"}]}
        ]
    });
    let plan =
        super::compile_properties::dynamic_schema_loader(&loader, &source, &connection, 0).unwrap();
    let schema = build_schema(
        &json!({"fields":[
            {"name":"Created At","type":"createdTime","options":{"result":{"type":"dateTime"}}},
            {"name":"Day","type":"createdTime","options":{"result":{"type":"date"}}},
            {"name":"Either","type":"createdTime","options":{}},
            {"name":"Total","type":"rollup"},
            {"name":"Plain","type":"boolean"}
        ]}),
        &plan,
    )
    .unwrap();
    assert_eq!(
        schema["properties"],
        json!({
            "created_at":{"type":["null","string"],"format":"date-time"},
            "day":{"type":["null","string"],"format":"date"},
            "either":{"oneOf":[{"type":["null","string"]},{"type":["null","number"]}]},
            "total":{"type":["null","array"],"items":{"type":["null","number"]}},
            "plain":{"type":["null","boolean"]},
            "_airtable_id":{"type":["null","string"]}
        })
    );
    // A condition that no entry satisfies leaves the raw type, which must be a known name.
    assert_eq!(
        build_schema(
            &json!({"fields":[{"name":"x","type":"createdTime","options":{"result":{"type":"other"}}}]}),
            &plan
        ),
        Err(ExecutionError::Response)
    );
    // An unconditional entry makes a later one for the same type unreachable.
    let shadowed = json!({
        "type":"DynamicSchemaLoader",
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/schema"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
        "schema_type_identifier":{"schema_pointer":["fields"],"key_pointer":["name"],"type_pointer":["type"],
            "types_mapping":[
                {"current_type":"a","target_type":"string"},
                {"current_type":"a","target_type":"number","condition":"{{ true }}"}
            ]}
    });
    assert!(matches!(
        super::compile_properties::dynamic_schema_loader(&shadowed, &source, &connection, 0),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn static_query_property_chunks_merge_records_before_emission() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields":{
            "type":"QueryProperties",
            "property_list":["first","second"],
            "always_include_properties":["id"],
            "property_chunking":{
                "type":"PropertyChunking",
                "property_limit_type":"property_count",
                "property_limit":1,
                "record_merge_strategy":{
                    "type":"GroupByKeyMergeStrategy",
                    "key":"id"
                }
            }
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"first":"a"}]})),
        (200, json!({"items":[{"id":1,"second":"b"}]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let outcome = outcome.unwrap();
    assert_eq!(http.requests.len(), 2);
    assert!(http.requests[0].url.ends_with("fields=id&fields=first"));
    assert!(http.requests[1].url.ends_with("fields=id&fields=second"));
    assert_eq!(outcome.report.pages, 2);
    assert_eq!(sink.pages.len(), 1);
    assert_eq!(
        sink.pages[0].1,
        vec![json!({"id":1,"first":"a","second":"b"})]
    );
}

#[test]
fn endpoint_discovered_properties_are_chunked_and_merged_by_key() {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields": {
            "type": "QueryProperties",
            "property_list": {
                "type": "PropertiesFromEndpoint",
                "property_field_path": ["name"],
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {"type":"HttpRequester","url_base":"https://example.invalid/","path":"fields"},
                    "record_selector": {"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
                }
            },
            "always_include_properties": ["id"],
            "property_selector": {"type": "JsonSchemaPropertySelector"},
            "property_chunking": {
                "type": "PropertyChunking",
                "property_limit_type": "property_count",
                "property_limit": 1,
                "record_merge_strategy": {"type":"GroupByKeyMergeStrategy","key":"id"}
            }
        }
    });
    connection["streams"][0]["configured_schema_properties"] =
        json!({"first": {"type": "string"}, "second": {"type": "string"}});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"name":"first"},{"name":"second"}]})),
        (200, json!({"items":[{"id":1,"first":"a"}]})),
        (200, json!({"items":[{"id":1,"second":"b"}]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    assert_eq!(http.requests.len(), 3, "one endpoint request, two chunks");
    assert!(http.requests[0].url.ends_with("/fields"));
    assert!(http.requests[1].url.ends_with("fields=id&fields=first"));
    assert!(http.requests[2].url.ends_with("fields=id&fields=second"));
    assert_eq!(
        sink.pages[0].1,
        vec![json!({"id":1,"first":"a","second":"b"})]
    );
}

#[test]
fn a_chunk_record_without_the_merge_key_is_not_silently_dropped() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields":{
            "type":"QueryProperties",
            "property_list":["first","second"],
            "always_include_properties":["id"],
            "property_chunking":{
                "type":"PropertyChunking",
                "property_limit_type":"property_count",
                "property_limit":1,
                "record_merge_strategy":{"type":"GroupByKeyMergeStrategy","key":"id"}
            }
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"first":"a"},{"first":"orphan"}]}),
        ),
        (200, json!({"items":[{"id":1,"second":"b"}]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let emitted: Vec<Value> = sink.pages.iter().flat_map(|(_, r)| r.clone()).collect();
    match outcome {
        // Either the run refuses the keyless record, or it passes it through;
        // it must never vanish while the run reports success.
        Err(_) => {}
        Ok(_) => assert!(
            emitted.iter().any(|record| record["first"] == "orphan"),
            "a record without the merge key was dropped: {emitted:?}"
        ),
    }
}

#[test]
fn grouping_partition_router_handles_group_size_boundaries_and_empty_lists() {
    for (values, group_size, expected) in [
        (json!(["a", "b"]), 1, vec!["country=a", "country=b"]),
        (json!(["a", "b"]), 2, vec!["country=a&country=b"]),
        (json!(["a", "b"]), 5, vec!["country=a&country=b"]),
        (json!([]), 2, vec![]),
    ] {
        let (mut source, mut connection) = documents();
        connection["config"] = json!({"country_ids": values});
        source["streams"][0]["retriever"]["partition_router"] = json!({
            "type":"GroupingPartitionRouter",
            "group_size":group_size,
            "underlying_partition_router":{
                "type":"ListPartitionRouter",
                "values":"{{ config.country_ids }}",
                "cursor_field":"country",
                "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"country"}
            }
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(
            (0..expected.len())
                .map(|_| (200, json!({"items":[]})))
                .collect(),
        );
        let (outcome, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        outcome.unwrap();
        let sent: Vec<&str> = http
            .requests
            .iter()
            .map(|request| request.url.rsplit('?').next().unwrap())
            .collect();
        assert_eq!(sent, expected, "group_size {group_size}");
    }
}

#[test]
fn character_limited_property_chunks_repeat_always_fields() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields":{
            "type":"QueryProperties",
            "property_list":["x","y"],
            "always_include_properties":["id"],
            "property_chunking":{
                "type":"PropertyChunking",
                "property_limit_type":"characters",
                "property_limit":4,
                "record_merge_strategy":{
                    "type":"GroupByKeyMergeStrategy",
                    "key":"id"
                }
            }
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"x":"a"}]})),
        (200, json!({"items":[{"id":1,"y":"b"}]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    assert_eq!(http.requests.len(), 2);
    assert!(http.requests[0].url.ends_with("fields=id&fields=x"));
    assert!(http.requests[1].url.ends_with("fields=id&fields=y"));
    assert_eq!(sink.pages[0].1, vec![json!({"id":1,"x":"a","y":"b"})]);
}

#[test]
fn query_properties_resolve_config_templates_before_building_requests() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"field_name":"display_name"});
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields":{
            "type":"QueryProperties",
            "property_list":["id", "{{ config['field_name'] }}"],
            "always_include_properties":["updated_at"]
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (outcome, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    outcome.unwrap();
    assert!(
        http.requests[0]
            .url
            .ends_with("fields=updated_at&fields=id&fields=display_name")
    );
}

#[test]
fn abm_date_intervals_are_driven_by_injected_clock() {
    let (mut s, mut c) = documents();
    c["config"] = json!({"start":"2026-09-26"});
    s["streams"][0]["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":{"type":"MinMaxDatetime","datetime":"{{ config['start'] }}"},"end_datetime":"{{ today_utc() }}","step":"P1D","cursor_granularity":"P1D","start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},"end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}});
    s["streams"][0]["retriever"]["requester"]["path"] =
        "{{ format_datetime(stream_interval.start_time, '%Y-%m-%d') }}".into();
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]})), (200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        http.requests[0].url,
        "https://example.invalid/2026-09-26?start=2026-09-26&end=2026-09-26"
    );
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/2026-09-27?start=2026-09-27&end=2026-09-27"
    );
}

#[test]
fn calendar_month_cursor_steps_follow_calendar_boundaries() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    connection["config"] = json!({"start":"2026-07-01"});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":{"type":"MinMaxDatetime","datetime":"{{ config['start'] }}"},
        "end_datetime":"{{ today_utc() }}", "step":"P1M",
        "cursor_granularity":"PT0.000001S",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["retriever"]["requester"]["path"] =
        "{{ stream_interval.start_time }}".into();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[]})),
        (200, json!({"items":[]})),
        (200, json!({"items":[]})),
    ]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(outcome.report.requests, 3);
    assert_eq!(
        http.requests
            .iter()
            .map(|r| r.url.as_str())
            .collect::<Vec<_>>(),
        [
            "https://example.invalid/2026-07-01?start=2026-07-01&end=2026-07-31",
            "https://example.invalid/2026-08-01?start=2026-08-01&end=2026-08-31",
            "https://example.invalid/2026-09-01?start=2026-09-01&end=2026-09-27",
        ]
    );
}

// Test-only Airbyte envelope handling. The production envelope parse is
// `runnel_airbyte::state_import::parse_stream_states`; these copies keep the golden
// tests below on their existing call shape. They are not production API.
impl ExecutionPlan {
    fn import_airbyte_stream_state(
        &self,
        state: &Value,
    ) -> std::result::Result<BTreeMap<usize, Value>, ExecutionError> {
        self.import_airbyte_state(state, false)
    }

    fn import_airbyte_read_state(
        &self,
        state: &Value,
    ) -> std::result::Result<BTreeMap<usize, Value>, ExecutionError> {
        self.import_airbyte_state(state, true)
    }

    fn import_airbyte_state(
        &self,
        state: &Value,
        allow_partial: bool,
    ) -> std::result::Result<BTreeMap<usize, Value>, ExecutionError> {
        let inputs = if self.source_document_plan.is_some() {
            parse_family_inputs(state)?
        } else {
            parse_protocol_inputs(state, allow_partial)?
        };
        self.import_stream_states(&inputs, allow_partial)
    }
}

/// The protocol envelope: one `STREAM` message or an array of them, in message order.
fn parse_protocol_inputs(
    state: &Value,
    allow_partial: bool,
) -> std::result::Result<Vec<StreamStateInput>, ExecutionError> {
    let messages = state
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(std::slice::from_ref(state));
    if !allow_partial && messages.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    messages
        .iter()
        .map(|message| {
            let message_type = message
                .get("state_type")
                .or_else(|| message.get("type"))
                .and_then(Value::as_str);
            if message_type != Some("STREAM") {
                return Err(ExecutionError::Unsupported);
            }
            let stream = message.get("stream").ok_or(ExecutionError::Configuration)?;
            let descriptor = stream
                .get("stream_descriptor")
                .and_then(crate::stream_descriptor)
                .ok_or(ExecutionError::Configuration)?;
            let cursor_state = stream
                .get("stream_state")
                .and_then(Value::as_object)
                .ok_or(ExecutionError::Configuration)?;
            Ok(StreamStateInput {
                namespace: descriptor.namespace,
                name: descriptor.name,
                cursor_state: cursor_state.clone(),
            })
        })
        .collect()
}

/// The family envelope: the stream state object sits at the top level of each message.
fn parse_family_inputs(
    state: &Value,
) -> std::result::Result<Vec<StreamStateInput>, ExecutionError> {
    let messages = state
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(std::slice::from_ref(state));
    if messages.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    messages
        .iter()
        .map(|message| {
            let cursor_state = message
                .get("stream_state")
                .and_then(Value::as_object)
                .ok_or(ExecutionError::Configuration)?;
            let descriptor = message
                .get("stream")
                .and_then(|stream| stream.get("stream_descriptor"))
                .and_then(crate::stream_descriptor)
                .ok_or(ExecutionError::Configuration)?;
            Ok(StreamStateInput {
                namespace: descriptor.namespace,
                name: descriptor.name,
                cursor_state: cursor_state.clone(),
            })
        })
        .collect()
}

#[test]
fn import_state_error_matrix() {
    // `single`: one incremental `items` stream on a datetime cursor (the first import test's plan).
    let single = {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor",
            "cursor_field":"updated_at",
            "datetime_format":"%Y-%m-%d",
            "cursor_datetime_formats":["%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ"],
            "start_datetime":{"type":"MinMaxDatetime", "datetime":"2020-01-01"},
            "end_datetime":"{{ today_utc() }}",
            "start_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"start"},
            "end_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"end"}
        });
        compile(&source, &connection).unwrap()
    };
    // `mixed`: incremental `items` plus full-refresh `other` (the protocol-read test's plan).
    let mixed = {
        let (mut source, mut connection) = documents();
        source["streams"] = json!([stream("items"), stream("other")]);
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor",
            "cursor_field":"updated_at",
            "datetime_format":"%Y-%m-%d",
            "cursor_datetime_formats":["%Y-%m-%d"],
            "start_datetime":"2020-01-01"
        });
        connection["streams"] = json!([
            {"name":"items","sync_mode":"incremental"},
            {"name":"other","sync_mode":"full_refresh"}
        ]);
        compile(&source, &connection).unwrap()
    };
    let valid = json!({"updated_at":"2026-09-27T12:30:00Z"});
    let imported = BTreeMap::from([(0, json!("2026-09-27T12:30:00Z"))]);
    // The mixed plan's cursor format is `%Y-%m-%d` only, so its rows use a day value.
    let day = json!({"updated_at":"2026-09-27"});
    let day_imported = BTreeMap::from([(0, json!("2026-09-27"))]);
    let stream_message = |name: &str, stream_state: Value| json!({"type":"STREAM","stream":{"stream_descriptor":{"name":name},"stream_state":stream_state}});
    let items = |stream_state: Value| stream_message("items", stream_state);
    // (label, plan, input, allow_partial, expected). Partial rows call the read import.
    type Row<'a> = (
        &'a str,
        &'a ExecutionPlan,
        Value,
        bool,
        std::result::Result<BTreeMap<usize, Value>, ExecutionError>,
    );
    let rows: Vec<Row> = vec![
        (
            "valid",
            &single,
            items(valid.clone()),
            false,
            Ok(imported.clone()),
        ),
        (
            "type absent",
            &single,
            json!({"stream":{"stream_descriptor":{"name":"items"},"stream_state":valid}}),
            false,
            Err(ExecutionError::Unsupported),
        ),
        (
            "state_type GLOBAL",
            &single,
            json!({"state_type":"GLOBAL","global":{"shared_state":{}}}),
            false,
            Err(ExecutionError::Unsupported),
        ),
        (
            "missing stream",
            &single,
            json!({"type":"STREAM"}),
            false,
            Err(ExecutionError::Configuration),
        ),
        (
            "missing descriptor",
            &single,
            json!({"type":"STREAM","stream":{"stream_state":valid}}),
            false,
            Err(ExecutionError::Configuration),
        ),
        (
            "stream_state array",
            &single,
            items(json!([valid])),
            false,
            Err(ExecutionError::Configuration),
        ),
        (
            "unknown stream",
            &single,
            stream_message("other", valid.clone()),
            false,
            Err(ExecutionError::Configuration),
        ),
        (
            "duplicate stream",
            &mixed,
            json!([items(day.clone()), items(day.clone())]),
            true,
            Err(ExecutionError::Collision),
        ),
        (
            "full-refresh stream",
            &mixed,
            stream_message("other", day.clone()),
            true,
            Err(ExecutionError::Unsupported),
        ),
        (
            "empty array",
            &single,
            json!([]),
            false,
            Err(ExecutionError::Configuration),
        ),
        (
            "more messages than selected",
            &single,
            json!([items(valid.clone()), items(valid.clone())]),
            false,
            Err(ExecutionError::Configuration),
        ),
        (
            "state_type and type both present",
            &single,
            json!({"state_type":"STREAM","type":"GLOBAL","stream":{"stream_descriptor":{"name":"items"},"stream_state":valid}}),
            false,
            Ok(imported.clone()),
        ),
        (
            "partial not allowed",
            &mixed,
            items(day.clone()),
            false,
            Err(ExecutionError::Configuration),
        ),
        (
            "partial allowed",
            &mixed,
            items(day.clone()),
            true,
            Ok(day_imported.clone()),
        ),
        (
            "family-shaped message to a standard plan",
            &single,
            json!({"stream_state":valid,"stream":{"stream_descriptor":{"name":"items"}}}),
            false,
            Err(ExecutionError::Unsupported),
        ),
    ];
    for (label, plan, input, allow_partial, expected) in rows {
        let actual = if allow_partial {
            plan.import_airbyte_read_state(&input)
        } else {
            plan.import_airbyte_stream_state(&input)
        };
        assert_eq!(actual, expected, "row: {label}");
    }
}

#[test]
fn imports_airbyte_per_stream_state_only_when_cursor_identity_and_value_match() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ"],
        "start_datetime":{"type":"MinMaxDatetime", "datetime":"2020-01-01"},
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"start"},
        "end_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"end"}
    });
    let plan = compile(&source, &connection).unwrap();
    let airbyte_state = json!({
        "type":"STREAM",
        "stream":{
            "stream_descriptor":{"name":"items"},
            "stream_state":{"updated_at":"2026-09-27T12:30:00Z"}
        }
    });
    let imported = plan.import_airbyte_stream_state(&airbyte_state).unwrap();
    assert_eq!(
        imported,
        BTreeMap::from([(0, json!("2026-09-27T12:30:00Z"))])
    );

    let mismatched_key = json!({
        "type":"STREAM",
        "stream":{
            "stream_descriptor":{"name":"items"},
            "stream_state":{"created_at":"2026-09-27"}
        }
    });
    assert_eq!(
        plan.import_airbyte_stream_state(&mismatched_key),
        Err(ExecutionError::Configuration)
    );
    let global_state = json!({"type":"GLOBAL", "global":{"shared_state":{}}});
    assert_eq!(
        plan.import_airbyte_stream_state(&global_state),
        Err(ExecutionError::Unsupported)
    );
}

#[test]
fn protocol_read_state_accepts_partial_stream_checkpoints_for_mixed_sync_modes() {
    let (mut source, mut connection) = documents();
    source["streams"] = json!([stream("items"), stream("other")]);
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d"],
        "start_datetime":"2020-01-01"
    });
    connection["streams"] = json!([
        {"name":"items","sync_mode":"incremental"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let stream_state = json!({
        "state_type":"STREAM",
        "stream":{
            "stream_descriptor":{"name":"items"},
            "stream_state":{"updated_at":"2026-09-27"}
        }
    });

    assert_eq!(
        plan.import_airbyte_read_state(&stream_state).unwrap(),
        BTreeMap::from([(0, json!("2026-09-27"))])
    );
    assert!(
        plan.import_airbyte_read_state(&json!([]))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        plan.import_airbyte_stream_state(&stream_state),
        Err(ExecutionError::Configuration)
    );
    let full_refresh_state = json!({
        "state_type":"STREAM",
        "stream":{
            "stream_descriptor":{"name":"other"},
            "stream_state":{"updated_at":"2026-09-27"}
        }
    });
    assert_eq!(
        plan.import_airbyte_read_state(&full_refresh_state),
        Err(ExecutionError::Unsupported)
    );
}

#[test]
fn imports_airbyte_per_partition_state_and_rejects_unknown_or_duplicate_partitions() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    connection["config"] = json!({"country_ids":["a","b"]});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d"],
        "start_datetime":{"type":"MinMaxDatetime", "datetime":"2020-01-01"},
        "end_datetime":"{{ today_utc() }}"
    });
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter",
        "values":"{{ config.country_ids }}",
        "cursor_field":"country",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"country"}
    });
    let plan = compile(&source, &connection).unwrap();
    let state = |countries: &[(&str, &str)]| {
        json!({
            "type":"STREAM",
            "stream":{
                "stream_descriptor":{"name":"items"},
                "stream_state":{
                    "use_global_cursor":false,
                    "states":countries.iter().map(|(country, date)| json!({
                        "partition":{"country":country},
                        "cursor":{"updated_at":date}
                    })).collect::<Vec<_>>()
                }
            }
        })
    };
    let imported = plan
        .import_airbyte_stream_state(&state(&[("a", "2026-09-20"), ("b", "2026-09-21")]))
        .unwrap();
    let partitions = imported[&0].as_object().unwrap();
    assert_eq!(partitions.len(), 2);
    assert!(
        partitions.contains_key(
            &super::cursor::partition_state_key(&serde_json::Map::from_iter([(
                "country".into(),
                json!("a"),
            )]))
            .unwrap()
        )
    );

    assert_eq!(
        plan.import_airbyte_stream_state(&state(&[("not-configured", "2026-09-20")])),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        plan.import_airbyte_stream_state(&state(&[("a", "2026-09-20"), ("a", "2026-09-21")])),
        Err(ExecutionError::Collision)
    );
}

#[test]
fn imports_declared_legacy_per_partition_state_atomically() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    connection["config"] = json!({"country_ids":["a","b"]});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d"],
        "start_datetime":{"type":"MinMaxDatetime", "datetime":"2020-01-01"},
        "end_datetime":"{{ today_utc() }}"
    });
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter",
        "values":"{{ config.country_ids }}",
        "cursor_field":"country",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"country"}
    });
    source["streams"][0]["state_migrations"] = json!([
        {"type":"LegacyToPerPartitionStateMigration"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let stream_message = |stream_state| {
        json!({
            "type":"STREAM",
            "stream":{
                "stream_descriptor":{"name":"items"},
                "stream_state":stream_state
            }
        })
    };
    let migrated = plan
        .import_airbyte_stream_state(&stream_message(json!({
            "a":{"updated_at":"2026-09-20"},
            "b":{"updated_at":"2026-09-21"}
        })))
        .unwrap();
    let modern = plan
        .import_airbyte_stream_state(&stream_message(json!({
            "states":[
                {"partition":{"country":"a"},"cursor":{"updated_at":"2026-09-20"}},
                {"partition":{"country":"b"},"cursor":{"updated_at":"2026-09-21"}}
            ]
        })))
        .unwrap();
    assert_eq!(migrated, modern);

    assert_eq!(
        plan.import_airbyte_stream_state(&stream_message(json!({
            "a":{"updated_at":"2026-09-20"},
            "b":{"updated_at":"2026-09-21","unexpected":"reject the whole map"}
        }))),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        plan.import_airbyte_stream_state(&stream_message(json!({
            "a":{"updated_at":"not-a-date"}
        }))),
        Err(ExecutionError::Response)
    );

    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("state_migrations");
    let undeclared = compile(&source, &connection).unwrap();
    assert_eq!(
        undeclared.import_airbyte_stream_state(&stream_message(json!({
            "a":{"updated_at":"2026-09-20"}
        }))),
        Err(ExecutionError::Configuration)
    );

    let (mut parent_source, mut parent_connection) = documents();
    parent_connection["streams"][0]["sync_mode"] = json!("incremental");
    parent_source["streams"][0]["incremental_sync"] =
        source["streams"][0]["incremental_sync"].clone();
    parent_source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig",
            "stream":stream("parent"),
            "parent_key":"id",
            "partition_field":"parent_id",
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"parent_id"}
        }]
    });
    parent_source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("parent"));
    parent_source["streams"][0]["state_migrations"] = json!([
        {"type":"LegacyToPerPartitionStateMigration"}
    ]);
    parent_connection["streams"] = json!([{"name":"items","sync_mode":"incremental"}]);
    let parent_plan = compile(&parent_source, &parent_connection).unwrap();
    let parent_state = stream_message(json!({"9":{"updated_at":"2026-09-20"}}));
    let parent_imported = parent_plan
        .import_airbyte_stream_state(&parent_state)
        .unwrap();
    assert_eq!(parent_imported[&0].as_object().unwrap().len(), 1);

    let mut too_many = serde_json::Map::new();
    for index in 0..=10_000 {
        too_many.insert(
            format!("partition-{index}"),
            json!({"updated_at":"2026-09-20"}),
        );
    }
    assert_eq!(
        plan.import_airbyte_stream_state(&stream_message(Value::Object(too_many))),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn legacy_partition_state_migration_rejects_unsupported_declarations() {
    let (mut source, connection) = documents();
    source["streams"][0]["state_migrations"] = json!([
        {"type":"CustomStateMigration","class_name":"example.Migration"}
    ]);
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );

    source["streams"][0]["state_migrations"] = json!([
        {"type":"LegacyToPerPartitionStateMigration"}
    ]);
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );
}

#[test]
fn imported_partition_cursors_resume_and_advance_independently() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    connection["config"] = json!({"country_ids":["a","b"]});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d"],
        "start_datetime":{"type":"MinMaxDatetime", "datetime":"2020-01-01"},
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter",
        "values":"{{ config.country_ids }}",
        "cursor_field":"country",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"country"}
    });
    let mut plan = compile(&source, &connection).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "0.1.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let state = json!({
        "type":"STREAM",
        "stream":{
            "stream_descriptor":{"name":"items"},
            "stream_state":{
                "use_global_cursor":false,
                "states":[
                    {"partition":{"country":"a"},"cursor":{"updated_at":"2026-09-20"}},
                    {"partition":{"country":"b"},"cursor":{"updated_at":"2026-09-21"}}
                ]
            }
        }
    });
    let imported = plan.import_airbyte_stream_state(&state).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"updated_at":"2026-09-22"}]})),
        (200, json!({"items":[{"id":2,"updated_at":"2026-09-23"}]})),
    ]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            imported,
            true,
            None,
            None,
        )
        .unwrap();

    assert!(http.requests[0].url.contains("country=a"));
    assert!(http.requests[0].url.contains("start=2026-09-20"));
    assert!(http.requests[1].url.contains("country=b"));
    assert!(http.requests[1].url.contains("start=2026-09-21"));
    let next = outcome.next_cursor_states[&0].as_object().unwrap();
    let key_a = super::cursor::partition_state_key(&serde_json::Map::from_iter([(
        "country".into(),
        json!("a"),
    )]))
    .unwrap();
    let key_b = super::cursor::partition_state_key(&serde_json::Map::from_iter([(
        "country".into(),
        json!("b"),
    )]))
    .unwrap();
    assert_eq!(next[&key_a], json!("2026-09-22"));
    assert_eq!(next[&key_b], json!("2026-09-23"));
    let checkpoints = plan.selected_cursor_checkpoints(&outcome).unwrap();
    assert_eq!(
        checkpoints[&0].schema_version,
        crate::commit::PARTITIONED_CURSOR_STATE_SCHEMA_VERSION
    );
    assert_eq!(checkpoints[&0].value, outcome.next_cursor_states[&0]);
}

fn imported_state_documents(partitioned: bool) -> (Value, Value) {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    connection["config"] = json!({"country_ids":["a","b"]});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d"],
        "start_datetime":{"type":"MinMaxDatetime", "datetime":"2020-01-01"},
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    if partitioned {
        source["streams"][0]["retriever"]["partition_router"] = json!({
            "type":"ListPartitionRouter",
            "values":"{{ config.country_ids }}",
            "cursor_field":"country",
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"country"}
        });
    }
    (source, connection)
}

fn run_with_imported_state(
    plan: &ExecutionPlan,
    http: &mut Http,
    imported: BTreeMap<usize, Value>,
) -> ExecutionOutcome {
    plan.execute_with_cursor_state(
        http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        imported,
        true,
        None,
        None,
    )
    .unwrap()
}

#[test]
fn an_imported_scalar_cursor_resumes_the_next_run_and_unparseable_values_are_rejected() {
    let (source, connection) = imported_state_documents(false);
    let mut plan = compile(&source, &connection).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "0.1.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let state = |value: &str| {
        json!({
            "type":"STREAM",
            "stream":{"stream_descriptor":{"name":"items"},"stream_state":{"updated_at":value}}
        })
    };
    let imported = plan
        .import_airbyte_stream_state(&state("2026-09-20"))
        .unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"updated_at":"2026-09-22"}]}),
    )]);
    let outcome = run_with_imported_state(&plan, &mut http, imported);
    assert!(
        http.requests[0].url.contains("start=2026-09-20"),
        "{}",
        http.requests[0].url
    );
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-22"));
    for value in ["not-a-date", "2026-13-45", ""] {
        assert!(
            plan.import_airbyte_stream_state(&state(value)).is_err(),
            "{value:?} must not import"
        );
    }
}

#[test]
fn a_partition_missing_from_imported_state_starts_at_the_configured_start() {
    let (source, connection) = imported_state_documents(true);
    let mut plan = compile(&source, &connection).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "0.1.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let only_a = json!({
        "type":"STREAM",
        "stream":{
            "stream_descriptor":{"name":"items"},
            "stream_state":{"use_global_cursor":false,"states":[
                {"partition":{"country":"a"},"cursor":{"updated_at":"2026-09-20"}}
            ]}
        }
    });
    let imported = plan.import_airbyte_stream_state(&only_a).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"updated_at":"2026-09-22"}]})),
        (200, json!({"items":[{"id":2,"updated_at":"2026-09-23"}]})),
    ]);
    run_with_imported_state(&plan, &mut http, imported);
    assert!(http.requests[0].url.contains("country=a"));
    assert!(http.requests[0].url.contains("start=2026-09-20"));
    assert!(http.requests[1].url.contains("country=b"));
    assert!(
        http.requests[1].url.contains("start=2020-01-01"),
        "a new partition must start at the configured start: {}",
        http.requests[1].url
    );
}

#[test]
fn global_or_malformed_partition_state_is_rejected() {
    let (source, connection) = imported_state_documents(true);
    let mut plan = compile(&source, &connection).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "0.1.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let wrap = |stream_state: Value| json!({"type":"STREAM","stream":{"stream_descriptor":{"name":"items"},"stream_state":stream_state}});
    for stream_state in [
        json!({"use_global_cursor":true,"state":{"updated_at":"2026-09-20"},"states":[]}),
        json!({"use_global_cursor":false,"states":"not-a-list"}),
        json!({"use_global_cursor":false,"states":[{"partition":{"country":"a"}}]}),
        json!({"use_global_cursor":false,"states":[{"cursor":{"updated_at":"2026-09-20"}}]}),
        json!({"use_global_cursor":false,"states":[{"partition":{"country":"a"},"cursor":{"updated_at":"bad"}}]}),
    ] {
        assert!(
            plan.import_airbyte_stream_state(&wrap(stream_state.clone()))
                .is_err(),
            "{stream_state}"
        );
    }
}

#[test]
fn substream_state_import_checks_resolved_parent_partition_membership() {
    let (mut source, mut connection) = documents();
    let parent = stream("parent");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d"],
        "start_datetime":{"type":"MinMaxDatetime", "datetime":"2020-01-01"},
        "end_datetime":"{{ today_utc() }}"
    });
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig",
            "stream":parent,
            "parent_key":"id",
            "partition_field":"parent",
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"parent"}
        }]
    });
    source["streams"].as_array_mut().unwrap().push(parent);
    connection["streams"] = json!([{"name":"items","sync_mode":"incremental"}]);
    let plan = compile(&source, &connection).unwrap();
    let airbyte_state = |parent_ids: &[i64]| {
        json!({
            "type":"STREAM",
            "stream":{
                "stream_descriptor":{"name":"items"},
                "stream_state":{
                    "use_global_cursor":false,
                    "states":parent_ids.iter().map(|parent_id| json!({
                        "partition":{"parent":parent_id},
                        "cursor":{"updated_at":"2026-09-20"}
                    })).collect::<Vec<_>>()
                }
            }
        })
    };
    let known = plan
        .import_airbyte_stream_state(&airbyte_state(&[9, 10]))
        .unwrap();
    assert!(plan.imported_state_needs_partition_resolution(&known));

    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":9},{"id":10}]})),
        (200, json!({"items":[{"id":1,"updated_at":"2026-09-22"}]})),
    ]);
    let report = plan
        .validate_imported_partitions(
            &known,
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(report.checked_streams, 1);
    assert_eq!(http.requests.len(), 2);

    let unknown = plan
        .import_airbyte_stream_state(&airbyte_state(&[9, 11]))
        .unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":9},{"id":10}]})),
        (200, json!({"items":[{"id":1,"updated_at":"2026-09-22"}]})),
    ]);
    assert!(matches!(
        plan.validate_imported_partitions(
            &unknown,
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            &BTreeMap::new(),
        ),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn datetime_cursor_aliases_must_match_the_selected_stream_and_requester() {
    let (mut source, connection) = documents();
    let cursor = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01",
        "incremental_cursor":"date", "name":"items", "path":"items"
    });
    source["streams"][0]["incremental_sync"] = cursor.clone();
    compile(&source, &connection).unwrap();

    for (alias, contradictory_value) in [
        ("incremental_cursor", "timestamp"),
        ("name", "other_stream"),
        ("path", "different_path"),
    ] {
        let mut source = source.clone();
        source["streams"][0]["incremental_sync"] = cursor.clone();
        source["streams"][0]["incremental_sync"][alias] = contradictory_value.into();
        assert!(
            compile(&source, &connection).is_err(),
            "accepted mismatched alias {alias}"
        );
    }
}

#[test]
fn incrementing_count_cursor_compares_large_integer_values_exactly() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"IncrementingCountCursor",
        "cursor_field":"sequence",
        "start_value":0
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[
            {"id":1,"sequence":"9007199254740993"},
            {"id":2,"sequence":"90071992547409930"},
            {"id":3,"sequence":"9007199254740994"}
        ]}),
    )]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(outcome.next_cursor_state, Some(json!("90071992547409930")));
    assert_eq!(
        outcome.cursor_state_kinds[&0],
        crate::commit::CursorStateKind::Incrementing
    );
}

#[test]
fn state_delegating_stream_selects_full_or_incremental_branch_from_committed_state() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    let cursor = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01"
    });
    let mut full = stream("items");
    full["incremental_sync"] = cursor.clone();
    let mut incremental = full.clone();
    incremental["retriever"]["requester"]["path"] = json!("delta");
    source["streams"][0] = json!({
        "type":"StateDelegatingStream",
        "name":"items",
        "full_refresh_stream":full,
        "incremental_stream":incremental
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1,"date":"2026-09-27"}]}))]);
    let mut full_sink = Sink::default();
    let full_result = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut full_sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(full_result.report.state_delegations[&0], "full_refresh");
    assert!(http.requests[0].url.ends_with("items"));

    let mut http = Http::new(vec![(200, json!({"items":[{"id":2,"date":"2026-09-28"}]}))]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-27"))]),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!(outcome.report.state_delegations[&0], "incremental");
    assert!(http.requests[0].url.ends_with("delta"));
}

#[test]
fn state_delegating_api_retention_period_falls_back_to_full_refresh_for_old_or_unparseable_state() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    let mut full = stream("items");
    full["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    let mut incremental = full.clone();
    incremental["retriever"]["requester"]["path"] = json!("delta");
    source["streams"][0] = json!({
        "type":"StateDelegatingStream",
        "name":"items",
        "full_refresh_stream":full,
        "incremental_stream":incremental,
        "api_retention_period":"P7D"
    });
    let plan = compile(&source, &connection).unwrap();
    // The test clock reads 2026-09-27: a week of retention keeps 2026-09-26 and
    // drops 2026-09-10; a value that is not a date cannot be trusted either.
    for (state, branch, start) in [
        ("2026-09-26", "incremental", "start=2026-09-26"),
        // The full-refresh branch rereads from its configured start.
        ("2026-09-10", "full_refresh", "start=2026-09-01"),
        ("not-a-date", "full_refresh", "start=2026-09-01"),
    ] {
        let mut http = Http::new(vec![(200, json!({"items":[]}))]);
        let outcome = plan
            .execute_with_cursor_state(
                &mut http,
                &mut Secrets::default(),
                &mut Time::default(),
                &mut Sink::default(),
                &Limits::default(),
                Mode::Extract,
                &BTreeMap::new(),
                BTreeMap::from([(0, json!(state))]),
                true,
                None,
                None,
            )
            .unwrap_or_else(|error| panic!("state {state}: {error:?}"));
        assert_eq!(
            outcome.report.state_delegations[&0], branch,
            "state {state}"
        );
        assert!(
            http.requests[0].url.contains(start),
            "state {state}: {}",
            http.requests[0].url
        );
    }
}

#[test]
fn no_state_lookback_stays_at_configured_start_and_future_end_is_capped() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"days":2});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-26",
        "end_datetime":"2026-10-10", "step":"P1D",
        "cursor_granularity":"P1D", "lookback_window":"P{{ config['days'] }}D",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]})), (200, json!({"items":[]}))]);
    let report = run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap()
        .report;
    assert_eq!((report.requests, report.partitions), (2, 2));
    assert!(http.requests[0].url.ends_with("start=2026-09-26"));
    assert!(http.requests[1].url.ends_with("start=2026-09-27"));

    source["streams"][0]["incremental_sync"]["start_datetime"] = "2026-10-01".into();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![]);
    let report = run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap()
        .report;
    assert_eq!((report.requests, report.partitions), (0, 0));

    // A saved cursor already past `end_datetime` also describes an empty range (0 requests).
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"]["start_datetime"] = "2026-09-01".into();
    source["streams"][0]["incremental_sync"]["end_datetime"] = "2026-09-20".into();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-25"))]),
            true,
            None,
            None,
        )
        .unwrap();
    assert_eq!((outcome.report.requests, outcome.report.partitions), (0, 0));
}

#[test]
fn incremental_execution_resumes_with_lookback_and_returns_typed_maximum() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01",
        "end_datetime":"2026-09-28", "lookback_window":"P2D",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"date":"2026-09-25"},{"id":2,"date":"2026-09-27"},{"id":3,"date":"2026-09-27"}]}),
    )]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2026-09-26"))]),
            true,
            None,
            None,
        )
        .unwrap();
    assert!(http.requests[0].url.ends_with("start=2026-09-24"));
    assert_eq!(outcome.next_cursor_state, Some(json!("2026-09-27")));
    assert_eq!(sink.pages[0].1.len(), 3);
}

#[test]
fn a_global_substream_cursor_keeps_one_value_for_every_partition() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter","values":["a","b"],"cursor_field":"folder"
    });
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2020-01-01","end_datetime":"2026-09-28",
        "global_substream_cursor":true,
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"date":"2026-09-22"}]})),
        (200, json!({"items":[{"id":2,"date":"2026-09-25"}]})),
    ]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            // A scalar, not a map keyed by partition.
            BTreeMap::from([(0, json!("2026-09-20"))]),
            true,
            None,
            None,
        )
        .unwrap();
    // Both partitions start from the one stored value, and the newest record of either becomes it.
    assert!(
        http.requests[0].url.contains("start=2026-09-20"),
        "{}",
        http.requests[0].url
    );
    assert!(
        http.requests[1].url.contains("start=2026-09-20"),
        "{}",
        http.requests[1].url
    );
    assert_eq!(
        outcome.next_cursor_states.get(&0),
        Some(&json!("2026-09-25"))
    );
}

#[test]
fn a_template_may_read_a_slice_key_or_parameter_the_stream_does_not_declare() {
    // As in the CDK, where such a name is undefined and renders as nothing: ynab's
    // `stream_partition.category_id` with no router, flexport's `parameters.path`, insightly's
    // `stream_interval['start_date']`, opsgenie's `stream_partition['id']` beside `user_id`.
    let (mut s, c) = documents();
    let requester = &mut s["streams"][0]["retriever"]["requester"];
    requester["path"] = json!("items/{{ stream_partition.nope }}{{ parameters.path }}");
    requester["request_parameters"] = json!({"a":"{{ stream_interval['start_date'] }}","b":"x"});
    let plan = compile(&s, &c).expect("undeclared reads compile");
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(http.requests[0].url, "https://example.invalid/items/?b=x");
}

#[test]
fn a_cursor_token_may_be_assigned_into_a_nested_body_path() {
    // linear and stigg send the cursor inside GraphQL `variables`: a `field_path` option assigns it
    // there, over what the body declares, and a token that is wholly a dict is that object.
    let (mut s, c) = documents();
    let retriever = &mut s["streams"][0]["retriever"];
    retriever["requester"]["http_method"] = json!("POST");
    retriever["requester"]["request_body_json"] =
        json!({"query":"q","variables":{"first":2,"after":null}});
    retriever["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response['next'] }}","stop_condition":"{{ not response['next'] }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"body_json","field_path":["variables","after"]}
    });
    let plan = compile(&s, &c).expect("a nested token path compiles");
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"next":"c1"})),
        (200, json!({"items":[{"id":2}],"next":null})),
    ]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    let second: Value = serde_json::from_slice(http.requests[1].body.as_ref().unwrap()).unwrap();
    assert_eq!(second["variables"], json!({"first":2,"after":"c1"}));
    let first: Value = serde_json::from_slice(http.requests[0].body.as_ref().unwrap()).unwrap();
    assert_eq!(first["variables"], json!({"first":2,"after":null}));
}

#[test]
fn an_api_key_token_may_read_two_secrets_with_short_text_between() {
    // coassemble: `COASSEMBLE-V1-SHA256 UserId={{ ... }}, UserToken={{ ... }}`.
    let (mut s, mut c) = documents();
    s["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"ApiKeyAuthenticator",
        "api_token":"V1 UserId={{ config['uid'] }}, UserToken={{ config['tok'] }}",
        "inject_into":{"type":"RequestOption","field_name":"Authorization","inject_into":"header"}
    });
    c["secrets"] = json!({
        "uid":"projects/test/secrets/key/versions/7",
        "tok":"projects/test/secrets/key/versions/7"
    });
    let plan = compile(&s, &c).expect("a two-secret token compiles");
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        http.requests[0].headers["authorization"],
        "V1 UserId=SECRET-canary, UserToken=SECRET-canary"
    );
    // A secret-looking run of text around the reads is not accepted.
    s["streams"][0]["retriever"]["requester"]["authenticator"]["api_token"] =
        json!("abcdefghijklmnopqrstuvwxyz0123 {{ config['uid'] }}");
    assert!(compile(&s, &c).is_err());
}

#[test]
fn an_api_key_may_travel_in_a_form_body() {
    // canny: `inject_into: body_data` puts the key in a form field of a POST, to the API's own
    // fixed host. The key is still the secret the connection references.
    let (mut s, mut c) = documents();
    let requester = &mut s["streams"][0]["retriever"]["requester"];
    requester["http_method"] = json!("POST");
    requester["authenticator"] = json!({
        "type":"ApiKeyAuthenticator",
        "api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","field_name":"apiKey","inject_into":"body_data"}
    });
    c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/7"});
    let plan = compile(&s, &c).expect("a form-body API key compiles");
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let mut secrets = Secrets::default();
    plan.execute(
        &mut http,
        &mut secrets,
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        http.requests[0].body.as_deref(),
        Some("apiKey=SECRET-canary".as_bytes())
    );
    assert_eq!(
        http.requests[0].headers["content-type"],
        "application/x-www-form-urlencoded"
    );
    // Beside a JSON body the key has no form to join: refused.
    s["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({"a":"b"});
    assert!(compile(&s, &c).is_err());
}

#[test]
fn a_string_request_body_data_is_sent_as_written_once_rendered() {
    // senseforce: a JSON-looking text with a stray trailing `/`, sent with the manifest's own
    // Content-Type and no content type added or checked.
    let (mut s, mut c) = documents();
    let requester = &mut s["streams"][0]["retriever"]["requester"];
    requester["http_method"] = json!("POST");
    requester["request_headers"] = json!({"Content-Type":"application/json"});
    requester["request_body_data"] = json!("[{\"id\": {{ config['n'] | int * 2 }} }]/\n");
    c["config"] = json!({"n": 21});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(
        http.requests[0].body.as_deref(),
        Some("[{\"id\": 42 }]/\n".as_bytes())
    );
}

#[test]
fn a_body_text_that_is_a_whole_literal_is_that_object_as_the_cdk_reads_it() {
    let (mut s, c) = documents();
    let requester = &mut s["streams"][0]["retriever"]["requester"];
    requester["http_method"] = json!("POST");
    requester["request_body_json"] = json!({
        "groupBy": "[ 'country' ]",
        "selector": "{ \"orderBy\": [ { \"field\": \"a\" } ] }",
        "note": "plain text"
    });
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    let body: Value = serde_json::from_slice(http.requests[0].body.as_ref().unwrap()).unwrap();
    assert_eq!(
        body,
        json!({"groupBy":["country"],"selector":{"orderBy":[{"field":"a"}]},"note":"plain text"})
    );
}

#[test]
fn a_cursor_granularity_may_be_zero_or_whole_months() {
    // `PT0S` (quickbooks, twitter): windows share their boundary day. `P1M` beside a `P1M` step
    // (app-store-connect) makes each window one instant, as the CDK computes `next - granularity`.
    for (step, granularity, end, windows) in [
        (
            "P1D",
            "PT0S",
            "2024-01-03",
            vec!["2024-01-01", "2024-01-02", "2024-01-03"],
        ),
        (
            "P1M",
            "P1M",
            "2024-03-01",
            vec!["2024-01-01", "2024-02-01", "2024-03-01"],
        ),
    ] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "datetime_format":"%Y-%m-%d", "start_datetime":"2024-01-01",
            "end_datetime":end, "step":step, "cursor_granularity":granularity,
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[]})); windows.len()]);
        let mut sink = Sink::default();
        plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2024-01-01"))]),
            true,
            None,
            None,
        )
        .unwrap();
        let starts: Vec<&str> = http
            .requests
            .iter()
            .map(|request| request.url.rsplit("start=").next().unwrap())
            .collect();
        assert_eq!(starts, windows, "{step} {granularity}");
    }
}

#[test]
fn a_step_of_whole_months_or_years_slices_by_the_calendar() {
    // auth0 writes `P1Y`; the window ends the day before the next begins (granularity P1D).
    for (step, windows) in [
        ("P1Y", vec!["2024-01-01", "2025-01-01"]),
        (
            "P6M",
            vec!["2024-01-01", "2024-07-01", "2025-01-01", "2025-07-01"],
        ),
    ] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "datetime_format":"%Y-%m-%d", "start_datetime":"2024-01-01",
            "end_datetime":"2025-12-31", "step":step, "cursor_granularity":"P1D",
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[]})); windows.len()]);
        let mut sink = Sink::default();
        plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!("2024-01-01"))]),
            true,
            None,
            None,
        )
        .unwrap();
        let starts: Vec<&str> = http
            .requests
            .iter()
            .map(|request| request.url.rsplit("start=").next().unwrap())
            .collect();
        assert_eq!(starts, windows, "{step}");
    }
}

#[test]
fn a_lookback_window_may_be_calendar_months_as_isodate_keeps_them() {
    // brex and timely write `P1M`: a month of the calendar, not 30 days, with a month's end
    // clamped as `relativedelta` clamps it.
    for (lookback, state, expected_start) in [
        ("P1M", "2026-09-27", "2026-08-27"),
        ("P1M", "2026-03-31", "2026-02-28"),
        ("P1M1D", "2026-09-27", "2026-08-26"),
        ("P1Y", "2026-09-27", "2025-09-27"),
        ("P2D", "2026-09-27", "2026-09-25"),
    ] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "datetime_format":"%Y-%m-%d", "start_datetime":"2020-01-01",
            "end_datetime":"2026-09-28", "lookback_window":lookback,
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1,"date":"2026-09-27"}]}))]);
        let mut sink = Sink::default();
        plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::from([(0, json!(state))]),
            true,
            None,
            None,
        )
        .unwrap();
        assert!(
            http.requests[0]
                .url
                .ends_with(&format!("start={expected_start}")),
            "{lookback} {state}: {}",
            http.requests[0].url
        );
    }
    // A negative or absurd span is refused.
    for refused in ["P1.5M", "P101Y", "-P1M"] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "datetime_format":"%Y-%m-%d", "start_datetime":"2020-01-01",
            "lookback_window":refused
        });
        assert!(compile(&source, &connection).is_err(), "{refused}");
    }
}

#[test]
fn a_cursor_format_may_carry_plain_text_around_a_known_format() {
    // retailexpress writes `created_on:gte:` before the date, shipstation a literal `0` after
    // the microseconds; Python's strftime and strptime keep both as written.
    for (format, start, record, request, state) in [
        (
            "created_on:gte:%Y-%m-%dT%H:%M:%S%z",
            "2026-09-01T00:00:00+0000",
            "created_on:gte:2026-09-27T10:00:00+0000",
            "created_on:gte:2026-09-01T00:00:00+0000",
            "created_on:gte:2026-09-27T10:00:00+0000",
        ),
        (
            "%Y-%m-%dT%H:%M:%S.%f0",
            "2026-09-01T00:00:00.0000000",
            "2026-09-27T10:11:12.1234560",
            "2026-09-01T00:00:00.0000000",
            "2026-09-27T10:11:12.1234560",
        ),
    ] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "cursor_datetime_formats":[format], "datetime_format":format,
            "start_datetime":{"type":"MinMaxDatetime","datetime":start,"datetime_format":format},
            "end_datetime":{"type":"MinMaxDatetime","datetime":"2026-09-28T00:00:00+0000","datetime_format":"%Y-%m-%dT%H:%M:%S%z"},
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since"}
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1,"date":record}]}))]);
        let mut sink = Sink::default();
        let outcome = plan
            .execute_with_cursor_state(
                &mut http,
                &mut Secrets::default(),
                &mut Time::default(),
                &mut sink,
                &Limits::default(),
                Mode::Extract,
                &BTreeMap::new(),
                BTreeMap::new(),
                true,
                None,
                None,
            )
            .unwrap();
        let url = url::Url::parse(&http.requests[0].url).unwrap();
        let since: Vec<_> = url.query_pairs().filter(|(k, _)| k == "since").collect();
        assert_eq!(since[0].1, request, "{format}");
        assert_eq!(outcome.next_cursor_state, Some(json!(state)), "{format}");
    }
    // Text with a `%` of its own, a template, or a format that is not around a known one stays out.
    for refused in ["created_on:%Q", "{{ x }}%Y-%m-%d", "%Y-%m-%d%", "only text"] {
        let (mut source, mut connection) = documents();
        connection["streams"][0]["sync_mode"] = json!("incremental");
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "datetime_format":refused, "start_datetime":"2026-09-01"
        });
        assert!(compile(&source, &connection).is_err(), "{refused}");
    }
}

#[test]
fn a_record_without_a_cursor_value_is_emitted_and_does_not_move_the_state() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01"
    });
    let plan = compile(&source, &connection).unwrap();
    // As the CDK's cursor: the record is synced, and the state comes from the records that
    // carry a cursor value (here, none).
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1},{"id":2,"date":null},{"id":3,"date":"not a date"}]}),
    )]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
    let ids = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|record| record["id"].as_i64().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(ids, [1, 2, 3]);
    assert!(!outcome.next_cursor_states.contains_key(&0));
}

#[test]
fn unsupported_min_max_datetime_formats_reject_during_compilation() {
    let (mut source, connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":{"type":"MinMaxDatetime","datetime":"2026-09-26","datetime_format":"%c"}
    });
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));
}
#[test]
fn dry_run_sampling_and_check_never_call_sink() {
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    let plan = compile(&s, &c).unwrap();
    for mode in [Mode::Sample { pages: 1 }, Mode::Check] {
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
        let (result, sink) = run(&plan, &mut http, mode, &Limits::default());
        let report = result.unwrap().report;
        assert_eq!(http.requests.len(), 1);
        assert!(sink.pages.is_empty());
        assert_eq!(
            report.incomplete_sampling,
            matches!(mode, Mode::Sample { .. })
        );
        assert_eq!(
            report.checked_streams,
            usize::from(matches!(mode, Mode::Check))
        );
    }
}
#[test]
fn budget_exhaustion_and_invalid_pages_never_admit_partial_page() {
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    let plan = compile(&s, &c).unwrap();
    let limits = Limits {
        records: 1,
        ..Limits::default()
    };
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &limits);
    assert!(matches!(result, Err(ExecutionError::Budget)));
    assert!(sink.pages.is_empty());
    for body in [
        br#"{"items":[{"id":1},"SECRET-canary"]}"#.to_vec(),
        br#"{"items":[{"id":1}]"#.to_vec(),
    ] {
        let mut http = Http {
            replies: VecDeque::from([HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body,
            }]),
            requests: Vec::new(),
        };
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert!(matches!(result, Err(ExecutionError::Response)));
        assert!(sink.pages.is_empty());
    }
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1},{"id":2}]}))]);
    let (result, _) = run(
        &plan,
        &mut http,
        Mode::Extract,
        &Limits {
            pages: 1,
            ..Limits::default()
        },
    );
    assert!(matches!(result, Err(ExecutionError::Budget)));
    assert_eq!(http.requests.len(), 1);
}
#[test]
fn a_request_that_gets_no_answer_is_retried_under_the_handlers_attempts() {
    // A reset connection or a timeout (the fake's `Http` when it has no reply) is retried as the
    // CDK retries a `RequestException`, then the page arrives.
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler","max_retries":2,
        "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}]
    });
    let plan = compile(&s, &c).unwrap();
    let mut http = FlakyHttp {
        failures: 2,
        reply: json!({"items":[{"id":1}]}),
        sent: 0,
        timeouts: Vec::new(),
    };
    let mut sink = Sink::default();
    plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(http.sent, 3);
    assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);
    // Past the handler's attempts the failure stands.
    let mut http = FlakyHttp {
        failures: 3,
        reply: json!({"items":[]}),
        sent: 0,
        timeouts: Vec::new(),
    };
    let result = plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    // The failure that stands is the failure to answer, not a run limit.
    let error = result.err().unwrap();
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.status, None);
    assert_eq!(diagnostic.attempts, 3);
    assert!(diagnostic.retry_exhausted);
    assert_eq!(http.sent, 3);
    // One request never waits the whole run: with an hour left it still waits 300 s at most.
    let mut http = FlakyHttp {
        failures: 0,
        reply: json!({"items":[]}),
        sent: 0,
        timeouts: Vec::new(),
    };
    plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits {
            elapsed: Duration::from_secs(3600),
            ..Limits::default()
        },
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(http.timeouts, vec![Duration::from_secs(300)]);
}

/// Fails the first `failures` requests with no answer, then answers `reply`.
struct FlakyHttp {
    failures: usize,
    reply: Value,
    sent: usize,
    timeouts: Vec<Duration>,
}
impl HttpPort for FlakyHttp {
    fn send(&mut self, _: &HttpRequest, _: usize, timeout: Duration) -> Result<HttpResponse> {
        self.sent += 1;
        self.timeouts.push(timeout);
        if self.sent <= self.failures {
            return Err(ExecutionError::Http);
        }
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&self.reply).unwrap(),
        })
    }
}

#[test]
fn an_unfiltered_429_or_5xx_is_retried_as_the_cdk_default_mapping_and_the_deadline_bounds_it() {
    // A requester with no error handler retries 408, 429, 500, 502, 503 and 504, as the CDK's
    // `DEFAULT_ERROR_MAPPING` does; unmapped failures use the CDK fallback.
    let (mut s, c) = documents();
    let plan = compile(&s, &c).unwrap();
    for status in [408, 429, 500, 502, 503, 504, 409, 422, 501, 599] {
        let mut http = Http::new(vec![
            (status, json!({})),
            (200, json!({"items":[{"id":1}]})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap_or_else(|error| panic!("{status}: {error:?}"));
        assert_eq!(http.requests.len(), 2, "{status}");
        assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);
    }
    // Known permanent failures and refused redirects fail on their first answer.
    for status in [400, 302] {
        let mut http = Http::new(vec![(status, json!({})), (200, json!({"items":[]}))]);
        assert!(matches!(
            run(&plan, &mut http, Mode::Extract, &Limits::default()).0,
            Err(ExecutionError::SourceHttp(diagnostic)) if diagnostic.status == Some(status) && !diagnostic.retry_exhausted
        ));
        assert_eq!(http.requests.len(), 1, "{status}");
    }
    // A declared filter wins over the default mapping, and no attempts turn it off.
    for handler in [
        json!({"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"FAIL"}]}),
        json!({"type":"DefaultErrorHandler","max_retries":0}),
    ] {
        let mut s = s.clone();
        s["streams"][0]["retriever"]["requester"]["error_handler"] = handler.clone();
        let plan = compile(&s, &c).unwrap();
        let mut http = Http::new(vec![(503, json!({})), (200, json!({"items":[]}))]);
        assert!(
            run(&plan, &mut http, Mode::Extract, &Limits::default())
                .0
                .is_err(),
            "{handler}"
        );
        assert_eq!(http.requests.len(), 1, "{handler}");
    }
    s["streams"][0]["retriever"]["requester"]["error_handler"] = json!({"type":"DefaultErrorHandler","response_filters":[{"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"}],"backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":60}]});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(503, json!({}))]);
    let limits = Limits {
        retry_delay: Duration::from_secs(100),
        ..Limits::default()
    };
    let error = run(&plan, &mut http, Mode::Extract, &limits)
        .0
        .err()
        .unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Deadline);
    assert_eq!(
        error.source_http_diagnostic(),
        Some(&SourceHttpDiagnostic {
            status: Some(503),
            category: SourceHttpFailureCategory::TransientError,
            action: SourceHttpAction::Retry,
            attempts: 1,
            retry_exhausted: false,
            stop_reason: Some(SourceHttpStopReason::Deadline),
            request_id: None,
        })
    );
    assert_eq!(http.requests.len(), 1);
}
#[test]
fn unselected_bad_templates_options_and_config_collisions_fail_compilation() {
    let (mut s, mut c) = documents();
    let mut other = stream("other");
    other["retriever"]["requester"]["path"] = "{{ arbitrary_code() }}".into();
    s["streams"].as_array_mut().unwrap().push(other);
    assert!(compile(&s, &c).is_err());
    s["streams"].as_array_mut().unwrap().pop();
    c["config"] = json!({"api_key":"value"});
    c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    assert!(matches!(compile(&s, &c), Err(ExecutionError::Collision)));
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["requester"]["request_headers"] = json!({"X-Key":"a","x-key":"b"});
    assert!(matches!(compile(&s, &c), Err(ExecutionError::Collision)));
}

#[test]
fn a_spec_may_carry_the_inert_advanced_auth_metadata() {
    let (mut source, connection) = documents();
    source["spec"] = json!({"type":"Spec","connection_specification":{"type":"object"},
        "advanced_auth":{"auth_flow_type":"oauth2.0","predicate_key":["credentials","auth_type"],
            "predicate_value":"Client","oauth_config_specification":{}}});
    assert!(compile(&source, &connection).is_ok());
    source["spec"]["unknown_field"] = json!(1);
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn resolved_secret_obeys_original_config_schema_before_http() {
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    source["spec"] = json!({"type":"Spec","connection_specification":{
        "type":"object","required":["api_key"],
        "properties":{"api_key":{"type":"string","const":"different-secret-canary"}}
    }});
    // A real credential cannot be validated offline; resolve it once, then
    // reject its value without issuing any API request or admitting records.
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![]);
    let mut secrets = Secrets::default();
    let mut sink = Sink::default();
    let result = plan.execute(
        &mut http,
        &mut secrets,
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    assert!(matches!(result, Err(ExecutionError::Configuration)));
    assert_eq!(secrets.calls.len(), 1);
    assert!(http.requests.is_empty());
    assert!(sink.pages.is_empty());
    let error = result.err().unwrap();
    assert!(!format!("{error:?} {error}").contains("canary"));

    source["spec"]["connection_specification"]["properties"]["api_key"]["const"] =
        "SECRET-canary".into();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn malformed_secret_schema_is_rejected_while_offline() {
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    source["spec"] = json!({"connection_specification":{
        "type":"object","properties":{"api_key":{"type":"invalid-type"}}
    }});
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn explicit_json_decoder_executes_and_unknown_options_fail_offline() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["decoder"] = json!({"type":"JsonDecoder"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 1);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1})])]);
    source["streams"][0]["retriever"]["decoder"] = json!({"type":"JsonDecoder","extra":true});
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));

    source["streams"][0]["retriever"]["decoder"] = json!({"type":"JsonlDecoder"});
    let plan = compile(&source, &connection).expect("supported JSON Lines decoder compiles");
    assert!(matches!(
        plan.streams[0].decoder,
        super::decode::Decoder::JsonLines
    ));
}

#[test]
fn malformed_non_json_page_is_rejected_before_any_records_reach_the_sink() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["decoder"] = json!({"type":"JsonlDecoder"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http {
        replies: VecDeque::from([HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: b"{\"id\":1}\nnot-json\n".to_vec(),
        }]),
        requests: Vec::new(),
    };

    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());

    assert_eq!(result.err(), Some(ExecutionError::Response));
    assert!(sink.pages.is_empty());
}

#[test]
fn submicrosecond_cursor_durations_cannot_silently_round_to_zero() {
    for input in [
        "PT0S",
        "PT0.0000001S",
        "PT0.0000015S",
        "PTNaNS",
        "PTinfS",
        "P99999D",
    ] {
        assert!(duration(input, false).is_err(), "{input}");
    }
    assert_eq!(
        duration("PT0.000001S", false).unwrap(),
        chrono::Duration::microseconds(1)
    );
    assert_eq!(duration("P1D", false).unwrap(), chrono::Duration::days(1));
    assert_eq!(duration("P0D", true).unwrap(), chrono::Duration::zero());
}

#[test]
fn invalid_header_controls_are_rejected_before_transport() {
    for value in ["bad\0value", "bad\rvalue", "bad\nvalue", "bad\u{7f}value"] {
        let (mut source, connection) = documents();
        source["streams"][0]["retriever"]["requester"]["request_headers"] = json!({"X-Test":value});
        assert!(matches!(
            compile(&source, &connection),
            Err(ExecutionError::UnsafeRequest)
        ));
    }
}

#[test]
fn oversized_operator_limits_fail_before_network_and_sink_effects() {
    let (source, connection) = documents();
    let plan = compile(&source, &connection).unwrap();
    for limits in [
        Limits {
            response_bytes: usize::MAX,
            ..Limits::default()
        },
        Limits {
            total_bytes: usize::MAX,
            ..Limits::default()
        },
        Limits {
            pages: usize::MAX,
            ..Limits::default()
        },
        Limits {
            partitions: usize::MAX,
            ..Limits::default()
        },
        Limits {
            elapsed: Duration::from_secs(86_401),
            ..Limits::default()
        },
    ] {
        let mut http = Http::new(vec![]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &limits);
        assert!(matches!(result, Err(ExecutionError::Budget)));
        assert!(http.requests.is_empty());
        assert!(sink.pages.is_empty());
    }
    let mut http = Http::new(vec![]);
    let (result, _) = run(
        &plan,
        &mut http,
        Mode::Sample { pages: 0 },
        &Limits::default(),
    );
    assert!(matches!(result, Err(ExecutionError::Budget)));
    assert!(http.requests.is_empty());
}

// ABM-DEF-018 CursorPagination and ABM-DEF-092 RequestPath conformance.

fn cursor_paginator(cursor_value: &str, token_option: Value) -> Value {
    json!({"type":"DefaultPaginator","pagination_strategy":{"type":"CursorPagination","cursor_value":cursor_value},"page_token_option":token_option})
}
fn query_token(name: &str) -> Value {
    json!({"type":"RequestOption","inject_into":"request_parameter","field_name":name})
}
fn cursor_documents(cursor_value: &str, token_option: Value) -> (Value, Value) {
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["paginator"] = cursor_paginator(cursor_value, token_option);
    (s, c)
}
fn http_with_headers(replies: Vec<(Value, &[(&str, &str)])>) -> Http {
    Http {
        replies: replies
            .into_iter()
            .map(|(body, headers)| HttpResponse {
                status: 200,
                headers: headers
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
                body: serde_json::to_vec(&body).unwrap(),
            })
            .collect(),
        requests: Vec::new(),
    }
}

#[test]
fn a_cursor_value_may_be_an_expression_followed_by_text() {
    // The sample API serves each batch at a path computed from its response index.
    let (mut s, c) = cursor_documents(
        "{{ response['batch'] + 1 or 0 }}/seedlings",
        json!({"type":"RequestPath"}),
    );
    s["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
        json!("{{ not response.get('batch', {}) }}");
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"batch":1})),
        (200, json!({"items":[{"id":2}],"batch":2})),
        (200, json!({"items":[{"id":3}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 3);
    let urls: Vec<_> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(
        urls,
        [
            "https://example.invalid/items",
            "https://example.invalid/2/seedlings",
            "https://example.invalid/3/seedlings",
        ]
    );
    // A field that is only text, or text around a form the page grammar lacks, is refused.
    for refused in [
        "/seedlings",
        "{{ stream_state['x'] }}/info",
        "{{ nosuch }}/info",
    ] {
        let (s, c) = cursor_documents(refused, json!({"type":"RequestPath"}));
        assert!(compile(&s, &c).is_err(), "{refused}");
    }
}

#[test]
fn a_cursor_value_accepts_a_double_quoted_key_before_text() {
    let (mut source, connection) = cursor_documents(
        r#"{{ response["tray"] + 1 }}/cuttings"#,
        json!({"type":"RequestPath"}),
    );
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
        json!(r#"{{ not response.get("tray", {}) }}"#);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"tray":1})),
        (200, json!({"items":[{"id":2}]})),
    ]);

    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 2);
    assert_eq!(http.requests.len(), 2);
    assert_eq!(http.requests[1].url, "https://example.invalid/2/cuttings");
}

#[test]
fn cursor_pagination_follows_a_response_body_token_into_a_query_parameter() {
    let (s, c) = cursor_documents("{{ response.meta['next'] }}", query_token("cursor"));
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1},{"id":2}],"meta":{"next":"tok/2"}}),
        ),
        (200, json!({"items":[{"id":3}],"meta":{"next":7}})),
        (200, json!({"items":[{"id":4}],"meta":{"next":null}})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!((report.requests, report.pages, report.records), (3, 3, 4));
    assert_eq!(sink.pages.len(), 3);
    assert_eq!(http.requests[0].url, "https://example.invalid/items");
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/items?cursor=tok%2F2"
    );
    assert_eq!(
        http.requests[2].url,
        "https://example.invalid/items?cursor=7"
    );
}

#[test]
fn cursor_pagination_reads_a_header_token_and_injects_it_as_a_header() {
    let (s, c) = cursor_documents(
        "{{ headers['X-Next-Cursor'] }}",
        json!({"type":"RequestOption","inject_into":"header","field_name":"X-Cursor"}),
    );
    let plan = compile(&s, &c).unwrap();
    let mut http = http_with_headers(vec![
        (json!({"items":[{"id":1}]}), &[("x-next-cursor", "abc")]),
        (json!({"items":[{"id":2}]}), &[]),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);
    assert!(http.requests[0].headers.is_empty());
    assert_eq!(http.requests[1].headers["x-cursor"], "abc");
    assert_eq!(http.requests[1].url, "https://example.invalid/items");
}

#[test]
fn request_path_follows_the_link_header_and_keeps_its_encoded_query() {
    let (mut s, mut c) =
        cursor_documents("{{ headers.link.next.url }}", json!({"type":"RequestPath"}));
    s["streams"][0]["retriever"]["requester"]["request_parameters"] =
        json!({"limit":"5","fields":"id"});
    c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    s["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"ApiKeyAuthenticator",
        "api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"api_key"}
    });
    let plan = compile(&s, &c).unwrap();
    let link = "<https://example.invalid/items?page=2&limit=5&api_key=provider>; rel=\"next\", <https://example.invalid/items?page=9,10>; rel=\"last\"";
    let mut http = http_with_headers(vec![
        (json!({"items":[{"id":1}]}), &[("link", link)]),
        (
            json!({"items":[{"id":2}]}),
            &[(
                "link",
                "<https://example.invalid/items?page=1>; rel=\"first\"",
            )],
        ),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);
    assert_eq!(
        http.requests[0].url,
        "https://example.invalid/items?fields=id&limit=5&api_key=SECRET-canary"
    );
    // The next URL's own `limit` wins; Runnel adds only what it lacks and
    // always replaces a provider-chosen credential with its own.
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/items?page=2&limit=5&fields=id&api_key=SECRET-canary"
    );
}

#[test]
fn a_request_path_token_option_ignores_the_option_fields_a_manifest_writes_beside_it() {
    // short-io writes `inject_into` and `field_name` on a `RequestPath`. The CDK's `RequestPath`
    // has neither, never reads them and sends the next link as the whole request path.
    let (s, c) = cursor_documents(
        "{{ response['nextPageToken'] }}",
        json!({"type":"RequestPath","inject_into":"request_parameter","field_name":"pageToken"}),
    );
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1}],"nextPageToken":"/items?skip=1"}),
        ),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 2);
    assert_eq!(http.requests[1].url, "https://example.invalid/items?skip=1");
}

#[test]
fn request_path_follows_a_relative_or_absolute_body_link() {
    let (s, c) = cursor_documents(
        "{{ response['@odata.nextLink'] }}",
        json!({"type":"RequestPath"}),
    );
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1}],"@odata.nextLink":"/items?skip=1"}),
        ),
        (
            200,
            json!({"items":[{"id":2}],"@odata.nextLink":"https://EXAMPLE.invalid:443/items?skip=2"}),
        ),
        (200, json!({"items":[{"id":3}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 3);
    assert_eq!(http.requests[1].url, "https://example.invalid/items?skip=1");
    assert_eq!(http.requests[2].url, "https://example.invalid/items?skip=2");
}

#[test]
fn cursor_token_can_be_a_top_level_json_body_field_on_post() {
    let (mut s, c) = cursor_documents(
        "{{ last_record['id'] }}",
        json!({"type":"RequestOption","inject_into":"body_json","field_name":"after"}),
    );
    let requester = &mut s["streams"][0]["retriever"]["requester"];
    requester["http_method"] = "POST".into();
    requester["request_body_json"] = json!({"query":"all"});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (200, json!({"items":[]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);
    let body = |i: usize| -> Value {
        serde_json::from_slice(http.requests[i].body.as_ref().unwrap()).unwrap()
    };
    assert_eq!(body(0), json!({"query":"all"}));
    assert_eq!(
        body(1),
        json!({"query":"all","after":2}),
        "a number stays a number"
    );

    // The CDK sends the body on a GET too: the token is the whole body from page two on.
    let (get, c) = cursor_documents(
        "{{ response.next }}",
        json!({"type":"RequestOption","inject_into":"body_json","field_name":"after"}),
    );
    let plan = compile(&get, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"next":"p2"})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);
    assert_eq!(http.requests[0].body, None);
    assert_eq!(
        serde_json::from_slice::<Value>(http.requests[1].body.as_ref().unwrap()).unwrap(),
        json!({"after":"p2"})
    );
    let mut get = get;
    get["streams"][0]["retriever"]["requester"]["http_method"] = "POST".into();
    get["streams"][0]["retriever"]["requester"]["request_body_json"] = json!({"after":"x"});
    assert!(matches!(compile(&get, &c), Err(ExecutionError::Collision)));
}

#[test]
fn cursor_pagination_stops_on_missing_null_or_empty_tokens() {
    for last in [
        json!({"items":[{"id":2}]}),
        json!({"items":[{"id":2}],"next":null}),
        json!({"items":[{"id":2}],"next":""}),
    ] {
        let (s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
        let plan = compile(&s, &c).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":"p2"})),
            (200, last),
            (200, json!({"items":[{"id":9}]})),
        ]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.unwrap().report.requests, 2);
        assert_eq!(http.replies.len(), 1, "the loop stops deterministically");
    }
}

#[test]
fn cursor_pagination_follows_a_token_past_a_page_with_no_kept_records() {
    // The CDK's `CursorPaginationStrategy` stops only on a stop condition or an empty token.
    let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    s["streams"][0]["retriever"]["record_selector"]["record_filter"] =
        json!({"type":"RecordFilter","condition":"{{ record['id'] > 1 }}"});
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[],"next":"p2"})),
        (200, json!({"items":[{"id":1}],"next":"p3"})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 3);
    let ids: Vec<i64> = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|r| r["id"].as_i64().unwrap()))
        .collect();
    assert_eq!(ids, vec![2]);
}

#[test]
fn cursor_pagination_stops_on_the_stop_condition_and_page_size_only_sizes_requests() {
    let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    s["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
        "{{ response.has_more is false or 'done' in headers.link }}".into();
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"next":"p2","has_more":true})),
        (
            200,
            json!({"items":[{"id":2}],"next":"p3","has_more":false}),
        ),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);

    let mut http = http_with_headers(vec![(
        json!({"items":[{"id":1}],"next":"p2","has_more":true}),
        &[("link", "<https://example.invalid/items>; rel=\"done\"")],
    )]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 1);

    let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    let strategy = &mut s["streams"][0]["retriever"]["paginator"]["pagination_strategy"];
    strategy["page_size"] = 2.into();
    s["streams"][0]["retriever"]["paginator"]["page_size_option"] = query_token("limit");
    let plan = compile(&s, &c).unwrap();
    // A page shorter than `page_size` with a token is followed, as in the CDK.
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"next":"p2"})),
        (200, json!({"items":[{"id":3}],"next":null})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);
    assert_eq!(
        http.requests[0].url,
        "https://example.invalid/items?limit=2"
    );
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/items?cursor=p2&limit=2"
    );

    // `page_size` and `last_page_size` compare inside the stop condition.
    let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    let strategy = &mut s["streams"][0]["retriever"]["paginator"]["pagination_strategy"];
    strategy["page_size"] = 3.into();
    strategy["stop_condition"] = "{{ last_page_size < page_size }}".into();
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1},{"id":2}],"next":"p2"}),
    )]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 1);
}

/// An offset API that, like Snipe-IT, answers `{"total": N, "items": [...]}` and gives the first
/// page again for an offset at or past the total instead of an empty page.
struct RepeatsFirstPage {
    total: usize,
    /// The `offset` of each request, `None` where none was sent.
    offsets: Vec<Option<usize>>,
}
impl HttpPort for RepeatsFirstPage {
    fn send(&mut self, r: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let url = url::Url::parse(&r.url).unwrap();
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        let limit: usize = query["limit"].parse().unwrap();
        let offset = query.get("offset").map(|o| o.parse::<usize>().unwrap());
        self.offsets.push(offset);
        let start = offset.filter(|&o| o < self.total).unwrap_or(0);
        let items: Vec<Value> = (start..self.total.min(start + limit))
            .map(|id| json!({"id": id}))
            .collect();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"total": self.total, "items": items})).unwrap(),
        })
    }
}

fn offset_walk(
    stop: Option<&str>,
    total: usize,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, RepeatsFirstPage, Vec<i64>) {
    let (mut s, c) = cursor_documents(
        "{{ (last_page_token_value or 0) + page_size }}",
        query_token("offset"),
    );
    let paginator = &mut s["streams"][0]["retriever"]["paginator"];
    paginator["page_size_option"] = query_token("limit");
    paginator["pagination_strategy"]["page_size"] = 2.into();
    if let Some(stop) = stop {
        paginator["pagination_strategy"]["stop_condition"] = stop.into();
    }
    let plan = compile(&s, &c).unwrap();
    let mut http = RepeatsFirstPage {
        total,
        offsets: Vec::new(),
    };
    let mut sink = Sink::default();
    let outcome = plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
    );
    let ids = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|r| r["id"].as_i64().unwrap()))
        .collect();
    (outcome, http, ids)
}

// The offset arithmetic needs the engine.
#[test]
fn cursor_pagination_stops_on_the_total_with_the_last_page_token_value() {
    const STOP: &str = "{{ (last_page_token_value or 0) + last_page_size >= response['total'] }}";
    for (total, offsets) in [
        (0, vec![None]),
        (1, vec![None]),
        (2, vec![None]),
        (4, vec![None, Some(2)]),
        (5, vec![None, Some(2), Some(4)]),
        (6, vec![None, Some(2), Some(4)]),
    ] {
        let (outcome, http, ids) = offset_walk(Some(STOP), total, &Limits::default());
        assert_eq!(
            outcome.unwrap().report.requests,
            offsets.len(),
            "total {total}"
        );
        // The first request carries no offset; each later one the offset of the page before
        // plus the page size.
        assert_eq!(http.offsets, offsets, "total {total}");
        // Every row once: the first page the server repeats past the end is never asked for.
        let expected: Vec<i64> = (0..i64::try_from(total).unwrap()).collect();
        assert_eq!(ids, expected, "total {total}");
    }
    // Without the stop on `total`, a walk over an exact multiple of the page size never sees a
    // short page: the server answers the first page again until the page budget ends the run.
    let limits = Limits {
        pages: 5,
        ..Limits::default()
    };
    let (outcome, http, ids) = offset_walk(None, 4, &limits);
    assert!(matches!(outcome, Err(ExecutionError::Budget)));
    assert_eq!(http.offsets, [None, Some(2), Some(4), Some(6), Some(8)]);
    assert_eq!(ids, [0, 1, 2, 3, 0, 1, 0, 1, 0, 1]);
}

#[test]
fn a_native_stop_condition_reads_the_last_page_token_value() {
    // The token that requested the page, in the native grammar: `None` before the first token.
    let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    s["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
        "{{ last_page_token_value == 'p2' }}".into();
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"next":"p2"})),
        (200, json!({"items":[{"id":2}],"next":"p3"})),
        (200, json!({"items":[{"id":3}],"next":"p4"})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/items?cursor=p2"
    );
}

#[test]
fn cursor_pagination_stays_within_the_page_budget() {
    let (s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(
        (0..5)
            .map(|i| (200, json!({"items":[{"id":i}],"next":format!("p{i}")})))
            .collect(),
    );
    let limits = Limits {
        pages: 3,
        ..Limits::default()
    };
    let (result, _) = run(&plan, &mut http, Mode::Extract, &limits);
    assert!(matches!(result, Err(ExecutionError::Budget)));
    assert_eq!(http.requests.len(), 3);
}

#[test]
fn a_repeated_token_fails_before_its_request_is_issued() {
    let (s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"next":"SECRET-token"})),
        (200, json!({"items":[{"id":2}],"next":"other"})),
        (200, json!({"items":[{"id":3}],"next":"SECRET-token"})),
        (200, json!({"items":[{"id":4}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = result.err().unwrap();
    assert_eq!(error, ExecutionError::PageTokenRepeated);
    assert_eq!(error.to_string(), "RNL-EXECUTION-PAGE-TOKEN-REPEATED");
    assert_eq!(http.requests.len(), 3);

    // Tokens repeat freely across partitions: each partition starts fresh.
    let (mut s, mut c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    c["config"] = json!({"country_ids":["a","b"]});
    s["streams"][0]["retriever"]["partition_router"] = json!({"type":"ListPartitionRouter","values":"{{ config.country_ids }}","cursor_field":"country","request_option":query_token("country")});
    let plan = compile(&s, &c).unwrap();
    let page = |next: Option<&str>| (200, json!({"items":[{"id":1}],"next":next}));
    let mut http = Http::new(vec![
        page(Some("same")),
        page(None),
        page(Some("same")),
        page(None),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 4);
}

#[test]
fn next_urls_that_leave_the_base_origin_or_carry_userinfo_fail_before_issue() {
    for next in [
        "https://evil.invalid/items",
        "//evil.invalid/items",
        "http://example.invalid/items",
        "https://example.invalid:8443/items",
        "https://user:SECRET-pw@example.invalid/items",
        "https://SECRET-user@example.invalid/items",
        "https://example.invalid/items#SECRET-fragment",
    ] {
        let (s, c) = cursor_documents("{{ response.next }}", json!({"type":"RequestPath"}));
        let plan = compile(&s, &c).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":next})),
            (200, json!({"items":[{"id":2}]})),
        ]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let error = result.err().unwrap();
        assert_eq!(error, ExecutionError::NextPageUrlRejected, "{next}");
        assert_eq!(error.to_string(), "RNL-EXECUTION-NEXT-PAGE-URL-REJECTED");
        assert!(!format!("{error:?}").contains("SECRET"));
        assert_eq!(http.requests.len(), 1, "{next}");
    }
}

#[test]
fn unsupported_cursor_expressions_and_token_options_fail_compilation() {
    for (cursor_value, expected) in [
        ("{{ response.items }}", ExecutionError::TemplateUnsupported),
        ("{{ stream_slice.next }}", ExecutionError::Template),
        ("{{ stream_state['next'] }}", ExecutionError::Template),
        (
            "{{ response.next(1) }}",
            ExecutionError::TemplateUnsupported,
        ),
        (
            "{{ response.next if last_page_size < page_size else none }}",
            ExecutionError::Configuration,
        ),
    ] {
        let (s, c) = cursor_documents(cursor_value, query_token("cursor"));
        assert_eq!(compile(&s, &c).err(), Some(expected), "{cursor_value}");
    }
    let (s, c) = cursor_documents(
        "{{ response.next }}",
        json!({"type":"RequestOption","inject_into":"body_data","field_name":"cursor"}),
    );
    assert!(compile(&s, &c).is_ok());
    let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    s["streams"][0]["retriever"]["paginator"]["page_token_option"] = Value::Null;
    assert!(compile(&s, &c).is_err());
    let (mut s, c) = documents();
    s["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    s["streams"][0]["retriever"]["paginator"]["page_token_option"] = json!({"type":"RequestPath"});
    assert!(compile(&s, &c).is_err());
    // Secrets never shape a token or a stop decision.
    let (s, mut c) = cursor_documents("{{ config['api_key'] }}", query_token("cursor"));
    c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    assert!(compile(&s, &c).is_err());
}

// Pagination review regressions.

#[test]
fn a_short_cursor_page_with_a_token_is_followed() {
    let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
    s["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = 3.into();
    let plan = compile(&s, &c).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}],"next":"p2"})),
        (200, json!({"items":[{"id":3}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 3);
    assert_eq!(http.requests.len(), 2);
}

#[test]
fn next_url_query_keys_drop_equal_runnel_values_and_reject_conflicts() {
    let partitioned = || {
        let (mut s, mut c) = cursor_documents("{{ response.next }}", json!({"type":"RequestPath"}));
        c["config"] = json!({"country_ids":["a"]});
        s["streams"][0]["retriever"]["partition_router"] = json!({"type":"ListPartitionRouter","values":"{{ config.country_ids }}","cursor_field":"country","request_option":query_token("country")});
        s["streams"][0]["retriever"]["requester"]["request_parameters"] =
            json!({"status":"active"});
        compile(&s, &c).unwrap()
    };
    for next in [
        "/items?country=SECRET-b&status=active&p=2",
        "/items?country=a&status=SECRET-deleted&p=2",
        "/items?country=a&country=SECRET-b&p=2",
    ] {
        let plan = partitioned();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":next})),
            (200, json!({"items":[{"id":2}]})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let error = result.err().unwrap();
        assert_eq!(error, ExecutionError::NextPageUrlRejected, "{next}");
        assert!(!format!("{error:?}{error}").contains("SECRET"));
        assert_eq!(http.requests.len(), 1, "{next}");
        assert_eq!(sink.pages.len(), 1);
    }
    let plan = partitioned();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1}],"next":"/items?country=a&p=2"}),
        ),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.requests, 2);
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/items?country=a&p=2&status=active"
    );
}

#[test]
fn stop_conditions_use_the_cdk_boolean_falsy_set_and_missing_membership_is_false() {
    for (done, stops) in [
        (json!("false"), false),
        (json!("False"), false),
        (json!("0"), false),
        (json!("0.0"), false),
        (json!("[]"), false),
        (json!("{}"), false),
        (json!("()"), false),
        (json!(""), false),
        (json!(0.0), false),
        (json!([]), false),
        (json!("FALSE"), true),
        (json!("no"), true),
        (json!("true"), true),
        (json!(1), true),
    ] {
        let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
        s["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
            "{{ response.done }}".into();
        let plan = compile(&s, &c).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":"p2","done":done})),
            (200, json!({"items":[{"id":2}]})),
        ]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let expected = if stops { 1 } else { 2 };
        assert_eq!(result.unwrap().report.requests, expected, "{done}");
    }
    for (stop, requests) in [
        ("{{ 'cursor' not in response.meta }}", 1),
        ("{{ 'cursor' in response.meta }}", 2),
    ] {
        let (mut s, c) = cursor_documents("{{ response.next }}", query_token("cursor"));
        s["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
            stop.into();
        let plan = compile(&s, &c).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":"p2"})),
            (200, json!({"items":[{"id":2}]})),
        ]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.unwrap().report.requests, requests, "{stop}");
    }
}

#[test]
fn equivalent_next_urls_count_as_one_repeat() {
    for repeat in [
        "https://example.invalid/items?p=2",
        "https://EXAMPLE.invalid:443/items?p=2",
        "/a/../items?p=2",
        "items?p=2",
    ] {
        let (s, c) = cursor_documents("{{ response.next }}", json!({"type":"RequestPath"}));
        let plan = compile(&s, &c).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":"/items?p=2"})),
            (200, json!({"items":[{"id":2}],"next":repeat})),
            (200, json!({"items":[{"id":3}]})),
        ]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(
            result.err(),
            Some(ExecutionError::PageTokenRepeated),
            "{repeat}"
        );
        assert_eq!(http.requests.len(), 2, "{repeat}");
    }
}

#[test]
fn an_echoed_api_key_is_replaced_without_reencoding_the_next_url_query() {
    let (mut s, mut c) = cursor_documents("{{ response.next }}", json!({"type":"RequestPath"}));
    c["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    s["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"api_key"}
    });
    let plan = compile(&s, &c).unwrap();
    for (next, expected) in [
        (
            "/items?sig=a~b:c/d,e%20f&flag&api_key=provider",
            "https://example.invalid/items?sig=a~b:c/d,e%20f&flag&api_key=SECRET-canary",
        ),
        (
            "/items?api_key=provider&sig=a~b:c/d,e%20f",
            "https://example.invalid/items?sig=a~b:c/d,e%20f&api_key=SECRET-canary",
        ),
        (
            "/items?api_key=provider",
            "https://example.invalid/items?api_key=SECRET-canary",
        ),
    ] {
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":next})),
            (200, json!({"items":[{"id":2}]})),
        ]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        assert_eq!(http.requests[1].url, expected);
    }
}

#[test]
fn response_header_names_match_case_insensitively_including_link() {
    for (name, cursor_value, token) in [
        (
            "Link",
            "{{ headers.link.next.url }}",
            json!({"type":"RequestPath"}),
        ),
        (
            "X-Next-Cursor",
            "{{ headers['x-next-cursor'] }}",
            query_token("cursor"),
        ),
    ] {
        let (s, c) = cursor_documents(cursor_value, token);
        let plan = compile(&s, &c).unwrap();
        let value = if name == "Link" {
            "<https://example.invalid/items?p=2>; rel=\"next\""
        } else {
            "abc"
        };
        let mut http = http_with_headers(vec![
            (json!({"items":[{"id":1}]}), &[(name, value)]),
            (json!({"items":[{"id":2}]}), &[]),
        ]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.unwrap().report.requests, 2, "{name}");
    }
}

#[test]
fn oauth_failures_commit_nothing_and_persist_no_token() {
    let (mut source, mut connection) = documents();
    connection["secrets"] = json!({
        "client_id":"projects/test/secrets/key/versions/latest",
        "client_secret":"projects/test/secrets/key/versions/latest",
        "refresh_token":"projects/test/secrets/key/versions/latest"
    });
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"OAuthAuthenticator",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "refresh_token":"{{ config['refresh_token'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    });
    let schema = json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
    let plan = compile_with_mapper(
        &source,
        &connection,
        Some(crate::mapping::Mapper::compile(&schema, "avro").unwrap()),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "data".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Append,
            schema: schema.clone(),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap();
    let policy = || {
        crate::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap()
    };
    let canary_free = |store: &CommitStore| {
        store.objects.values().all(|object| {
            let text = String::from_utf8_lossy(&object.bytes);
            !text.contains("TOKEN-canary") && !text.contains("SECRET-canary")
        })
    };
    let pointer_path = "connections/test/commit-pointer.json";
    for (reply, expected) in [
        (
            (
                401,
                json!({"error":"invalid_grant","detail":"TOKEN-canary"}),
            ),
            ExecutionError::OAuthTokenEndpoint,
        ),
        (
            (403, json!({"error":"forbidden","detail":"TOKEN-canary"})),
            ExecutionError::OAuthTokenEndpoint,
        ),
        (
            (200, json!({"token_type":"bearer","detail":"TOKEN-canary"})),
            ExecutionError::OAuthTokenMissing,
        ),
        (
            (200, json!({"access_token":["TOKEN-canary"]})),
            ExecutionError::OAuthTokenMalformed,
        ),
    ] {
        let mut store = CommitStore::default();
        let expected_status = reply.0;
        let mut http = Http::new(vec![reply, (200, json!({"items":[{"id":1}]}))]);
        let finished = Rc::new(Cell::new(false));
        let page_count = Rc::new(Cell::new(0));
        let result = plan.execute_and_commit_selected_streams(
            &mut store,
            "test",
            "run-failed".into(),
            "attempt-failed".into(),
            "worker-test",
            policy(),
            &NeverCancelled,
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            CompletingSink {
                finished: finished.clone(),
                page_count: page_count.clone(),
                pages: Vec::new(),
            },
            &Limits::default(),
            &BTreeMap::new(),
        );
        assert!(
            matches!(&result, Err(CommittedExecutionError::Execution(error)) if error.primary_error() == &expected),
            "{expected:?}"
        );
        let diagnostic = match &result {
            Err(CommittedExecutionError::Execution(error)) => {
                error.source_http_diagnostic().unwrap().clone()
            }
            _ => panic!("authentication failure must retain its diagnostic"),
        };
        assert_eq!(diagnostic.status, Some(expected_status));
        assert_eq!(diagnostic.attempts, 1);
        assert!(!diagnostic.retry_exhausted);
        assert_eq!(
            diagnostic.stop_reason,
            Some(match expected {
                ExecutionError::OAuthTokenEndpoint => SourceHttpStopReason::OAuthTokenEndpoint,
                ExecutionError::OAuthTokenMissing => SourceHttpStopReason::OAuthTokenMissing,
                ExecutionError::OAuthTokenMalformed => SourceHttpStopReason::OAuthTokenMalformed,
                _ => unreachable!(),
            })
        );
        assert_eq!(http.requests.len(), 1, "only the token request is sent");
        assert_eq!(page_count.get(), 0);
        assert!(!finished.get());
        let pointer: crate::commit::CommitPointer =
            serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
        assert!(pointer.streams.is_empty() && pointer.history.is_empty());
        assert!(pointer.cursor_states.is_empty());
        let outcome: crate::commit::TerminalOutcome =
            serde_json::from_slice(&store.objects[&pointer.terminal_outcomes[0].path].bytes)
                .unwrap();
        assert_eq!(outcome.status, crate::commit::TerminalStatus::Failed);
        assert_eq!(outcome.safe_error_code.as_deref(), Some("execution_failed"));
        assert_eq!(outcome.http_error.as_ref(), Some(&diagnostic));
        let manifest = crate::commit::read_run_manifest(
            &mut store,
            "test",
            "run-failed",
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(manifest.http_error.as_ref(), Some(&diagnostic));
        assert_eq!(
            manifest.safe_error_code.as_deref(),
            Some("execution_failed")
        );
        assert!(manifest.outputs.is_empty() && manifest.external_outputs.is_empty());
        assert_eq!(manifest.counts.records, 0);
        assert!(manifest.cursor_boundaries.is_empty());
        let inspection = crate::commit::inspect_run_status(
            &mut store,
            "test",
            "run-failed",
            Duration::from_secs(1),
        )
        .unwrap()
        .unwrap();
        let crate::commit::RunInspection::Terminal(status) = inspection else {
            panic!("failed authentication must have terminal status");
        };
        assert_eq!(status.http_error.as_ref(), Some(&diagnostic));
        assert_eq!(status.safe_error_code.as_deref(), Some("execution_failed"));

        assert!(canary_free(&store));
    }

    // A successful run commits its records and still persists no token.
    let mut store = CommitStore::default();
    let mut http = Http::new(vec![
        (
            200,
            json!({"access_token":"TOKEN-canary","expires_in":3600}),
        ),
        (200, json!({"items":[{"id":1}]})),
    ]);
    let committed = plan
        .execute_and_commit_selected_streams(
            &mut store,
            "test",
            "run-ok".into(),
            "attempt-ok".into(),
            "worker-test",
            policy(),
            &NeverCancelled,
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            PairRunSink {
                run_id: "run-ok".into(),
                attempt_id: "attempt-ok".into(),
                records: Vec::new(),
                fail_finish: false,
            },
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(committed.outcome.report.records, 1);
    assert_eq!(
        http.requests[1].headers["authorization"],
        "Bearer TOKEN-canary"
    );
    assert!(
        !serde_json::to_string(&committed.outcome.report)
            .unwrap()
            .contains("canary")
    );
    assert!(canary_free(&store));
}

#[test]
fn a_predicate_may_read_the_first_item_of_a_nested_list_the_way_gmail_does() {
    let predicate = "{{ ((response.get('error', {}).get('errors', [{}]) | first).get('reason', '')) in ['rateLimitExceeded', 'userRateLimitExceeded'] }}";
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","predicate":predicate,"action":"IGNORE"}
    ]));
    let plan = compile(&source, &connection).unwrap();
    for (body, ignored) in [
        (
            json!({"error":{"errors":[{"reason":"rateLimitExceeded"}]}}),
            true,
        ),
        (
            json!({"error":{"errors":[{"reason":"userRateLimitExceeded"},{"reason":"x"}]}}),
            true,
        ),
        (json!({"error":{"errors":[{"reason":"forbidden"}]}}), false),
        (json!({"error":{"errors":[]}}), false),
        (json!({"error":{}}), false),
        (json!({}), false),
        (json!({"error":{"errors":[{}]}}), false),
    ] {
        let mut http = Http::new(vec![(403, body.clone())]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.is_ok(), ignored, "{body}");
    }
}

#[test]
fn a_grandchild_path_reads_the_partition_of_its_parent_as_parent_slice() {
    let (mut source, connection) = documents();
    let mut pages = stream("pages");
    pages["retriever"]["requester"]["path"] = json!("docs/{{ stream_partition.doc_id }}/pages");
    pages["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{"type":"ParentStreamConfig","stream":stream("docs"),
            "parent_key":"id","partition_field":"doc_id"}]
    });
    source["streams"][0]["retriever"]["requester"]["path"] = json!(
        "docs/{{ stream_partition.parent_slice.doc_id }}/pages/{{ stream_partition.page_id }}"
    );
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{"type":"ParentStreamConfig","stream":pages.clone(),
            "parent_key":"id","partition_field":"page_id"}]
    });
    source["streams"]
        .as_array_mut()
        .unwrap()
        .extend([pages.clone(), stream("docs")]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":10},{"id":11}]})),
        (200, json!({"items":[{"id":100}]})),
        (200, json!({"items":[{"id":101}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(
        &urls[2..],
        [
            "https://example.invalid/docs/1/pages/10",
            "https://example.invalid/docs/1/pages/11"
        ],
        "{urls:?}"
    );
    assert!(
        sink.pages
            .iter()
            .flat_map(|page| page.1.iter())
            .all(|record| record.get("__runnel_parent_slice").is_none())
    );
}

#[test]
fn a_path_reads_a_field_of_an_object_partition_value() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["path"] =
        json!("projects/{{ stream_partition.parent.project_id }}/entries");
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{"type":"ParentStreamConfig","stream":stream("parent_a"),
            "parent_key":"data","partition_field":"parent"}]
    });
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("parent_a"));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"data":{"project_id":7}}]})),
        (200, json!({"items":[{"id":100}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        http.requests[1].url,
        "https://example.invalid/projects/7/entries"
    );
}

#[test]
fn a_response_filter_may_match_by_text_in_the_body_with_no_status_listed() {
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","http_codes":[],"action":"IGNORE",
            "error_message_contains":"no_active_subscription"},
        {"type":"HttpResponseFilter","action":"IGNORE","http_codes":[404]}
    ]));
    let plan = compile(&source, &connection).unwrap();
    for (status, body, ignored) in [
        (405, json!({"code":"no_active_subscription"}), true),
        (400, json!({"error":"x no_active_subscription y"}), true),
        (404, json!({"other":1}), true),
        (405, json!({"code":"other"}), false),
    ] {
        let mut http = Http::new(vec![(status, body.clone())]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.is_ok(), ignored, "{status} {body}");
    }
    for bad in [json!(3), json!("a\u{7}b")] {
        let (source, connection) = predicate_source(json!([
            {"type":"HttpResponseFilter","action":"IGNORE","error_message_contains":bad}
        ]));
        assert!(compile(&source, &connection).is_err());
    }
}

#[test]
fn an_empty_error_message_text_never_matches_and_a_pasted_backoff_is_ignored() {
    // The CDK tests `if not self.error_message_contains`; a filter with a status still applies.
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","action":"IGNORE","http_codes":[404],"error_message_contains":""},
        {"type":"HttpResponseFilter","action":"IGNORE","error_message_contains":""},
        {"type":"HttpResponseFilter","action":"IGNORE","http_codes":[405],
            "backoff_strategies":[{"type":"ExponentialBackoffStrategy","factor":2}],
            "backoff_strategy":{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":60}}
    ]));
    let plan = compile(&source, &connection).unwrap();
    for (status, ignored) in [(404, true), (405, true), (400, false)] {
        let mut http = Http::new(vec![(status, json!({"error":"x"}))]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.is_ok(), ignored, "{status}");
    }
    // A pasted backoff is read as nothing, so it may not carry a template.
    let (source, connection) = predicate_source(json!([
        {"type":"HttpResponseFilter","action":"IGNORE","http_codes":[404],
            "backoff_strategy":{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":"{{ config['x'] }}"}}
    ]));
    assert!(compile(&source, &connection).is_err());
}

#[test]
fn a_cursor_bound_may_choose_between_a_config_key_and_the_clock_with_an_if_block() {
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    connection["config"] = json!({"sales_start":"2026-09-01"});
    let bound = "{%- if 'sales_start' in config and config['sales_start'] and config['sales_start'] != 'None' -%} {{- config['sales_start'] -}} {%- else -%} {{- (today_utc() - duration('P365D')).strftime('%Y-%m-%d') -}} {%- endif -%}";
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","cursor_granularity":"P1D",
        "cursor_datetime_formats":["%Y-%m-%d"],"datetime_format":"%Y-%m-%d",
        "step":"P30D",
        "start_datetime":{"type":"MinMaxDatetime","datetime":bound,"datetime_format":"%Y-%m-%d",
            "min_datetime":"{{ (today_utc() - duration('P365D')).strftime('%Y-%m-%d') }}",
            "min_datetime_format":"%Y-%m-%d"},
        "end_datetime":{"type":"MinMaxDatetime",
            "datetime":"{{ (today_utc() - duration('P1D')).strftime('%Y-%m-%d') }}",
            "datetime_format":"%Y-%m-%d"}
    });
    compile(&source, &connection).unwrap();
}

#[test]
fn a_cursor_step_may_be_weeks_or_a_mix_of_days_and_hours() {
    use super::cursor::duration;
    for (text, micros) in [
        ("P1W", 7 * 86_400_000_000_i64),
        ("P2W", 14 * 86_400_000_000),
        ("P1DT12H", 129_600_000_000),
        ("PT0.001S", 1_000),
        ("P7D", 7 * 86_400_000_000),
    ] {
        assert_eq!(
            duration(text, false).unwrap().num_microseconds(),
            Some(micros),
            "{text}"
        );
    }
    for refused in ["P1M", "P1Y", "PT0S", "1W", "P", "PT"] {
        assert!(duration(refused, false).is_err(), "{refused}");
    }
    assert!(duration("PT0S", true).is_ok());
    let (mut source, mut connection) = documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1W",
        "start_datetime":"2026-09-01","end_datetime":"2026-09-30"
    });
    compile(&source, &connection).unwrap();
}

#[test]
fn a_page_size_may_travel_in_a_header() {
    let (mut source, connection) = cursor_documents(
        "{{ response.next }}",
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}),
    );
    let paginator = &mut source["streams"][0]["retriever"]["paginator"];
    paginator["pagination_strategy"]["page_size"] = json!(10);
    paginator["page_size_option"] = json!({"type":"RequestOption","inject_into":"header","field_name":"X-Pagination-Page-Size"});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}],"next":"p2"})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    for request in &http.requests {
        assert_eq!(
            request
                .headers
                .get("x-pagination-page-size")
                .map(String::as_str),
            Some("10")
        );
        assert!(!request.url.contains("X-Pagination"), "{}", request.url);
    }
}

#[test]
fn a_parent_written_inline_needs_no_entry_in_streams() {
    for same_name_declared_differently in [false, true] {
        let (mut source, connection) = documents();
        let mut parent = stream("parent_a");
        parent["retriever"]["requester"]["path"] = json!("parents");
        source["streams"][0]["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[{"type":"ParentStreamConfig","stream":parent,
                "parent_key":"id","partition_field":"parent_id",
                "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"parent"}}]
        });
        if same_name_declared_differently {
            // The declared stream of that name is another definition: the inline one is its own.
            source["streams"]
                .as_array_mut()
                .unwrap()
                .push(stream("parent_a"));
        }
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1},{"id":2}]})),
            (200, json!({"items":[{"id":10}]})),
            (200, json!({"items":[{"id":20}]})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
        assert_eq!(urls.len(), 3, "{urls:?}");
        assert!(urls[0].ends_with("/parents"), "{urls:?}");
        assert!(urls[1].contains("parent=1") && urls[2].contains("parent=2"));
        assert_eq!(sink.pages.len(), 2);
    }
}

#[test]
fn an_absent_or_empty_request_option_is_left_out_as_the_cdk_does() {
    for (config, expected_url_part, absent) in [
        (json!({"q":"x y"}), "q=x+y", false),
        (json!({}), "q=", true),
    ] {
        let (mut source, mut connection) = documents();
        connection["config"] = config;
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["request_parameters"] = json!({
            "q":"{{ config['q'] }}",
            "enc":"{{ config['q'] | urlencode }}",
            "kept":"1"
        });
        requester["request_headers"] = json!({"X-Q":"{{ config['q'] }}"});
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
        run(&plan, &mut http, Mode::Extract, &Limits::default())
            .0
            .unwrap();
        let request = &http.requests[0];
        assert!(request.url.contains("kept=1"), "{}", request.url);
        assert_eq!(
            request.url.contains(expected_url_part),
            !absent,
            "{}",
            request.url
        );
        assert_eq!(request.url.contains("enc="), !absent, "{}", request.url);
        assert_eq!(request.headers.contains_key("x-q"), !absent);
    }
}

/// One record per requested day (`start=`), the record of day N having id N; each send stays
/// in flight a moment so concurrent windows overlap. The day `fail_on` answers 400.
#[derive(Clone)]
struct DailyWindows {
    days: Arc<Mutex<Vec<String>>>,
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
    fail_on: Option<&'static str>,
}

impl HttpPort for DailyWindows {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.maximum.fetch_max(active, Ordering::AcqRel);
        std::thread::sleep(Duration::from_millis(50));
        self.active.fetch_sub(1, Ordering::AcqRel);
        let day = request
            .url
            .split("start=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .unwrap()
            .to_owned();
        self.days.lock().unwrap().push(day.clone());
        if self.fail_on.and_then(|fail| fail.strip_prefix("panic:")) == Some(day.as_str()) {
            panic!("a window worker panics");
        }
        let id: u32 = day[8..].parse().unwrap();
        Ok(HttpResponse {
            status: if self.fail_on == Some(day.as_str()) {
                400
            } else {
                200
            },
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items":[{"id":id,"date":day}]})).unwrap(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

/// Six daily windows of one incremental stream, read by up to `workers` at once.
fn daily_windows(
    workers: u64,
    fail_on: Option<&'static str>,
) -> (Result<ExecutionOutcome>, Sink, DailyWindows) {
    daily_windows_in(workers, fail_on, Mode::Extract, false)
}

/// [`daily_windows`] in `mode`, with a destination mapper (Airbyte columns) when `mapped`.
fn daily_windows_in(
    workers: u64,
    fail_on: Option<&'static str>,
    mode: Mode,
    mapped: bool,
) -> (Result<ExecutionOutcome>, Sink, DailyWindows) {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["path"] = json!("items");
    source["streams"][0]["schema_loader"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D",
        "start_datetime":"2026-09-01","end_datetime":"2026-09-06",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":workers});
    connection["streams"][0]["sync_mode"] = json!("incremental");
    let mapper = mapped.then(|| {
        crate::mapping::Mapper::compile_with_metadata(
            &json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string"}}}),
            "avro",
        )
        .unwrap()
    });
    let plan = super::compile::compile_with_mapper(&source, &connection, mapper, None).unwrap();
    let mut http = DailyWindows {
        days: Arc::new(Mutex::new(Vec::new())),
        active: Arc::new(AtomicUsize::new(0)),
        maximum: Arc::new(AtomicUsize::new(0)),
        fail_on,
    };
    let mut sink = Sink::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut SharedTime(Arc::new(Mutex::new(Duration::ZERO))),
        &mut sink,
        &Limits::default(),
        mode,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    (result, sink, http)
}

fn sink_ids(sink: &Sink) -> Vec<u64> {
    sink.pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|record| record["id"].as_u64().unwrap()))
        .collect()
}

#[cfg(feature = "otel")]
#[test]
fn parallel_windows_export_request_and_sink_spans_under_the_run() {
    use opentelemetry::global::BoxedTracer;
    use opentelemetry::trace::{TraceContextExt, Tracer, TracerProvider};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("parallel-execution-test");
    let context = opentelemetry::Context::new().with_span(tracer.start("run"));
    let parent = context.span().span_context().clone();
    let context = crate::telemetry::with_phase_tracer(context, BoxedTracer::new(Box::new(tracer)));
    let _guard = context.attach();

    let (result, sink, _) = daily_windows(3, None);
    result.unwrap();
    assert_eq!(sink_ids(&sink).len(), 6);
    let spans = exporter.get_finished_spans().unwrap();
    let requests: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "runnel.request")
        .collect();
    let writes: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "runnel.sink.write")
        .collect();
    assert_eq!(requests.len(), 6);
    assert_eq!(writes.len(), 6);
    for span in requests.iter().chain(&writes) {
        assert_eq!(span.parent_span_id, parent.span_id());
        assert_eq!(span.span_context.trace_id(), parent.trace_id());
        assert!(
            span.attributes
                .contains(&opentelemetry::KeyValue::new("runnel.stream", "items"))
        );
    }
}

#[test]
fn a_backfills_windows_are_read_in_parallel_and_reach_the_sink_in_window_order() {
    let (sequential, sequential_sink, sequential_http) = daily_windows(1, None);
    let (parallel, parallel_sink, parallel_http) = daily_windows(3, None);
    assert_eq!(sequential_http.maximum.load(Ordering::Acquire), 1);
    assert!(parallel_http.maximum.load(Ordering::Acquire) > 1);
    assert_eq!(sink_ids(&parallel_sink), [1, 2, 3, 4, 5, 6]);
    assert_eq!(sink_ids(&parallel_sink), sink_ids(&sequential_sink));
    let (sequential, parallel) = (sequential.unwrap(), parallel.unwrap());
    assert_eq!(parallel.next_cursor_states, sequential.next_cursor_states);
    assert_eq!(parallel.next_cursor_states[&0], json!("2026-09-06"));
    assert_eq!(
        parallel.report.source_schema_observations,
        sequential.report.source_schema_observations
    );
    assert_eq!(
        parallel.report.source_schema_observations[&0],
        SourceSchemaObservation {
            examined: 6,
            matching: 6,
            mismatching: 0
        }
    );
    assert_eq!(parallel.report.requests, 6);
    assert_eq!(parallel.report.partitions, 6);
}

#[test]
fn a_failed_parallel_window_ends_the_run_after_the_windows_before_it() {
    // Day 1 runs first on its own; days 2-4 form a batch whose third window fails.
    let (result, sink, http) = daily_windows(3, Some("2026-09-04"));
    assert!(result.is_err());
    assert_eq!(sink_ids(&sink), [1, 2, 3]);
    let mut days = http.days.lock().unwrap().clone();
    days.sort();
    assert_eq!(
        days,
        ["2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04"]
    );
}

#[test]
fn a_panicking_window_worker_fails_the_batch_without_delivering_the_failed_window() {
    let (result, sink, _) = daily_windows(3, Some("panic:2026-09-04"));
    assert_eq!(result.err(), Some(ExecutionError::Concurrency));
    let ids = sink_ids(&sink);
    assert!(!ids.is_empty());
    assert!([1, 2, 3].starts_with(&ids));
}

#[test]
fn a_failed_window_stops_the_later_windows_of_its_batch() {
    // Day 2 fails at once; days 3 and 4 of its batch see the failure and stop, so no page of
    // theirs is kept and nothing after the batch is requested.
    let (result, sink, http) = daily_windows(3, Some("2026-09-02"));
    assert!(result.is_err());
    assert_eq!(sink_ids(&sink), [1]);
    assert!(
        !http
            .days
            .lock()
            .unwrap()
            .iter()
            .any(|day| day.as_str() > "2026-09-04")
    );
}

#[test]
fn parallel_windows_map_records_only_where_the_sequential_path_does() {
    // Extraction maps every window in order, as one worker would.
    let (extract, extract_sink, _) = daily_windows_in(3, None, Mode::Extract, true);
    let (sequential, sequential_sink, _) = daily_windows_in(1, None, Mode::Extract, true);
    extract.unwrap();
    sequential.unwrap();
    assert_eq!(extract_sink.pages, sequential_sink.pages);
    assert!(
        extract_sink
            .pages
            .iter()
            .flat_map(|(_, records)| records)
            .all(|record| record.get("_runnel_raw_id").is_some())
    );
    // A read returns source records, from every window.
    let (read, read_sink, _) = daily_windows_in(3, None, Mode::Read, true);
    read.unwrap();
    assert_eq!(sink_ids(&read_sink), [1, 2, 3, 4, 5, 6]);
    assert!(
        read_sink
            .pages
            .iter()
            .flat_map(|(_, records)| records)
            .all(|record| record.get("_runnel_raw_id").is_none())
    );
}

/// Answers by path: `/items` lists two parents, every child path one record per parent.
struct ByPath(Vec<String>);

impl HttpPort for ByPath {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.0.push(request.url.clone());
        let body = if request.url.ends_with("/items") {
            json!({"items":[{"id":1},{"id":2}]})
        } else {
            json!({"items":[{"id":10}]})
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

#[test]
fn a_parent_shared_by_two_children_is_read_once_per_run() {
    let (mut source, mut connection) = documents();
    let child = |name: &str| {
        let mut child = stream(name);
        child["retriever"]["requester"]["path"] =
            json!(format!("{name}/{{{{ stream_partition.item_id }}}}"));
        child["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[{
                "type":"ParentStreamConfig","stream":stream("items"),
                "parent_key":"id","partition_field":"item_id"
            }]
        });
        child
    };
    source["streams"] = json!([stream("items"), child("first"), child("second")]);
    connection["streams"] = json!([
        {"name":"first","sync_mode":"full_refresh"},
        {"name":"second","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = ByPath(Vec::new());
    let mut sink = Sink::default();
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    )
    .unwrap();
    let parent_reads = http.0.iter().filter(|url| url.ends_with("/items")).count();
    assert_eq!(parent_reads, 1, "{:?}", http.0);
    // Each child still reads one partition per parent.
    assert_eq!(http.0.len(), 5, "{:?}", http.0);
    assert_eq!(
        sink.pages
            .iter()
            .map(|(_, records)| records.len())
            .sum::<usize>(),
        4
    );
}

#[test]
fn an_async_report_may_be_larger_than_one_page() {
    // A 2 MiB report with a 1 MiB page limit: the report has its own (larger) bound.
    let (source, connection) = async_documents();
    let plan = compile(&source, &connection).unwrap();
    let filler = "x".repeat(1000);
    let records = (0..2000)
        .map(|id| format!(r#"{{"id":{id},"pad":"{filler}"}}"#))
        .collect::<Vec<_>>()
        .join(",");
    let report = format!(r#"{{"records":[{records}]}}"#).into_bytes();
    assert!(report.len() > 2 * 1024 * 1024 - 100_000);
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/report.json"}"#
                .to_vec(),
        ),
        (200, report),
    ]);
    let mut sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits {
            response_bytes: 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap();
    assert_eq!(
        sink.pages
            .iter()
            .map(|(_, records)| records.len())
            .sum::<usize>(),
        2000
    );
}

#[test]
fn an_incremental_dependency_reads_the_parent_from_the_cursor_the_child_committed() {
    let (mut source, mut connection) = documents();
    let cursor = |field: &str, option: &str| {
        json!({
            "type":"DatetimeBasedCursor","cursor_field":field,"datetime_format":"%Y-%m-%d",
            "start_datetime":"2024-01-01",
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":option}
        })
    };
    let mut parent = stream("items");
    parent["incremental_sync"] = cursor("updated", "since");
    parent["schema_loader"]["schema"]["properties"]["updated"] = json!({"type":"string"});
    let mut child = stream("child");
    child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition.item_id }}");
    child["incremental_sync"] = cursor("date", "after");
    child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig","stream":parent.clone(),"parent_key":"id",
            "partition_field":"item_id","incremental_dependency":true
        }]
    });
    source["streams"] = json!([parent, child]);
    connection["streams"] = json!([{"name":"child","sync_mode":"incremental"}]);
    let plan = compile(&source, &connection).unwrap();
    let mut first = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"updated":"2024-02-01"},{"id":2,"updated":"2024-03-01"}]}),
        ),
        (200, json!({"items":[{"id":10,"date":"2024-02-02"}]})),
        (200, json!({"items":[{"id":20,"date":"2024-03-02"}]})),
    ]);
    let outcome = plan
        .execute_from_state(
            &mut first,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    let state = outcome.next_cursor_states[&1].clone();
    assert_eq!(
        state[super::cursor::parent_state_key(&plan.available_stream_keys[0])],
        json!("2024-03-01"),
        "{state}"
    );
    // The next run reads the parent from there: only parents changed since.
    let mut second = Http::new(vec![
        (200, json!({"items":[{"id":2,"updated":"2024-03-05"}]})),
        (200, json!({"items":[{"id":21,"date":"2024-03-06"}]})),
    ]);
    let outcome = plan
        .execute_from_state(
            &mut second,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            BTreeMap::from([(1, state)]),
        )
        .unwrap();
    assert!(
        second.requests[0].url.contains("since=2024-03-01"),
        "{}",
        second.requests[0].url
    );
    assert_eq!(second.requests.len(), 2);
    let state = &outcome.next_cursor_states[&1];
    assert_eq!(
        state[super::cursor::parent_state_key(&plan.available_stream_keys[0])],
        json!("2024-03-05")
    );
    // The partition not read this run keeps its state.
    assert_eq!(state.as_object().unwrap().len(), 3);
}

fn incremental_dependency_plan(child_mode: &str) -> ExecutionPlan {
    let (mut source, mut connection) = documents();
    let cursor = |field: &str, option: &str| {
        json!({
            "type":"DatetimeBasedCursor","cursor_field":field,"datetime_format":"%Y-%m-%d",
            "start_datetime":"2024-01-01",
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":option}
        })
    };
    let mut parent = stream("items");
    parent["incremental_sync"] = cursor("updated", "since");
    parent["schema_loader"]["schema"]["properties"]["updated"] = json!({"type":"string"});
    let mut child = stream("child");
    child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition.item_id }}");
    child["incremental_sync"] = cursor("date", "after");
    child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig","stream":parent.clone(),"parent_key":"id",
            "partition_field":"item_id","incremental_dependency":true
        }]
    });
    source["streams"] = json!([parent, child]);
    connection["streams"] = json!([{"name":"child","sync_mode":child_mode}]);
    compile(&source, &connection).unwrap()
}

#[test]
fn a_full_refresh_child_reads_its_parent_in_full_and_keeps_no_parent_cursor() {
    let plan = incremental_dependency_plan("full_refresh");
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"updated":"2024-02-01"}]})),
        (200, json!({"items":[{"id":10,"date":"2024-02-02"}]})),
    ]);
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    assert!(outcome.next_cursor_states.is_empty());
}

#[test]
fn a_parent_dated_in_the_future_never_moves_the_floor_past_the_run() {
    let plan = incremental_dependency_plan("incremental");
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1,"updated":"2999-01-01"}]})),
        (200, json!({"items":[{"id":10,"date":"2024-02-02"}]})),
    ]);
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    let floor = &outcome.next_cursor_states[&1]
        [super::cursor::parent_state_key(&plan.available_stream_keys[0])];
    let floor = floor.as_str().unwrap();
    assert!(floor < "2999-01-01", "{floor}");
}

#[test]
fn a_views_runs_are_counted_from_the_end_of_each_object_path() {
    let object = |path: &str| crate::commit::ObjectRef {
        path: path.to_owned(),
        generation: 1,
        sha256: "0".repeat(64),
        bytes: 1,
        records: 1,
    };
    let objects = [
        // A destination prefix that itself contains `staging/conn/x`.
        object("staging/conn/x/staging/conn/run-1/attempt/stream=items/part-00000.avro"),
        object("staging/conn/x/staging/conn/run-1/attempt/stream=items/part-00001.avro"),
        object("staging/conn/x/staging/conn/run-2/attempt/stream=items/part-00000.avro"),
        // Another connection's object, and a path that is not a staged part.
        object("staging/other/run-3/attempt/stream=items/part-00000.avro"),
        object("data/conn/run-4.avro"),
    ];
    assert_eq!(super::execute_commit::view_runs(&objects, "conn"), 2);
}

#[test]
fn every_async_http_phase_preserves_safe_source_failure_evidence() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        for (status, category, action) in [
            (
                401,
                SourceHttpFailureCategory::ConfigError,
                SourceHttpAction::Fail,
            ),
            (
                429,
                SourceHttpFailureCategory::TransientError,
                SourceHttpAction::RateLimited,
            ),
            (
                409,
                SourceHttpFailureCategory::SystemError,
                SourceHttpAction::Retry,
            ),
        ] {
            let (mut source, connection) = async_documents();
            for requester in [
                "creation_requester",
                "polling_requester",
                "download_requester",
            ] {
                source["streams"][0]["retriever"][requester]["error_handler"] = json!({
                    "type":"DefaultErrorHandler","max_retries":0,
                    "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}]
                });
            }
            if phase == "download_target_requester" {
                let handler =
                    source["streams"][0]["retriever"]["polling_requester"]["error_handler"].clone();
                async_http_phase_requester(&mut source, phase)["error_handler"] = handler;
            }
            let plan = compile(&source, &connection).unwrap();
            let mut replies = async_http_phase_prefix(phase);
            replies.push((
                status,
                br#"{"token":"CANARY-sensitive-provider-body"}"#.to_vec(),
            ));
            let expected_requests = replies.len();
            let mut http = AsyncHttp::new(replies);
            let mut control = AsyncControl {
                run_id: format!("async-{phase}-{status}"),
                ..Default::default()
            };
            let mut sink = Sink::default();
            let mut clock = Time::default();
            let error = execute_async_fixture(
                &plan,
                &mut http,
                &mut clock,
                &mut sink,
                &mut control,
                &Limits::default(),
            )
            .err()
            .unwrap();
            assert_eq!(
                error.source_http_diagnostic(),
                Some(&SourceHttpDiagnostic {
                    status: Some(status),
                    category,
                    action,
                    attempts: 1,
                    retry_exhausted: phase != "creation_requester"
                        && action != SourceHttpAction::Fail,
                    stop_reason: None,
                    request_id: None,
                }),
                "{phase} {status}: {error}"
            );
            assert_eq!(http.requests.len(), expected_requests);
            if phase == "creation_requester" {
                assert_async_creation_single_attempt(
                    &control,
                    http.requests.len(),
                    clock.elapsed(),
                );
            }
            assert!(sink.pages.is_empty());
            assert!(!format!("{error:?} {error}").contains("CANARY"));
        }
    }
}

#[test]
fn async_cleanup_retries_unmapped_responses_and_transport_failures() {
    fn cleanup() -> super::runner::AsyncCleanupRequest {
        super::runner::AsyncCleanupRequest {
            #[cfg(feature = "otel")]
            stream: "items".into(),
            memory: MemoryBudget::new(64 * 1024 * 1024),
            request: HttpRequest {
                url: "https://api.example.invalid/delete".into(),
                method: HttpMethod::Post,
                headers: BTreeMap::new(),
                body: None,
                json_rpc_id: None,
                transport: Default::default(),
            },
            rules: vec![super::retry::default_mapping_rule(
                vec![super::retry::Strategy::Constant(Duration::ZERO)],
                1,
            )],
        }
    }
    let mut retry_delay = Duration::ZERO;
    let mut report = ExecutionReport::default();
    let mut http = Http::new(vec![(409, json!({"error":"CANARY"})), (200, json!({}))]);
    super::runner::run_async_cleanups(
        vec![cleanup()],
        &mut http,
        &crate::insecure_http::InsecureHttpHosts::none(),
        &mut Time::default(),
        &Limits::default(),
        Duration::ZERO,
        0,
        0,
        &mut retry_delay,
        None,
        None,
        Some(&mut report),
    );
    assert_eq!(http.requests.len(), 2);
    assert_eq!(
        (
            report.async_jobs_deleted,
            report.async_job_delete_failures,
            report.retries
        ),
        (1, 0, 1)
    );
    let mut retry_delay = Duration::ZERO;
    let mut report = ExecutionReport::default();
    let mut http = FlakyHttp {
        failures: 1,
        reply: json!({}),
        sent: 0,
        timeouts: vec![],
    };
    super::runner::run_async_cleanups(
        vec![cleanup()],
        &mut http,
        &crate::insecure_http::InsecureHttpHosts::none(),
        &mut Time::default(),
        &Limits::default(),
        Duration::ZERO,
        0,
        0,
        &mut retry_delay,
        None,
        None,
        Some(&mut report),
    );
    assert_eq!(http.sent, 2);
    assert_eq!(
        (
            report.async_jobs_deleted,
            report.async_job_delete_failures,
            report.retries
        ),
        (1, 0, 1)
    );
}

#[test]
fn async_http_pagination_actions_are_rejected_by_auxiliary_compiler_guards() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_requester",
    ] {
        for action in ["RESET_PAGINATION", "SPLIT_REQUEST_WINDOW"] {
            let (mut source, connection) = async_documents();
            source["streams"][0]["retriever"][phase]["error_handler"] = json!({
                "type":"DefaultErrorHandler","response_filters":[
                    {"type":"HttpResponseFilter","http_codes":[400],"action":action}
                ]
            });
            // compile_aux_requester supplies neither a paginator nor a splitting policy.
            // The ordinary request compiler rejects these actions before any source effects.
            assert_eq!(
                compile(&source, &connection).err(),
                Some(ExecutionError::Unsupported),
                "{phase} {action}"
            );
        }
    }
}

fn async_http_phase_prefix(phase: &str) -> Vec<(u16, Vec<u8>)> {
    let mut replies = Vec::new();
    if phase != "creation_requester" {
        replies.push((200, br#"{"id":"job-phase"}"#.to_vec()));
    }
    if matches!(phase, "download_target_requester" | "download_requester") {
        replies.push((
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/job.json"}"#
                .to_vec(),
        ));
    }
    replies
}

fn async_http_phase_requester<'a>(source: &'a mut Value, phase: &str) -> &'a mut Value {
    let retriever = &mut source["streams"][0]["retriever"];
    if phase == "download_target_requester" {
        retriever[phase] = json!({
            "type":"HttpRequester", "url":"https://api.example.invalid/exports/target"
        });
    }
    &mut retriever[phase]
}

fn assert_async_creation_single_attempt(control: &AsyncControl, sends: usize, elapsed: Duration) {
    assert_eq!(sends, 1, "ambiguous creation cannot retry internally");
    assert_eq!(elapsed, Duration::ZERO, "creation never waits for a retry");
    assert_eq!(control.records.len(), 1);
    let record =
        super::source_job::SourceJobRecord::decode(&control.records.values().next().unwrap().1)
            .unwrap();
    assert_eq!(record.status, super::source_job::SourceJobStatus::Creating);
    assert!(record.provider_job_id.is_none());
    assert!(record.download_target.is_none());
}

#[test]
fn async_http_ignore_on_success_preserves_each_phase_response() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_requester",
    ] {
        let (mut source, connection) = async_documents();
        source["streams"][0]["retriever"][phase]["error_handler"] = json!({
            "type":"DefaultErrorHandler","response_filters":[
                {"type":"HttpResponseFilter","http_codes":[200],"action":"IGNORE"}
            ]
        });
        let plan = compile(&source, &connection).unwrap();
        let mut replies = async_http_phase_prefix("download_requester");
        replies.push((200, br#"{"records":[{"id":9}]}"#.to_vec()));
        let mut http = AsyncHttp::new(replies);
        let mut control = AsyncControl {
            run_id: format!("ignore-{phase}"),
            ..Default::default()
        };
        let mut sink = Sink::default();
        let outcome = execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut sink,
            &mut control,
            &Limits::default(),
        )
        .unwrap();
        assert_eq!(outcome.report.records, 1, "{phase}");
        assert_eq!(http.requests.len(), 3);
        assert_eq!(sink.pages, vec![(0, vec![json!({"id":9})])]);
    }
}

#[test]
fn async_http_no_response_exhaustion_preserves_valid_transport_evidence() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        let (mut source, connection) = async_documents();
        async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
            "type":"DefaultErrorHandler","max_retries":1,
            "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}]
        });
        let plan = compile(&source, &connection).unwrap();
        let prefix = async_http_phase_prefix(phase);
        let attempts = if phase == "creation_requester" { 1 } else { 2 };
        let expected_requests = prefix.len() + attempts;
        // Empty replies report transport failure: creation sends once; other phases retry.
        let mut http = AsyncHttp::new(prefix);
        let mut control = AsyncControl {
            run_id: format!("no-response-{phase}"),
            ..Default::default()
        };
        let mut sink = Sink::default();
        let mut clock = Time::default();
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut sink,
            &mut control,
            &Limits::default(),
        )
        .err()
        .unwrap();
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(
            diagnostic,
            &SourceHttpDiagnostic {
                status: None,
                category: SourceHttpFailureCategory::TransientError,
                action: SourceHttpAction::Retry,
                attempts: attempts as u32,
                retry_exhausted: phase != "creation_requester",
                stop_reason: None,
                request_id: None,
            }
        );
        assert!(diagnostic.is_valid());
        assert_eq!(http.requests.len(), expected_requests);
        if phase == "creation_requester" {
            assert_async_creation_single_attempt(&control, http.requests.len(), clock.elapsed());
        }
        assert!(sink.pages.is_empty());
    }
}

#[test]
fn async_http_refresh_action_keeps_valid_failure_evidence() {
    let (mut source, mut connection) = async_documents();
    let creation = &mut source["streams"][0]["retriever"]["creation_requester"];
    creation["authenticator"] = json!({
        "type":"OAuthAuthenticator","client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}","refresh_token":"{{ config['refresh_token'] }}",
        "grant_type":"refresh_token","token_refresh_endpoint":"https://auth.example.invalid/token"
    });
    creation["error_handler"] = json!({"type":"DefaultErrorHandler","response_filters":[
        {"type":"HttpResponseFilter","http_codes":[401],"action":"REFRESH_TOKEN_THEN_RETRY"}
    ]});
    connection["secrets"] = json!({
        "client_id":"projects/test/secrets/key/versions/7",
        "client_secret":"projects/test/secrets/key/versions/7",
        "refresh_token":"projects/test/secrets/key/versions/7"
    });
    let plan = compile(&source, &connection)
        .expect("dynamic auth permits this action to reach an async requester");
    let mut http = AsyncHttp::new(vec![
        (
            200,
            br#"{"access_token":"CANARY-token","expires_in":3600}"#.to_vec(),
        ),
        (401, br#"{"error":"CANARY-provider"}"#.to_vec()),
    ]);
    let mut control = AsyncControl {
        run_id: "refresh-action".into(),
        ..Default::default()
    };
    let mut sink = Sink::default();
    let error = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .err()
    .unwrap();
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(
        diagnostic,
        &SourceHttpDiagnostic {
            status: Some(401),
            category: SourceHttpFailureCategory::ConfigError,
            action: SourceHttpAction::RefreshTokenThenRetry,
            attempts: 1,
            retry_exhausted: false,
            stop_reason: None,
            request_id: None,
        }
    );
    assert!(diagnostic.is_valid());
    assert_eq!(http.requests.len(), 2);
    assert!(sink.pages.is_empty());
    assert!(!format!("{error:?} {error}").contains("CANARY"));
}

#[test]
fn async_http_retry_stops_keep_phase_context_without_extra_effects() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        for (strategy, mut limits, primary, stop) in [
            (
                json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}),
                Limits {
                    retry_delay: Duration::from_secs(2),
                    ..Limits::default()
                },
                ExecutionError::Budget,
                SourceHttpStopReason::Budget,
            ),
            (
                json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}),
                Limits {
                    elapsed: Duration::from_secs(2),
                    ..Limits::default()
                },
                ExecutionError::Deadline,
                SourceHttpStopReason::Deadline,
            ),
            (
                json!({"type":"WaitTimeFromHeader","header":"Retry-After"}),
                Limits {
                    retry_delay: Duration::from_secs(2),
                    ..Limits::default()
                },
                ExecutionError::WaitExceedsBudget,
                SourceHttpStopReason::WaitExceedsBudget,
            ),
            (
                json!({"type":"WaitTimeFromHeader","header":"Retry-After","max_waiting_time_in_seconds":2}),
                Limits::default(),
                ExecutionError::WaitExceedsMaximum,
                SourceHttpStopReason::WaitExceedsMaximum,
            ),
            (
                json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}),
                Limits {
                    requests: 1,
                    ..Limits::default()
                },
                ExecutionError::Budget,
                SourceHttpStopReason::Budget,
            ),
        ] {
            let (mut source, connection) = async_documents();
            async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
                "type":"DefaultErrorHandler", "backoff_strategies":[strategy]
            });
            let plan = compile(&source, &connection).unwrap();
            let mut replies = async_http_phase_prefix(phase);
            let prefix_len = replies.len();
            let waited = limits.requests == 1;
            if waited {
                limits.requests += prefix_len;
            }
            replies.push((429, br#"{"error":"CANARY-provider"}"#.to_vec()));
            let mut http = AsyncHttp::new(replies);
            http.replies
                .back_mut()
                .unwrap()
                .headers
                .insert("retry-after".into(), "3".into());
            let mut control = AsyncControl {
                run_id: format!("stop-{phase}"),
                ..Default::default()
            };
            let mut sink = Sink::default();
            let mut clock = Time::default();
            let error = execute_async_fixture(
                &plan,
                &mut http,
                &mut clock,
                &mut sink,
                &mut control,
                &limits,
            )
            .err()
            .unwrap();
            let diagnostic = error.source_http_diagnostic().unwrap();
            if phase == "creation_requester" {
                assert_eq!(
                    error.primary_error(),
                    &ExecutionError::SourceHttp(diagnostic.clone())
                );
                assert_async_creation_single_attempt(
                    &control,
                    http.requests.len(),
                    clock.elapsed(),
                );
            } else {
                assert_eq!(error.primary_error(), &primary, "{phase}: {error}");
            }
            assert_eq!(diagnostic.status, Some(429));
            assert_eq!(diagnostic.action, SourceHttpAction::RateLimited);
            assert_eq!(diagnostic.attempts, 1);
            assert!(!diagnostic.retry_exhausted);
            assert_eq!(
                diagnostic.stop_reason,
                (phase != "creation_requester").then_some(stop)
            );
            assert!(diagnostic.is_valid());
            assert_eq!(http.requests.len(), prefix_len + 1);
            assert_eq!(
                clock.elapsed(),
                Duration::from_secs(u64::from(waited && phase != "creation_requester"))
            );
            assert!(sink.pages.is_empty());
            assert!(!format!("{error:?} {error}").contains("CANARY"));
        }
    }
}

#[test]
fn async_http_byte_bound_after_retry_wait_keeps_the_failed_attempt() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        let (mut source, connection) = async_documents();
        async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
            "type":"DefaultErrorHandler", "backoff_strategies":[
                {"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":1}
            ]
        });
        let plan = compile(&source, &connection).unwrap();
        let mut replies = async_http_phase_prefix(phase);
        let total_bytes = replies.iter().map(|(_, body)| body.len()).sum::<usize>() + 2;
        replies.push((503, b"{}".to_vec()));
        let expected_requests = replies.len();
        let mut http = AsyncHttp::new(replies);
        let mut control = AsyncControl {
            run_id: format!("byte-stop-{phase}"),
            ..Default::default()
        };
        let mut clock = Time::default();
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut Sink::default(),
            &mut control,
            &Limits {
                total_bytes,
                ..Limits::default()
            },
        )
        .err()
        .unwrap();
        let diagnostic = error.source_http_diagnostic().unwrap();
        if phase == "creation_requester" {
            assert_eq!(
                error.primary_error(),
                &ExecutionError::SourceHttp(diagnostic.clone())
            );
            assert_async_creation_single_attempt(&control, http.requests.len(), clock.elapsed());
        } else {
            assert_eq!(error.primary_error(), &ExecutionError::Budget);
        }
        assert_eq!(diagnostic.status, Some(503));
        assert_eq!(diagnostic.attempts, 1);
        assert!(!diagnostic.retry_exhausted);
        assert_eq!(
            diagnostic.stop_reason,
            (phase != "creation_requester").then_some(SourceHttpStopReason::Budget)
        );
        assert_eq!(http.requests.len(), expected_requests);
        assert_eq!(
            clock.elapsed(),
            Duration::from_secs(u64::from(phase != "creation_requester"))
        );
    }
}

#[test]
fn async_http_success_clears_context_before_the_next_phase_budget_stop() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        let (mut source, connection) = async_documents();
        async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
            "type":"DefaultErrorHandler", "backoff_strategies":[
                {"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":1}
            ]
        });
        let plan = compile(&source, &connection).unwrap();
        let mut replies = async_http_phase_prefix(phase);
        let request_limit = replies.len() + 2;
        replies.push((503, b"{}".to_vec()));
        let success = match phase {
            "creation_requester" => json!({"id":"job-recovered"}),
            "polling_requester" => {
                json!({"status":"DONE","download_url":"https://files.example.invalid/job.json"})
            }
            "download_target_requester" => {
                json!({"download_url":"https://files.example.invalid/job.json"})
            }
            // The download succeeds, then decoding exceeds the record budget.
            _ => json!({"records":[{"id":1},{"id":2}]}),
        };
        replies.push((200, serde_json::to_vec(&success).unwrap()));
        let mut http = AsyncHttp::new(replies);
        let mut control = AsyncControl {
            run_id: format!("recovered-phase-{phase}"),
            ..Default::default()
        };
        let mut clock = Time::default();
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut Sink::default(),
            &mut control,
            &Limits {
                requests: request_limit,
                records: 1,
                ..Limits::default()
            },
        )
        .err()
        .unwrap();
        if phase == "creation_requester" {
            let diagnostic = error.source_http_diagnostic().unwrap();
            assert_eq!(
                error.primary_error(),
                &ExecutionError::SourceHttp(diagnostic.clone())
            );
            assert_eq!(diagnostic.status, Some(503));
            assert_eq!(diagnostic.attempts, 1);
            assert!(!diagnostic.retry_exhausted);
            assert!(diagnostic.stop_reason.is_none());
            assert_async_creation_single_attempt(&control, http.requests.len(), clock.elapsed());
            assert_eq!(
                http.replies.len(),
                1,
                "creation cannot reach its queued recovery response"
            );
        } else {
            assert_eq!(error, ExecutionError::Budget, "{phase}");
            assert!(error.source_http_diagnostic().is_none(), "{phase}");
            assert_eq!(http.requests.len(), request_limit);
            assert_eq!(clock.elapsed(), Duration::from_secs(1));
        }
    }
}

#[test]
fn async_http_retry_deadline_keeps_context_and_preserves_job_abort() {
    let (mut source, connection) = async_documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["polling_job_timeout"] = json!(1);
    retriever["polling_requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler", "backoff_strategies":[
            {"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":61}
        ]
    });
    retriever["abort_requester"] = json!({
        "type":"HttpRequester", "http_method":"POST",
        "url":"https://api.example.invalid/exports/{{ creation_response.id }}/abort"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-retry-deadline"}"#.to_vec()),
        (503, b"{}".to_vec()),
        (204, Vec::new()),
    ]);
    let mut control = AsyncControl {
        run_id: "retry-deadline-abort".into(),
        ..Default::default()
    };
    let mut clock = Time::default();
    let mut sink = Sink::default();
    let error = execute_async_fixture(
        &plan,
        &mut http,
        &mut clock,
        &mut sink,
        &mut control,
        &Limits {
            elapsed: Duration::from_secs(65),
            retry_delay: Duration::from_secs(120),
            ..Limits::default()
        },
    )
    .err()
    .unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Deadline);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.status, Some(503));
    assert_eq!(diagnostic.attempts, 1);
    assert!(!diagnostic.retry_exhausted);
    assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Deadline));
    assert_eq!(http.requests.len(), 3);
    assert!(http.requests[2].0.ends_with("/job-retry-deadline/abort"));
    assert_eq!(clock.elapsed(), Duration::ZERO);
    assert!(sink.pages.is_empty());
    let record =
        super::source_job::SourceJobRecord::decode(&control.records.values().next().unwrap().1)
            .unwrap();
    assert_eq!(record.status, super::source_job::SourceJobStatus::Expired);
}

#[test]
fn async_http_completed_wait_keeps_context_when_the_clock_reaches_the_deadline() {
    struct LateWake(Time);
    impl Clock for LateWake {
        fn now(&self) -> DateTime<Utc> {
            self.0.now()
        }
        fn elapsed(&self) -> Duration {
            self.0.elapsed()
        }
        fn sleep(&mut self, wait: Duration) {
            self.0.sleep(wait + Duration::from_secs(2));
        }
    }
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        let (mut source, connection) = async_documents();
        async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
            "type":"DefaultErrorHandler", "backoff_strategies":[
                {"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":1}
            ]
        });
        let plan = compile(&source, &connection).unwrap();
        let mut replies = async_http_phase_prefix(phase);
        replies.push((503, b"{}".to_vec()));
        let expected_requests = replies.len();
        let mut http = AsyncHttp::new(replies);
        let mut control = AsyncControl {
            run_id: format!("late-wake-{phase}"),
            ..Default::default()
        };
        let mut clock = LateWake(Time::default());
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut Sink::default(),
            &mut control,
            &Limits {
                elapsed: Duration::from_secs(2),
                ..Limits::default()
            },
        )
        .err()
        .unwrap();
        let diagnostic = error.source_http_diagnostic().unwrap();
        if phase == "creation_requester" {
            assert_eq!(
                error.primary_error(),
                &ExecutionError::SourceHttp(diagnostic.clone())
            );
            assert_async_creation_single_attempt(&control, http.requests.len(), clock.elapsed());
        } else {
            assert_eq!(error.primary_error(), &ExecutionError::Deadline);
            assert!(clock.elapsed() >= Duration::from_secs(2));
        }
        assert_eq!(diagnostic.status, Some(503));
        assert_eq!(diagnostic.attempts, 1);
        assert!(!diagnostic.retry_exhausted);
        assert_eq!(
            diagnostic.stop_reason,
            (phase != "creation_requester").then_some(SourceHttpStopReason::Deadline)
        );
        assert_eq!(http.requests.len(), expected_requests);
    }
}

#[test]
fn async_http_transport_stops_keep_absent_status_across_all_phases() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        for (strategy, mut limits, primary, stop, waited) in [
            (
                json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}),
                Limits {
                    retry_delay: Duration::from_secs(2),
                    ..Limits::default()
                },
                ExecutionError::Budget,
                SourceHttpStopReason::Budget,
                0,
            ),
            (
                json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":3}),
                Limits {
                    elapsed: Duration::from_secs(2),
                    ..Limits::default()
                },
                ExecutionError::Deadline,
                SourceHttpStopReason::Deadline,
                0,
            ),
            (
                json!({"type":"ExponentialBackoffStrategy","factor":2}),
                Limits {
                    retry_delay: Duration::from_secs(2),
                    ..Limits::default()
                },
                ExecutionError::WaitExceedsBudget,
                SourceHttpStopReason::WaitExceedsBudget,
                0,
            ),
            (
                json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":1}),
                Limits {
                    requests: 1,
                    ..Limits::default()
                },
                ExecutionError::Budget,
                SourceHttpStopReason::Budget,
                1,
            ),
        ] {
            let (mut source, connection) = async_documents();
            async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
                "type":"DefaultErrorHandler", "backoff_strategies":[strategy]
            });
            let plan = compile(&source, &connection).unwrap();
            let prefix = async_http_phase_prefix(phase);
            let expected_requests = prefix.len() + 1;
            if waited == 1 {
                limits.requests += prefix.len();
            }
            let mut http = AsyncHttp::new(prefix);
            let mut control = AsyncControl {
                run_id: format!("transport-stop-{phase}"),
                ..Default::default()
            };
            let mut clock = Time::default();
            let mut sink = Sink::default();
            let error = execute_async_fixture(
                &plan,
                &mut http,
                &mut clock,
                &mut sink,
                &mut control,
                &limits,
            )
            .err()
            .unwrap();
            let diagnostic = error.source_http_diagnostic().unwrap();
            if phase == "creation_requester" {
                assert_eq!(
                    error.primary_error(),
                    &ExecutionError::SourceHttp(diagnostic.clone())
                );
                assert_async_creation_single_attempt(
                    &control,
                    http.requests.len(),
                    clock.elapsed(),
                );
            } else {
                assert_eq!(error.primary_error(), &primary);
            }
            assert_eq!(diagnostic.status, None);
            assert_eq!(diagnostic.action, SourceHttpAction::Retry);
            assert_eq!(diagnostic.attempts, 1);
            assert_eq!(
                diagnostic.stop_reason,
                (phase != "creation_requester").then_some(stop)
            );
            assert!(!diagnostic.retry_exhausted);
            assert!(diagnostic.is_valid());
            assert_eq!(http.requests.len(), expected_requests);
            assert_eq!(
                clock.elapsed(),
                Duration::from_secs(if phase == "creation_requester" {
                    0
                } else {
                    waited
                })
            );
            assert!(sink.pages.is_empty());
        }
    }
}

#[test]
fn async_http_response_budget_metadata_replaces_previous_failure_in_each_phase() {
    struct ResponseBudget(AsyncHttp, u16);
    impl HttpPort for ResponseBudget {
        fn send(
            &mut self,
            request: &HttpRequest,
            limit: usize,
            timeout: Duration,
        ) -> Result<HttpResponse> {
            match self.0.send(request, limit, timeout) {
                Err(ExecutionError::Http) => {
                    Err(ExecutionError::HttpResponseBudget { status: self.1 })
                }
                other => other,
            }
        }
    }
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        for current_status in [200, 503] {
            for previous_failure in [false, true] {
                let (mut source, connection) = async_documents();
                async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
                    "type":"DefaultErrorHandler", "backoff_strategies":[
                        {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
                    ]
                });
                let plan = compile(&source, &connection).unwrap();
                let mut replies = async_http_phase_prefix(phase);
                let creation_stops = phase == "creation_requester" && previous_failure;
                let attempts = 1 + usize::from(previous_failure && !creation_stops);
                let expected_requests = replies.len() + attempts;
                if previous_failure {
                    replies.push((503, b"{}".to_vec()));
                }
                let mut http = ResponseBudget(AsyncHttp::new(replies), current_status);
                let mut control = AsyncControl {
                    run_id: format!("response-budget-{phase}-{previous_failure}"),
                    ..Default::default()
                };
                let mut clock = Time::default();
                let mut sink = Sink::default();
                let error = execute_async_fixture(
                    &plan,
                    &mut http,
                    &mut clock,
                    &mut sink,
                    &mut control,
                    &Limits::default(),
                )
                .err()
                .unwrap();
                let diagnostic = error.source_http_diagnostic().unwrap();
                if creation_stops {
                    assert_eq!(
                        error.primary_error(),
                        &ExecutionError::SourceHttp(diagnostic.clone())
                    );
                } else {
                    assert_eq!(error.primary_error(), &ExecutionError::Budget);
                }
                assert_eq!(
                    diagnostic.status,
                    Some(if creation_stops { 503 } else { current_status })
                );
                assert_eq!(
                    diagnostic.action,
                    if !creation_stops && current_status == 200 {
                        SourceHttpAction::Success
                    } else {
                        SourceHttpAction::Retry
                    }
                );
                assert_eq!(diagnostic.attempts, attempts as u32);
                assert_eq!(
                    diagnostic.stop_reason,
                    (!creation_stops).then_some(SourceHttpStopReason::Budget)
                );
                assert!(!diagnostic.retry_exhausted);
                assert!(diagnostic.is_valid());
                assert_eq!(http.0.requests.len(), expected_requests);
                assert_eq!(clock.elapsed(), Duration::ZERO);
                if phase == "creation_requester" {
                    assert_async_creation_single_attempt(
                        &control,
                        http.0.requests.len(),
                        clock.elapsed(),
                    );
                }
                assert!(sink.pages.is_empty());
            }
        }
    }
}

#[test]
fn async_http_oversized_success_uses_status_before_predicates_in_each_phase() {
    for phase in [
        "creation_requester",
        "polling_requester",
        "download_target_requester",
        "download_requester",
    ] {
        for previous_failure in [false, true] {
            let (mut source, connection) = async_documents();
            async_http_phase_requester(&mut source, phase)["error_handler"] = json!({
                "type":"DefaultErrorHandler", "backoff_strategies":[
                    {"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}
                ], "response_filters":[
                    {"type":"HttpResponseFilter","http_codes":[503],"action":"RETRY"},
                    {"type":"HttpResponseFilter","predicate":"{{ response.get('marker') }}","action":"FAIL"}
                ]
            });
            let plan = compile(&source, &connection).unwrap();
            let mut replies = async_http_phase_prefix(phase);
            let creation_stops = phase == "creation_requester" && previous_failure;
            let attempts = 1 + usize::from(previous_failure && !creation_stops);
            let expected_requests = replies.len() + attempts;
            if previous_failure {
                replies.push((503, b"{}".to_vec()));
            }
            replies.push((
                200,
                serde_json::to_vec(&json!({"marker":"CANARY".repeat(100)})).unwrap(),
            ));
            let mut http = AsyncHttp::new(replies);
            let mut control = AsyncControl {
                run_id: format!("oversized-success-{phase}-{previous_failure}"),
                ..Default::default()
            };
            let mut clock = Time::default();
            let mut sink = Sink::default();
            let error = execute_async_fixture(
                &plan,
                &mut http,
                &mut clock,
                &mut sink,
                &mut control,
                &Limits {
                    response_bytes: 256,
                    total_bytes: 512,
                    ..Limits::default()
                },
            )
            .err()
            .unwrap();
            let diagnostic = error.source_http_diagnostic().unwrap();
            if creation_stops {
                assert_eq!(
                    error.primary_error(),
                    &ExecutionError::SourceHttp(diagnostic.clone())
                );
                assert_eq!(
                    http.replies.len(),
                    1,
                    "creation must not fetch its queued oversized response"
                );
            } else {
                assert_eq!(error.primary_error(), &ExecutionError::Budget);
            }
            assert_eq!(
                diagnostic.status,
                Some(if creation_stops { 503 } else { 200 })
            );
            assert_eq!(
                diagnostic.action,
                if creation_stops {
                    SourceHttpAction::Retry
                } else {
                    SourceHttpAction::Success
                }
            );
            assert_eq!(diagnostic.attempts, attempts as u32);
            assert_eq!(
                diagnostic.stop_reason,
                (!creation_stops).then_some(SourceHttpStopReason::Budget)
            );
            assert!(!diagnostic.retry_exhausted);
            assert!(diagnostic.is_valid());
            assert_eq!(http.requests.len(), expected_requests);
            if phase == "creation_requester" {
                assert_async_creation_single_attempt(
                    &control,
                    http.requests.len(),
                    clock.elapsed(),
                );
            }
            assert!(sink.pages.is_empty());
            assert!(!format!("{error:?} {error}").contains("CANARY"));
        }
    }
}

#[test]
fn async_http_header_wait_aborts_only_for_a_job_time_stop() {
    for time_bound in [false, true] {
        let (mut source, connection) = async_documents();
        let retriever = &mut source["streams"][0]["retriever"];
        retriever["polling_job_timeout"] = json!(1);
        retriever["polling_requester"]["error_handler"] = json!({
            "type":"DefaultErrorHandler", "backoff_strategies":[
                {"type":"WaitTimeFromHeader","header":"Retry-After"}
            ]
        });
        retriever["abort_requester"] = json!({
            "type":"HttpRequester", "http_method":"POST",
            "url":"https://api.example.invalid/exports/{{ creation_response.id }}/abort"
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = AsyncHttp::new(vec![
            (200, br#"{"id":"job-header-wait"}"#.to_vec()),
            (429, b"{}".to_vec()),
            (204, Vec::new()),
        ]);
        http.replies[1]
            .headers
            .insert("retry-after".into(), "61".into());
        let mut control = AsyncControl {
            run_id: format!("header-wait-{time_bound}"),
            ..Default::default()
        };
        let mut clock = Time::default();
        let mut sink = Sink::default();
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut sink,
            &mut control,
            &Limits {
                elapsed: Duration::from_secs(65),
                retry_delay: Duration::from_secs(if time_bound { 120 } else { 2 }),
                ..Limits::default()
            },
        )
        .err()
        .unwrap();
        assert_eq!(error.primary_error(), &ExecutionError::WaitExceedsBudget);
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(diagnostic.status, Some(429));
        assert_eq!(diagnostic.attempts, 1);
        assert_eq!(
            diagnostic.stop_reason,
            Some(SourceHttpStopReason::WaitExceedsBudget)
        );
        assert!(!diagnostic.retry_exhausted);
        assert_eq!(http.requests.len(), if time_bound { 3 } else { 2 });
        if time_bound {
            assert!(http.requests[2].0.ends_with("/job-header-wait/abort"));
        }
        assert_eq!(clock.elapsed(), Duration::ZERO);
        assert!(sink.pages.is_empty());
        let record =
            super::source_job::SourceJobRecord::decode(&control.records.values().next().unwrap().1)
                .unwrap();
        assert_eq!(
            record.status,
            if time_bound {
                super::source_job::SourceJobStatus::Expired
            } else {
                super::source_job::SourceJobStatus::Running
            }
        );
    }
}

#[test]
fn async_http_lease_bound_retry_wait_does_not_expire_or_abort_the_job() {
    for constant in [false, true] {
        let (mut source, connection) = async_documents();
        let retriever = &mut source["streams"][0]["retriever"];
        retriever["polling_job_timeout"] = json!(1);
        let strategy = if constant {
            json!({"type":"ConstantBackoffStrategy","backoff_time_in_seconds":10})
        } else {
            json!({"type":"WaitTimeFromHeader","header":"Retry-After"})
        };
        retriever["polling_requester"]["error_handler"] = json!({
            "type":"DefaultErrorHandler", "backoff_strategies":[strategy]
        });
        retriever["abort_requester"] = json!({
            "type":"HttpRequester", "http_method":"POST",
            "url":"https://api.example.invalid/exports/{{ creation_response.id }}/abort"
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = AsyncHttp::new(vec![
            (200, br#"{"id":"job-lease-bound"}"#.to_vec()),
            (429, b"{}".to_vec()),
            (204, Vec::new()),
        ]);
        http.replies[1]
            .headers
            .insert("retry-after".into(), "10".into());
        let mut control = AsyncControl {
            run_id: format!("lease-bound-{constant}"),
            timeout_bound: Some(Duration::from_secs(3)),
            ..Default::default()
        };
        // A nonzero origin also verifies that requested wakes and job deadlines
        // are compared in the same absolute elapsed-time domain.
        let start = Duration::from_secs(123);
        let mut clock = Time(start);
        let mut sink = Sink::default();
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut sink,
            &mut control,
            &Limits {
                elapsed: Duration::from_secs(65),
                retry_delay: Duration::from_secs(120),
                ..Limits::default()
            },
        )
        .err()
        .unwrap();
        assert_eq!(
            error.primary_error(),
            &if constant {
                ExecutionError::Deadline
            } else {
                ExecutionError::WaitExceedsBudget
            }
        );
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(diagnostic.status, Some(429));
        assert_eq!(diagnostic.attempts, 1);
        assert_eq!(
            diagnostic.stop_reason,
            Some(if constant {
                SourceHttpStopReason::Deadline
            } else {
                SourceHttpStopReason::WaitExceedsBudget
            })
        );
        assert!(!diagnostic.retry_exhausted);
        assert_eq!(http.requests.len(), 2);
        assert_eq!(
            http.replies.len(),
            1,
            "the abort response must remain unused"
        );
        assert_eq!(
            clock.elapsed(),
            start,
            "the lease-bound wait must remain denied"
        );
        assert!(sink.pages.is_empty());
        let record =
            super::source_job::SourceJobRecord::decode(&control.records.values().next().unwrap().1)
                .unwrap();
        assert_eq!(record.status, super::source_job::SourceJobStatus::Running);
    }
}
#[path = "tests/partition_evictions.rs"]
mod partition_evictions;

#[path = "tests/runtime_numeric_identity.rs"]
mod runtime_numeric_identity;

#[path = "tests/persisted_numeric_identity.rs"]
mod persisted_numeric_identity;

#[path = "tests/secret_reference_aliases.rs"]
mod secret_reference_aliases;

#[test]
fn data_integrity_ignored_later_page_fails_the_read() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"}]
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (404, json!({})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.err(), Some(ExecutionError::IncompletePagination));

    let mut http = Http::new(vec![(404, json!({}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 0);
}

#[test]
fn data_integrity_unsafe_reset_fails_instead_of_appending_a_page_twice() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[404],"action":"RESET_PAGINATION"}]
    });
    let plan = compile(&source, &connection).unwrap();
    let full_page = json!({"items":[{"id":1},{"id":2}]});
    let mut http = Http::new(vec![
        (200, full_page.clone()),
        (404, json!({})),
        (200, full_page),
        (200, json!({"items":[{"id":3}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(
        result.err(),
        Some(ExecutionError::PaginationResetNoProgress),
        "staged pages: {:?}",
        sink.pages
    );
}

#[test]
fn r6_7_record_limit_reset_at_exact_eof_succeeds_without_restarting() {
    let (mut source, connection) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["paginator"] = json!({
        "type": "DefaultPaginator",
        "pagination_strategy": {
            "type": "CursorPagination",
            "cursor_value": "{{ response.next }}"
        },
        "page_token_option": {
            "type": "RequestOption",
            "inject_into": "request_parameter",
            "field_name": "cursor"
        }
    });
    retriever["pagination_reset"] = json!({
        "type": "PaginationReset",
        "action": "RESET",
        "limits": {
            "type": "PaginationResetLimits",
            "number_of_records": 2
        }
    });
    let plan = compile(&source, &connection).unwrap();
    // Exact EOF: the single page delivers 2 records (equal to the reset limit) and no next token.
    let mut http = Http::new(vec![(
        200,
        json!({"items": [{"id": 1}, {"id": 2}], "next": null}),
    )]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let outcome = result.expect("exact EOF at the reset record limit should not fail");
    assert_eq!(outcome.report.records, 2);
    assert_eq!(http.requests.len(), 1);
}

/// A cursor-paginated stream whose plain reset is bounded to two records.
fn record_limit_reset_source() -> (Value, Value) {
    let (mut source, connection) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["paginator"] = json!({
        "type": "DefaultPaginator",
        "pagination_strategy": {
            "type": "CursorPagination",
            "cursor_value": "{{ response.next }}"
        },
        "page_token_option": {
            "type": "RequestOption",
            "inject_into": "request_parameter",
            "field_name": "cursor"
        }
    });
    retriever["pagination_reset"] = json!({
        "type": "PaginationReset",
        "action": "RESET",
        "limits": {
            "type": "PaginationResetLimits",
            "number_of_records": 2
        }
    });
    (source, connection)
}

#[test]
fn r6_7_record_limit_reset_one_record_under_the_limit_at_eof_succeeds() {
    let (source, connection) = record_limit_reset_source();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items": [{"id": 1}], "next": null}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let outcome = result.expect("one record under the reset limit at EOF should not fail");
    assert_eq!(outcome.report.records, 1);
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn r6_7_record_limit_reset_one_record_over_the_limit_at_eof_succeeds() {
    let (source, connection) = record_limit_reset_source();
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items": [{"id": 1}, {"id": 2}, {"id": 3}], "next": null}),
    )]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let outcome = result.expect("one record over the reset limit at EOF should not fail");
    assert_eq!(outcome.report.records, 3);
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn r6_7_record_limit_reset_with_a_further_page_still_fails() {
    let (source, connection) = record_limit_reset_source();
    let plan = compile(&source, &connection).unwrap();
    // The limit is reached and a page follows: a plain reset would read the same records again.
    let mut http = Http::new(vec![(
        200,
        json!({"items": [{"id": 1}, {"id": 2}], "next": "page-2"}),
    )]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(
        result.err(),
        Some(ExecutionError::PaginationResetNoProgress)
    );
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn r10_record_limit_splits_without_using_the_repeated_token() {
    let (mut source, connection) = record_limit_reset_source();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-24",
        "end_datetime":"{{ today_utc() }}",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    source["streams"][0]["retriever"]["pagination_reset"]["action"] = json!("SPLIT_USING_CURSOR");
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-25"}],"next":"page-2"}),
        ),
        (
            200,
            json!({"items":[{"id":2,"date":"2026-09-26"}],"next":"page-2"}),
        ),
        (
            200,
            json!({"items":[{"id":2,"date":"2026-09-26"},{"id":3,"date":"2026-09-27"}],"next":null}),
        ),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.unwrap().report.records, 3);
    assert_eq!(http.requests.len(), 3);
    assert!(http.requests[2].url.contains("start=2026-09-26"));
    assert!(!http.requests[2].url.contains("cursor="));
}
