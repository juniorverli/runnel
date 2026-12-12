//! An `AsyncRetriever` whose `download_paginator` pages through the finished job's results.
use super::*;

fn paginator(strategy: Value) -> Value {
    json!({
        "type":"DefaultPaginator",
        "pagination_strategy":strategy,
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"cursor"},
        "page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"pageSize"}
    })
}

fn cursor_paginator() -> Value {
    paginator(json!({
        "type":"CursorPagination",
        "cursor_value":"{{ response.cursor }}",
        "stop_condition":"{{ not response.cursor }}",
        "page_size":2
    }))
}

fn paged_documents(paginator: Value) -> (Value, Value) {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["download_paginator"] = paginator;
    (source, connection)
}

const DONE: &[u8] =
    br#"{"status":"DONE","download_url":"https://files.example.invalid/job-1.json"}"#;

fn run(
    source: &Value,
    connection: &Value,
    replies: Vec<(u16, Vec<u8>)>,
) -> (Result<ExecutionOutcome>, AsyncHttp, Sink) {
    let plan = compile(source, connection).expect("a paged download compiles");
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(replies);
    let mut sink = Sink::default();
    let outcome = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    );
    (outcome, http, sink)
}

fn ids(sink: &Sink) -> Vec<i64> {
    sink.pages
        .iter()
        .flat_map(|(_, records)| records)
        .map(|record| record["id"].as_i64().unwrap())
        .collect()
}

#[test]
fn native_job_polls_and_downloads_result_pages() {
    let native = json!({
        "api_version": "runnel/v1", "kind": "manifest",
        "id": "snapshot-api", "version": "0.1.0", "base_url": "https://api.example.invalid/",
        "streams": [{
            "name": "snapshots",
            "job": {
                "create": {"path": "snapshots", "method": "POST"},
                "poll": {
                    "request": {"path": "snapshots/{{ creation_response.id }}"},
                    "status_path": ["status"],
                    "statuses": {"running": ["QUEUED"], "completed": ["READY"], "failed": [], "timeout": []},
                    "timeout_minutes": 10
                },
                "target_path": ["result_url"],
                "download": {
                    "request": {"url": "{{ download_target }}"},
                    "decoder": "json",
                    "records_path": ["items"],
                    "pagination": {"type": "cursor", "cursor_path": ["next"], "param": "cursor"}
                }
            }
        }]
    });
    let source = crate::native_manifest::lower(&native).unwrap();
    let connection =
        json!({"id": "test", "streams": [{"name": "snapshots", "sync_mode": "full_refresh"}]});
    let (outcome, http, sink) = run(
        &source,
        &connection,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, br#"{"status":"queued"}"#.to_vec()),
            (
                200,
                br#"{"status":"ready","result_url":"https://files.example.invalid/results"}"#
                    .to_vec(),
            ),
            (200, br#"{"items":[{"id":1}],"next":"c1"}"#.to_vec()),
            (200, br#"{"items":[{"id":2}]}"#.to_vec()),
        ],
    );
    assert_eq!(outcome.unwrap().report.records, 2);
    assert_eq!(ids(&sink), [1, 2]);
    assert_eq!(
        http.requests[4].0,
        "https://files.example.invalid/results?cursor=c1"
    );
}

#[test]
fn a_cursor_paginator_reads_every_page_of_the_finished_job() {
    let (source, connection) = paged_documents(cursor_paginator());
    let (outcome, http, sink) = run(
        &source,
        &connection,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, DONE.to_vec()),
            (
                200,
                br#"{"records":[{"id":1},{"id":2}],"cursor":"c1"}"#.to_vec(),
            ),
            (
                200,
                br#"{"records":[{"id":3},{"id":4}],"cursor":"c2"}"#.to_vec(),
            ),
            (200, br#"{"records":[{"id":5}]}"#.to_vec()),
        ],
    );
    let outcome = outcome.unwrap();
    assert_eq!(ids(&sink), [1, 2, 3, 4, 5]);
    assert_eq!(outcome.report.records, 5);
    let urls: Vec<&str> = http.requests.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(
        urls,
        [
            "https://api.example.invalid/exports",
            "https://api.example.invalid/exports/job-1",
            "https://files.example.invalid/job-1.json?pageSize=2",
            "https://files.example.invalid/job-1.json?cursor=c1&pageSize=2",
            "https://files.example.invalid/job-1.json?cursor=c2&pageSize=2",
        ],
        "each page is asked for once, at its cursor"
    );
    // Every download page carries the download requester's own headers.
    assert!(http.requests[2..].iter().all(|request| {
        request.2.get("x-download-mode").map(String::as_str) == Some("export-file")
    }));
}

#[test]
fn a_page_increment_paginator_stops_on_a_short_page() {
    let (source, connection) = paged_documents(paginator(json!({
        "type":"PageIncrement","page_size":2,"start_from_page":1
    })));
    let mut source = source;
    source["streams"][0]["retriever"]["download_paginator"]["page_token_option"]["field_name"] =
        json!("page");
    let (outcome, http, sink) = run(
        &source,
        &connection,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, DONE.to_vec()),
            (200, br#"{"records":[{"id":1},{"id":2}]}"#.to_vec()),
            (200, br#"{"records":[{"id":3}]}"#.to_vec()),
        ],
    );
    outcome.unwrap();
    assert_eq!(ids(&sink), [1, 2, 3]);
    assert_eq!(http.requests.len(), 4, "no request after the short page");
    assert!(http.requests[3].0.ends_with("?page=2&pageSize=2"));
}

#[test]
fn an_empty_first_page_yields_no_records_and_one_download_request() {
    let (source, connection) = paged_documents(cursor_paginator());
    let (outcome, http, sink) = run(
        &source,
        &connection,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, DONE.to_vec()),
            (200, br#"{}"#.to_vec()),
        ],
    );
    outcome.unwrap();
    assert!(ids(&sink).is_empty());
    assert_eq!(http.requests.len(), 3);
}

#[test]
fn a_repeated_cursor_fails_the_run_instead_of_looping() {
    let (source, connection) = paged_documents(cursor_paginator());
    let (outcome, http, _) = run(
        &source,
        &connection,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, DONE.to_vec()),
            (200, br#"{"records":[{"id":1}],"cursor":"same"}"#.to_vec()),
            (200, br#"{"records":[{"id":2}],"cursor":"same"}"#.to_vec()),
            (200, br#"{"records":[{"id":3}],"cursor":"same"}"#.to_vec()),
        ],
    );
    assert_eq!(outcome.err(), Some(ExecutionError::PageTokenRepeated));
    assert_eq!(http.requests.len(), 4);
}

#[test]
fn a_resumed_job_pages_the_download_again_without_a_new_job() {
    let (source, connection) = paged_documents(cursor_paginator());
    let plan = compile(&source, &connection).unwrap();
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    // The first attempt completes the job, then loses the second page.
    let mut first = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (200, DONE.to_vec()),
        (
            200,
            br#"{"records":[{"id":1},{"id":2}],"cursor":"c1"}"#.to_vec(),
        ),
        (400, br#"{"message":"bad"}"#.to_vec()),
    ]);
    assert!(
        execute_async_fixture(
            &plan,
            &mut first,
            &mut Time::default(),
            &mut Sink::default(),
            &mut control,
            &Limits::default(),
        )
        .is_err()
    );
    let mut second = AsyncHttp::new(vec![
        (
            200,
            br#"{"records":[{"id":1},{"id":2}],"cursor":"c1"}"#.to_vec(),
        ),
        (200, br#"{"records":[{"id":3}]}"#.to_vec()),
    ]);
    let mut sink = Sink::default();
    execute_async_fixture(
        &plan,
        &mut second,
        &mut Time::default(),
        &mut sink,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(ids(&sink), [1, 2, 3]);
    assert_eq!(
        second.requests.len(),
        2,
        "no job is created or polled again"
    );
}

#[test]
fn a_paged_download_still_honours_the_report_size_limit() {
    let (source, connection) = paged_documents(cursor_paginator());
    let plan = compile(&source, &connection).unwrap();
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (200, DONE.to_vec()),
        (
            200,
            br#"{"records":[{"id":1},{"id":2}],"cursor":"c1"}"#.to_vec(),
        ),
        (
            200,
            br#"{"records":[{"id":3},{"id":4}],"cursor":"c2"}"#.to_vec(),
        ),
    ]);
    let limits = Limits {
        records: 3,
        ..Limits::default()
    };
    let error = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut control,
        &limits,
    )
    .err();
    assert_eq!(error, Some(ExecutionError::Budget));
}

#[test]
fn a_paginator_with_a_file_download_is_refused_at_compile_time() {
    let (mut source, connection) = paged_documents(cursor_paginator());
    source["streams"][0]["retriever"]["download_extractor"] =
        json!({"type":"ResponseToFileExtractor"});
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );
}

/// Export jobs name their results by the job's id, on the same host as every other
/// request: the poll answer carries no URL. The download target is then the id, and the
/// requester builds the URL from its own base.
fn composed_documents() -> (Value, Value) {
    let (mut source, connection) = paged_documents(cursor_paginator());
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["download_target_extractor"] = json!({"type":"DpathExtractor","field_path":["id"]});
    retriever["download_requester"] = json!({
        "type":"HttpRequester",
        "url_base":"https://api.example.invalid",
        "path":"/exports/{{ download_target }}/results",
        "request_headers":{"x-download-mode":"results"}
    });
    (source, connection)
}

#[test]
fn a_download_target_may_be_an_id_the_requester_builds_its_url_from() {
    let (source, connection) = composed_documents();
    let (outcome, http, sink) = run(
        &source,
        &connection,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, br#"{"status":"DONE","id":"job-1"}"#.to_vec()),
            (
                200,
                br#"{"records":[{"id":1},{"id":2}],"cursor":"c1"}"#.to_vec(),
            ),
            (200, br#"{"records":[{"id":3}]}"#.to_vec()),
        ],
    );
    outcome.unwrap();
    assert_eq!(ids(&sink), [1, 2, 3]);
    let urls: Vec<&str> = http.requests.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(
        urls[2..],
        [
            "https://api.example.invalid/exports/job-1/results?pageSize=2",
            "https://api.example.invalid/exports/job-1/results?cursor=c1&pageSize=2",
        ]
    );
}

#[test]
fn an_id_target_that_could_change_the_path_is_refused_before_any_download() {
    for target in [
        "../admin",
        "a/b",
        "a?b=c",
        "a#b",
        "..",
        ".",
        "a b",
        "https://evil.invalid/x",
    ] {
        let (source, connection) = composed_documents();
        let poll = json!({"status":"DONE","id":target})
            .to_string()
            .into_bytes();
        let (outcome, http, sink) = run(
            &source,
            &connection,
            vec![(200, br#"{"id":"job-1"}"#.to_vec()), (200, poll)],
        );
        assert_eq!(outcome.err(), Some(ExecutionError::Response), "{target}");
        assert_eq!(http.requests.len(), 2, "{target}: no download request");
        assert!(sink.pages.is_empty());
    }
}

/// The finished job's status names nothing to download, as an export job's does not: the
/// results are at the job's own id, which the creation response gave.
fn creation_id_documents() -> (Value, Value) {
    let (mut source, connection) = paged_documents(cursor_paginator());
    let retriever = &mut source["streams"][0]["retriever"];
    retriever
        .as_object_mut()
        .unwrap()
        .remove("download_target_extractor");
    retriever["download_requester"] = json!({
        "type":"HttpRequester",
        "url_base":"https://api.example.invalid",
        "path":"/exports/{{ creation_response.id }}/results"
    });
    (source, connection)
}

#[test]
fn a_download_may_read_the_creation_response_and_need_no_target_extractor() {
    let (source, connection) = creation_id_documents();
    let (outcome, http, sink) = run(
        &source,
        &connection,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, br#"{"status":"RUNNING"}"#.to_vec()),
            (200, br#"{"status":"DONE"}"#.to_vec()),
            (
                200,
                br#"{"records":[{"id":1},{"id":2}],"cursor":"c1"}"#.to_vec(),
            ),
            (200, br#"{"records":[{"id":3}]}"#.to_vec()),
        ],
    );
    outcome.unwrap();
    assert_eq!(ids(&sink), [1, 2, 3]);
    let urls: Vec<&str> = http.requests.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(
        urls,
        [
            "https://api.example.invalid/exports",
            "https://api.example.invalid/exports/job-1",
            "https://api.example.invalid/exports/job-1",
            "https://api.example.invalid/exports/job-1/results?pageSize=2",
            "https://api.example.invalid/exports/job-1/results?cursor=c1&pageSize=2",
        ],
        "the job is created once, polled twice and its results read once"
    );
}

#[test]
fn a_job_with_no_target_extractor_and_a_whole_url_download_is_refused() {
    let (mut source, connection) = creation_id_documents();
    source["streams"][0]["retriever"]["download_requester"] =
        json!({"type":"HttpRequester","url":"https://example.invalid/"});
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );
}

#[test]
fn a_whole_url_download_still_cannot_read_the_creation_response() {
    let (mut source, connection) = paged_documents(cursor_paginator());
    source["streams"][0]["retriever"]["download_requester"] = json!({
        "type":"HttpRequester",
        "url":"https://example.invalid/{{ creation_response.id }}"
    });
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::Unsupported)
    );
}

/// Serves a job whose results span many pages, and records how many records the sink had when
/// each page was asked for.
struct PagedJob {
    pages: usize,
    delivered: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// For each download page asked for: the records the sink held at that moment.
    sink_held: Vec<usize>,
    requests: usize,
}

const RECORDS_PER_PAGE: usize = 2;

impl HttpPort for PagedJob {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.requests += 1;
        let reply = |body: Vec<u8>| HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body,
        };
        if request.url.ends_with("/exports") {
            return Ok(reply(br#"{"id":"job-1"}"#.to_vec()));
        }
        if request.url.ends_with("/exports/job-1") {
            return Ok(reply(DONE.to_vec()));
        }
        let page: usize = request
            .url
            .split("cursor=c")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .map_or(0, |number| number.parse().unwrap());
        self.sink_held
            .push(self.delivered.load(std::sync::atomic::Ordering::SeqCst));
        let records: Vec<Value> = (0..RECORDS_PER_PAGE)
            .map(|offset| {
                json!({
                    "id": page * RECORDS_PER_PAGE + offset + 1,
                    "blob": "x".repeat(10_000),
                })
            })
            .collect();
        let mut body = json!({ "records": records });
        if page + 1 < self.pages {
            body["cursor"] = json!(format!("c{}", page + 1));
        }
        Ok(reply(serde_json::to_vec(&body).unwrap()))
    }
}

struct CountingSink {
    delivered: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl RecordSink for CountingSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.delivered
            .fetch_add(records.len(), std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// The pages of a job are not collected before the first record is delivered: page N+1 is asked
/// for only after the records of page N reached the sink, so a run holds one page at a time
/// however many the job has. A run that joined the job's pages first would ask for every page
/// while the sink still held nothing.
#[test]
fn a_paged_download_hands_each_page_to_the_sink_before_asking_for_the_next() {
    let pages = 40;
    let (source, connection) = paged_documents(cursor_paginator());
    let plan = compile(&source, &connection).unwrap();
    let delivered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut http = PagedJob {
        pages,
        delivered: delivered.clone(),
        sink_held: Vec::new(),
        requests: 0,
    };
    let mut sink = CountingSink {
        delivered: delivered.clone(),
    };
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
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
            Some(&mut control),
            None,
        )
        .unwrap();
    assert_eq!(outcome.report.records, pages * RECORDS_PER_PAGE);
    assert_eq!(
        delivered.load(std::sync::atomic::Ordering::SeqCst),
        pages * RECORDS_PER_PAGE
    );
    let expected: Vec<usize> = (0..pages).map(|page| page * RECORDS_PER_PAGE).collect();
    assert_eq!(
        http.sink_held, expected,
        "each download page is asked for once the sink holds every earlier page"
    );
}
