//! A declared `{action: RETRY, http_codes: [202]}` rule retries a 2xx answer on every request path:
//! a plain stream, a partitioned child, a parent read for its children, and the polling and
//! download requests of an asynchronous job. When the attempts run out the request fails as a
//! transient error, not a system fault.
use super::*;

fn retry_accepted(max_retries: u64) -> Value {
    json!({
        "type":"ErrorRules","max_retries":max_retries,
        "response_rules":[{"type":"ResponseRule","http_codes":[202],"action":"RETRY"}],
        "backoffs":[{"type":"ConstantBackoff","backoff_time_in_seconds":0}]
    })
}

#[test]
fn a_plain_stream_retries_a_202_until_the_resource_is_ready() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["reader"]["request"]["error_rules"] = retry_accepted(3);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (202, json!({})),
        (202, json!({})),
        (200, json!({"items":[{"id":1}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!(report.records, 1);
    assert_eq!(report.retries, 2);
    assert_eq!(http.requests.len(), 3);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1})])]);
}

#[test]
fn a_202_whose_attempts_run_out_fails_as_a_transient_error() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["reader"]["request"]["error_rules"] = retry_accepted(1);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (202, json!({"items":[{"id":1}]})),
        (202, json!({"items":[{"id":2}]})),
        (200, json!({"items":[{"id":3}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = result.err().expect("the attempts run out");
    let diagnostic = error.source_http_diagnostic().expect("a source diagnostic");
    assert_eq!(diagnostic.status, Some(202));
    assert_eq!(
        diagnostic.category,
        SourceHttpFailureCategory::TransientError
    );
    assert_eq!(diagnostic.action, SourceHttpAction::Retry);
    assert!(diagnostic.retry_exhausted);
    assert!(error.allows_continuation());
    // One request and one retry; the body of a retried 202 is never read as a page.
    assert_eq!(http.requests.len(), 2);
    assert!(sink.pages.is_empty());
}

#[test]
fn a_202_without_a_declared_rule_is_still_a_good_page() {
    let (source, pipeline) = documents();
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(202, json!({"items":[{"id":1}]}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!((report.records, report.retries), (1, 0));
    assert_eq!(http.requests.len(), 1);
}

#[test]
fn a_partitioned_child_retries_a_202_for_the_partition_that_got_it() {
    let (mut source, mut pipeline) = documents();
    pipeline["config"] = json!({"queue_ids":["a", "b"]});
    source["streams"][0]["reader"]["partition_by"] = json!({
        "type":"ListPartitions","values":"{{ config.queue_ids }}","cursor_field":"queue",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"queue"}
    });
    source["streams"][0]["reader"]["request"]["error_rules"] = retry_accepted(3);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (202, json!({})),
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!((report.records, report.retries), (2, 1));
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    assert_eq!(urls.len(), 3);
    assert!(urls[0].ends_with("queue=a") && urls[1].ends_with("queue=a"));
    assert!(urls[2].ends_with("queue=b"));
}

#[test]
fn a_parent_read_retries_a_202_before_its_children_run() {
    let mut link = parent_config("parents", "id", "pid");
    link["stream"]["reader"]["request"]["error_rules"] = retry_accepted(3);
    let mut child = stream("kids");
    child["reader"]["partition_by"] = json!({"type":"ParentPartitions","parent_links":[link]});
    let mut parents = stream("parents");
    parents["reader"]["request"]["error_rules"] = retry_accepted(3);
    let source = json!({
        "type":"ManifestSource","version":"original-version",
        "check":{"type":"StreamCheck","stream_names":["kids"]},
        "streams":[child, parents]
    });
    let pipeline = json!({"id":"test","streams":[{"name":"kids","sync_mode":"full_refresh"}]});
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (202, json!({})),
        (200, json!({"items":[{"id":7}]})),
        (200, json!({"items":[{"id":70}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!(report.retries, 1);
    assert_eq!(http.requests.len(), 3);
    assert!(http.requests[0].url.ends_with("/parents"));
    assert!(http.requests[1].url.ends_with("/parents"));
    assert!(http.requests[2].url.ends_with("parent=7"));
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":70})])]);
}

#[test]
fn an_async_job_retries_a_202_on_its_polling_and_download_requests() {
    let (mut source, pipeline) = async_documents();
    for phase in ["polling_request", "download_request"] {
        source["streams"][0]["reader"][phase]["error_rules"] = retry_accepted(3);
    }
    let plan = compile(&source, &pipeline).unwrap();
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (202, Vec::new()),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/f.json"}"#.to_vec(),
        ),
        (202, Vec::new()),
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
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
    assert_eq!(outcome.report.retries, 2);
    assert_eq!(http.requests.len(), 5);
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":1})])]);
}

#[test]
fn an_async_poll_that_stays_202_fails_as_a_transient_error() {
    let (mut source, pipeline) = async_documents();
    source["streams"][0]["reader"]["polling_request"]["error_rules"] = retry_accepted(1);
    let plan = compile(&source, &pipeline).unwrap();
    let mut control = AsyncControl {
        run_id: "run-1".into(),
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (202, Vec::new()),
        (202, Vec::new()),
    ]);
    let error = execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut control,
        &Limits::default(),
    )
    .err()
    .expect("the attempts run out");
    let diagnostic = error.source_http_diagnostic().expect("a source diagnostic");
    assert_eq!(diagnostic.status, Some(202));
    assert_eq!(
        diagnostic.category,
        SourceHttpFailureCategory::TransientError
    );
    assert!(diagnostic.retry_exhausted);
}
