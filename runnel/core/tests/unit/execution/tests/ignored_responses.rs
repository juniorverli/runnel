use super::*;

fn ignoring_404() -> Value {
    json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"}]
    })
}

/// A partition whose first response is ignored is skipped, and the run counts it by status class.
#[test]
fn an_ignored_first_response_is_counted_by_stream_and_status_class() {
    let (mut source, mut pipeline) = documents();
    pipeline["config"] = json!({"queue_ids":["a", "b", "c"]});
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter","values":"{{ config.queue_ids }}","cursor_field":"queue",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"queue"}
    });
    source["streams"][0]["retriever"]["requester"]["error_handler"] = ignoring_404();
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (404, json!({})),
        (200, json!({"items":[{"id":1}]})),
        (404, json!({})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!(report.records, 1);
    assert_eq!(report.ignored_responses, 2);
    assert_eq!(sink.ignored, vec![(0, "4xx".to_owned(), true, 2)]);
    // The count is in the serialized report, and only when something was ignored.
    assert_eq!(
        serde_json::to_value(&report).unwrap()["ignored_responses"],
        2
    );
}

/// A run that ignores nothing reports nothing.
#[test]
fn a_run_that_ignores_nothing_reports_no_ignored_responses() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = ignoring_404();
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":1}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!(report.ignored_responses, 0);
    assert!(sink.ignored.is_empty());
    assert!(
        serde_json::to_value(&report)
            .unwrap()
            .get("ignored_responses")
            .is_none()
    );
}

/// A response ignored after pagination started fails the read and the sink hears of it at once.
#[test]
fn an_ignored_later_page_is_reported_when_the_read_fails() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["requester"]["error_handler"] = ignoring_404();
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1},{"id":2}]})),
        (404, json!({})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(result.err(), Some(ExecutionError::IncompletePagination));
    assert_eq!(sink.ignored, vec![(0, "4xx".to_owned(), false, 1)]);
}
