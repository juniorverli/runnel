//! A page the API refuses as too big is asked for again, smaller, at the same position.
use super::*;

fn declared(strategy: Value, reduction: Value, token: Value) -> (Value, Value) {
    let (mut source, connection) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["paginator"] = json!({
        "type":"DefaultPaginator","pagination_strategy":strategy,
        "page_token_option":token,
        "page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"limit"}
    });
    retriever["page_size_reduction"] = reduction;
    retriever["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[413],"action":"REDUCE_PAGE_SIZE"}]
    });
    (source, connection)
}

fn cursor_source(reduction: Value) -> (Value, Value) {
    declared(
        json!({"type":"CursorPagination","cursor_value":"{{ response.get('next', '') }}","page_size":8}),
        reduction,
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}),
    )
}

fn offset_source(reduction: Value) -> (Value, Value) {
    declared(
        json!({"type":"OffsetIncrement","page_size":8,"inject_on_first_request":true}),
        reduction,
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"offset"}),
    )
}

fn reduction(extra: Value) -> Value {
    let mut policy = json!({"type":"PageSizeReduction","backoff_seconds":0});
    for (key, value) in extra.as_object().unwrap() {
        policy[key] = value.clone();
    }
    policy
}

fn param(url: &str, name: &str) -> Option<String> {
    url::Url::parse(url)
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn ids(sink: &Sink) -> Vec<u64> {
    sink.pages
        .iter()
        .flat_map(|(_, rows)| rows.iter().map(|row| row["id"].as_u64().unwrap()))
        .collect()
}

fn items(range: std::ops::Range<u64>) -> Vec<Value> {
    range.map(|id| json!({"id": id})).collect()
}

#[test]
fn a_cursor_page_is_asked_for_again_smaller_and_the_token_stays() {
    let (source, connection) = cursor_source(reduction(json!({"minimum_page_size":2})));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (413, json!({})),
        (413, json!({})),
        (200, json!({"items": items(0..2), "next":"t2"})),
        (200, json!({"items": items(2..3)})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!(ids(&sink), [0, 1, 2], "every record once, in order");
    let limits: Vec<_> = http
        .requests
        .iter()
        .map(|r| param(&r.url, "limit").unwrap())
        .collect();
    assert_eq!(limits, ["8", "4", "2", "2"], "NEVER keeps the reduced size");
    let tokens: Vec<_> = http
        .requests
        .iter()
        .map(|r| param(&r.url, "after"))
        .collect();
    assert_eq!(
        tokens,
        [None, None, None, Some("t2".into())],
        "the position never moved"
    );
    assert_eq!(report.requests, 4);
    assert_eq!(report.pages, 2, "a refused page is not a page");
}

#[test]
fn the_configured_size_returns_after_a_successful_page_when_the_policy_says_so() {
    let (source, connection) = cursor_source(reduction(
        json!({"minimum_page_size":2,"reset_policy":"AFTER_SUCCESSFUL_PAGE"}),
    ));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (413, json!({})),
        (200, json!({"items": items(0..4), "next":"t2"})),
        (200, json!({"items": items(4..5)})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(ids(&sink), [0, 1, 2, 3, 4]);
    let limits: Vec<_> = http
        .requests
        .iter()
        .map(|r| param(&r.url, "limit").unwrap())
        .collect();
    assert_eq!(limits, ["8", "4", "8"]);
}

#[test]
fn an_offset_keeps_counting_records_across_a_reduction() {
    let (source, connection) = offset_source(reduction(json!({"minimum_page_size":2})));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (413, json!({})),
        (200, json!({"items": items(0..4)})),
        (200, json!({"items": items(4..8)})),
        (200, json!({"items": items(8..10)})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        ids(&sink),
        (0..10).collect::<Vec<_>>(),
        "nothing skipped or repeated"
    );
    let offsets: Vec<_> = http
        .requests
        .iter()
        .map(|r| param(&r.url, "offset").unwrap())
        .collect();
    assert_eq!(offsets, ["0", "0", "4", "8"]);
    let limits: Vec<_> = http
        .requests
        .iter()
        .map(|r| param(&r.url, "limit").unwrap())
        .collect();
    assert_eq!(limits, ["8", "4", "4", "4"]);
}

#[test]
fn the_reductions_in_a_row_and_the_floor_are_bounded() {
    // `max_attempts` reductions, then the next refusal fails the stream.
    let (source, connection) = cursor_source(reduction(json!({"max_attempts":2})));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (413, json!({})),
        (413, json!({})),
        (413, json!({})),
        (200, json!({"items": items(0..1)})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = result.err().unwrap();
    assert!(
        matches!(error, ExecutionError::SourceHttp(ref d) if d.status == Some(413)),
        "{error:?}"
    );
    assert!(sink.pages.is_empty());
    assert_eq!(http.requests.len(), 3);

    // At the floor only `retries_at_minimum_page_size` unchanged re-issues are left.
    let (source, connection) = cursor_source(reduction(
        json!({"minimum_page_size":4,"retries_at_minimum_page_size":1}),
    ));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (413, json!({})),
        (413, json!({})),
        (413, json!({})),
        (200, json!({"items": items(0..1)})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_err());
    let limits: Vec<_> = http
        .requests
        .iter()
        .map(|r| param(&r.url, "limit").unwrap())
        .collect();
    assert_eq!(
        limits,
        ["8", "4", "4"],
        "one reduction, one retry at the floor, then failure"
    );
}

#[test]
fn a_successful_page_restarts_the_reduction_budget() {
    let (source, connection) = cursor_source(reduction(
        json!({"max_attempts":1,"minimum_page_size":1,"reset_policy":"AFTER_SUCCESSFUL_PAGE"}),
    ));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (413, json!({})),
        (200, json!({"items": items(0..1), "next":"t2"})),
        (413, json!({})),
        (200, json!({"items": items(1..2)})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(
        ids(&sink),
        [0, 1],
        "one reduction per page, however many pages"
    );
}

#[test]
fn a_reduction_that_could_move_the_position_fails_closed_before_any_request() {
    // A page number moves every later boundary when the size changes.
    let (source, connection) = declared(
        json!({"type":"PageIncrement","page_size":8,"start_from_page":1,"inject_on_first_request":true}),
        reduction(json!({})),
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}),
    );
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));
    // A `RequestPath` token is a URL the API built with the old size in it.
    let (source, connection) = declared(
        json!({"type":"CursorPagination","cursor_value":"{{ response.get('next', '') }}","page_size":8}),
        reduction(json!({})),
        json!({"type":"RequestPath"}),
    );
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));
    // The action without the declaration, and the declaration without a paginator.
    let (mut source, connection) = cursor_source(reduction(json!({})));
    source["streams"][0]["retriever"]
        .as_object_mut()
        .unwrap()
        .remove("page_size_reduction");
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Unsupported)
    ));
    let (mut source, connection) = cursor_source(reduction(json!({})));
    source["streams"][0]["retriever"]
        .as_object_mut()
        .unwrap()
        .remove("paginator");
    assert!(compile(&source, &connection).is_err());
    // A floor that is not below the configured size could never reduce anything.
    let (source, connection) = cursor_source(reduction(json!({"minimum_page_size":8})));
    assert!(matches!(
        compile(&source, &connection),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn other_failures_keep_the_ordinary_error_handling() {
    let (source, connection) = cursor_source(reduction(json!({})));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(400, json!({}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert!(result.is_err());
    assert_eq!(
        http.requests.len(),
        1,
        "a 400 is not a page that was too big"
    );
}

fn refused_twice_then_served() -> Http {
    Http::new(vec![
        (413, json!({})),
        (413, json!({})),
        (200, json!({"items": items(0..2)})),
    ])
}

#[test]
fn each_reduction_waits_its_backoff_times_the_attempts_in_a_row_through_the_run_clock() {
    let (source, connection) = cursor_source(reduction(
        json!({"minimum_page_size":2,"backoff_seconds":2}),
    ));
    let plan = compile(&source, &connection).unwrap();
    let mut time = Time::default();
    plan.execute(
        &mut refused_twice_then_served(),
        &mut Secrets::default(),
        &mut time,
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    // 2 s after the first refusal, 4 s after the second.
    assert_eq!(time.elapsed(), Duration::from_secs(6));
}

#[test]
fn a_reduction_wait_that_does_not_fit_the_run_fails_the_page_at_its_deadline() {
    let (source, connection) = cursor_source(reduction(
        json!({"minimum_page_size":2,"backoff_seconds":2}),
    ));
    let plan = compile(&source, &connection).unwrap();
    let limits = Limits {
        elapsed: Duration::from_secs(5),
        ..Limits::default()
    };
    let (result, sink) = run(
        &plan,
        &mut refused_twice_then_served(),
        Mode::Extract,
        &limits,
    );
    assert_eq!(result.err(), Some(ExecutionError::Deadline));
    assert!(
        ids(&sink).is_empty(),
        "nothing of a refused page is delivered"
    );
}
