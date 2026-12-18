//! Count pagination (`PageIncrement`, `OffsetIncrement`) measures a page by the items the response
//! held, not by the records an expander made of them, and ends early on a `stop_condition`.
use super::*;

fn parents(first: u64, children: &[usize]) -> Vec<Value> {
    let mut next = first * 100;
    children
        .iter()
        .enumerate()
        .map(|(index, count)| {
            let entries: Vec<Value> = (0..*count)
                .map(|_| {
                    next += 1;
                    json!({"id": next})
                })
                .collect();
            json!({"id": first * 10 + index as u64, "children": entries})
        })
        .collect()
}

fn expanding(kind: &str, on_no_records: Option<&str>) -> (ExecutionPlan, Value) {
    let (mut source, pipeline) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["paginator"] = paginator(kind);
    let mut expander = json!({
        "type":"RecordExpander",
        "expand_records_from_field":["children"],
        "merge_parent":false,
        "remain_original_record":false
    });
    if let Some(on_no_records) = on_no_records {
        expander["on_no_records"] = json!(on_no_records);
    }
    retriever["record_selector"]["extractor"]["record_expander"] = expander;
    (compile(&source, &pipeline).unwrap(), source)
}

fn ids(sink: &Sink) -> Vec<u64> {
    sink.pages
        .iter()
        .flat_map(|(_, records)| records)
        .map(|record| record["id"].as_u64().unwrap())
        .collect()
}

#[test]
fn a_page_of_parents_with_empty_children_is_still_a_full_page() {
    let (plan, _) = expanding("PageIncrement", None);
    // Two parents a page; the first of the first page has no children, so the page yields one
    // record from two items.
    let mut http = Http::new(vec![
        (200, json!({"items": parents(1, &[0, 1])})),
        (200, json!({"items": parents(2, &[1, 1])})),
        (200, json!({"items": parents(3, &[2])})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 3);
    assert_eq!(ids(&sink), vec![101, 201, 202, 301, 302]);
}

#[test]
fn an_offset_advances_by_the_items_read_not_the_children() {
    let (plan, _) = expanding("OffsetIncrement", None);
    let mut http = Http::new(vec![
        (200, json!({"items": parents(1, &[0, 1])})),
        (200, json!({"items": parents(2, &[3, 0])})),
        (200, json!({"items": parents(3, &[1])})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let offsets: Vec<String> = http
        .requests
        .iter()
        .map(|request| {
            url::Url::parse(&request.url)
                .unwrap()
                .query_pairs()
                .find(|(key, _)| key == "page")
                .map(|(_, value)| value.into_owned())
                .unwrap()
        })
        .collect();
    assert_eq!(offsets, ["0", "2", "4"]);
    assert_eq!(ids(&sink), vec![101, 201, 202, 203, 301]);
}

#[test]
fn a_parent_without_children_emitted_on_empty_is_one_record_and_one_item() {
    let (plan, _) = expanding("PageIncrement", Some("emit_parent"));
    let mut http = Http::new(vec![
        (200, json!({"items": parents(1, &[0, 0])})),
        (200, json!({"items": parents(2, &[0])})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 2);
    let records: usize = sink.pages.iter().map(|(_, records)| records.len()).sum();
    assert_eq!(records, 3);
}

#[test]
fn many_children_of_a_short_page_do_not_ask_for_another_page() {
    let (plan, _) = expanding("PageIncrement", None);
    // One parent is a short page (the size is two) however many children it has.
    let mut http = Http::new(vec![
        (200, json!({"items": parents(1, &[2, 2])})),
        (200, json!({"items": parents(2, &[5])})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 2);
    assert_eq!(ids(&sink).len(), 9);
}

#[test]
fn a_full_page_continues_even_when_the_filter_drops_every_record() {
    let (mut source, pipeline) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["paginator"] = paginator("PageIncrement");
    retriever["record_selector"]["record_filter"] = json!({
        "type":"RecordFilter",
        "condition":"{{ record['id'] > 100 }}"
    });
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items": [{"id": 1}, {"id": 2}]})),
        (200, json!({"items": [{"id": 101}]})),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 2);
    assert_eq!(ids(&sink), vec![101]);
}

fn counted_with_stop(stop: &str) -> (Value, Value) {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
        json!(stop);
    (source, pipeline)
}

#[test]
fn a_stop_condition_ends_a_count_pagination_after_the_page_it_holds_for() {
    let (source, pipeline) = counted_with_stop("{{ response.page >= response.pages }}");
    let plan = compile(&source, &pipeline).unwrap();
    // Both pages are full: only the total says the second is the last.
    let mut http = Http::new(vec![
        (
            200,
            json!({"page": 1, "pages": 2, "items": [{"id": 1}, {"id": 2}]}),
        ),
        (
            200,
            json!({"page": 2, "pages": 2, "items": [{"id": 3}, {"id": 4}]}),
        ),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 2);
    assert_eq!(ids(&sink), vec![1, 2, 3, 4]);
}

#[test]
fn a_count_pagination_with_a_false_stop_condition_still_ends_on_a_short_page() {
    let (source, pipeline) = counted_with_stop("{{ response.page >= response.pages }}");
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"page": 1, "pages": 9, "items": [{"id": 1}, {"id": 2}]}),
        ),
        (200, json!({"page": 2, "pages": 9, "items": [{"id": 3}]})),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 2);
}

#[test]
fn an_invalid_stop_condition_of_a_count_pagination_is_a_configuration_error() {
    let (source, pipeline) = counted_with_stop("{{ response.page >= ");
    assert!(compile(&source, &pipeline).is_err());
    let (mut source, pipeline) = counted_with_stop("{{ response.page >= response.pages }}");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
        json!(3);
    assert!(compile(&source, &pipeline).is_err());
    // A stop condition that reads the page size needs the strategy to declare one.
    let (mut source, pipeline) = counted_with_stop("{{ last_page_size < page_size }}");
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]
        .as_object_mut()
        .unwrap()
        .remove("page_size");
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn a_native_count_pagination_takes_a_stop_condition() {
    let native = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "test", "version": "0.1.0",
        "base_url": "https://api.example.invalid/",
        "streams": [{
            "name": "items", "path": "items", "records_path": ["items"],
            "pagination": {
                "type": "page_number", "page_param": "page", "start_page": 1,
                "page_size": 2, "limit_param": "limit",
                "stop_condition": "{{ response.page >= response.pages }}"
            }
        }]
    });
    let (_, pipeline) = documents();
    let source = crate::native_manifest::lower(&native).unwrap();
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"page": 1, "pages": 2, "items": [{"id": 1}, {"id": 2}]}),
        ),
        (
            200,
            json!({"page": 2, "pages": 2, "items": [{"id": 3}, {"id": 4}]}),
        ),
    ]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    assert_eq!(http.requests.len(), 2);
    assert_eq!(ids(&sink), vec![1, 2, 3, 4]);
}
