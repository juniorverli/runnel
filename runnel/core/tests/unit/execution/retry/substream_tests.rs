//! A 404 on the child request of a substream whose parent row was deleted (matrix row H21). The
//! parent list still names the parent, the child path no longer exists, and the child's
//! error handler decides: without an `IGNORE` filter the CDK fails the sync on the first 404, and
//! with one the partition yields no records and the others carry on. Runnel does the same.
use super::status_table_tests::{Run, Step, assert_diagnostic, drive_with, error_reply, reply};
use super::*;
use SourceHttpAction::Fail;
use SourceHttpFailureCategory::SystemError;

fn substream_manifest(child_handler: Option<Value>) -> (Value, Value) {
    let selector = json!({"type":"RecordSelector",
        "extractor":{"type":"DpathExtractor","field_path":["items"]}});
    let parent = json!({"type":"DeclarativeStream","name":"parents","retriever":{
        "type":"SimpleRetriever","record_selector":selector.clone(),
        "requester":{"type":"HttpRequester",
            "url_base":"https://api.example.invalid/v1/","path":"parents"}}});
    let mut requester = json!({"type":"HttpRequester",
        "url_base":"https://api.example.invalid/v1/",
        "path":"parents/{{ stream_partition.parent_id }}/children"});
    if let Some(handler) = child_handler {
        requester["error_handler"] = handler;
    }
    let child = json!({"type":"DeclarativeStream","name":"children","retriever":{
        "type":"SimpleRetriever","record_selector":selector,"requester":requester,
        "partition_router":{"type":"SubstreamPartitionRouter","parent_stream_configs":[{
            "type":"ParentStreamConfig","stream":parent.clone(),
            "parent_key":"id","partition_field":"parent_id"}]}}});
    let source = json!({"type":"DeclarativeSource","version":"0.1.0",
        "check":{"type":"CheckStream","stream_names":["children"]},
        "streams":[child, parent]});
    let connection = json!({"id":"test",
        "streams":[{"name":"children","sync_mode":"full_refresh"}],"config":{}});
    (source, connection)
}

fn ignoring_404() -> Value {
    json!({"type":"DefaultErrorHandler","max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"}]})
}

fn urls(run: &Run) -> Vec<&str> {
    run.sent.iter().map(|sent| sent.url.as_str()).collect()
}

fn parents() -> Step {
    reply(200, &[], r#"{"items":[{"id":1},{"id":2}]}"#)
}

fn children(ids: &[u32]) -> Step {
    let items: Vec<String> = ids.iter().map(|id| format!(r#"{{"id":{id}}}"#)).collect();
    reply(200, &[], &format!(r#"{{"items":[{}]}}"#, items.join(",")))
}

#[test]
fn h21_without_an_ignore_filter_a_child_404_fails_the_run_after_one_request_for_it() {
    let run = drive_with(
        substream_manifest(None),
        vec![parents(), children(&[11, 12]), error_reply(404)],
        &Limits::default(),
    );
    assert_eq!(
        urls(&run),
        [
            "https://api.example.invalid/v1/parents",
            "https://api.example.invalid/v1/parents/1/children",
            "https://api.example.invalid/v1/parents/2/children",
        ]
    );
    assert_eq!(run.waited(), 0.0);
    assert_eq!(run.code(), "RNL-SOURCE-HTTP");
    assert_diagnostic(&run, Some(404), SystemError, Fail, 1, false);
    assert_eq!(
        run.diagnostic().canonical_message(),
        "Source HTTP resource was not found."
    );
}

#[test]
fn h21_with_an_ignore_filter_the_deleted_parents_partition_is_empty_and_the_others_carry_on() {
    // The second parent was deleted.
    let run = drive_with(
        substream_manifest(Some(ignoring_404())),
        vec![parents(), children(&[11, 12]), error_reply(404)],
        &Limits::default(),
    );
    assert_eq!((run.requests(), run.waited()), (3, 0.0));
    // The report counts the two parent rows as well as the two child records.
    assert_eq!(run.records(), 2 + 2);
    // The first parent was deleted: its partition is empty and the second still delivers.
    let run = drive_with(
        substream_manifest(Some(ignoring_404())),
        vec![parents(), error_reply(404), children(&[21])],
        &Limits::default(),
    );
    assert_eq!((run.requests(), run.waited()), (3, 0.0));
    assert_eq!(run.records(), 2 + 1);
}

#[test]
fn h21_a_404_on_the_parent_list_itself_fails_the_run_before_any_child_request() {
    let run = drive_with(
        substream_manifest(Some(ignoring_404())),
        vec![error_reply(404), children(&[11])],
        &Limits::default(),
    );
    assert_eq!(run.requests(), 1);
    assert_diagnostic(&run, Some(404), SystemError, Fail, 1, false);
}
