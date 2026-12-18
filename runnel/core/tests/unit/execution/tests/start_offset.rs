//! An incrementing cursor sends the committed value as it is, or one past it (`start_offset: 1`),
//! and a configured start is sent as written either way.
use super::*;

fn counting(offset: Option<u64>) -> (Value, Value) {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"IncrementingCountCursor", "cursor_field":"id", "start_value":3,
        "start_value_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since_id"}
    });
    if let Some(offset) = offset {
        source["streams"][0]["incremental_sync"]["start_offset"] = json!(offset);
    }
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    (source, pipeline)
}

/// The URL of the first request of a run that starts from `state`.
fn first_url(offset: Option<u64>, state: BTreeMap<usize, Value>) -> String {
    let (source, pipeline) = counting(offset);
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":9}]}))]);
    plan.execute_with_cursor_state(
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
    http.requests[0].url.clone()
}

#[test]
fn the_committed_value_is_sent_as_it_is_by_default() {
    let url = first_url(None, BTreeMap::from([(0, json!(7))]));
    assert!(url.ends_with("since_id=7"), "{url}");
    let url = first_url(Some(0), BTreeMap::from([(0, json!(7))]));
    assert!(url.ends_with("since_id=7"), "{url}");
}

#[test]
fn a_start_offset_of_one_sends_the_value_after_the_committed_one() {
    let url = first_url(Some(1), BTreeMap::from([(0, json!(7))]));
    assert!(url.ends_with("since_id=8"), "{url}");
    // A value kept as text moves the same way.
    let url = first_url(Some(1), BTreeMap::from([(0, json!("90071992547409930"))]));
    assert!(url.ends_with("since_id=90071992547409931"), "{url}");
}

#[test]
fn the_configured_start_is_sent_as_written_whatever_the_offset() {
    for offset in [None, Some(1)] {
        let url = first_url(offset, BTreeMap::new());
        assert!(url.ends_with("since_id=3"), "{offset:?}: {url}");
    }
}

#[test]
fn a_start_offset_other_than_zero_or_one_is_refused() {
    let (source, pipeline) = counting(Some(2));
    assert_eq!(
        compile(&source, &pipeline).err(),
        Some(ExecutionError::Configuration)
    );
}
