use super::*;

fn router(values: &str) -> Value {
    json!({
        "type":"ListPartitionRouter","values":values,"cursor_field":"queue",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"queue"}
    })
}

/// The partitions of `config.queue_ids` read one request each, strings and numbers alike.
#[test]
fn partition_values_from_the_config_read_one_partition_each() {
    let (mut source, mut pipeline) = documents();
    pipeline["config"] = json!({"queue_ids":["a", 7, "c"]});
    source["streams"][0]["retriever"]["partition_router"] = router("{{ config.queue_ids }}");
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![
        (200, json!({"items":[]})),
        (200, json!({"items":[]})),
        (200, json!({"items":[]})),
    ]);
    let outcome = run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(outcome.report.partitions, 3);
    assert!(http.requests[0].url.ends_with("queue=a"));
    assert!(http.requests[1].url.ends_with("queue=7"));
    assert!(http.requests[2].url.ends_with("queue=c"));
}

/// An empty list is refused, never zero partitions read in silence, and so is a list with a value
/// that is neither a string nor a number, or a template that does not render to a list.
#[test]
fn partition_values_that_are_empty_or_not_scalars_are_refused() {
    for queue_ids in [
        json!([]),
        json!([{"id": "a"}]),
        json!([["a"]]),
        json!(["a", null]),
        json!([true]),
        json!("a"),
    ] {
        let (mut source, mut pipeline) = documents();
        pipeline["config"] = json!({ "queue_ids": queue_ids });
        source["streams"][0]["retriever"]["partition_router"] = router("{{ config.queue_ids }}");
        assert!(
            matches!(
                compile(&source, &pipeline),
                Err(ExecutionError::Configuration)
            ),
            "{queue_ids}"
        );
    }
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter","values":[],"cursor_field":"queue"
    });
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Configuration)
    ));
}

/// The grouping router reads the same list: a template, grouped, with the last group short.
#[test]
fn grouped_partition_values_from_the_config_end_in_a_short_group() {
    let (mut source, mut pipeline) = documents();
    pipeline["config"] = json!({"queue_ids":["a", "b", "c"]});
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"GroupingPartitionRouter","group_size":2,
        "underlying_partition_router": router("{{ config.queue_ids }}")
    });
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]})), (200, json!({"items":[]}))]);
    let outcome = run(&plan, &mut http, Mode::Extract, &Limits::default())
        .0
        .unwrap();
    assert_eq!(outcome.report.partitions, 2);
    assert!(http.requests[0].url.ends_with("queue=a&queue=b"));
    assert!(http.requests[1].url.ends_with("queue=c"));
}
