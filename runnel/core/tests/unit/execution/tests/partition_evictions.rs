use super::*;

#[test]
fn data_integrity_append_reports_evictions_and_replays_an_evicted_partition() {
    let (mut source, mut pipeline) = documents();
    let parent = stream("parents");
    let mut child = stream("child");
    child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition.parent_id }}");
    child["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2024-01-01","start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since"}});
    child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
    child["retriever"]["partition_router"] = json!({"type":"SubstreamPartitionRouter","parent_stream_configs":[{
        "type":"ParentStreamConfig","stream":parent.clone(),"parent_key":"id","partition_field":"parent_id"}]});
    source["streams"] = json!([parent, child]);
    source["check"]["stream_names"] = json!(["child"]);
    pipeline["streams"] = json!([{"name":"child","sync_mode":"incremental"}]);
    let mut plan = compile(&source, &pipeline).unwrap();
    let identity = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}),
        "avro",
    )
    .unwrap()
    .identity();
    plan.set_destination_contract(identity, vec![crate::commit::WriteMode::Append])
        .unwrap();
    let mut replies = vec![(
        200,
        json!({"items":(0..1000).map(|id|json!({"id":id})).collect::<Vec<_>>()}),
    )];
    replies.extend((0..1000).map(|id| (200, json!({"items":[{"id":id,"date":"2024-03-01"}]}))));
    let mut http = Http::new(replies);
    let limits = Limits {
        requests: 2000,
        pages: 2000,
        records: 3000,
        partitions: 2000,
        total_bytes: 8 * 1024 * 1024,
        ..Limits::default()
    };
    let mut appended = Sink::default();
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut appended,
            &limits,
            BTreeMap::new(),
        )
        .unwrap();
    let state = outcome.next_cursor_states[&1].clone();
    let kept = state.as_object().unwrap().len();
    assert!(kept < 1000);
    assert!(serde_json::to_vec(&state).unwrap().len() <= crate::commit::MAX_CURSOR_STATE_BYTES);
    assert_eq!(outcome.report.partition_states_evicted, 1000 - kept);
    assert_eq!(
        outcome.report.partition_states_evicted_by_stream[&1],
        1000 - kept
    );
    assert!(
        outcome
            .report
            .partition_state_warning
            .unwrap()
            .contains("append_deduped")
    );
    // The sink hears of each stream's evictions once, by reason, and the reasons add up to the
    // count the report keeps. Nothing exceeded the budget: a state was kept.
    let by_reason = outcome.report.partition_evictions_by_stream[&1];
    assert_eq!(by_reason.total(), 1000 - kept);
    assert!(by_reason.state_bytes <= crate::commit::MAX_CURSOR_STATE_BYTES);
    assert_eq!(appended.evictions, vec![(1, by_reason)]);
    assert!(appended.state_budgets.is_empty());
    let missing = (0..1000)
        .find(|id| {
            let key = super::super::cursor::partition_state_key(&serde_json::Map::from_iter([(
                "parent_id".into(),
                json!(id),
            )]))
            .unwrap();
            !state.as_object().unwrap().contains_key(&key)
        })
        .unwrap();
    let mut next = Http::new(vec![
        (200, json!({"items":[{"id":missing}]})),
        (200, json!({"items":[{"id":missing,"date":"2024-03-01"}]})),
    ]);
    plan.execute_from_state(
        &mut next,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut appended,
        &limits,
        BTreeMap::from([(1, state)]),
    )
    .unwrap();
    assert!(next.requests[1].url.contains("since=2024-01-01"));
    assert_eq!(
        appended
            .pages
            .iter()
            .flat_map(|(_, records)| records)
            .filter(|record| record["id"] == json!(missing))
            .count(),
        2
    );
}
