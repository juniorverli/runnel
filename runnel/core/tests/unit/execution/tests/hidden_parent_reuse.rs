//! Hidden parent reuse must retain the entire nested traversal context.
use super::*;

#[test]
fn same_named_intermediates_keep_distinct_grandparents_during_execution() {
    fn middle(grandparent_path: &str) -> Value {
        let mut grandparent = stream("grandparent");
        grandparent["retriever"]["requester"]["path"] = json!(grandparent_path);
        let mut parent = stream("middle");
        parent["retriever"]["requester"]["path"] =
            json!("middle/{{ stream_partition['grand_id'] }}");
        let mut link = parent_config("grandparent", "id", "grand_id");
        link["stream"] = grandparent;
        parent["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter", "parent_stream_configs":[link]
        });
        parent
    }

    fn leaf(name: &str, parent: Value) -> Value {
        let mut leaf = stream(name);
        leaf["retriever"]["requester"]["path"] =
            json!(format!("{name}/{{{{ stream_partition['middle_id'] }}}}"));
        let mut link = parent_config("middle", "id", "middle_id");
        link["stream"] = parent;
        leaf["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter", "parent_stream_configs":[link]
        });
        leaf
    }

    #[derive(Default)]
    struct ScopedResponses(Vec<String>);
    impl HttpPort for ScopedResponses {
        fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            let url = url::Url::parse(&request.url).unwrap();
            self.0.push(url.path().to_owned());
            let id = match url.path() {
                "/left" => 1,
                "/right_root" => 2,
                "/middle/1" => 10,
                "/middle/2" => 20,
                "/items/10" => 100,
                "/right/20" => 200,
                "/again/10" => 300,
                path => panic!("unexpected or crossed traversal scope: {path}"),
            };
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&json!({"items":[{"id":id}]})).unwrap(),
            })
        }
    }

    let (mut source, mut connection) = documents();
    source["streams"] = json!([
        leaf("items", middle("left")),
        leaf("right", middle("right_root")),
        leaf("again", middle("left")),
        stream("middle"),
        stream("grandparent")
    ]);
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"right","sync_mode":"full_refresh"},
        {"name":"again","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let mut http = ScopedResponses::default();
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

    for path in [
        "/left",
        "/right_root",
        "/middle/1",
        "/middle/2",
        "/items/10",
        "/right/20",
        "/again/10",
    ] {
        assert_eq!(
            http.0.iter().filter(|seen| *seen == path).count(),
            1,
            "unexpected traversal count for {path}: {:?}",
            http.0
        );
    }
    for (index, expected) in [(0, 100), (1, 200), (2, 300)] {
        let records: Vec<_> = sink
            .pages
            .iter()
            .filter(|(stream, _)| *stream == index)
            .flat_map(|(_, records)| records)
            .collect();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["id"], expected);
    }
}

#[test]
fn incremental_dependency_resumes_the_legacy_parent_alias_with_its_own_datetime_format() {
    let mut parent = stream("parent");
    parent["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"updated", "datetime_format":"%Y-%m-%d",
        "start_datetime":"2024-01-01",
        "start_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"since"}
    });
    parent["schema_loader"]["schema"]["properties"]["updated"] = json!({"type":"string"});
    let make_child = |name: &str, dependency: bool| {
        let mut child = stream(name);
        child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition.item_id }}");
        child["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date",
            "datetime_format":"%Y-%m-%dT%H:%M:%S.%fZ",
            "cursor_datetime_formats":["%Y-%m-%dT%H:%M:%S%z"],
            "start_datetime":"2024-01-01T00:00:00Z",
            "start_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"after"}
        });
        child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
        child["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter", "parent_stream_configs":[{
                "type":"ParentStreamConfig", "stream":parent.clone(), "parent_key":"id",
                "partition_field":"item_id", "incremental_dependency":dependency
            }]
        });
        child
    };
    let (mut source, mut connection) = documents();
    source["check"]["stream_names"] = json!(["parent"]);
    source["streams"] = json!([
        stream("parent"),
        make_child("earlier", false),
        make_child("dependent", true)
    ]);
    connection["streams"] = json!([{"name":"dependent","sync_mode":"incremental"}]);
    let plan = compile(&source, &connection).unwrap();
    let legacy_alias = serde_json::to_string(&(None::<&str>, "parent__parent_2")).unwrap();
    assert!(plan.available_stream_keys.contains(&legacy_alias));
    let parent_key = super::super::cursor::parent_state_key(&legacy_alias);
    let state = Value::Object(serde_json::Map::from_iter([(
        parent_key.clone(),
        json!("2024-03-01"),
    )]));
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":2,"updated":"2024-03-05"}]})),
        (
            200,
            json!({"items":[{"id":20,"date":"2024-03-06T00:00:00Z"}]}),
        ),
    ]);
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            BTreeMap::from([(2, state)]),
        )
        .unwrap();
    assert!(http.requests[0].url.contains("since=2024-03-01"));
    assert_eq!(outcome.next_cursor_states[&2][parent_key], "2024-03-05");
}

#[test]
fn incremental_dependency_rejects_unreadable_parent_cursors_before_reading_children() {
    let mut parent = stream("parent");
    parent["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"updated", "datetime_format":"%Y-%m-%d",
        "start_datetime":"2024-01-01",
        "start_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"since"}
    });
    parent["schema_loader"]["schema"]["properties"]["updated"] = json!({"type":"string"});
    let mut child = stream("child");
    child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition.item_id }}");
    child["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"date", "datetime_format":"%Y-%m-%d",
        "start_datetime":"2024-01-01", "global_substream_cursor":false
    });
    child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter", "parent_stream_configs":[{
            "type":"ParentStreamConfig", "stream":parent.clone(), "parent_key":"id",
            "partition_field":"item_id", "incremental_dependency":true
        }]
    });
    let (mut source, mut connection) = documents();
    source["check"]["stream_names"] = json!(["parent"]);
    source["streams"] = json!([parent, child]);
    connection["streams"] = json!([{"name":"child","sync_mode":"incremental"}]);
    let plan = compile(&source, &connection).unwrap();

    for invalid in [
        json!({"id":2}),
        json!({"id":2,"updated":null}),
        json!({"id":2,"updated":"not-a-date"}),
        json!({"id":2,"updated":17}),
    ] {
        let mut http = Http::new(vec![(
            200,
            json!({"items":[{"id":1,"updated":"2024-03-05"},invalid]}),
        )]);
        let mut sink = Sink::default();
        let result = plan.execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            BTreeMap::new(),
        );
        assert!(matches!(result, Err(ExecutionError::Response)));
        assert_eq!(http.requests.len(), 1, "no child request may be sent");
        assert!(sink.pages.is_empty(), "no detail row may be emitted");
    }

    // The same parent rows remain readable when the dependency is off or when the child is a
    // full refresh: neither mode advances a parent floor in the child's checkpoint.
    for (dependency, mode) in [(false, "incremental"), (true, "full_refresh")] {
        source["streams"][1]["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
            json!(dependency);
        connection["streams"][0]["sync_mode"] = json!(mode);
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![
            (
                200,
                json!({"items":[{"id":1,"updated":"2024-03-05"},{"id":2}]}),
            ),
            (200, json!({"items":[{"id":10,"date":"2024-03-06"}]})),
            (200, json!({"items":[{"id":20,"date":"2024-03-06"}]})),
        ]);
        let mut sink = Sink::default();
        plan.execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(http.requests.len(), 3);
        assert_eq!(sink.pages.len(), 2);
    }
}

#[test]
fn over_bound_reuse_keeps_incremental_parent_floors_and_full_parent_cache_separate() {
    let mut parent = stream("parent");
    parent["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"updated", "datetime_format":"%Y-%m-%d",
        "start_datetime":"2024-01-01",
        "start_time_option":{"type":"RequestOption", "inject_into":"request_parameter", "field_name":"since"}
    });
    parent["schema_loader"]["schema"]["properties"]["updated"] = json!({"type":"string"});
    let child = |name: &str, dependency: bool| {
        let mut child = stream(name);
        child["retriever"]["requester"]["path"] =
            json!(format!("{name}/{{{{ stream_partition.item_id }}}}"));
        child["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor", "cursor_field":"date", "datetime_format":"%Y-%m-%d",
            "start_datetime":"2024-01-01", "global_substream_cursor":false
        });
        child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
        child["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter", "parent_stream_configs":[{
                "type":"ParentStreamConfig", "stream":parent.clone(), "parent_key":"id",
                "partition_field":"item_id", "incremental_dependency":dependency
            }]
        });
        child
    };
    let mut streams = vec![stream("parent")];
    // The legacy expansion creates a renamed copy for every repeated parent and exceeds 64.
    streams.extend((0..65).map(|i| child(&format!("filler_{i}"), false)));
    let before = streams.len();
    streams.push(child("before", false));
    let left = streams.len();
    streams.push(child("left", true));
    let right = streams.len();
    streams.push(child("right", true));
    let after = streams.len();
    streams.push(child("after", false));
    let (mut source, mut connection) = documents();
    source["check"]["stream_names"] = json!(["parent"]);
    source["streams"] = json!(streams);
    connection["streams"] = json!([
        {"name":"before","sync_mode":"full_refresh"},
        {"name":"left","sync_mode":"incremental"},
        {"name":"right","sync_mode":"incremental"},
        {"name":"after","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    let hidden_alias = serde_json::to_string(&(None::<&str>, "parent__parent_1")).unwrap();
    assert!(plan.available_stream_keys.contains(&hidden_alias));
    let parent_key = super::super::cursor::parent_state_key(&hidden_alias);
    let state = |floor: &str| {
        Value::Object(serde_json::Map::from_iter([(
            parent_key.clone(),
            json!(floor),
        )]))
    };
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":9,"updated":"2024-01-01"}]})),
        (200, json!({"items":[{"id":90,"date":"2024-01-02"}]})),
        (200, json!({"items":[{"id":1,"updated":"2024-03-05"}]})),
        (200, json!({"items":[{"id":10,"date":"2024-03-06"}]})),
        (200, json!({"items":[{"id":2,"updated":"2024-04-05"}]})),
        (200, json!({"items":[{"id":20,"date":"2024-04-06"}]})),
        (200, json!({"items":[{"id":91,"date":"2024-01-03"}]})),
    ]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            BTreeMap::from([(left, state("2024-03-01")), (right, state("2024-04-01"))]),
        )
        .unwrap();
    let requests = http
        .requests
        .iter()
        .map(|request| url::Url::parse(&request.url).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        requests.iter().map(url::Url::path).collect::<Vec<_>>(),
        [
            "/parent",
            "/before/9",
            "/parent",
            "/left/1",
            "/parent",
            "/right/2",
            "/after/9"
        ]
    );
    for (position, expected) in [(0, "2024-01-01"), (2, "2024-03-01"), (4, "2024-04-01")] {
        let query = requests[position].query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(
            query.get("since").map(|value| value.as_ref()),
            Some(expected)
        );
    }
    for (index, expected) in [(before, 90), (left, 10), (right, 20), (after, 91)] {
        let records = sink
            .pages
            .iter()
            .filter(|(stream, _)| *stream == index)
            .flat_map(|(_, records)| records)
            .collect::<Vec<_>>();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["id"], expected);
    }
    assert_eq!(outcome.next_cursor_states[&left][&parent_key], "2024-03-05");
    assert_eq!(
        outcome.next_cursor_states[&right][&parent_key],
        "2024-04-05"
    );
}
