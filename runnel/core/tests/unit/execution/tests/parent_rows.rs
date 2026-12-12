//! The parent-row cache is bounded in estimated bytes, shared by the children that read it, and
//! released after its last reader. Every case runs a whole child stream through the runner.
use super::*;
use crate::execution::limits::retained_value_bytes;

/// A wide parent row: its key, the two fields children copy, and a large payload nobody reads.
fn wide_row(id: u64, blob: usize) -> Value {
    json!({"id":id,"name":format!("name-{id}"),"owner":{"id":id * 10},"blob":"x".repeat(blob)})
}

/// What a parent row is reduced to when its children read `id`, `name` and `owner.id`.
fn kept_row(id: u64) -> Value {
    json!({"id":id,"name":format!("name-{id}"),"owner":{"id":id * 10}})
}

fn kept_bytes(rows: u64) -> usize {
    (1..=rows)
        .map(|id| retained_value_bytes(&kept_row(id)))
        .sum()
}

/// A child stream reading `parents` (name, extra field paths), with its path naming the extras.
fn child(name: &str, parents: &[(&str, Value)], path: &str) -> Value {
    let mut stream = stream(name);
    stream["retriever"]["requester"]["path"] = json!(path);
    let configs: Vec<Value> = parents
        .iter()
        .map(|(parent, extras)| {
            let mut config = parent_config(parent, "id", "pid");
            config["extra_fields"] = extras.clone();
            config
        })
        .collect();
    stream["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter","parent_stream_configs":configs
    });
    stream
}

fn plan_of(children: Vec<Value>, parents: &[&str], budget: usize) -> ExecutionPlan {
    let selected: Vec<Value> = children
        .iter()
        .map(|child| json!({"name":child["name"],"sync_mode":"full_refresh"}))
        .collect();
    let mut streams = children;
    streams.extend(parents.iter().map(|name| stream(name)));
    let source = json!({
        "type":"DeclarativeSource","version":"original-version",
        "check":{"type":"CheckStream","stream_names":[streams[0]["name"]]},
        "streams":streams
    });
    let connection = json!({"id":"test","streams":selected});
    let mut plan = compile(&source, &connection).unwrap();
    plan.parent_cache_bytes = budget;
    plan
}

/// Run every selected stream (`execute` gates the durable commit path to a single stream).
fn run_all(plan: &ExecutionPlan, http: &mut Http) -> (Result<ExecutionOutcome>, Sink) {
    let mut sink = Sink::default();
    let limits = Limits {
        requests: 1_000,
        pages: 1_000,
        ..Limits::default()
    };
    let outcome = plan.execute_with_cursor_state(
        http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &limits,
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    (outcome, sink)
}

fn parent_reply(rows: u64, blob: usize) -> (u16, Value) {
    (
        200,
        json!({"items":(1..=rows).map(|id| wide_row(id, blob)).collect::<Vec<_>>()}),
    )
}

fn child_replies(count: u64) -> Vec<(u16, Value)> {
    (0..count)
        .map(|id| (200, json!({"items":[{"id":id + 100}]})))
        .collect()
}

fn extras() -> Value {
    json!([["name"], ["owner", "id"]])
}

#[test]
fn children_sharing_a_parent_get_its_fields_in_order_and_charge_it_once() {
    let children = || {
        vec![
            child(
                "c1",
                &[("parent_a", extras())],
                "c1/{{ stream_slice.extra_fields.name }}",
            ),
            child(
                "c2",
                &[("parent_a", extras())],
                "c2/{{ stream_slice.extra_fields['owner.id'] }}",
            ),
        ]
    };
    // Exactly one copy of the three kept rows: a second charge for the second child would fail.
    let exact = kept_bytes(3);
    let plan = plan_of(children(), &["parent_a"], exact);
    let mut replies = vec![parent_reply(3, 512)];
    replies.extend(child_replies(6));
    let mut http = Http::new(replies);
    let (outcome, sink) = run_all(&plan, &mut http);
    outcome.unwrap();
    let urls: Vec<&str> = http.requests.iter().map(|r| r.url.as_str()).collect();
    // One parent request; each child then reads every parent row, in the parent's order.
    assert_eq!(
        urls,
        [
            "https://example.invalid/parent_a",
            "https://example.invalid/c1/name-1?parent=1",
            "https://example.invalid/c1/name-2?parent=2",
            "https://example.invalid/c1/name-3?parent=3",
            "https://example.invalid/c2/10?parent=1",
            "https://example.invalid/c2/20?parent=2",
            "https://example.invalid/c2/30?parent=3",
        ]
    );
    assert_eq!(sink.pages.len(), 6);

    // One byte less, and the run fails before any child request or page.
    let plan = plan_of(children(), &["parent_a"], exact - 1);
    let mut replies = vec![parent_reply(3, 512)];
    replies.extend(child_replies(6));
    let mut http = Http::new(replies);
    let (outcome, sink) = run_all(&plan, &mut http);
    assert_eq!(outcome.err(), Some(ExecutionError::Budget));
    assert_eq!(http.requests.len(), 1);
    assert!(sink.pages.is_empty());
}

#[test]
fn a_parents_rows_are_released_after_its_last_reader() {
    let children = || {
        vec![
            child("c1", &[("parent_a", extras())], "c1"),
            child("c2", &[("parent_a", extras())], "c2"),
            child("c3", &[("parent_b", extras())], "c3"),
        ]
    };
    let one_parent = kept_bytes(2);
    let run_with = |budget: usize| {
        let plan = plan_of(children(), &["parent_a", "parent_b"], budget);
        let mut replies = vec![parent_reply(2, 64)];
        replies.extend(child_replies(4));
        replies.push(parent_reply(2, 64));
        replies.extend(child_replies(2));
        let mut http = Http::new(replies);
        let (outcome, sink) = run_all(&plan, &mut http);
        (outcome, http.requests.len(), sink.pages.len())
    };
    // `parent_a` serves two children and is released after the second; `parent_b` then fits.
    let (outcome, requests, pages) = run_with(one_parent);
    outcome.unwrap();
    assert_eq!((requests, pages), (1 + 4 + 1 + 2, 6));
    // Both parents together would not fit, so a retained `parent_a` is what the bound refuses.
    let (outcome, ..) = run_with(one_parent - 1);
    assert_eq!(outcome.err(), Some(ExecutionError::Budget));
}

#[test]
fn the_parent_cache_is_set_by_the_run_resources_and_a_refusal_names_parent_rows() {
    use crate::execution::{BudgetLimit, ResourceLimits};
    let children = || vec![child("c1", &[("parent_a", extras())], "c1")];
    let run_with = |parent_cache_bytes: usize| {
        let mut plan = plan_of(children(), &["parent_a"], 0);
        plan.set_resources(ResourceLimits {
            parent_cache_bytes,
            ..ResourceLimits::default()
        })
        .unwrap();
        assert_eq!(plan.parent_cache_bytes, parent_cache_bytes);
        let mut replies = vec![parent_reply(2, 64)];
        replies.extend(child_replies(2));
        let mut http = Http::new(replies);
        run_all(&plan, &mut http)
    };
    // Two kept rows fit a bound of exactly their estimate, and not one byte less.
    run_with(kept_bytes(2)).0.unwrap();
    let (outcome, sink) = run_with(kept_bytes(2) - 1);
    assert_eq!(outcome.err(), Some(ExecutionError::Budget));
    let [refusal] = sink.refusals.as_slice() else {
        panic!("exactly one refusal is reported: {:?}", sink.refusals);
    };
    assert_eq!(refusal.limit, BudgetLimit::ParentRows);
    assert_eq!(refusal.limit.name(), "parent_rows");
    assert!(
        refusal
            .limit
            .remedy()
            .contains("resources.parent_cache_bytes")
    );
}

#[test]
fn several_cached_parents_share_one_budget() {
    let both = || {
        vec![
            child(
                "c1",
                &[("parent_a", extras()), ("parent_b", extras())],
                "c1",
            ),
            child(
                "c2",
                &[("parent_a", extras()), ("parent_b", extras())],
                "c2",
            ),
        ]
    };
    let together = kept_bytes(2) * 2;
    let run_with = |budget: usize| {
        let plan = plan_of(both(), &["parent_a", "parent_b"], budget);
        let mut replies = vec![parent_reply(2, 64), parent_reply(2, 64)];
        replies.extend(child_replies(8));
        let mut http = Http::new(replies);
        let (outcome, sink) = run_all(&plan, &mut http);
        (outcome, sink.pages.len())
    };
    // Each parent stays cached for the second child, so both are held at once.
    let (outcome, pages) = run_with(together);
    outcome.unwrap();
    assert_eq!(pages, 8);
    let (outcome, pages) = run_with(together - 1);
    assert_eq!(outcome.err(), Some(ExecutionError::Budget));
    assert_eq!(pages, 0, "no child page is published after the refusal");
}

#[test]
fn an_empty_parent_yields_no_partitions_and_charges_nothing() {
    let plan = plan_of(
        vec![child("c1", &[("parent_a", extras())], "c1")],
        &["parent_a"],
        0,
    );
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let (outcome, sink) = run_all(&plan, &mut http);
    outcome.unwrap();
    assert_eq!(http.requests.len(), 1);
    assert!(sink.pages.is_empty());
}

#[test]
fn wide_parent_rows_keep_only_the_fields_the_children_read() {
    let rows = 200u64;
    // Large enough that the unread payload outweighs what a small row's nodes cost, now that a
    // small object is priced at the nodes it really takes (see `limits.rs`), and small enough
    // that the 200 rows still fit one 8 MiB response.
    let blob = 36 * 1024;
    let full: usize = (1..=rows)
        .map(|id| retained_value_bytes(&wide_row(id, blob)))
        .sum();
    let kept = kept_bytes(rows);
    // Before this bound a run retained, and cloned for each reader, the whole row: `full`. Now it
    // holds `kept`, so a budget a twentieth of the old retention still reads every record.
    println!(
        "parent-cache-proof rows={rows} full_row_estimate={full} kept_estimate={kept} \
         (retained-heap estimates, not process RSS)"
    );
    assert!(kept * 20 < full, "{kept} vs {full}");
    let plan = plan_of(
        vec![child("c1", &[("parent_a", extras())], "c1")],
        &["parent_a"],
        kept,
    );
    let mut replies = vec![(
        200,
        json!({"items":(1..=rows).map(|id| wide_row(id, blob)).collect::<Vec<_>>()}),
    )];
    replies.extend(child_replies(rows));
    let mut http = Http::new(replies);
    let (outcome, sink) = run_all(&plan, &mut http);
    outcome.unwrap();
    assert_eq!(sink.pages.len(), rows as usize);
    // The first partition is the first parent row, the last the last: order is the parent's.
    assert!(http.requests[1].url.ends_with("?parent=1"));
    assert!(
        http.requests
            .last()
            .unwrap()
            .url
            .ends_with(&format!("?parent={rows}"))
    );
}

#[test]
fn a_parent_row_whose_key_is_missing_is_still_a_response_error() {
    let plan = plan_of(
        vec![child("c1", &[("parent_a", json!([]))], "c1")],
        &["parent_a"],
        1 << 20,
    );
    let mut http = Http::new(vec![(200, json!({"items":[{"other":1}]}))]);
    let (outcome, _) = run_all(&plan, &mut http);
    assert_eq!(outcome.err(), Some(ExecutionError::Response));
}

/// The definition of stream `n<layer><side>`: layer 0 is plain, every other layer reads both
/// streams of the layer below, written inline, so each is the same stream as its declaration.
fn diamond_stream(layer: usize, side: &str) -> Value {
    let name = format!("n{layer}{side}");
    if layer == 0 {
        return stream(&name);
    }
    let mut definition = stream(&name);
    let configs: Vec<Value> = ["a", "b"]
        .iter()
        .map(|below| {
            let mut config = parent_config("unused", "id", "pid");
            config["stream"] = diamond_stream(layer - 1, below);
            config
        })
        .collect();
    definition["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter","parent_stream_configs":configs
    });
    definition
}

/// A diamond DAG of `layers` layers, with 2^layers paths from the top stream to a bottom one.
fn diamond_plan(layers: usize) -> ExecutionPlan {
    let mut streams = Vec::new();
    for layer in 0..=layers {
        for side in ["a", "b"] {
            streams.push(diamond_stream(layer, side));
        }
    }
    let top = format!("n{layers}a");
    let source = json!({
        "type":"DeclarativeSource","version":"original-version",
        "check":{"type":"CheckStream","stream_names":[top]},
        "streams":streams
    });
    let connection = json!({"id":"test","streams":[{"name":top,"sync_mode":"full_refresh"}]});
    compile(&source, &connection).unwrap()
}

fn index_of(plan: &ExecutionPlan, name: &str) -> usize {
    plan.available_stream_keys
        .iter()
        .position(|key| key.ends_with(&format!("\"{name}\"]")))
        .unwrap()
}

#[test]
fn parent_consumers_count_every_path_to_a_parent_of_a_compiled_diamond() {
    // Four layers: the top reads both streams of layer 3 once; each of those reads both streams
    // of layer 2, so a layer-2 stream is reached by two paths, a layer-1 stream by four, and a
    // layer-0 stream by eight.
    let plan = diamond_plan(4);
    assert_eq!(plan.available_stream_keys.len(), 10, "shared, not copied");
    let top = index_of(&plan, "n4a");
    let counts = plan.parent_consumers(&[top]);
    for (name, expected) in [
        ("n3a", 1),
        ("n3b", 1),
        ("n2a", 2),
        ("n2b", 2),
        ("n1a", 4),
        ("n1b", 4),
        ("n0a", 8),
        ("n0b", 8),
    ] {
        assert_eq!(counts[&index_of(&plan, name)], expected, "{name}");
    }
    assert!(!counts.contains_key(&top));
    // The same root twice is run twice.
    assert_eq!(
        plan.parent_consumers(&[top, top])[&index_of(&plan, "n0a")],
        16
    );
}

#[test]
fn a_wide_number_parent_is_charged_for_its_digits_at_the_byte_boundary() {
    // With `arbitrary_precision` a number is stored as its text, so a parent whose key and extra
    // are 400-digit numbers retains them. The budget is exactly the kept rows' estimate; one byte
    // less fails before any child request.
    let digits = |seed: u64| format!("{seed}{}", "7".repeat(400));
    let row = |id: u64| {
        let raw = format!(
            "{{\"id\":{id},\"name\":\"name-{id}\",\"owner\":{{\"id\":{}}}}}",
            digits(id)
        );
        serde_json::from_str::<Value>(&raw).unwrap()
    };
    let narrow = json!({"id":1,"name":"name-1","owner":{"id":10}});
    // The estimate grows by the digits, less the 32-byte minimum chunk the short number holds.
    assert!(
        retained_value_bytes(&row(1)) >= retained_value_bytes(&narrow) + 400 - 32,
        "the digits must be in the estimate"
    );
    let exact: usize = (1..=3).map(|id| retained_value_bytes(&row(id))).sum();
    let reply = || {
        let raw = format!(
            "{{\"items\":[{}]}}",
            (1..=3)
                .map(|id| {
                    format!(
                        "{{\"id\":{id},\"name\":\"name-{id}\",\"owner\":{{\"id\":{}}},\"blob\":\"x\"}}",
                        digits(id)
                    )
                })
                .collect::<Vec<_>>()
                .join(",")
        );
        (200, serde_json::from_str::<Value>(&raw).unwrap())
    };
    let run = |budget: usize| {
        let plan = plan_of(
            vec![child(
                "c1",
                &[("parent_a", extras())],
                "c1/{{ stream_slice.extra_fields.name }}",
            )],
            &["parent_a"],
            budget,
        );
        let mut replies = vec![reply()];
        replies.extend(child_replies(3));
        let mut http = Http::new(replies);
        let (outcome, sink) = run_all(&plan, &mut http);
        (outcome, http.requests.len(), sink.pages.len())
    };
    let (outcome, requests, pages) = run(exact);
    outcome.unwrap();
    assert_eq!((requests, pages), (4, 3));
    let (outcome, requests, pages) = run(exact - 1);
    assert_eq!(outcome.err(), Some(ExecutionError::Budget));
    assert_eq!((requests, pages), (1, 0));
}

#[test]
fn derived_partition_fields_are_constructed_one_at_a_time() {
    use crate::execution::ResourceLimits;
    let small = |memory_bytes| ResourceLimits {
        memory_bytes,
        batch_records: 50,
        batch_bytes: 64 * 1024,
        record_bytes: 128 * 1024,
        parent_cache_bytes: memory_bytes,
    };
    let build = |memory_bytes| {
        let mut plan = plan_of(
            vec![child(
                "c1",
                &[("parent_a", json!([["blob"]]))],
                "c1/{{ stream_slice.pid }}",
            )],
            &["parent_a"],
            64 * 1024 * 1024,
        );
        plan.set_resources(small(memory_bytes)).unwrap();
        plan
    };
    // The shared parent cache holds the fields once; execution constructs and accounts for
    // one partition's copy at a time.
    let mut replies = vec![parent_reply(60, 20 * 1024)];
    replies.extend(child_replies(60));
    let mut http = Http::new(replies);
    let (result, sink) = run_all(&build(4 * 1024 * 1024), &mut http);
    let memory = result.unwrap().report.memory;
    assert_eq!(http.requests.len(), 61);
    assert_eq!(
        sink.pages.iter().map(|(_, rows)| rows.len()).sum::<usize>(),
        60
    );
    assert!(memory.peak_bytes >= 20 * 1024, "{memory:?}");
    assert!(memory.peak_bytes < 4 * 1024 * 1024, "{memory:?}");
}

#[test]
fn paged_parent_fields_can_exceed_the_derived_partition_memory_budget() {
    use crate::execution::ResourceLimits;
    let mut child = child("c1", &[("parent_a", json!([["blob"]]))], "c1");
    child["retriever"]["partition_router"]["parent_stream_configs"][0]["stream"]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":10,"start_from_page":1},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
    });
    let source = json!({"type":"DeclarativeSource","version":"original-version",
        "check":{"type":"CheckStream","stream_names":["c1"]},"streams":[child]});
    let connection = json!({"id":"test","streams":[{"name":"c1","sync_mode":"full_refresh"}]});
    let mut plan = compile(&source, &connection).unwrap();
    plan.set_resources(ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_records: 50,
        batch_bytes: 64 * 1024,
        record_bytes: 128 * 1024,
        parent_cache_bytes: 4 * 1024 * 1024,
    })
    .unwrap();
    // The parent cache is charged apart from the memory budget, so this test sets it past the
    // budget to read every page; a run's own bound is validated against the budget.
    plan.parent_cache_bytes = 64 * 1024 * 1024;
    // Each response is about 1 MiB, but all retained parent fields total about 5.9 MiB.
    let mut replies: Vec<_> = (0..6).map(|page| {
        let end = if page == 5 { 9 } else { 10 };
        (200, json!({"items":(0..end).map(|offset| wide_row(page * 10 + offset + 1, 100 * 1024)).collect::<Vec<_>>()}))
    }).collect();
    replies.extend(child_replies(59));
    let mut http = Http::new(replies);
    let (outcome, sink) = run_all(&plan, &mut http);
    let report = outcome.unwrap().report;
    assert_eq!(http.requests.len(), 65);
    assert_eq!(sink.pages.len(), 59);
    assert!(
        report.memory.peak_bytes < 4 * 1024 * 1024,
        "{:?}",
        report.memory
    );
    assert!(http.requests[6].url.ends_with("?parent=1"));
    assert!(http.requests.last().unwrap().url.ends_with("?parent=59"));
}

/// An incremental child over a datetime-cursored parent: the child commits the parent's greatest
/// cursor value, so that field is kept with the key, and the rest of each parent row is not.
fn incremental_child_plan(budget: usize) -> ExecutionPlan {
    let mut parent = stream("parent_a");
    parent["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"updated","datetime_format":"%Y-%m-%d",
        "start_datetime":"2024-01-01",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since"}
    });
    parent["schema_loader"]["schema"]["properties"]["updated"] = json!({"type":"string"});
    let mut child = stream("c1");
    child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition.item_id }}");
    child["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%dT%H:%M:%S.%fZ",
        "cursor_datetime_formats":["%Y-%m-%dT%H:%M:%S%z"],
        "start_datetime":"2024-01-01T00:00:00Z",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}
    });
    child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter","parent_stream_configs":[{
            "type":"ParentStreamConfig","stream":parent.clone(),"parent_key":"id",
            "partition_field":"item_id","incremental_dependency":true
        }]
    });
    let source = json!({
        "type":"DeclarativeSource","version":"original-version",
        "check":{"type":"CheckStream","stream_names":["c1"]},
        "streams":[child, parent]
    });
    let connection = json!({"id":"test","streams":[{"name":"c1","sync_mode":"incremental"}]});
    let mut plan = compile(&source, &connection).unwrap();
    plan.parent_cache_bytes = budget;
    plan
}

#[test]
fn an_incremental_child_keeps_its_parents_cursor_field_and_drops_the_rest_of_each_row() {
    // 2,000 rows: the run's cost grows faster than its rows (one partition each), and this is a
    // unit test; the rows are still big enough that the id and cursor are a fraction of each row.
    let rows = 2_000u64;
    let wide = |id: u64| json!({"id":id,"updated":"2024-03-05","blob":"x".repeat(4096)});
    let kept = |id: u64| json!({"id":id,"updated":"2024-03-05"});
    let kept_total: usize = (1..=rows).map(|id| retained_value_bytes(&kept(id))).sum();
    let wide_total: usize = (1..=rows).map(|id| retained_value_bytes(&wide(id))).sum();
    assert!(kept_total * 4 < wide_total, "{kept_total} vs {wide_total}");
    let replies = || {
        let mut replies = vec![(
            200,
            json!({"items":(1..=rows).map(wide).collect::<Vec<_>>()}),
        )];
        replies.extend((0..rows).map(|id| {
            (
                200,
                json!({"items":[{"id":id + 100_000,"date":"2024-03-06T00:00:00Z"}]}),
            )
        }));
        replies
    };
    // A parent page of 2,000 wide rows is about 8 MB, at the default 8 MiB response limit, so the
    // run takes 32 MiB (the most a run may).
    let run = |plan: &ExecutionPlan, http: &mut Http| {
        let limits = Limits {
            requests: 10_000,
            pages: 10_000,
            partitions: 10_000,
            response_bytes: 32 * 1024 * 1024,
            total_bytes: 256 * 1024 * 1024,
            ..Limits::default()
        };
        let mut sink = Sink::default();
        let outcome = plan.execute_with_cursor_state(
            http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &limits,
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        );
        (outcome, sink)
    };
    // The unbounded run is the reference: its child requests are the ones a bounded run must make.
    let mut unbounded = Http::new(replies());
    let (outcome, unbounded_sink) = run(&incremental_child_plan(usize::MAX), &mut unbounded);
    outcome.unwrap();
    // Sized to the id and the cursor only, the wide rows still fit and read the same way.
    let mut bounded = Http::new(replies());
    let (outcome, bounded_sink) = run(&incremental_child_plan(kept_total), &mut bounded);
    outcome.unwrap();
    let urls = |http: &Http| {
        http.requests
            .iter()
            .map(|r| r.url.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(urls(&bounded), urls(&unbounded));
    assert_eq!(bounded.requests.len(), 1 + rows as usize);
    assert_eq!(bounded_sink.pages.len(), unbounded_sink.pages.len());
    assert_eq!(bounded_sink.pages.len(), rows as usize);
}
