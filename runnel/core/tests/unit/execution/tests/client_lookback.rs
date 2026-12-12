//! Original fixtures for the CDK 7.45 client-side/data-feed lookback contract.
//! Filtering follows ConcurrentCursor.should_be_synced and sequential state conversion.
//! Unlike CDK 7.45, a future-only page does not stop a descending data feed; the Rust
//! commit tests below also exercise Runnel's publication boundary.
use super::*;

const MODES: [&str; 2] = ["is_client_side_incremental", "is_data_feed"];

fn documents_for(mode: &str, lookback: &str) -> (Value, Value) {
    let (mut source, connection) = client_side_source();
    let cursor = source["streams"][0]["incremental_sync"]
        .as_object_mut()
        .unwrap();
    cursor.remove("is_client_side_incremental");
    cursor.insert(mode.into(), json!(true));
    cursor.insert("lookback_window".into(), json!(lookback));
    (source, connection)
}

fn paginate(source: &mut Value) {
    source["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination", "cursor_value":"{{ response.get('next') }}",
            "stop_condition":"{{ not response.get('next') }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
    });
}

fn ids(records: &[Value]) -> Vec<i64> {
    records
        .iter()
        .map(|record| record["id"].as_i64().unwrap())
        .collect()
}

fn partition_by_tenant(source: &mut Value, tenants: &[&str]) {
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"ListPartitionRouter", "values":tenants, "cursor_field":"tenant",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"tenant"}
    });
}

fn tenant_key(tenant: &str) -> String {
    super::super::cursor::partition_state_key(json!({"tenant":tenant}).as_object().unwrap())
        .unwrap()
}

#[test]
fn client_lookback_recovers_late_records_without_lowering_the_cursor() {
    for mode in MODES {
        let (source, connection) = documents_for(mode, "P2D");
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(
            200,
            json!({"items":[
                {"id":28,"date":"2026-09-28"}, {"id":26,"date":"2026-09-26"},
                {"id":25,"date":"2026-09-25"}, {"id":23,"date":"2026-09-23"},
                {"id":22,"date":"2026-09-22"}
            ]}),
        )]);
        let (records, state) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
        assert_eq!(
            ids(&records),
            [26, 25, 23],
            "{mode}: inclusive lower bound and clock upper bound"
        );
        assert_eq!(state, Some(json!("2026-09-26")));
        let mut http = Http::new(vec![(
            200,
            json!({"items":[
                {"id":25,"date":"2026-09-25"}, {"id":24,"date":"2026-09-24"}
            ]}),
        )]);
        let (records, next) = read_with_state(&plan, &mut http, state);
        assert_eq!(
            ids(&records),
            [25, 24],
            "{mode}: a second read recovers newly late data"
        );
        assert_eq!(
            next,
            Some(json!("2026-09-26")),
            "overlap cannot lower the high-water mark"
        );
    }
}

#[test]
fn client_lookback_respects_start_end_missing_state_and_zero_duration() {
    for mode in MODES {
        for (state, lookback, expected) in [
            (None, "P7D", vec![25, 21, 20]),
            (Some("2026-09-19"), "P7D", vec![25, 21, 20]),
            (Some("2026-09-21"), "P7D", vec![25, 21, 20]),
            (Some("2026-09-21"), "P0D", vec![25, 21]),
        ] {
            let (mut source, connection) = documents_for(mode, lookback);
            source["streams"][0]["incremental_sync"]["end_datetime"] = json!("2026-09-25");
            let plan = compile(&source, &connection).unwrap();
            let mut http = Http::new(vec![(
                200,
                json!({"items":[
                    {"id":26,"date":"2026-09-26"}, {"id":25,"date":"2026-09-25"},
                    {"id":21,"date":"2026-09-21"}, {"id":20,"date":"2026-09-20"},
                    {"id":19,"date":"2026-09-19"}
                ]}),
            )]);
            let (records, _) = read_with_state(&plan, &mut http, state.map(|s| json!(s)));
            assert_eq!(ids(&records), expected, "{mode}, {state:?}, {lookback}");
        }
    }
}

#[test]
fn client_lookback_uses_calendar_months_before_fixed_days() {
    for mode in MODES {
        for (lookback, state, boundary, before) in [
            ("P1M", "2026-03-31", "2026-02-28", "2026-02-27"),
            ("P1M1D", "2026-03-31", "2026-02-27", "2026-02-26"),
            ("P1Y", "2024-02-29", "2023-02-28", "2023-02-27"),
        ] {
            let (mut source, connection) = documents_for(mode, lookback);
            source["streams"][0]["incremental_sync"]["start_datetime"] = json!("2020-01-01");
            let plan = compile(&source, &connection).unwrap();
            let mut http = Http::new(vec![(
                200,
                json!({"items":[
                    {"id":1,"date":boundary}, {"id":2,"date":before}
                ]}),
            )]);
            let (records, next) = read_with_state(&plan, &mut http, Some(json!(state)));
            assert_eq!(ids(&records), [1], "{mode}, {lookback}, {state}");
            assert_eq!(next, Some(json!(state)));
        }
    }
}

#[test]
fn client_window_pagination_resets_reject_incompatible_limits_and_descending_splits() {
    for mode in MODES {
        let (mut source, connection) = documents_for(mode, "P2D");
        paginate(&mut source);
        source["streams"][0]["incremental_sync"]["start_time_option"] = json!({
            "type":"RequestOption","inject_into":"request_parameter","field_name":"start"
        });
        for action in ["RESET", "SPLIT_USING_CURSOR"] {
            source["streams"][0]["retriever"]["pagination_reset"] = json!({
                "type":"PaginationReset","action":action,
                "limits":{"type":"PaginationResetLimits","number_of_records":2}
            });
            assert!(
                matches!(
                    compile(&source, &connection),
                    Err(ExecutionError::Unsupported)
                ),
                "{mode}, {action}: a limit must not count filtered records"
            );
        }
        source["streams"][0]["retriever"]["pagination_reset"] =
            json!({"type":"PaginationReset","action":"RESET"});
        assert!(compile(&source, &connection).is_ok(), "{mode}: plain RESET");
        source["streams"][0]["retriever"]["pagination_reset"]["action"] =
            json!("SPLIT_USING_CURSOR");
        if mode == "is_data_feed" {
            assert!(matches!(
                compile(&source, &connection),
                Err(ExecutionError::Unsupported)
            ));
        } else {
            assert!(compile(&source, &connection).is_ok());
        }
        source["streams"][0]["incremental_sync"]
            .as_object_mut()
            .unwrap()
            .remove(mode);
        source["streams"][0]["retriever"]["pagination_reset"]["limits"] =
            json!({"type":"PaginationResetLimits","number_of_records":2});
        assert!(
            compile(&source, &connection).is_ok(),
            "ordinary ascending cursor"
        );
    }
}

#[test]
fn data_feed_lookback_pages_through_the_inclusive_lower_boundary() {
    let (mut source, connection) = documents_for("is_data_feed", "P2D");
    paginate(&mut source);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":26,"date":"2026-09-26"},{"id":24,"date":"2026-09-24"}],"next":"p2"}),
        ),
        (
            200,
            json!({"items":[{"id":23,"date":"2026-09-23"}],"next":"p3"}),
        ),
        (
            200,
            json!({"items":[{"id":22,"date":"2026-09-22"}],"next":"p4"}),
        ),
        (200, json!({"items":[{"id":21,"date":"2026-09-21"}]})),
    ]);
    let (records, next) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    assert_eq!(ids(&records), [26, 24, 23]);
    assert_eq!(
        http.requests.len(),
        3,
        "stop only after crossing the widened boundary"
    );
    assert_eq!(next, Some(json!("2026-09-26")));
}

#[test]
fn data_feed_continues_through_future_pages_with_a_configured_end() {
    let (mut source, connection) = documents_for("is_data_feed", "P2D");
    source["streams"][0]["incremental_sync"]["end_datetime"] = json!("2026-09-26");
    paginate(&mut source);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":30,"date":"2026-09-30"},{"id":29,"date":"2026-09-29"}],"next":"p2"}),
        ),
        (
            200,
            json!({"items":[{"id":28,"date":"2026-09-28"},{"id":27,"date":"2026-09-27"}],"next":"p3"}),
        ),
        (
            200,
            json!({"items":[{"id":270,"date":"2026-09-27"},{"id":26,"date":"2026-09-26"}],"next":"p4"}),
        ),
        (
            200,
            json!({"items":[{"id":24,"date":"2026-09-24"},{"id":231,"date":"2026-09-23"}],"next":"p5"}),
        ),
        (
            200,
            json!({"items":[{"id":232,"date":"2026-09-23"},{"id":22,"date":"2026-09-22"}],"next":"p6"}),
        ),
        (200, json!({"items":[{"id":21,"date":"2026-09-21"}]})),
    ]);

    let (records, next) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    assert_eq!(ids(&records), [26, 24, 231, 232]);
    assert_eq!(next, Some(json!("2026-09-26")));
    let pages: Vec<_> = http
        .requests
        .iter()
        .map(|request| {
            url::Url::parse(&request.url)
                .unwrap()
                .query_pairs()
                .find(|(key, _)| key == "page")
                .map(|(_, value)| value.into_owned())
        })
        .collect();
    assert_eq!(
        pages,
        [
            None,
            Some("p2".into()),
            Some("p3".into()),
            Some("p4".into()),
            Some("p5".into())
        ],
        "continue at both inclusive boundaries, then stop strictly below the lower one"
    );
}

#[test]
fn data_feed_future_page_respects_the_paginator_and_page_budget() {
    let (mut source, connection) = documents_for("is_data_feed", "P2D");
    paginate(&mut source);
    let plan = compile(&source, &connection).unwrap();

    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":30,"date":"2026-09-30"}]}),
    )]);
    let (records, next) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    assert!(records.is_empty());
    assert_eq!(
        next, None,
        "no eligible rows produce no new cursor candidate"
    );
    assert_eq!(
        http.requests.len(),
        1,
        "no next token ends pagination normally"
    );

    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["stop_condition"] =
        json!("{{ response.get('stop', False) }}");
    let stopped_plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":30,"date":"2026-09-30"}],"next":"p2","stop":true}),
        ),
        (200, json!({"items":[{"id":26,"date":"2026-09-26"}]})),
    ]);
    let (records, next) = read_with_state(&stopped_plan, &mut http, Some(json!("2026-09-25")));
    assert!(records.is_empty());
    assert_eq!(next, None);
    assert_eq!(
        http.requests.len(),
        1,
        "the paginator's explicit stop wins over a nonempty token"
    );

    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":30,"date":"2026-09-30"}],"next":"p2"}),
        ),
        (
            200,
            json!({"items":[{"id":29,"date":"2026-09-29"}],"next":"p3"}),
        ),
    ]);
    let mut sink = Sink::default();
    let result = plan.execute_from_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits {
            pages: 2,
            ..Limits::default()
        },
        BTreeMap::from([(0, json!("2026-09-25"))]),
    );
    assert!(matches!(result, Err(ExecutionError::Budget)));
    assert_eq!(http.requests.len(), 2);
    assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
}

#[test]
fn data_feed_keeps_paging_when_the_last_cursor_is_unreadable() {
    let (mut source, connection) = documents_for("is_data_feed", "P2D");
    paginate(&mut source);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":30,"date":"2026-09-30"}],"next":"p2"}),
        ),
        (200, json!({"items":[{"id":1}],"next":"p3"})),
        (200, json!({"items":[{"id":2,"date":null}],"next":"p4"})),
        (
            200,
            json!({"items":[{"id":3,"date":"not-a-date"}],"next":"p5"}),
        ),
        (
            200,
            json!({"items":[{"id":4,"date":"09/25/2026"}],"next":"p6"}),
        ),
        (200, json!({"items":[],"next":"p7"})),
        (200, json!({"items":[{"id":26,"date":"2026-09-26"}]})),
    ]);

    let (records, next) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    assert_eq!(ids(&records), [1, 2, 3, 4, 26]);
    assert_eq!(next, Some(json!("2026-09-26")));
    assert_eq!(http.requests.len(), 7);
}

#[test]
fn client_lookback_uses_each_partition_state_and_start_for_a_new_partition() {
    for mode in MODES {
        let (mut source, connection) = documents_for(mode, "P2D");
        partition_by_tenant(&mut source, &["a", "b", "c"]);
        let saved = Value::Object(serde_json::Map::from_iter([
            (tenant_key("a"), json!("2026-09-25")),
            (tenant_key("b"), json!("2026-09-22")),
        ]));
        let plan = compile(&source, &connection).unwrap();
        let page = json!({"items":[
            {"id":26,"date":"2026-09-26"}, {"id":24,"date":"2026-09-24"},
            {"id":23,"date":"2026-09-23"}, {"id":21,"date":"2026-09-21"},
            {"id":20,"date":"2026-09-20"}, {"id":19,"date":"2026-09-19"}
        ]});
        let mut http = Http::new(vec![(200, page); 3]);
        let (records, next) = read_with_state(&plan, &mut http, Some(saved));
        assert_eq!(
            ids(&records),
            [26, 24, 23, 26, 24, 23, 21, 20, 26, 24, 23, 21, 20],
            "{mode}"
        );
        assert_eq!(http.requests.len(), 3);
        for (request, tenant) in http.requests.iter().zip(["a", "b", "c"]) {
            assert!(request.url.ends_with(&format!("tenant={tenant}")));
            assert_eq!(
                next.as_ref().unwrap()[tenant_key(tenant)],
                json!("2026-09-26")
            );
        }
    }
}

#[test]
fn data_feed_lookback_stops_and_resets_pagination_for_each_partition() {
    let (mut source, connection) = documents_for("is_data_feed", "P2D");
    paginate(&mut source);
    partition_by_tenant(&mut source, &["a", "b", "c"]);
    let saved = Value::Object(serde_json::Map::from_iter([
        (tenant_key("a"), json!("2026-09-25")),
        (tenant_key("b"), json!("2026-09-22")),
    ]));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":30,"date":"2026-09-30"}],"next":"a1"}),
        ),
        (
            200,
            json!({"items":[{"id":26,"date":"2026-09-26"},{"id":24,"date":"2026-09-24"}],"next":"a2"}),
        ),
        (
            200,
            json!({"items":[{"id":23,"date":"2026-09-23"},{"id":22,"date":"2026-09-22"}],"next":"a3"}),
        ),
        (
            200,
            json!({"items":[{"id":29,"date":"2026-09-29"}],"next":"b1"}),
        ),
        (
            200,
            json!({"items":[{"id":25,"date":"2026-09-25"},{"id":22,"date":"2026-09-22"}],"next":"b2"}),
        ),
        (
            200,
            json!({"items":[{"id":20,"date":"2026-09-20"}],"next":"b3"}),
        ),
        (
            200,
            json!({"items":[{"id":19,"date":"2026-09-19"}],"next":"b4"}),
        ),
        (
            200,
            json!({"items":[{"id":28,"date":"2026-09-28"}],"next":"c1"}),
        ),
        (
            200,
            json!({"items":[{"id":260,"date":"2026-09-26"},{"id":200,"date":"2026-09-20"}],"next":"c2"}),
        ),
        (
            200,
            json!({"items":[{"id":190,"date":"2026-09-19"}],"next":"c3"}),
        ),
    ]);
    let (records, next) = read_with_state(&plan, &mut http, Some(saved));
    assert_eq!(ids(&records), [26, 24, 23, 25, 22, 20, 260, 200]);
    let requests: Vec<_> = http
        .requests
        .iter()
        .map(|request| {
            let query: BTreeMap<_, _> = url::Url::parse(&request.url)
                .unwrap()
                .query_pairs()
                .into_owned()
                .collect();
            (query["tenant"].clone(), query.get("page").cloned())
        })
        .collect();
    assert_eq!(
        requests,
        vec![
            ("a".into(), None),
            ("a".into(), Some("a1".into())),
            ("a".into(), Some("a2".into())),
            ("b".into(), None),
            ("b".into(), Some("b1".into())),
            ("b".into(), Some("b2".into())),
            ("b".into(), Some("b3".into())),
            ("c".into(), None),
            ("c".into(), Some("c1".into())),
            ("c".into(), Some("c2".into())),
        ],
        "a and b use their saved bounds; new partition c starts at the configured floor"
    );
    let next = next.unwrap();
    assert_eq!(next[tenant_key("a")], json!("2026-09-26"));
    assert_eq!(next[tenant_key("b")], json!("2026-09-25"));
    assert_eq!(next[tenant_key("c")], json!("2026-09-26"));
}

#[test]
fn client_lookback_failure_keeps_the_published_cursor_and_retry_recovers_late_data() {
    for mode in MODES {
        let (mut source, connection) = documents_for(mode, "P2D");
        paginate(&mut source);
        // Reuse the shared synthetic destination and fenced control-store fixtures.
        let template = two_stream_plan();
        let mut plan =
            compile_with_mapper(&source, &connection, template.mapper, template.destination)
                .unwrap();
        plan.set_cursor_identity(crate::commit::CursorIdentity {
            manifest_version: "7.45.0".into(),
            manifest_sha256: "a".repeat(64),
            cursor_definition_sha256: "b".repeat(64),
        });
        let mut control = CommitStore::default();
        let execute = |control: &mut CommitStore, name: &str, replies| {
            let mut http = Http::new(replies);
            plan.execute_and_commit_selected_streams(
                control,
                "test",
                name.into(),
                name.into(),
                "fixture-worker",
                crate::commit::LeasePolicy::new(
                    Duration::from_secs(60),
                    Duration::from_secs(5),
                    Duration::from_secs(1),
                    Duration::from_secs(30),
                    Duration::from_secs(5),
                )
                .unwrap(),
                &NeverCancelled,
                &mut http,
                &mut Secrets::default(),
                &mut Time::default(),
                PairRunSink {
                    run_id: name.into(),
                    attempt_id: name.into(),
                    records: Vec::new(),
                    fail_finish: false,
                },
                &Limits::default(),
                &BTreeMap::new(),
            )
        };
        let pointer = |control: &CommitStore| -> crate::commit::CommitPointer {
            serde_json::from_slice(&control.objects["connections/test/commit-pointer.json"].bytes)
                .unwrap()
        };
        execute(
            &mut control,
            "initial",
            vec![(200, json!({"items":[{"id":25,"date":"2026-09-25"}]}))],
        )
        .unwrap();
        let mut before = pointer(&control);
        assert_eq!(
            before.cursor_states.values().next().unwrap().value,
            json!("2026-09-25")
        );
        if mode == "is_data_feed" {
            let future_only = execute(
                &mut control,
                "future-only",
                vec![
                    (
                        200,
                        json!({"items":[{"id":30,"date":"2026-09-30"}],"next":"p2"}),
                    ),
                    (200, json!({"items":[{"id":29,"date":"2026-09-29"}]})),
                ],
            )
            .unwrap();
            assert_eq!(future_only.outcome.report.requests, 2);
            assert_eq!(future_only.outcome.report.records, 0);
            let after = pointer(&control);
            assert_eq!(after.cursor_states, before.cursor_states);
            before = after;
        }
        let future_page = json!({"items":[{"id":29,"date":"2026-09-29"}],"next":"p2"});
        let first_page = json!({"items":[{"id":26,"date":"2026-09-26"},{"id":24,"date":"2026-09-24"}],"next":"p3"});
        let mut failure_pages = Vec::new();
        if mode == "is_data_feed" {
            failure_pages.push((200, future_page.clone()));
        }
        failure_pages.extend([(200, first_page.clone()), (400, json!({}))]);
        let failure = execute(&mut control, "failed", failure_pages);
        assert!(
            failure.is_err(),
            "{mode}: an in-lookback last record must not stop before the failed page"
        );
        let after = pointer(&control);
        assert_eq!(after.cursor_states, before.cursor_states);
        assert_eq!(after.streams, before.streams);
        let mut retry_pages = Vec::new();
        if mode == "is_data_feed" {
            retry_pages.push((200, future_page));
        }
        retry_pages.extend([
            (200, first_page),
            (200, json!({"items":[{"id":23,"date":"2026-09-23"}]})),
        ]);
        let retry = execute(&mut control, "retry", retry_pages).unwrap();
        if mode == "is_data_feed" {
            assert_eq!(retry.outcome.report.requests, 3);
        }
        assert_eq!(
            retry.outcome.report.records, 3,
            "retry must recover the late boundary record"
        );
        assert_eq!(
            pointer(&control)
                .cursor_states
                .values()
                .next()
                .unwrap()
                .value,
            json!("2026-09-26")
        );
        let older_only = execute(
            &mut control,
            "older-only",
            vec![(200, json!({"items":[{"id":24,"date":"2026-09-24"}]}))],
        )
        .unwrap();
        assert_eq!(older_only.outcome.report.records, 1);
        assert_eq!(
            pointer(&control)
                .cursor_states
                .values()
                .next()
                .unwrap()
                .value,
            json!("2026-09-26")
        );
    }
}

#[test]
fn data_integrity_unordered_data_feed_can_place_a_row_after_the_stop_boundary() {
    let (mut source, connection) = documents_for("is_data_feed", "P0D");
    paginate(&mut source);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[{"id":24,"date":"2026-09-24"}],"next":"p2"}),
        ),
        (200, json!({"items":[{"id":26,"date":"2026-09-26"}]})),
    ]);
    let (records, _) = read_with_state(&plan, &mut http, Some(json!("2026-09-25")));
    assert!(records.is_empty());
    assert_eq!(http.requests.len(), 1);
}
