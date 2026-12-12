//! Ordinary JSON (`JsonDecoder` with a static `DpathExtractor`) read as it arrives.
use super::parallel::offset_paginator;
use super::*;

// ---- Ordinary JSON, selected out of the document ----------------------------------------------
//
// The stream's manifest is the default one: no decoder (so `JsonDecoder`) and a static
// `DpathExtractor` path. Nothing in it asks for streaming.

/// `{"items":[` + `count` records `{"id": first + n}` + `]` + `tail` + `}`.
fn items_document(first: u64, count: u64, tail: &'static str) -> Parts {
    let chunks = count.div_ceil(100) as usize;
    Box::new(move |part| match part {
        0 => Some(b"{\"items\":[".to_vec()),
        n if n <= chunks => {
            let from = (n as u64 - 1) * 100;
            Some(
                (from..count.min(from + 100))
                    .map(|i| format!("{}{{\"id\":{}}}", if i == 0 { "" } else { "," }, first + i))
                    .collect::<String>()
                    .into_bytes(),
            )
        }
        n if n == chunks + 1 => Some(format!("]{tail}}}").into_bytes()),
        _ => None,
    })
}

/// The audit's case: one selected record and `objects` tiny unselected ones, eight bytes each.
fn dense_unused(objects: usize) -> Parts {
    let chunks = objects.div_ceil(1_000);
    Box::new(move |part| match part {
        0 => Some(b"{\"items\":[{\"id\":1}],\"unused\":[".to_vec()),
        n if n <= chunks => {
            let from = (n - 1) * 1_000;
            Some(
                (from..objects.min(from + 1_000))
                    .map(|i| if i == 0 { "{\"x\":0}" } else { ",{\"x\":0}" })
                    .collect::<String>()
                    .into_bytes(),
            )
        }
        n if n == chunks + 1 => Some(b"]}".to_vec()),
        _ => None,
    })
}

fn ordinary_json_plan(path: Value, extra: impl FnOnce(&mut Value)) -> ExecutionPlan {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] = path;
    extra(&mut source);
    let mut plan = compile(&source, &connection).unwrap();
    plan.set_resources(ResourceLimits {
        batch_records: 50,
        ..ResourceLimits::default()
    })
    .unwrap();
    // These tests pin the contract of a page decoded as it arrives; the read-ahead has its own.
    plan.set_body_prefetch_bytes(0);
    plan
}

fn total_bytes(mut parts: Parts) -> usize {
    (0..).map_while(&mut parts).map(|bytes| bytes.len()).sum()
}

fn run_with_limits(
    plan: &ExecutionPlan,
    http: &mut Lazy,
    sink: &mut Batches,
    limits: &Limits,
) -> Result<ExecutionOutcome> {
    sink.served = Some(Arc::clone(&http.served));
    plan.execute_from_state(
        http,
        &mut Secrets::default(),
        &mut Time::default(),
        sink,
        limits,
        BTreeMap::new(),
    )
}

fn body_bytes(bytes: Vec<u8>) -> Parts {
    Box::new(move |part| (part == 0).then(|| bytes.clone()))
}

#[test]
fn streamed_retry_bodies_consume_the_total_byte_allowance() {
    let plan = ordinary_json_plan(json!(["items"]), |source| {
        source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
            "type":"DefaultErrorHandler",
            "backoff_strategies":[{"type":"ConstantBackoffStrategy","backoff_time_in_seconds":0}]
        });
    });
    for total in [90, 100] {
        let mut http = Lazy::new(vec![
            body_bytes(vec![b'x'; 80]),
            body_bytes(br#"{"items":[{"id":1}]}"#.to_vec()),
        ])
        .with_statuses(&[503, 200]);
        let mut sink = Batches::default();
        let result = run_with_limits(
            &plan,
            &mut http,
            &mut sink,
            &Limits {
                response_bytes: 90,
                total_bytes: total,
                ..Limits::default()
            },
        );
        assert_eq!(http.requests, 2);
        if total == 90 {
            let error = result.err().expect("the error body leaves only ten bytes");
            assert_eq!(error.primary_error(), &ExecutionError::Budget);
            let diagnostic = error.source_http_diagnostic().unwrap();
            assert_eq!(diagnostic.status, Some(200));
            assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Budget));
            assert!(sink.ids.is_empty(), "the failed page delivers no records");
        } else {
            let outcome = result.unwrap();
            assert_eq!(outcome.report.response_bytes, 100);
            assert_eq!(outcome.report.requests, 2);
            assert_eq!(sink.ids, [1]);
        }
    }
}

#[test]
fn streamed_ignored_bodies_consume_the_next_streams_byte_allowance() {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"}]
    });
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other"));
    connection["streams"] = json!([
        {"name":"items","sync_mode":"full_refresh"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    let plan = compile(&source, &connection).unwrap();
    for total in [90, 100] {
        let mut http = Lazy::new(vec![
            body_bytes(vec![b'x'; 80]),
            body_bytes(br#"{"items":[{"id":1}]}"#.to_vec()),
        ])
        .with_statuses(&[404, 200]);
        let mut sink = Batches::default();
        let result = run_with_limits(
            &plan,
            &mut http,
            &mut sink,
            &Limits {
                response_bytes: 90,
                total_bytes: total,
                ..Limits::default()
            },
        );
        assert_eq!(http.requests, 2);
        assert!(http.urls[0].ends_with("/items"));
        assert!(http.urls[1].ends_with("/other"));
        if total == 90 {
            let error = result
                .err()
                .expect("the ignored body still used eighty bytes");
            assert_eq!(error.primary_error(), &ExecutionError::Budget);
            assert!(sink.ids.is_empty());
        } else {
            let outcome = result.unwrap();
            assert_eq!(outcome.report.response_bytes, 100);
            assert_eq!(outcome.report.pages, 1);
            assert_eq!(sink.ids, [1]);
        }
    }
}

#[test]
fn streamed_error_body_overflow_stops_before_retrying() {
    let plan = ordinary_json_plan(json!(["items"]), |_| {});
    let mut http = Lazy::new(vec![
        body_bytes(vec![b'x'; 100]),
        body_bytes(br#"{"items":[{"id":1}]}"#.to_vec()),
    ])
    .with_statuses(&[503, 200]);
    let mut sink = Batches::default();
    let error = run_with_limits(
        &plan,
        &mut http,
        &mut sink,
        &Limits {
            response_bytes: 90,
            total_bytes: 200,
            ..Limits::default()
        },
    )
    .err()
    .unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Budget);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!(diagnostic.status, Some(503));
    assert_eq!(diagnostic.action, SourceHttpAction::Retry);
    assert_eq!(diagnostic.attempts, 1);
    assert_eq!(diagnostic.stop_reason, Some(SourceHttpStopReason::Budget));
    assert_eq!(http.requests, 1, "an oversized error is never retried");
    assert_eq!(http.served.load(Ordering::Acquire), 91);
    assert!(sink.ids.is_empty());
}

#[test]
fn an_unchanged_ordinary_json_manifest_streams_exact_records_in_bounded_batches() {
    let plan = ordinary_json_plan(json!(["items"]), |_| {});
    let mut http = Lazy::new(vec![items_document(0, 1_000, ",\"meta\":{\"n\":1}")]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (0..1_000).collect::<Vec<_>>());
    assert!(sink.widest <= 50, "batch of {}", sink.widest);
    assert!(sink.batches >= 20, "{} batches", sink.batches);
    assert_eq!((outcome.report.records, outcome.report.pages), (1_000, 1));
    let memory = outcome.report.memory;
    assert_eq!(
        (
            memory.streamed_pages,
            memory.selected_pages,
            memory.buffered_pages
        ),
        (1, 1, 0)
    );
    assert!(
        memory.peak_bytes > 0 && memory.peak_bytes <= 2 * 1024 * 1024,
        "{memory:?}"
    );
    assert_eq!(memory.waits + memory.rejections, 0, "{memory:?}");
}

#[test]
fn the_audits_dense_unused_array_yields_one_record_and_costs_no_more_when_it_grows_fourfold() {
    // 1 MiB then 4 MiB of tiny unselected objects, through the manifest the audit used.
    let mib = 1024 * 1024 / 8;
    let peaks = [mib, 4 * mib].map(|objects| {
        let plan = ordinary_json_plan(json!(["items"]), |_| {});
        let mut http = Lazy::new(vec![dense_unused(objects)]);
        let mut sink = Batches::default();
        let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
        assert_eq!(sink.ids, [1], "exactly the selected record");
        assert_eq!(
            http.served.load(Ordering::Acquire),
            total_bytes(dense_unused(objects)),
            "the whole document was read and validated"
        );
        let memory = outcome.report.memory;
        assert_eq!((memory.streamed_pages, memory.buffered_pages), (1, 0));
        memory.peak_bytes
    });
    assert!(
        peaks[1] as f64 <= peaks[0] as f64 * 1.25 && peaks[1] < 2 * 1024 * 1024,
        "the estimated peak followed the input: {peaks:?}"
    );
}

#[test]
fn retained_memory_does_not_grow_with_the_selected_records_of_ordinary_json() {
    let peaks = [1_000u64, 4_000].map(|records| {
        let plan = ordinary_json_plan(json!(["items"]), |_| {});
        let mut http = Lazy::new(vec![items_document(0, records, "")]);
        let mut sink = Batches::default();
        let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
        assert_eq!(sink.ids, (0..records).collect::<Vec<_>>());
        outcome.report.memory.peak_bytes
    });
    assert!(
        peaks[1] as f64 <= peaks[0] as f64 * 1.25,
        "peak grew with the input: {peaks:?}"
    );
}

#[test]
fn the_selected_records_equal_the_buffered_ones_whatever_the_path() {
    // The same pages through a port that buffers (the whole-document path) and one that streams.
    for (path, body) in [
        (
            json!(["items"]),
            &br#"{"skip":[1,{"a":2}],"items":[{"id":1},{"id":2}]}"#[..],
        ),
        (
            json!(["a", "b", "items"]),
            br#"{"a":{"b":{"items":[{"id":3}]}}}"#,
        ),
        (
            json!(["rows", "1"]),
            br#"{"rows":[[{"id":1}],[{"id":2},{"id":3}]]}"#,
        ),
        (json!(["items", "0"]), br#"{"items":[{"id":9}]}"#),
        (json!([]), br#"[{"id":4},{"id":5}]"#),
        (json!(["data"]), br#"{"data":{"id":6}}"#),
        (json!(["data"]), br#"{"data":null}"#),
        (json!(["data"]), br#"{}"#),
        (json!(["data"]), br#""#),
    ] {
        let mut results = Vec::new();
        for streams in [true, false] {
            let plan = ordinary_json_plan(path.clone(), |_| {});
            let mut http = Lazy::new(vec![Box::new(move |part| {
                (part == 0).then(|| body.to_vec())
            })]);
            http.streams = streams;
            let mut sink = Batches::default();
            let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
            let memory = outcome.report.memory;
            assert_eq!(
                memory.streamed_pages,
                usize::from(streams),
                "{path} {streams}"
            );
            results.push((sink.ids, outcome.report.records));
        }
        assert_eq!(
            results[0],
            results[1],
            "{path}: {}",
            String::from_utf8_lossy(body)
        );
    }
}

#[test]
fn what_a_path_may_address_besides_records_fails_or_empties_the_page_as_before() {
    for (body, result) in [
        (&br#"{"items":"text"}"#[..], Some(ExecutionError::Response)),
        (br#"{"items":true}"#, Some(ExecutionError::Response)),
        (br#"{"items":7}"#, Some(ExecutionError::Response)),
        (br#"{"items":1.5}"#, Some(ExecutionError::Response)),
        (br#"{"items":""}"#, None),
        (br#"{"items":0}"#, None),
        (br#"{"items":false}"#, None),
        (br#"{"items":{}}"#, None),
        (br#"{"items":[]}"#, None),
    ] {
        let plan = ordinary_json_plan(json!(["items"]), |_| {});
        let mut http = Lazy::new(vec![Box::new(move |part| {
            (part == 0).then(|| body.to_vec())
        })]);
        let mut sink = Batches::default();
        assert_eq!(
            run_lazy(&plan, &mut http, &mut sink).err(),
            result,
            "{}",
            String::from_utf8_lossy(body)
        );
        assert!(sink.ids.is_empty());
    }
}

#[test]
fn numbers_stay_exact_and_repeated_keys_still_fail_for_selected_json() {
    struct Rows(Vec<Value>);
    impl RecordSink for Rows {
        fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
            self.0.extend(records.iter().cloned());
            Ok(())
        }
    }
    let run = |body: &'static [u8]| {
        let mut http = Lazy::new(vec![Box::new(move |part| {
            (part == 0).then(|| body.to_vec())
        })]);
        let mut rows = Rows(Vec::new());
        let result = ordinary_json_plan(json!(["items"]), |_| {}).execute(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        );
        (result.map(|_| ()), rows.0)
    };
    let (result, rows) = run(br#"{"items":[{"id":1,"price":1.50,"big":12345678901234567890123}]}"#);
    result.unwrap();
    assert_eq!(rows[0]["price"].to_string(), "1.50");
    assert_eq!(rows[0]["big"].to_string(), "12345678901234567890123");
    for bad in [
        &br#"{"items":[{"id":1,"id":2}]}"#[..],
        br#"{"skipped":{"a":1,"a":2},"items":[{"id":1}]}"#,
        br#"{"items":[{"id":1}],"skipped":{"a":1,"a":2}}"#,
        br#"{"items":[{"id":1}],"items":[]}"#,
        br#"{"items":[{"id":1}]} trailing"#,
        br#"{"items":[{"id":1}],"skipped":[1,}"#,
    ] {
        let (result, _) = run(bad);
        assert_eq!(
            result.err(),
            Some(ExecutionError::Response),
            "{}",
            String::from_utf8_lossy(bad)
        );
    }
}

#[test]
fn a_late_error_or_a_broken_body_of_ordinary_json_publishes_no_checkpoint_and_no_cursor() {
    fn dated_json(records: usize, tail: &'static str) -> Parts {
        Box::new(move |part| match part {
            0 => Some(b"{\"items\":[".to_vec()),
            1 => Some(
                (0..records)
                    .map(|id| {
                        format!(
                            "{}{{\"id\":{id},\"date\":\"2026-09-01\"}}",
                            if id == 0 { "" } else { "," }
                        )
                    })
                    .collect::<String>()
                    .into_bytes(),
            ),
            2 => Some(format!("]{tail}}}").into_bytes()),
            _ => None,
        })
    }
    let plan = incremental_checkpoint_plan_of(None, json!(["items"]));
    // A repeated key after the records (every batch was already delivered), and a body that
    // breaks after some of them.
    for (reply, expected, delivered) in [
        (
            (dated_json(100, ",\"late\":{\"a\":1,\"a\":2}"), None),
            ExecutionError::Response,
            100,
        ),
        (
            (dated_json(100, ""), Some(1_500)),
            ExecutionError::Response,
            50,
        ),
    ] {
        let mut http = Lazy::with_failures(vec![reply, (dated_json(0, ""), None)]);
        let mut sink = Batches::default();
        let result = run_lazy(&plan, &mut http, &mut sink);
        assert_eq!(result.err(), Some(expected));
        assert!(
            !sink.ids.is_empty() && sink.ids.len() <= delivered,
            "batches were delivered before the page failed: {}",
            sink.ids.len()
        );
        assert_eq!(sink.checkpoints, 0, "an incomplete page cuts no checkpoint");
    }
    // The same plan over whole bodies does checkpoint its window and moves its cursor.
    let mut http = Lazy::new(vec![
        dated_json(100, ""),
        dated_json(100, ""),
        dated_json(100, ""),
    ]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert!(sink.ids.len() >= 100 && sink.ids.len() % 100 == 0);
    assert!(sink.checkpoints >= 1);
    assert!(outcome.next_cursor_states.contains_key(&0));
    assert_eq!(outcome.report.memory.selected_pages, 3.min(http.requests));
}

#[test]
fn an_expander_over_ordinary_json_hands_children_on_one_at_a_time() {
    let plan = ordinary_json_plan(json!(["items"]), |source| {
        source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"] = json!({
            "type":"RecordExpander","expand_records_from_field":["children"],
            "remain_original_record":true,"merge_parent":false
        });
    });
    let parent = format!(
        "{{\"items\":[{{\"id\":0,\"blob\":\"{}\",\"children\":[{}]}}]}}",
        "x".repeat(512 * 1024),
        (1..=128)
            .map(|id| format!("{{\"id\":{id}}}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| parent.clone().into_bytes())
    })]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (1..=128).collect::<Vec<_>>());
    // Held whole, the fan-out is 128 copies of a 512 KiB parent (64 MiB).
    assert!(
        outcome.report.memory.peak_bytes < 8 * 1024 * 1024,
        "{:?}",
        outcome.report.memory
    );
    assert!(
        sink.widest <= 4,
        "children leave in small batches: {}",
        sink.widest
    );
    assert_eq!(outcome.report.memory.selected_pages, 1);
}

#[test]
fn the_record_limit_stops_an_ordinary_json_page_early_and_emits_nothing_past_it() {
    let plan = ordinary_json_plan(json!(["items"]), |_| {});
    let total = total_bytes(items_document(0, 20_000, ""));
    let mut http = Lazy::new(vec![items_document(0, 20_000, "")]);
    let mut sink = Batches::default();
    let limits = Limits {
        records: 1,
        ..Limits::default()
    };
    assert_eq!(
        run_with_limits(&plan, &mut http, &mut sink, &limits).err(),
        Some(ExecutionError::Budget)
    );
    assert!(sink.ids.is_empty(), "{:?}", sink.ids);
    assert!(
        http.served.load(Ordering::Acquire) < total / 4,
        "the page was not read past its second record"
    );
}

#[test]
fn a_record_too_large_to_divide_in_an_ordinary_json_page_fails_explicitly_and_is_never_delivered() {
    let mut plan = ordinary_json_plan(json!(["items"]), |_| {});
    plan.set_resources(ResourceLimits {
        record_bytes: 2048,
        ..ResourceLimits::default()
    })
    .unwrap();
    let mut http = Lazy::new(vec![Box::new(|part| match part {
        0 => Some(b"{\"items\":[{\"id\":1},{\"id\":2},".to_vec()),
        1 => Some(format!("{{\"id\":3,\"blob\":\"{}\"}}]}}", "x".repeat(8192)).into_bytes()),
        _ => None,
    })]);
    let mut sink = Batches::default();
    assert_eq!(
        run_lazy(&plan, &mut http, &mut sink).err(),
        Some(ExecutionError::Budget)
    );
    assert!(
        sink.ids.iter().all(|id| *id < 3),
        "the oversized record is never delivered: {:?}",
        sink.ids
    );
}

#[test]
fn a_single_object_at_the_path_is_one_record_and_an_oversized_one_is_refused() {
    let body = br#"{"data":{"id":6,"name":"six"},"noise":[1,2,3]}"#;
    let plan = ordinary_json_plan(json!(["data"]), |_| {});
    let mut http = Lazy::new(vec![Box::new(|part| (part == 0).then(|| body.to_vec()))]);
    let mut sink = Batches::default();
    run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, [6]);

    let mut small = ordinary_json_plan(json!(["data"]), |_| {});
    small
        .set_resources(ResourceLimits {
            record_bytes: 256,
            ..ResourceLimits::default()
        })
        .unwrap();
    let wide = format!(
        "{{\"data\":{{\"id\":7,\"blob\":\"{}\"}}}}",
        "y".repeat(4096)
    );
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| wide.clone().into_bytes())
    })]);
    let mut sink = Batches::default();
    assert_eq!(
        run_lazy(&small, &mut http, &mut sink).err(),
        Some(ExecutionError::Budget)
    );
    assert!(sink.ids.is_empty());
}

#[test]
fn pages_that_need_the_whole_response_keep_the_budgeted_buffer() {
    // A wildcard fans out across the document; a combination reads it more than one way.
    let wildcard = ordinary_json_plan(json!(["data", "*"]), |_| {});
    let mut http = Lazy::new(vec![Box::new(|part| {
        (part == 0).then(|| br#"{"data":{"a":{"id":1},"b":{"id":2}}}"#.to_vec())
    })]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&wildcard, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, [1, 2]);
    assert_eq!(
        (
            outcome.report.memory.streamed_pages,
            outcome.report.memory.buffered_pages
        ),
        (0, 1)
    );

    let combined = ordinary_json_plan(json!(["items"]), |source| {
        source["streams"][0]["retriever"]["record_selector"]["extractor"] = json!({
            "type":"CombinedExtractor","extractors":[
                {"type":"DpathExtractor","field_path":["items"]},
                {"type":"DpathExtractor","field_path":["more"]}
            ]
        });
    });
    let mut http = Lazy::new(vec![Box::new(|part| {
        (part == 0).then(|| br#"{"items":[{"id":1}],"more":[{"id":2}]}"#.to_vec())
    })]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&combined, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, [1, 2]);
    assert_eq!(outcome.report.memory.buffered_pages, 1);
}

#[test]
fn a_count_paginator_follows_selected_pages_until_a_short_one() {
    let plan = ordinary_json_plan(json!(["items"]), offset_paginator);
    let mut http = Lazy::new(vec![
        items_document(0, 100, ""),
        items_document(100, 100, ",\"total\":230"),
        items_document(200, 30, ""),
    ]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (0..230).collect::<Vec<_>>());
    assert_eq!(http.requests, 3, "a short page ends the stream");
    let memory = outcome.report.memory;
    assert_eq!(
        (
            memory.streamed_pages,
            memory.selected_pages,
            memory.buffered_pages
        ),
        (3, 3, 0)
    );
}

#[test]
fn a_gzipped_ordinary_json_page_is_selected_too() {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    for part in (0..).map_while(items_document(0, 500, ",\"skip\":[1,2,3]")) {
        encoder.write_all(&part).unwrap();
    }
    let zipped = encoder.finish().unwrap();
    let plan = ordinary_json_plan(json!(["items"]), |source| {
        source["streams"][0]["retriever"]["decoder"] = json!({
            "type":"GzipDecoder","decoder":{"type":"JsonDecoder"}
        });
    });
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| zipped.clone())
    })]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (0..500).collect::<Vec<_>>());
    assert_eq!(outcome.report.memory.selected_pages, 1);
}

#[test]
fn a_wide_skipped_object_is_charged_to_the_budget_and_returned() {
    // 100,000 keys in a part of the document nothing selects: checked for repeats, never kept.
    let wide = {
        let keys = (0..100_000)
            .map(|index| format!("\"key-{index:06}\":0"))
            .collect::<Vec<_>>()
            .join(",");
        format!("{{\"unused\":{{{keys}}},\"items\":[{{\"id\":1}}]}}")
    };
    let run = |memory_bytes: usize| {
        let mut plan = ordinary_json_plan(json!(["items"]), |_| {});
        let budget = MemoryBudget::new(memory_bytes);
        plan.share_memory_budget(Arc::clone(&budget));
        plan.set_resources(ResourceLimits {
            memory_bytes,
            batch_bytes: 64 * 1024,
            record_bytes: 64 * 1024,
            batch_records: 50,
            parent_cache_bytes: memory_bytes,
        })
        .unwrap();
        let body = wide.clone();
        let mut http = Lazy::new(vec![Box::new(move |part| {
            (part == 0).then(|| body.clone().into_bytes())
        })]);
        let mut sink = Batches::default();
        let result = run_lazy(&plan, &mut http, &mut sink);
        assert_eq!(budget.used(), 0, "every permit was returned");
        (result.map(|outcome| outcome.report.memory), sink.ids)
    };
    // The keys would take several MiB of a 4 MiB budget: refused, with an explicit error.
    let (result, ids) = run(4 * 1024 * 1024);
    assert_eq!(result.err(), Some(ExecutionError::Budget));
    assert!(ids.is_empty());
    // A budget that has the room reads the page.
    let (result, ids) = run(256 * 1024 * 1024);
    let memory = result.unwrap();
    assert_eq!(ids, [1]);
    assert!(
        memory.peak_bytes > 4 * 1024 * 1024,
        "the keys were charged: {memory:?}"
    );
}

#[test]
fn a_failing_sink_or_a_cancellation_returns_every_permit_for_ordinary_json() {
    struct Refuses;
    impl RecordSink for Refuses {
        fn page(&mut self, _: usize, _: &[Value]) -> Result<()> {
            Err(ExecutionError::Sink)
        }
    }
    let mut plan = ordinary_json_plan(json!(["items"]), |_| {});
    let budget = MemoryBudget::new(64 * 1024 * 1024);
    plan.share_memory_budget(Arc::clone(&budget));
    let mut http = Lazy::new(vec![items_document(0, 1_000, "")]);
    let result = plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Refuses,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    assert_eq!(result.err(), Some(ExecutionError::Sink));
    assert_eq!(budget.used(), 0);

    let cancelled = Arc::new(AtomicBool::new(false));
    let mut http = Lazy::new(vec![items_document(0, 10_000, "")]);
    let mut sink = Batches {
        cancel_after: Some((100, Arc::clone(&cancelled))),
        ..Batches::default()
    };
    sink.served = Some(Arc::clone(&http.served));
    let flag = Flag(Arc::clone(&cancelled));
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        false,
        None,
        Some(&flag),
    );
    assert_eq!(result.err(), Some(ExecutionError::Cancelled));
    assert!(sink.ids.len() < 10_000, "stopped early: {}", sink.ids.len());
    assert_eq!(budget.used(), 0);
}

#[test]
fn an_ordinary_json_parent_streams_its_rows_to_the_children_that_read_them() {
    let mut child = stream("child");
    child["retriever"]["requester"]["path"] = json!("child");
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[parent_config("parent_a", "id", "pid")]
    });
    let source = json!({
        "type":"DeclarativeSource","version":"original-version",
        "check":{"type":"CheckStream","stream_names":["child"]},
        "streams":[child, stream("parent_a")]
    });
    let connection = json!({"id":"test","streams":[{"name":"child","sync_mode":"full_refresh"}]});
    let plan = compile(&source, &connection).unwrap();
    let mut http = Lazy::new(vec![
        items_document(1, 3, ",\"ignored\":{\"a\":[1,2]}"),
        items_document(11, 1, ""),
        items_document(12, 1, ""),
        items_document(13, 1, ""),
    ]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, [11, 12, 13]);
    assert_eq!(http.requests, 4);
    let parents: Vec<_> = (1..4)
        .map(|request| http.param(request, "parent"))
        .collect();
    assert_eq!(
        parents,
        [Some("1".into()), Some("2".into()), Some("3".into())],
        "the parent's rows reach the children in order"
    );
    let memory = outcome.report.memory;
    assert_eq!(
        (
            memory.streamed_pages,
            memory.selected_pages,
            memory.buffered_pages
        ),
        (4, 4, 0)
    );
}

#[test]
fn an_expander_output_too_large_to_divide_is_refused_and_never_delivered() {
    // The parent fits one record; each child that carries it twice (merged and as
    // `original_record`) does not.
    let mut plan = ordinary_json_plan(json!(["items"]), |source| {
        source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"] = json!({
            "type":"RecordExpander","expand_records_from_field":["children"],
            "remain_original_record":true,"merge_parent":true
        });
    });
    plan.set_resources(ResourceLimits {
        record_bytes: 64 * 1024,
        ..ResourceLimits::default()
    })
    .unwrap();
    let parent = format!(
        "{{\"items\":[{{\"id\":0,\"blob\":\"{}\",\"children\":[{{\"id\":1}},{{\"id\":2}}]}}]}}",
        "x".repeat(40 * 1024)
    );
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| parent.clone().into_bytes())
    })]);
    let mut sink = Batches::default();
    let budget = MemoryBudget::new(64 * 1024 * 1024);
    plan.share_memory_budget(Arc::clone(&budget));
    assert_eq!(
        run_lazy(&plan, &mut http, &mut sink).err(),
        Some(ExecutionError::Budget)
    );
    assert!(sink.ids.is_empty(), "{:?}", sink.ids);
    assert_eq!(budget.used(), 0);
    assert!(budget.metrics().rejections >= 1);
}

// ---- Fixed-path cursors: a page whose paginator reads only object keys of `response` ---------
//
// Such a page streams: the paginator is evaluated over the values at those keys, captured as
// the body is read. Every outcome must equal the buffered one, which the tests obtain by
// serving the same bodies through a port that does not stream.

/// A cursor paginator: `cursor` is the next-page token (sent as `after`), `stop` the optional
/// stop condition.
fn fixed_cursor(cursor: &str, stop: Option<&str>) -> Value {
    let mut strategy = json!({"type":"CursorPagination","cursor_value":cursor});
    if let Some(stop) = stop {
        strategy["stop_condition"] = json!(stop);
    }
    json!({
        "type":"DefaultPaginator",
        "pagination_strategy":strategy,
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}
    })
}

/// Run `pages`, one reply each, through `paginator` over ordinary JSON selected at `items`.
/// Returns the outcome, the records delivered and the request URLs, in order.
fn run_paged(
    paginator: Value,
    pages: &[String],
    streams: bool,
) -> (Result<ExecutionOutcome>, Vec<u64>, Vec<String>) {
    let plan = ordinary_json_plan(json!(["items"]), |source| {
        source["streams"][0]["retriever"]["paginator"] = paginator;
    });
    let mut http = Lazy::new(
        pages
            .iter()
            .map(|page| body_bytes(page.clone().into_bytes()))
            .collect(),
    );
    http.streams = streams;
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink);
    (outcome, sink.ids, http.urls)
}

#[test]
fn a_fixed_key_cursor_streams_both_pages_and_asks_for_the_buffered_next_page() {
    let paginator = fixed_cursor("{{ response.get('next', '') }}", None);
    let pages = [
        r#"{"items":[{"id":1},{"id":2}],"next":"t2"}"#.to_owned(),
        r#"{"items":[{"id":3}]}"#.to_owned(),
    ];
    let (streamed, ids, urls) = run_paged(paginator.clone(), &pages, true);
    let streamed = streamed.unwrap();
    assert_eq!(ids, [1, 2, 3]);
    assert_eq!(
        (
            streamed.report.memory.streamed_pages,
            streamed.report.memory.buffered_pages
        ),
        (2, 0)
    );
    assert!(urls[1].contains("after=t2"), "{urls:?}");
    let (buffered, buffered_ids, buffered_urls) = run_paged(paginator, &pages, false);
    let buffered = buffered.unwrap();
    assert_eq!((buffered_ids, buffered_urls), (ids, urls));
    assert_eq!(
        (
            buffered.report.memory.streamed_pages,
            buffered.report.memory.buffered_pages
        ),
        (0, 2)
    );
    assert_eq!(
        (buffered.report.records, buffered.report.pages),
        (streamed.report.records, streamed.report.pages)
    );
}

#[test]
fn a_nested_key_cursor_with_a_stop_condition_on_fixed_keys_streams_and_stops_as_buffered() {
    let paginator = fixed_cursor(
        "{{ response['meta']['next'] }}",
        Some("{{ response.get('done', false) }}"),
    );
    let pages = [
        r#"{"items":[{"id":1}],"meta":{"next":"t2"},"done":false}"#.to_owned(),
        r#"{"items":[{"id":2}],"meta":{"next":"t3"},"done":true}"#.to_owned(),
        r#"{"items":[{"id":9}],"meta":{"next":"t4"},"done":false}"#.to_owned(),
    ];
    let (streamed, ids, urls) = run_paged(paginator.clone(), &pages, true);
    let streamed = streamed.unwrap();
    assert_eq!(
        ids,
        [1, 2],
        "the stop condition ends the stream on page two"
    );
    assert_eq!(
        (
            streamed.report.memory.streamed_pages,
            streamed.report.memory.buffered_pages
        ),
        (2, 0)
    );
    let (buffered, buffered_ids, buffered_urls) = run_paged(paginator, &pages, false);
    assert_eq!((buffered_ids, buffered_urls), (ids, urls.clone()));
    assert_eq!(urls.len(), 2, "{urls:?}");
    assert_eq!(
        buffered.unwrap().report.memory.buffered_pages,
        2,
        "the buffered port reads the same two pages"
    );
}

#[test]
fn a_cursor_that_reads_the_selected_array_stays_buffered() {
    // The probe would be the selected array itself, so the page cannot be read as it arrives:
    // the payload of the records would be captured beside them. The page is buffered.
    let paginator = fixed_cursor("{{ response.get('items', []) | length }}", None);
    let pages = [
        r#"{"items":[{"id":1},{"id":2}]}"#.to_owned(),
        r#"{"items":[{"id":3}]}"#.to_owned(),
        r#"{"items":[]}"#.to_owned(),
    ];
    let (outcome, ids, urls) = run_paged(paginator, &pages, true);
    let outcome = outcome.unwrap();
    assert_eq!(ids, [1, 2, 3]);
    assert_eq!(
        (
            outcome.report.memory.streamed_pages,
            outcome.report.memory.buffered_pages
        ),
        (0, 3)
    );
    assert!(
        urls[1].contains("after=2") && urls[2].contains("after=1"),
        "{urls:?}"
    );
}

#[test]
fn a_fixed_key_cursor_decides_each_page_exactly_as_the_buffered_path_does() {
    // Missing, null, empty, numeric, object, repeated and absent tokens, nested and
    // non-object intermediates, and an empty or non-object document: each row is run both
    // ways, and the records, requests and outcome must be the same.
    let rows: Vec<(&str, Option<&str>, Vec<&str>)> = vec![
        (
            "{{ response.get('next', '') }}",
            None,
            vec![r#"{"items":[{"id":1}]}"#],
        ),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![r#"{"items":[{"id":1}],"next":null}"#],
        ),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![r#"{"items":[{"id":1}],"next":""}"#],
        ),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![
                r#"{"items":[{"id":1}],"next":5}"#,
                r#"{"items":[{"id":2}]}"#,
            ],
        ),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![
                r#"{"items":[{"id":1}],"next":"t"}"#,
                r#"{"items":[{"id":2}],"next":"t"}"#,
            ],
        ),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![r#"{"items":[{"id":1}],"next":{"x":1}}"#],
        ),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![r#"{"items":[{"id":1}],"next":[1]}"#],
        ),
        ("{{ response.get('next', '') }}", None, vec!["null"]),
        ("{{ response.get('next', '') }}", None, vec!["5"]),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![r#"[{"id":1}]"#],
        ),
        (
            "{{ response.get('next', '') }}",
            None,
            vec![r#"{"other":{"next":"t"}}"#],
        ),
        ("{{ response.get('next', '') }}", None, vec![""]),
        (
            "{{ response['meta']['next'] }}",
            None,
            vec![
                r#"{"items":[{"id":1}],"meta":{"next":"t2"}}"#,
                r#"{"items":[{"id":2}],"meta":{"next":""}}"#,
            ],
        ),
        (
            "{{ response['meta']['next'] }}",
            None,
            vec![r#"{"items":[{"id":1}],"meta":{}}"#],
        ),
        (
            "{{ response['meta']['next'] }}",
            None,
            vec![r#"{"items":[{"id":1}]}"#],
        ),
        (
            "{{ response['meta']['next'] }}",
            None,
            vec![r#"{"items":[{"id":1}],"meta":5}"#],
        ),
        (
            "{{ response['meta']['next'] }}",
            None,
            vec![r#"{"items":[{"id":1}],"meta":null}"#],
        ),
        (
            "{{ response.get('next', '') }}",
            Some("{{ response['meta']['done'] is defined }}"),
            vec![
                r#"{"items":[{"id":1}],"next":"t","meta":5}"#,
                r#"{"items":[{"id":2}],"next":"","meta":{"done":true}}"#,
            ],
        ),
        (
            "{{ response.get('next', '') }}",
            Some("{{ response['meta']['done'] is defined }}"),
            vec![r#"{"items":[{"id":1}],"next":"t"}"#],
        ),
    ];
    for (cursor, stop, pages) in rows {
        let pages: Vec<String> = pages.iter().map(|page| (*page).to_owned()).collect();
        let mut results = Vec::new();
        for streams in [true, false] {
            let (outcome, ids, urls) = run_paged(fixed_cursor(cursor, stop), &pages, streams);
            if let Ok(outcome) = &outcome {
                // Every page of a run that succeeds was read on the path the port asked for.
                let pages_read = outcome.report.pages;
                let memory = &outcome.report.memory;
                let expected = if streams {
                    (pages_read, 0)
                } else {
                    (0, pages_read)
                };
                assert_eq!(
                    (memory.streamed_pages, memory.buffered_pages),
                    expected,
                    "{cursor} {stop:?} {streams}: {pages:?}"
                );
            }
            let outcome = outcome.map(|outcome| (outcome.report.records, outcome.report.pages));
            results.push((ids, urls, outcome));
        }
        assert_eq!(results[0], results[1], "{cursor} {stop:?}: {pages:?}");
    }
}

#[test]
fn a_repeated_key_or_bad_syntax_in_the_skipped_or_probed_part_still_fails_the_page_when_streamed() {
    let bodies = [
        (
            "{{ response.get('next', '') }}",
            r#"{"items":[{"id":1}],"skip":{"a":1,"a":2},"next":"t"}"#,
        ),
        (
            "{{ response['meta']['next'] }}",
            r#"{"items":[{"id":1}],"meta":{"next":"t","next":"u"}}"#,
        ),
        (
            "{{ response.get('next', '') }}",
            r#"{"items":[{"id":1}],"next":{"x":1,"x":2}}"#,
        ),
        (
            "{{ response.get('next', '') }}",
            r#"{"items":[{"id":1}],"next":"t",}"#,
        ),
        (
            "{{ response.get('next', '') }}",
            r#"{"items":[{"id":1}],"meta":{"next":"t"}"#,
        ),
    ];
    for (cursor, body) in bodies {
        let pages = [body.to_owned()];
        for streams in [true, false] {
            let (outcome, ids, _) = run_paged(fixed_cursor(cursor, None), &pages, streams);
            assert_eq!(
                outcome.err(),
                Some(ExecutionError::Response),
                "{body} {streams}"
            );
            assert!(ids.is_empty(), "{body} {streams}: {ids:?}");
        }
    }
}

#[test]
fn a_probe_over_the_capture_cap_fails_the_streamed_page_as_oversized() {
    // A token larger than the probe cap: the streamed page fails with a budget error, as the
    // buffered page does for a token over its own limit. A cursor object over the cap is not
    // supported on the streamed path; it fails here, where the buffered path would fail on
    // its type instead.
    let big = "x".repeat(300 * 1024);
    let paginator = fixed_cursor("{{ response.get('next', '') }}", None);
    let token = [format!(r#"{{"items":[{{"id":1}}],"next":"{big}"}}"#)];
    // Records of a failed page are not compared: the buffered path has delivered the record it
    // parsed before its token is judged, the streamed path fails inside the walk.
    for streams in [true, false] {
        let (outcome, _, _) = run_paged(paginator.clone(), &token, streams);
        assert_eq!(outcome.err(), Some(ExecutionError::Budget), "{streams}");
    }
    let object = [format!(
        r#"{{"items":[{{"id":1}}],"next":{{"x":"{big}"}}}}"#
    )];
    let (outcome, _, _) = run_paged(paginator, &object, true);
    assert_eq!(outcome.err(), Some(ExecutionError::Budget));
}
