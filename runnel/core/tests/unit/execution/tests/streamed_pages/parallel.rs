//! Parallel streams, shared budgets and checkpointed replacement over incrementally read pages.
use super::*;

/// One generated JSON-lines body per stream path; forked for each worker.
#[derive(Clone)]
struct PerStream {
    records: usize,
}

impl HttpPort for PerStream {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let mut body = Vec::new();
        self.body(request)
            .read_to_end(&mut body)
            .map_err(|_| ExecutionError::Http)?;
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body,
        })
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse> {
        Ok(HttpStreamResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: Box::new(self.body(request)),
        })
    }

    fn streams_bodies(&self) -> bool {
        true
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

impl PerStream {
    fn body(&self, request: &HttpRequest) -> Generated {
        let stream: usize = request
            .url
            .rsplit("items")
            .next()
            .and_then(|digits| digits.parse().ok())
            .unwrap_or(0);
        let records = self.records;
        Generated {
            parts: Box::new(move |part| {
                let first = part * 100;
                (first < records).then(|| {
                    (first..records.min(first + 100))
                        .map(|id| {
                            format!(
                                "{{\"id\":{},\"pad\":\"{}\"}}\n",
                                stream * 1_000_000 + id,
                                "p".repeat(200)
                            )
                        })
                        .collect::<String>()
                        .into_bytes()
                })
            }),
            next: 0,
            pending: Vec::new(),
            position: 0,
            served: Arc::new(AtomicUsize::new(0)),
            fail_after: None,
        }
    }
}

/// The budget of the parallel run below. The run draws from a budget the test holds, so the
/// slow consumer can see the pressure as it arises instead of hoping that timing produces it.
const PARALLEL_BUDGET_BYTES: usize = 4 * 1024 * 1024;

#[test]
fn parallel_streams_under_a_small_budget_finish_in_order_without_starving_the_head() {
    let budget = MemoryBudget::new(PARALLEL_BUDGET_BYTES);
    let shared = Arc::clone(&budget);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let (mut source, mut pipeline) = documents();
        let names = ["items0", "items1", "items2", "items3"];
        source["streams"] = json!(names.map(stream));
        source["check"]["stream_names"] = json!(["items0"]);
        for (index, name) in names.iter().enumerate() {
            let retriever = &mut source["streams"][index]["retriever"];
            retriever["decoder"] = json!({"type":"JsonlDecoder"});
            retriever["record_selector"]["extractor"]["field_path"] = json!([]);
            let _ = name;
        }
        pipeline["streams"] =
            json!(names.map(|name| json!({"name":name,"sync_mode":"full_refresh"})));
        source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":4});
        let mut plan = compile(&source, &pipeline).unwrap();
        plan.set_resources(ResourceLimits {
            memory_bytes: PARALLEL_BUDGET_BYTES,
            batch_records: 200,
            batch_bytes: 128 * 1024,
            record_bytes: 128 * 1024,
            parent_cache_bytes: PARALLEL_BUDGET_BYTES,
        })
        .unwrap();
        plan.share_memory_budget(Arc::clone(&shared));
        // Collects the delivered rows. Its first page is held until the budget reports pressure,
        // so the other three workers fill the budget behind the head: four streams of about
        // 1.3 MB of queued records and four working sets of 192 KiB need about 6 MB, more than the
        // 4 MiB budget holds, so a worker must wait whatever the speed of the machine.
        struct Collect {
            rows: Vec<(usize, u64)>,
            budget: Arc<MemoryBudget>,
            held: bool,
            pressure_before_release: bool,
        }
        impl RecordSink for Collect {
            fn page(&mut self, index: usize, records: &[Value]) -> Result<()> {
                if !self.held {
                    self.held = true;
                    // Far below the run's 60 s limit: when no pressure ever arises, the pressure
                    // assertion of the test fails with the metrics instead of the run timing out.
                    let deadline = std::time::Instant::now() + Duration::from_secs(20);
                    while std::time::Instant::now() < deadline {
                        let seen = self.budget.metrics();
                        if seen.waits + seen.forced_admissions > 0 {
                            self.pressure_before_release = true;
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
                // A slow consumer: the later workers' output piles up behind the first's.
                std::thread::sleep(Duration::from_millis(3));
                self.rows.extend(
                    records
                        .iter()
                        .map(|row| (index, row["id"].as_u64().unwrap())),
                );
                Ok(())
            }
        }
        let mut sink = Collect {
            rows: Vec::new(),
            budget: Arc::clone(&shared),
            held: false,
            pressure_before_release: false,
        };
        let outcome = plan.execute_from_state(
            &mut PerStream { records: 6_000 },
            &mut Secrets::default(),
            // A clock a worker can share: the test clock cannot be forked, so it would run in order.
            &mut SystemClock::default(),
            &mut sink,
            &Limits::default(),
            BTreeMap::new(),
        );
        let _ = tx.send((
            outcome.map(|outcome| outcome.report.memory),
            sink.rows,
            sink.pressure_before_release,
        ));
    });
    let (outcome, rows, pressure_before_release) = rx
        .recv_timeout(Duration::from_secs(120))
        .expect("the run finished: a worker waiting on memory never starved the head");
    let memory = outcome.unwrap();
    assert_eq!(rows.len(), 24_000);
    // Streams are delivered in order, each stream's records in order.
    let expected: Vec<(usize, u64)> = (0..4)
        .flat_map(|stream| (0..6_000u64).map(move |id| (stream, stream as u64 * 1_000_000 + id)))
        .collect();
    assert_eq!(rows, expected);
    assert_eq!(memory.streamed_pages, 4);
    // The budget was under pressure, and it was while the head's first page was held: the other
    // workers filled the budget and had to wait for room or use the forced allowance.
    assert!(
        pressure_before_release,
        "no worker waited for memory while the head was held: {memory:?}"
    );
    assert!(
        memory.waits + memory.forced_admissions > 0,
        "the budget was under pressure: {memory:?}"
    );
    // Pressure never took the run past the budget and its one forced allowance, and nothing is
    // left held once the run is over.
    assert_eq!(memory.limit_bytes, PARALLEL_BUDGET_BYTES);
    assert!(
        memory.peak_bytes <= PARALLEL_BUDGET_BYTES + budget.forced_allowance(),
        "{memory:?}"
    );
    assert_eq!(budget.used(), 0);
}

fn ids_only(records: usize) -> Parts {
    Box::new(move |part| {
        (part == 0).then(|| {
            (0..records)
                .map(|id| format!("{{\"id\":{id}}}\n"))
                .collect::<String>()
                .into_bytes()
        })
    })
}

fn two_stream_overwrite_jsonl_plan() -> ExecutionPlan {
    let (mut source, _) = documents();
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(stream("other"));
    source["check"]["stream_names"] = json!(["items", "other"]);
    for index in 0..2 {
        let retriever = &mut source["streams"][index]["retriever"];
        retriever["decoder"] = json!({"type":"JsonlDecoder"});
        retriever["record_selector"]["extractor"]["field_path"] = json!([]);
    }
    let pipeline = json!({
        "id":"test",
        "streams":[
            {"name":"items","sync_mode":"full_refresh"},
            {"name":"other","sync_mode":"full_refresh"}
        ]
    });
    let schema = json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
    let mapper = crate::mapping::Mapper::compile(&schema, "avro").unwrap();
    let mut plan = compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "data".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Overwrite,
            schema,
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap();
    plan.set_resources(ResourceLimits {
        batch_records: 10,
        ..ResourceLimits::default()
    })
    .unwrap();
    plan
}

#[test]
fn a_replacement_that_fails_part_way_leaves_the_previous_generation_visible() {
    let plan = two_stream_overwrite_jsonl_plan();
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut control = CommitStore::default();
    let mut http = Lazy::new(vec![ids_only(3), ids_only(3)]);
    plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-before".into(),
        "attempt-before".into(),
        "worker-a",
        policy,
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        staged_two_stream_sink("run-before", "attempt-before", Rc::new(Cell::new(false))),
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    let pointer_path = "pipelines/test/commit-pointer.json";
    let before: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects[pointer_path].bytes).unwrap();
    assert_eq!(before.streams.len(), 2);

    // The replacement stages the first stream's page in batches, then the second body breaks
    // after some of its batches were handed on.
    let mut http = Lazy::with_failures(vec![(ids_only(40), None), (ids_only(200), Some(300))]);
    let finished = Rc::new(Cell::new(false));
    let result = plan.execute_and_commit_selected_streams(
        &mut control,
        "test",
        "run-replaces".into(),
        "attempt-replaces".into(),
        "worker-b",
        policy,
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        staged_two_stream_sink("run-replaces", "attempt-replaces", finished.clone()),
        &Limits::default(),
        &BTreeMap::new(),
    );
    assert!(
        matches!(result, Err(CommittedExecutionError::Execution(_))),
        "{:?}",
        result.err()
    );
    assert!(
        !finished.get(),
        "the partial replacement was never finalized"
    );
    let after: crate::commit::CommitPointer =
        serde_json::from_slice(&control.objects[pointer_path].bytes).unwrap();
    assert_eq!(
        after.streams, before.streams,
        "consumers still see the previous generation"
    );
    assert_eq!(after.cursor_states, before.cursor_states);
    assert!(after.active_run.is_none());
    assert_eq!(after.terminal_outcomes.len(), 2);
}

#[test]
fn a_run_on_a_shared_budget_waits_for_memory_and_stops_when_cancelled_while_waiting() {
    let limit = 4 * 1024 * 1024;
    let budget = MemoryBudget::new(limit);
    let working = ResourceLimits::default().batch_bytes + 64 * 1024;
    let mut plan = jsonl_plan();
    plan.share_memory_budget(Arc::clone(&budget));
    // Another run holds nearly everything.
    let held = budget.try_acquire(limit - working / 2).unwrap();
    let released = Arc::new(AtomicBool::new(false));
    let waiter = {
        let seen = Arc::clone(&released);
        let handle = std::thread::spawn(move || {
            let mut http = Lazy::new(vec![jsonl(200)]);
            let mut sink = Batches::default();
            let outcome = run_lazy(&plan, &mut http, &mut sink);
            (
                outcome.map(|outcome| outcome.report.memory),
                sink.ids.len(),
                seen.load(Ordering::Acquire),
            )
        });
        std::thread::sleep(Duration::from_millis(150));
        released.store(true, Ordering::Release);
        drop(held);
        handle.join().unwrap()
    };
    let (memory, records, was_released_when_done) = waiter;
    let memory = memory.unwrap();
    assert_eq!(records, 200);
    assert!(
        was_released_when_done,
        "the run could not start before the other run released memory"
    );
    assert!(memory.waits >= 1 && memory.wait_micros > 0, "{memory:?}");
    assert_eq!(budget.used(), 0);

    // While it waits, cancellation reaches it and it holds nothing.
    let mut plan = jsonl_plan();
    plan.share_memory_budget(Arc::clone(&budget));
    let _held = budget.try_acquire(limit - working / 2).unwrap();
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = Flag(Arc::clone(&cancelled));
    let result = std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            let mut http = Lazy::new(vec![jsonl(200)]);
            let mut sink = Batches::default();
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
                Some(&flag),
            )
            .err()
        });
        std::thread::sleep(Duration::from_millis(100));
        cancelled.store(true, Ordering::Release);
        handle.join().unwrap()
    });
    assert_eq!(result, Some(ExecutionError::Cancelled));
    assert_eq!(
        budget.used(),
        limit - working / 2,
        "only the other run's holding remains"
    );
}

#[test]
fn an_unused_subtree_costs_nothing_however_large_it_grows() {
    // The audit's case: a large document whose selected array is tiny and whose rest is unused.
    let peaks = [20_000usize, 80_000].map(|unused| {
        let plan = plan_with(
            json!({"type":"JsonItemsDecoder","items_path":"items"}),
            json!([]),
            |_| {},
        );
        let mut http = Lazy::new(vec![Box::new(move |part| match part {
            0 => Some(b"{\"items\":[{\"id\":1},{\"id\":2}],\"unused\":[".to_vec()),
            n if (n - 1) * 100 < unused => Some(
                ((n - 1) * 100..unused.min(n * 100))
                    .map(|i| format!("{}{{\"x\":{i}}}", if i == 0 { "" } else { "," }))
                    .collect::<String>()
                    .into_bytes(),
            ),
            n if (n - 1) * 100 >= unused && n * 100 < unused + 200 => Some(b"]}".to_vec()),
            _ => None,
        })]);
        let mut sink = Batches::default();
        let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
        assert_eq!(sink.ids, [1, 2]);
        outcome.report.memory.peak_bytes
    });
    assert_eq!(
        peaks[0], peaks[1],
        "the unused subtree is never retained: {peaks:?}"
    );
}

/// `count` JSON lines whose ids run from `first`.
fn jsonl_from(first: u64, count: u64) -> Parts {
    Box::new(move |part| {
        (part == 0).then(|| {
            (first..first + count)
                .map(|id| format!("{{\"id\":{id}}}\n"))
                .collect::<String>()
                .into_bytes()
        })
    })
}

pub(super) fn offset_paginator(source: &mut Value) {
    source["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"OffsetIncrement","page_size":100,"inject_on_first_request":true},
        "page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"limit"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"offset"}
    });
}

#[test]
fn a_count_paginator_follows_streamed_pages_until_a_short_one() {
    let plan = plan_with(json!({"type":"JsonlDecoder"}), json!([]), offset_paginator);
    let mut http = Lazy::new(vec![
        jsonl_from(0, 100),
        jsonl_from(100, 100),
        jsonl_from(200, 30),
    ]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (0..230).collect::<Vec<_>>());
    assert_eq!(http.requests, 3, "a short page ends the stream");
    let offsets: Vec<_> = (0..3).map(|i| http.param(i, "offset")).collect();
    assert_eq!(
        offsets,
        [Some("0".into()), Some("100".into()), Some("200".into())]
    );
    assert_eq!(outcome.report.records, 230);
    let memory = outcome.report.memory;
    assert_eq!((memory.streamed_pages, memory.buffered_pages), (3, 0));
}

#[test]
fn a_refused_streamed_page_is_asked_for_again_smaller_at_the_same_offset() {
    let plan = plan_with(json!({"type":"JsonlDecoder"}), json!([]), |source| {
        offset_paginator(source);
        let retriever = &mut source["streams"][0]["retriever"];
        retriever["page_size_reduction"] =
            json!({"type":"PageSizeReduction","backoff_seconds":0,"minimum_page_size":25});
        retriever["requester"]["error_handler"] = json!({
            "type":"DefaultErrorHandler",
            "response_filters":[{"type":"HttpResponseFilter","http_codes":[413],"action":"REDUCE_PAGE_SIZE"}]
        });
    });
    let mut http = Lazy::new(vec![
        Box::new(|_| None), // the refused page: an empty body, never read as records
        jsonl_from(0, 50),
        jsonl_from(50, 20),
    ])
    .with_statuses(&[413]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(
        sink.ids,
        (0..70).collect::<Vec<_>>(),
        "every record once, in order"
    );
    let limits: Vec<_> = (0..3).map(|i| http.param(i, "limit")).collect();
    assert_eq!(
        limits,
        [Some("100".into()), Some("50".into()), Some("50".into())]
    );
    let offsets: Vec<_> = (0..3).map(|i| http.param(i, "offset")).collect();
    assert_eq!(
        offsets,
        [Some("0".into()), Some("0".into()), Some("50".into())],
        "the position never moved"
    );
    assert_eq!(outcome.report.pages, 2, "a refused page is not a page");
}

#[test]
fn an_iterable_body_decodes_the_same_streamed_and_buffered_including_carriage_returns() {
    for body in [
        &b"a\nb\r\nc"[..],
        b"a\nb\r\nc\r",
        b"a\r\n",
        b"\r",
        b"x\n\ny\n",
    ] {
        let decoder = crate::execution::decode::Decoder::Iterable;
        let mut expanded = 0;
        let buffered = decoder
            .decode(body, usize::MAX, usize::MAX, &mut expanded)
            .unwrap();
        let mut streamed = Vec::new();
        let mut reader = crate::execution::decode::Buffered::new(std::io::Cursor::new(body), 16);
        decoder
            .decode_each(
                &mut reader,
                &crate::execution::decode::StreamLimits {
                    max_records: usize::MAX,
                    max_bytes: usize::MAX,
                    record_bytes: usize::MAX,
                    path: &[],
                    memory: None,
                    probes: None,
                },
                &std::cell::Cell::new(0),
                &mut |record| {
                    streamed.push(record);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(
            Value::Array(streamed),
            buffered,
            "{:?}",
            String::from_utf8_lossy(body)
        );
    }
}
