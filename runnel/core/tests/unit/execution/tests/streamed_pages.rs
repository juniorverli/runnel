//! Pages read incrementally: exact records, bounded batches, bounded memory, and a failed page
//! that moves nothing.
use super::*;
use crate::execution::{HttpStreamResponse, MemoryBudget, ResourceLimits};
use std::io::Read;
use std::sync::atomic::AtomicBool;

/// A body generated as it is read, so the whole input never exists at once.
struct Generated {
    parts: Box<dyn FnMut(usize) -> Option<Vec<u8>> + Send>,
    next: usize,
    pending: Vec<u8>,
    position: usize,
    served: Arc<AtomicUsize>,
    fail_after: Option<usize>,
}

impl Read for Generated {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.position >= self.pending.len() {
            match (self.parts)(self.next) {
                Some(part) => {
                    self.pending = part;
                    self.position = 0;
                    self.next += 1;
                }
                None => return Ok(0),
            }
        }
        if let Some(limit) = self.fail_after
            && self.served.load(Ordering::Acquire) >= limit
        {
            return Err(std::io::Error::other("connection reset"));
        }
        // A network hands a body over in pieces, not all at once.
        let count = out.len().min(self.pending.len() - self.position).min(512);
        out[..count].copy_from_slice(&self.pending[self.position..self.position + count]);
        self.position += count;
        self.served.fetch_add(count, Ordering::AcqRel);
        Ok(count)
    }
}

type Parts = Box<dyn FnMut(usize) -> Option<Vec<u8>> + Send>;

/// One reply per request; a reply is its body generator and an optional failure point.
struct Lazy {
    replies: VecDeque<(Parts, Option<usize>)>,
    served: Arc<AtomicUsize>,
    requests: usize,
    streams: bool,
    /// The URL of each request, in order.
    urls: Vec<String>,
    /// The status of the next replies; 200 once none is left.
    statuses: VecDeque<u16>,
}

impl Lazy {
    fn new(replies: Vec<Parts>) -> Self {
        Self::with_failures(replies.into_iter().map(|parts| (parts, None)).collect())
    }

    fn with_failures(replies: Vec<(Parts, Option<usize>)>) -> Self {
        Self {
            replies: replies.into(),
            served: Arc::new(AtomicUsize::new(0)),
            requests: 0,
            streams: true,
            urls: Vec::new(),
            statuses: VecDeque::new(),
        }
    }

    fn with_statuses(mut self, statuses: &[u16]) -> Self {
        self.statuses = statuses.iter().copied().collect();
        self
    }

    fn param(&self, request: usize, name: &str) -> Option<String> {
        url::Url::parse(&self.urls[request])
            .unwrap()
            .query_pairs()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
    }

    fn body(&mut self) -> Result<Generated> {
        self.requests += 1;
        let (parts, fail_after) = self.replies.pop_front().ok_or(ExecutionError::Http)?;
        Ok(Generated {
            parts,
            next: 0,
            pending: Vec::new(),
            position: 0,
            served: Arc::clone(&self.served),
            fail_after,
        })
    }
}

impl HttpPort for Lazy {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.urls.push(request.url.clone());
        let status = self.statuses.pop_front().unwrap_or(200);
        let mut body = Vec::new();
        self.body()?
            .read_to_end(&mut body)
            .map_err(|_| ExecutionError::Http)?;
        Ok(HttpResponse {
            status,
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
        self.urls.push(request.url.clone());
        let status = self.statuses.pop_front().unwrap_or(200);
        Ok(HttpStreamResponse {
            status,
            headers: BTreeMap::new(),
            body: Box::new(self.body()?),
        })
    }

    fn streams_bodies(&self) -> bool {
        self.streams
    }
}

/// Counts what arrives, and how much of the body had been read when the first batch did.
#[derive(Default)]
struct Batches {
    ids: Vec<u64>,
    widest: usize,
    batches: usize,
    served_at_first: Option<usize>,
    served: Option<Arc<AtomicUsize>>,
    checkpoints: usize,
    cancel_after: Option<(usize, Arc<AtomicBool>)>,
    /// The budget refusals the runner reported, with the stream index each named.
    refusals: Vec<(usize, crate::execution::BudgetRefusal)>,
}

impl RecordSink for Batches {
    fn budget_refused(&mut self, stream_index: usize, refusal: &crate::execution::BudgetRefusal) {
        self.refusals.push((stream_index, refusal.clone()));
    }

    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        self.batches += 1;
        self.widest = self.widest.max(records.len());
        self.served_at_first.get_or_insert_with(|| {
            self.served
                .as_ref()
                .map_or(0, |served| served.load(Ordering::Acquire))
        });
        self.ids.extend(records.iter().map(|record| {
            record["id"]
                .as_u64()
                .or_else(|| record["id"].as_str().and_then(|text| text.parse().ok()))
                .unwrap()
        }));
        if let Some((after, flag)) = &self.cancel_after
            && self.ids.len() >= *after
        {
            flag.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn wants_checkpoints(&self) -> bool {
        true
    }

    fn checkpoint(
        &mut self,
        _: usize,
        _: &crate::commit::CursorCheckpoint,
        _: Option<u64>,
    ) -> Result<Option<u64>> {
        self.checkpoints += 1;
        Ok(None)
    }
}

struct Flag(Arc<AtomicBool>);
impl CancellationPort for Flag {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

fn plan_with(decoder: Value, path: Value, extra: impl FnOnce(&mut Value)) -> ExecutionPlan {
    let (mut source, pipeline) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["decoder"] = decoder;
    retriever["record_selector"]["extractor"]["field_path"] = path;
    extra(&mut source);
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_resources(ResourceLimits {
        batch_records: 50,
        ..ResourceLimits::default()
    })
    .unwrap();
    // These tests pin the contract of a page decoded as it arrives; the read-ahead has its own.
    plan.set_body_prefetch_bytes(0);
    plan
}

fn jsonl_plan() -> ExecutionPlan {
    plan_with(json!({"type":"JsonlDecoder"}), json!([]), |_| {})
}

/// `records` JSON lines, `per_part` to a part.
fn jsonl(records: usize) -> Parts {
    Box::new(move |part| {
        let first = part * 100;
        (first < records).then(|| {
            (first..records.min(first + 100))
                .map(|id| format!("{{\"id\":{id},\"name\":\"item-{id}\",\"price\":1.50}}\n"))
                .collect::<String>()
                .into_bytes()
        })
    })
}

fn run_lazy(plan: &ExecutionPlan, http: &mut Lazy, sink: &mut Batches) -> Result<ExecutionOutcome> {
    sink.served = Some(Arc::clone(&http.served));
    plan.execute_from_state(
        http,
        &mut Secrets::default(),
        &mut Time::default(),
        sink,
        &Limits::default(),
        BTreeMap::new(),
    )
}

#[test]
fn data_feed_streamed_pages_continue_through_future_records_to_the_clock_bound() {
    let (mut source, pipeline) = client_side_source();
    let cursor = source["streams"][0]["incremental_sync"]
        .as_object_mut()
        .unwrap();
    cursor.remove("is_client_side_incremental");
    cursor.insert("is_data_feed".into(), json!(true));
    cursor.insert("lookback_window".into(), json!("P2D"));
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["decoder"] = json!({"type":"JsonlDecoder"});
    retriever["record_selector"]["extractor"]["field_path"] = json!([]);
    retriever["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"OffsetIncrement","page_size":2,"inject_on_first_request":true},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"offset"}
    });
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let page = |rows: &[(u64, &str)]| -> Parts {
        let body = rows
            .iter()
            .map(|(id, date)| format!("{{\"id\":{id},\"date\":\"{date}\"}}\n"))
            .collect::<String>();
        Box::new(move |part| (part == 0).then(|| body.as_bytes().to_vec()))
    };
    let mut http = Lazy::new(vec![
        page(&[(30, "2026-09-30"), (29, "2026-09-29")]),
        page(&[(290, "2026-09-29"), (28, "2026-09-28")]),
        page(&[(280, "2026-09-28"), (27, "2026-09-27")]),
        page(&[(24, "2026-09-24"), (231, "2026-09-23")]),
        page(&[(232, "2026-09-23"), (22, "2026-09-22")]),
        page(&[(21, "2026-09-21")]),
    ]);
    let mut sink = Batches::default();
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            BTreeMap::from([(0, json!("2026-09-25"))]),
        )
        .unwrap();

    assert_eq!(sink.ids, [27, 24, 231, 232]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-27"));
    assert_eq!(http.requests, 5);
    let offsets: Vec<_> = (0..http.requests)
        .map(|index| http.param(index, "offset"))
        .collect();
    assert_eq!(
        offsets,
        ["0", "2", "4", "6", "8"].map(|value| Some(value.into()))
    );
    assert_eq!(
        (
            outcome.report.memory.streamed_pages,
            outcome.report.memory.buffered_pages
        ),
        (5, 0)
    );
}

#[test]
fn every_incremental_decoder_delivers_exact_records_in_bounded_batches() {
    let csv: Parts = Box::new(|part| {
        let first = part * 100;
        (first < 1_000).then(|| {
            let mut text = String::new();
            if part == 0 {
                text.push_str("id,name\n");
            }
            for id in first..(first + 100).min(1_000) {
                text.push_str(&format!("{id},\"item, {id}\"\n"));
            }
            text.into_bytes()
        })
    });
    let items: Parts = Box::new(|part| match part {
        0 => Some(b"{\"unused\":{\"a\":1},\"items\":[".to_vec()),
        1..=10 => Some(
            ((part - 1) * 100..part * 100)
                .map(|id| format!("{}{{\"id\":{id}}}", if id == 0 { "" } else { "," }))
                .collect::<String>()
                .into_bytes(),
        ),
        11 => Some(b"]}".to_vec()),
        _ => None,
    });
    let gzipped: Parts = {
        use flate2::{Compression, write::GzEncoder};
        use std::io::Write;
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut source = jsonl(1_000);
        let mut part = 0;
        while let Some(bytes) = source(part) {
            encoder.write_all(&bytes).unwrap();
            part += 1;
        }
        let bytes = encoder.finish().unwrap();
        Box::new(move |part| (part == 0).then(|| bytes.clone()))
    };
    for (name, decoder, path, body) in [
        (
            "jsonl",
            json!({"type":"JsonlDecoder"}),
            json!([]),
            jsonl(1_000),
        ),
        ("csv", json!({"type":"CsvDecoder"}), json!([]), csv),
        (
            "json items",
            json!({"type":"JsonItemsDecoder","items_path":"items"}),
            json!([]),
            items,
        ),
        (
            "gzip jsonl",
            json!({"type":"GzipDecoder","decoder":{"type":"JsonlDecoder"}}),
            json!([]),
            gzipped,
        ),
    ] {
        let plan = plan_with(decoder, path, |_| {});
        let mut http = Lazy::new(vec![body]);
        let mut sink = Batches::default();
        let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
        assert_eq!(sink.ids, (0..1_000).collect::<Vec<_>>(), "{name}");
        assert!(sink.widest <= 50, "{name}: batch of {}", sink.widest);
        assert!(sink.batches >= 20, "{name}: {} batches", sink.batches);
        assert_eq!(outcome.report.records, 1_000, "{name}");
        assert_eq!(outcome.report.pages, 1, "{name}");
        let memory = outcome.report.memory;
        assert_eq!(
            (memory.streamed_pages, memory.buffered_pages),
            (1, 0),
            "{name}"
        );
        assert!(
            memory.peak_bytes > 0 && memory.peak_bytes <= 2 * 1024 * 1024,
            "{name}: {memory:?}"
        );
        assert_eq!(memory.waits + memory.rejections, 0, "{name}");
    }
}

#[test]
fn the_sink_receives_records_before_the_body_has_been_read() {
    let plan = jsonl_plan();
    let mut http = Lazy::new(vec![jsonl(2_000)]);
    let total: usize = {
        let mut generator = jsonl(2_000);
        (0..)
            .map_while(&mut generator)
            .map(|bytes| bytes.len())
            .sum()
    };
    let mut sink = Batches::default();
    run_lazy(&plan, &mut http, &mut sink).unwrap();
    let at_first = sink.served_at_first.unwrap();
    assert!(
        at_first < total / 4,
        "first batch after {at_first} of {total} bytes"
    );
}

#[test]
fn retained_memory_does_not_grow_with_the_input() {
    let peaks = [1_000usize, 4_000].map(|records| {
        let plan = jsonl_plan();
        let mut http = Lazy::new(vec![jsonl(records)]);
        let mut sink = Batches::default();
        let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
        assert_eq!(sink.ids.len(), records);
        assert_eq!(sink.ids, (0..records as u64).collect::<Vec<_>>());
        outcome.report.memory.peak_bytes
    });
    assert!(
        peaks[1] as f64 <= peaks[0] as f64 * 1.25,
        "peak grew with the input: {peaks:?}"
    );
}

#[test]
fn the_streamed_records_equal_the_buffered_ones() {
    let streamed = {
        let mut http = Lazy::new(vec![jsonl(300)]);
        let mut sink = Batches::default();
        let plan = jsonl_plan();
        run_lazy(&plan, &mut http, &mut sink).unwrap();
        sink.ids
    };
    let buffered = {
        let mut http = Lazy::new(vec![jsonl(300)]);
        http.streams = false;
        let mut sink = Batches::default();
        let plan = jsonl_plan();
        let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
        // A port that buffers is read through the budgeted whole-document decoder.
        assert_eq!(outcome.report.memory.buffered_pages, 1);
        sink.ids
    };
    assert_eq!(streamed, buffered);
}

#[test]
fn numbers_stay_exact_and_duplicate_keys_still_fail_when_streamed() {
    struct Rows(Vec<Value>);
    impl RecordSink for Rows {
        fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
            self.0.extend(records.iter().cloned());
            Ok(())
        }
    }
    let mut http = Lazy::new(vec![Box::new(|part| {
        (part == 0).then(|| b"{\"id\":1,\"price\":1.50,\"big\":12345678901234567890123}\n".to_vec())
    })]);
    let mut rows = Rows(Vec::new());
    jsonl_plan()
        .execute(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(rows.0[0]["price"].to_string(), "1.50");
    assert_eq!(rows.0[0]["big"].to_string(), "12345678901234567890123");
    let mut http = Lazy::new(vec![Box::new(|part| {
        (part == 0).then(|| b"{\"id\":1,\"id\":2}\n".to_vec())
    })]);
    let mut sink = Batches::default();
    assert_eq!(
        run_lazy(&jsonl_plan(), &mut http, &mut sink).err(),
        Some(ExecutionError::Response)
    );
}

#[test]
fn a_page_whose_templates_read_the_response_falls_back_to_the_budgeted_buffer() {
    // The paginator reads `response['pages'][0]`, an index: the document must exist whole.
    let plan = plan_with(
        json!({"type":"JsonDecoder"}),
        json!(["items"]),
        response_cursor_paginator,
    );
    let mut http = Lazy::new(vec![
        Box::new(|part| {
            (part == 0)
                .then(|| br#"{"items":[{"id":1},{"id":2}],"pages":[{"next":"t2"}]}"#.to_vec())
        }),
        Box::new(|part| (part == 0usize).then(|| br#"{"items":[{"id":3}],"pages":[{}]}"#.to_vec())),
    ]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, [1, 2, 3]);
    let memory = outcome.report.memory;
    assert_eq!((memory.streamed_pages, memory.buffered_pages), (0, 2));
    assert!(memory.peak_bytes > 0);
}

/// A paginator that reads the response document through an index, which no fixed path can
/// follow: the page is decoded whole.
fn response_cursor_paginator(source: &mut Value) {
    source["streams"][0]["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response['pages'][0].get('next', '') }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}
    });
}

#[test]
fn a_buffered_document_over_the_budget_fails_before_its_tree_exists() {
    let mut plan = plan_with(
        json!({"type":"JsonDecoder"}),
        json!(["items"]),
        response_cursor_paginator,
    );
    let budget = MemoryBudget::new(4 * 1024 * 1024);
    plan.share_memory_budget(Arc::clone(&budget));
    // The budget is the plan's whole envelope: the retained estimate must refuse a document
    // whose tree would outgrow it, while the tree is being built.
    plan.set_resources(ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_bytes: 64 * 1024,
        record_bytes: 64 * 1024,
        batch_records: 50,
        parent_cache_bytes: 4 * 1024 * 1024,
    })
    .unwrap();
    // ~1 MiB of text; its tree is several times larger than the 4 MiB budget.
    let body = format!(
        "{{\"items\":[{{\"id\":1}}],\"pages\":[{{}}],\"unused\":[{}]}}",
        vec!["{\"x\":0}"; 120_000].join(",")
    );
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| body.clone().into_bytes())
    })]);
    let mut sink = Batches::default();
    assert_eq!(
        run_lazy(&plan, &mut http, &mut sink).err(),
        Some(ExecutionError::Budget)
    );
    assert!(sink.ids.is_empty());
    assert_eq!(budget.used(), 0, "a refused document holds nothing");
    let metrics = budget.metrics();
    assert_eq!(metrics.rejections, 1, "{metrics:?}");
    assert!(
        metrics.peak_bytes <= 5 * 1024 * 1024,
        "the document was refused while it was being built, not after: {metrics:?}"
    );
}

#[test]
fn oversized_buffered_response_is_rejected_without_increasing_the_shared_estimate() {
    let mut plan = plan_with(
        json!({"type":"JsonDecoder"}),
        json!(["items"]),
        response_cursor_paginator,
    );
    let budget = MemoryBudget::new(4 * 1024 * 1024);
    plan.share_memory_budget(Arc::clone(&budget));
    plan.set_resources(ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_bytes: 64 * 1024,
        record_bytes: 64 * 1024,
        batch_records: 50,
        parent_cache_bytes: 4 * 1024 * 1024,
    })
    .unwrap();
    // This buffered test port builds its response before the executor can charge it. The test
    // proves accounting refusal and cleanup, not a bound on the port's earlier allocation.
    let body = format!(
        "{{\"items\":[{{\"id\":1}}],\"pages\":[{{}}],\"unused\":\"{}\"}}",
        "x".repeat(6 * 1024 * 1024)
    );
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| body.clone().into_bytes())
    })]);
    let mut sink = Batches::default();
    assert_eq!(
        run_lazy(&plan, &mut http, &mut sink).err(),
        Some(ExecutionError::Budget)
    );
    assert!(sink.ids.is_empty());
    assert_eq!(budget.used(), 0);
    let metrics = budget.metrics();
    assert!(metrics.rejections > 0);
    assert!(metrics.peak_bytes <= budget.limit() + budget.forced_allowance());
}

#[test]
fn an_expander_hands_children_on_one_at_a_time() {
    let plan = plan_with(json!({"type":"JsonlDecoder"}), json!([]), |source| {
        source["streams"][0]["retriever"]["record_selector"]["extractor"]["record_expander"] = json!({
            "type":"RecordExpander","expand_records_from_field":["children"],
            "remain_original_record":true,"merge_parent":false
        });
    });
    let parent = format!(
        "{{\"id\":0,\"blob\":\"{}\",\"children\":[{}]}}\n",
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
}

#[test]
fn a_streamed_page_is_counted_in_items_before_the_expander() {
    let plan = plan_with(json!({"type":"JsonlDecoder"}), json!([]), |source| {
        let retriever = &mut source["streams"][0]["retriever"];
        retriever["record_selector"]["extractor"]["record_expander"] = json!({
            "type":"RecordExpander","expand_records_from_field":["children"],
            "remain_original_record":false,"merge_parent":false
        });
        retriever["paginator"] = json!({
            "type":"DefaultPaginator",
            "pagination_strategy":{"type":"PageIncrement","page_size":2,"start_from_page":1,
                "inject_on_first_request":true},
            "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
        });
    });
    let page = |text: &'static str| -> Parts {
        Box::new(move |part| (part == 0).then(|| text.as_bytes().to_vec()))
    };
    // The first page holds two items and yields one record: it is still a full page.
    let mut http = Lazy::new(vec![
        page("{\"id\":1,\"children\":[]}\n{\"id\":2,\"children\":[{\"id\":10}]}\n"),
        page("{\"id\":3,\"children\":[{\"id\":11},{\"id\":12}]}\n"),
    ]);
    let mut sink = Batches::default();
    run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(http.requests, 2);
    assert_eq!(sink.ids, vec![10, 11, 12]);
}

#[test]
fn a_record_too_large_to_divide_fails_explicitly_and_is_never_delivered() {
    let mut plan = jsonl_plan();
    plan.set_resources(ResourceLimits {
        record_bytes: 2048,
        ..ResourceLimits::default()
    })
    .unwrap();
    let mut http = Lazy::new(vec![Box::new(|part| match part {
        0 => Some(b"{\"id\":1}\n{\"id\":2}\n".to_vec()),
        1 => Some(format!("{{\"id\":3,\"blob\":\"{}\"}}\n", "x".repeat(8192)).into_bytes()),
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

/// A run stopped by a budget says which limit it was, and the settings it was run with, to the sink
/// (a process turns that into an event): the outcome code of a failed run is the same for every
/// failure, so a refusal that names nothing leaves an operator guessing between a quota, a page and
/// a budget.
#[test]
fn a_record_over_its_size_limit_is_reported_to_the_sink_with_its_settings() {
    let mut plan = jsonl_plan();
    plan.set_resources(ResourceLimits {
        record_bytes: 2048,
        ..ResourceLimits::default()
    })
    .unwrap();
    let mut http = Lazy::new(vec![Box::new(|part| match part {
        0 => Some(b"{\"id\":1}\n".to_vec()),
        1 => Some(format!("{{\"id\":2,\"blob\":\"{}\"}}\n", "x".repeat(8192)).into_bytes()),
        _ => None,
    })]);
    let mut sink = Batches::default();
    assert_eq!(
        run_lazy(&plan, &mut http, &mut sink).err(),
        Some(ExecutionError::Budget)
    );
    let [(stream, refusal)] = sink.refusals.as_slice() else {
        panic!("exactly one refusal is reported: {:?}", sink.refusals);
    };
    assert_eq!(*stream, 0);
    // This path loses the particular size limit before the refusal is reported.
    assert_eq!(refusal.limit, crate::execution::BudgetLimit::Unknown);
    assert_eq!(refusal.record_bytes, 2048);
    assert_eq!(
        refusal.memory_limit_bytes,
        ResourceLimits::default().memory_bytes
    );
    assert_eq!(refusal.requests, 1);
}

/// The budget's own refusal (a document or page too large for what the run may hold) is memory.
#[test]
fn a_buffered_page_over_the_run_budget_is_reported_as_memory() {
    let mut plan = jsonl_plan();
    plan.set_resources(ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_bytes: 64 * 1024,
        record_bytes: 64 * 1024,
        parent_cache_bytes: 4 * 1024 * 1024,
        ..ResourceLimits::default()
    })
    .unwrap();
    let records: String = (0..400)
        .map(|id| format!("{{\"id\":{id},\"blob\":\"{}\"}}\n", "x".repeat(8 * 1024)))
        .collect();
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| records.clone().into_bytes())
    })]);
    http.streams = false;
    let mut sink = Batches::default();
    let result = run_lazy(&plan, &mut http, &mut sink);
    assert_eq!(result.err(), Some(ExecutionError::Budget));
    let [(_, refusal)] = sink.refusals.as_slice() else {
        panic!("exactly one refusal is reported: {:?}", sink.refusals);
    };
    assert_eq!(refusal.limit, crate::execution::BudgetLimit::Memory);
    assert_eq!(refusal.memory_limit_bytes, 4 * 1024 * 1024);
}

fn incremental_checkpoint_plan() -> ExecutionPlan {
    incremental_checkpoint_plan_of(Some(json!({"type":"JsonlDecoder"})), json!([]))
}

/// The windowed incremental stream; `decoder` is the manifest's own, or none for the default.
fn incremental_checkpoint_plan_of(decoder: Option<Value>, path: Value) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    let retriever = &mut source["streams"][0]["retriever"];
    if let Some(decoder) = decoder {
        retriever["decoder"] = decoder;
    }
    retriever["record_selector"]["extractor"]["field_path"] = path;
    source["streams"][0]["schema_loader"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01","end_datetime":"2026-09-02",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    plan.set_resources(ResourceLimits {
        batch_records: 10,
        ..ResourceLimits::default()
    })
    .unwrap();
    // The page is decoded as it arrives, as the tests that use this plan expect.
    plan.set_body_prefetch_bytes(0);
    plan
}

fn dated(records: usize) -> Parts {
    Box::new(move |part| {
        (part == 0).then(|| {
            (0..records)
                .map(|id| format!("{{\"id\":{id},\"date\":\"2026-09-01\"}}\n"))
                .collect::<String>()
                .into_bytes()
        })
    })
}

#[test]
fn a_body_that_breaks_late_is_read_again_when_it_fits_the_read_ahead() {
    let mut plan = incremental_checkpoint_plan();
    plan.set_body_prefetch_bytes(crate::execution::DEFAULT_BODY_PREFETCH_BYTES);
    // The same break as a truncated page, but the whole body is read before any record is
    // delivered, so the break is a request that got no answer and the page is asked for again.
    let mut http = Lazy::with_failures(vec![
        (dated(100), Some(1_500)),
        (dated(100), None),
        (dated(100), None),
        (dated(100), None),
    ]);
    let mut sink = Batches::default();
    run_lazy(&plan, &mut http, &mut sink).expect("the page is read again");
    assert!(
        !sink.ids.is_empty() && sink.ids.len() % 100 == 0,
        "no record of the broken body was delivered: {} records",
        sink.ids.len()
    );
    assert!(sink.checkpoints >= 1, "the window cuts its checkpoint");
}

#[test]
fn a_body_past_the_read_ahead_is_still_decoded_as_it_arrives() {
    let mut plan = jsonl_plan();
    plan.set_body_prefetch_bytes(1024);
    let mut http = Lazy::new(vec![jsonl(2_000)]);
    let total: usize = {
        let mut generator = jsonl(2_000);
        (0..)
            .map_while(&mut generator)
            .map(|bytes| bytes.len())
            .sum()
    };
    let mut sink = Batches::default();
    run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (0..2_000u64).collect::<Vec<_>>());
    let at_first = sink.served_at_first.unwrap();
    assert!(
        at_first < total / 4,
        "first batch after {at_first} of {total} bytes"
    );
}

#[test]
fn a_truncated_page_publishes_no_checkpoint_and_no_cursor() {
    let plan = incremental_checkpoint_plan();
    // The body breaks after the first batches were delivered.
    let mut http = Lazy::with_failures(vec![(dated(100), Some(1_500))]);
    let mut sink = Batches::default();
    let result = run_lazy(&plan, &mut http, &mut sink);
    assert!(result.is_err(), "a broken body fails the run");
    assert!(
        !sink.ids.is_empty() && sink.ids.len() < 100,
        "some batches were delivered"
    );
    assert_eq!(sink.checkpoints, 0, "an incomplete page cuts no checkpoint");
    // The same plan over a whole body does checkpoint its window.
    let mut http = Lazy::new(vec![dated(100), dated(100), dated(100)]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert!(sink.ids.len() >= 100 && sink.ids.len() % 100 == 0);
    assert!(
        sink.checkpoints >= 1,
        "a complete window cuts its checkpoint"
    );
    assert!(outcome.next_cursor_states.contains_key(&0));
}

#[test]
fn invalid_trailing_json_fails_the_page_and_moves_no_cursor() {
    let plan = plan_with(
        json!({"type":"JsonItemsDecoder","items_path":"items"}),
        json!([]),
        |_| {},
    );
    let mut http = Lazy::new(vec![Box::new(|part| {
        (part == 0).then(|| br#"{"items":[{"id":1},{"id":2}]} trailing"#.to_vec())
    })]);
    let mut sink = Batches::default();
    assert_eq!(
        run_lazy(&plan, &mut http, &mut sink).err(),
        Some(ExecutionError::Response)
    );
}

#[test]
fn replay_delivers_only_the_suffix_after_multiple_body_failures() {
    let plan = jsonl_plan();
    let mut http = Lazy::with_failures(vec![
        (jsonl(200), Some(2_800)),
        (jsonl(200), Some(7_900)),
        (jsonl(200), None),
    ]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (0..200).collect::<Vec<_>>());
    assert_eq!(outcome.report.retries, 2);
    assert_eq!(outcome.report.pages, 1);
    assert_eq!(outcome.report.memory.skipped_read_ahead, 0);
}

#[test]
fn replay_refuses_a_changed_or_short_delivered_prefix() {
    for replacement in [
        Box::new(|part| (part == 0usize).then(|| b"{\"id\":999}\n".repeat(100))) as Parts,
        jsonl(10),
    ] {
        let plan = jsonl_plan();
        let mut http = Lazy::with_failures(vec![(jsonl(200), Some(2_800)), (replacement, None)]);
        let mut sink = Batches::default();
        assert_eq!(
            run_lazy(&plan, &mut http, &mut sink).err(),
            Some(ExecutionError::Response)
        );
        assert_eq!(sink.ids, (0..50).collect::<Vec<_>>());
    }
}

#[test]
fn enabled_read_ahead_that_cannot_get_memory_is_counted() {
    let mut plan = jsonl_plan();
    plan.set_resources(ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_bytes: 64 * 1024,
        record_bytes: 64 * 1024,
        batch_records: 50,
        parent_cache_bytes: 4 * 1024 * 1024,
    })
    .unwrap();
    plan.set_body_prefetch_bytes(4 * 1024 * 1024);
    let mut http = Lazy::new(vec![jsonl(100)]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(outcome.report.memory.skipped_read_ahead, 1);
    assert_eq!(sink.ids.len(), 100);
}

#[test]
fn a_body_that_breaks_before_any_record_is_retried_like_any_transport_failure() {
    let plan = jsonl_plan();
    let mut http = Lazy::with_failures(vec![(jsonl(100), Some(0)), (jsonl(100), None)]);
    let mut sink = Batches::default();
    let outcome = run_lazy(&plan, &mut http, &mut sink).unwrap();
    assert_eq!(sink.ids, (0..100).collect::<Vec<_>>(), "no record twice");
    assert_eq!(http.requests, 2);
    assert_eq!(outcome.report.requests, 2);
}

#[test]
fn cancellation_stops_a_streamed_page_between_batches() {
    let plan = jsonl_plan();
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut http = Lazy::new(vec![jsonl(10_000)]);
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
}

#[test]
fn a_failing_sink_stops_the_page_and_the_budget_is_returned() {
    struct Refuses(usize);
    impl RecordSink for Refuses {
        fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
            self.0 += records.len();
            Err(ExecutionError::Sink)
        }
    }
    let mut plan = jsonl_plan();
    let budget = MemoryBudget::new(64 * 1024 * 1024);
    plan.share_memory_budget(Arc::clone(&budget));
    let mut http = Lazy::new(vec![jsonl(1_000)]);
    let mut sink = Refuses(0);
    let result = plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    );
    assert_eq!(result.err(), Some(ExecutionError::Sink));
    assert_eq!(sink.0, 50, "nothing after the refused batch was read on");
    assert_eq!(budget.used(), 0, "every permit was returned");
    assert!(budget.metrics().peak_bytes > 0);
}

#[test]
fn the_budget_keeps_two_budgeted_decodes_from_holding_more_than_it_has() {
    // Direct use of the budget the runner shares: a refused charge leaves nothing behind.
    let budget = MemoryBudget::new(8 * 1024 * 1024);
    let first = budget.reserve_or_fail(6 * 1024 * 1024).unwrap();
    assert!(budget.reserve_or_fail(3 * 1024 * 1024).is_err());
    drop(first);
    assert_eq!(budget.used(), 0);
}

/// A sink that declares a destination buffer of `buffer_bytes`, as a format writer does, and
/// keeps the admission refusal it was told.
struct Writer {
    batches: Batches,
    buffer_bytes: usize,
    admission: Option<crate::execution::AdmissionRefusal>,
}

impl RecordSink for Writer {
    fn destination_buffer_metrics(&self) -> crate::execution::DestinationBufferMetrics {
        crate::execution::DestinationBufferMetrics {
            limit_bytes: self.buffer_bytes,
            ..Default::default()
        }
    }

    fn admission_refused(&mut self, refusal: &crate::execution::AdmissionRefusal) {
        self.admission = Some(*refusal);
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<()> {
        self.batches.page(stream_index, records)
    }
}

fn run_writer(
    limits: ResourceLimits,
    buffer_bytes: usize,
) -> (Result<ExecutionOutcome>, Writer, ExecutionPlan) {
    let mut plan = jsonl_plan();
    plan.set_resources(limits).unwrap();
    let mut http = Lazy::new(vec![jsonl(2_000)]);
    let mut sink = Writer {
        batches: Batches::default(),
        buffer_bytes,
        admission: None,
    };
    let result = plan.execute_from_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        BTreeMap::new(),
    );
    (result, sink, plan)
}

/// The profile of a 256 MiB instance, from `InstanceLimits`, as the CLI derives it.
fn limits_at_256_mib() -> ResourceLimits {
    ResourceLimits::for_instance(crate::execution::InstanceLimits {
        memory_bytes: 256 * 1024 * 1024,
        cpus: 1,
    })
}

#[test]
fn a_writer_buffer_of_half_the_256_mib_budget_is_admitted_and_the_run_completes() {
    let limits = limits_at_256_mib();
    assert_eq!(limits.memory_bytes, 72 * 1024 * 1024);
    // Half the 72 MiB budget, as `runnel_formats::buffer_limit_for_run_budget` gives: 36 MiB, and
    // with the 18 MiB kept free for the reader it needs 54 MiB of the 72.
    let (result, sink, _) = run_writer(limits, 36 * 1024 * 1024);
    let outcome = result.unwrap();
    assert_eq!(outcome.report.records, 2_000);
    assert_eq!(sink.batches.ids.len(), 2_000);
    assert!(sink.admission.is_none());
    let memory = outcome.report.memory;
    assert_eq!(memory.limit_bytes, 72 * 1024 * 1024);
    assert!(
        memory.peak_bytes >= 36 * 1024 * 1024 && memory.peak_bytes <= memory.limit_bytes,
        "{memory:?}"
    );
}

#[test]
fn the_old_64_mib_writer_buffer_is_refused_at_256_mib_and_the_refusal_names_the_settings() {
    // 64 MiB of buffer plus 2 x (1 MiB batch + 8 MiB record) kept free is 82 MiB: 10 MiB more than
    // the 72 MiB budget of a 256 MiB instance, so the run stops before its first request.
    let (result, sink, _) = run_writer(limits_at_256_mib(), 64 * 1024 * 1024);
    assert_eq!(result.err(), Some(ExecutionError::Budget));
    assert!(sink.batches.ids.is_empty());
    let refusal = sink
        .admission
        .expect("the sink is told which reservation it was");
    assert_eq!(refusal.memory_limit_bytes, 72 * 1024 * 1024);
    assert_eq!(refusal.destination_buffer_bytes, 64 * 1024 * 1024);
    assert_eq!(refusal.head_reserve_bytes, 18 * 1024 * 1024);
    assert_eq!(refusal.required_memory_bytes(), 82 * 1024 * 1024);
    let remedy = refusal.remedy();
    for named in [
        "--memory-limit-bytes",
        "resources.record_bytes",
        "resources.batch_bytes",
        "85983232",
    ] {
        assert!(remedy.contains(named), "{named} in {remedy}");
    }
}

#[test]
fn an_oversized_record_limit_at_256_mib_is_refused_naming_the_setting_to_lower() {
    // One eighth of 72 MiB is 9 MiB: a 16 MiB record plus the 1 MiB batch does not fit.
    let limits = ResourceLimits {
        record_bytes: 16 * 1024 * 1024,
        ..limits_at_256_mib()
    };
    assert_eq!(limits.validate(), Err(ExecutionError::Configuration));
    let message = limits.invalid().unwrap().message();
    assert!(
        message.contains("resources.record_bytes 16777216"),
        "{message}"
    );
    assert!(
        message.contains("lower resources.record_bytes to at most 8388608"),
        "{message}"
    );
    assert!(
        message.contains("raise --memory-limit-bytes to at least 142606336"),
        "{message}"
    );
    // The default record limit is the largest one the 256 MiB budget takes.
    ResourceLimits {
        record_bytes: 8 * 1024 * 1024,
        ..limits_at_256_mib()
    }
    .validate()
    .unwrap();
    assert_eq!(
        ResourceLimits {
            record_bytes: 8 * 1024 * 1024 + 1,
            ..limits_at_256_mib()
        }
        .validate(),
        Err(ExecutionError::Configuration)
    );
}

#[path = "streamed_pages/ordinary_json.rs"]
mod ordinary_json;
#[path = "streamed_pages/parallel.rs"]
mod parallel;
#[path = "streamed_pages/partition_memory.rs"]
mod partition_memory;

#[test]
fn r6_6_ignored_later_streamed_page_fails_the_read() {
    let plan = plan_with(json!({"type": "JsonlDecoder"}), json!([]), |source| {
        let retriever = &mut source["streams"][0]["retriever"];
        retriever["paginator"] = paginator("PageIncrement");
        retriever["requester"]["error_handler"] = json!({
            "type": "DefaultErrorHandler",
            "response_filters": [
                {"type": "HttpResponseFilter", "http_codes": [404], "action": "IGNORE"}
            ]
        });
    });

    // Confirm a complete multi-page read takes the streaming path.
    let mut complete_http = Lazy::new(vec![jsonl(2), jsonl(1)]).with_statuses(&[200, 200]);
    let mut complete_sink = Batches::default();
    let complete = run_lazy(&plan, &mut complete_http, &mut complete_sink).unwrap();
    assert_eq!(complete.report.records, 3);
    assert_eq!(complete.report.memory.streamed_pages, 2);

    // A later streamed page matching IGNORE must fail with IncompletePagination.
    let empty: Parts = Box::new(|_| None);
    let mut http = Lazy::new(vec![jsonl(2), empty]).with_statuses(&[200, 404]);
    let mut sink = Batches::default();
    let result = run_lazy(&plan, &mut http, &mut sink);
    assert_eq!(result.err(), Some(ExecutionError::IncompletePagination));
    assert_eq!(http.requests, 2);

    // First-page IGNORE on the same streamed plan still treats the stream as empty.
    let empty_first: Parts = Box::new(|_| None);
    let mut first_http = Lazy::new(vec![empty_first]).with_statuses(&[404]);
    let mut first_sink = Batches::default();
    let first = run_lazy(&plan, &mut first_http, &mut first_sink).unwrap();
    assert_eq!(first.report.records, 0);
}
