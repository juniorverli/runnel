use super::*;
use serde_json::json;
use std::{sync::Mutex, time::Duration};

struct NoHttp;
impl execution::HttpPort for NoHttp {
    fn send(
        &mut self,
        _: &execution::HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<execution::HttpResponse> {
        panic!("direct batch regression must not issue HTTP")
    }
}

#[derive(Default)]
struct CaptureSink(Vec<Value>);
impl execution::RecordSink for CaptureSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.0.extend_from_slice(records);
        Ok(())
    }
}

#[test]
fn cursor_observation_error_releases_charged_original_sidecar() {
    let (mut source, mut connection) = crate::execution::tests::documents();
    connection["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["incremental_sync"] =
        json!({"type":"IncrementingCountCursor","cursor_field":"revision","start_value":0});
    source["streams"][0]["transformations"] =
        json!([{"type":"RemoveFields","field_pointers":[["modified"]]}]);
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] =
        json!({"type":"RecordFilter","condition":"{{ record['keep'] == true }}"});
    let plan = execution::compile::compile(&source, &connection).unwrap();
    let empty = Map::new();
    let null = Value::Null;
    let view = PageView {
        json: &null,
        headers: &null,
        last_record: &null,
        response_record_count: 1,
    };

    // Inject a malformed carried cursor directly: normal execution validates
    // committed state before reading, and skips invalid cursor values on rows.
    for (carried, should_fail) in [(json!("not-an-integer"), true), (json!(3), false)] {
        let budget = execution::MemoryBudget::new(64 * 1024);
        let usage = Arc::new(execution::concurrency::RunUsage::with_memory(Arc::clone(
            &budget,
        )));
        let context = Context {
            config: &empty,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: chrono::DateTime::UNIX_EPOCH,
        };
        let judge = Judge {
            stream: &plan.streams[0],
            client_window: None,
            repair: None,
            context: &context,
            view,
            provenance: Some((&budget, 4096)),
        };
        let mut batch = Batch::default();
        judge
            .judge(
                &mut SplitCursor::default(),
                &mut batch,
                json!({"id":1,"revision":7,"keep":true,"modified":"2026-10-31"}),
            )
            .unwrap();
        assert_eq!(batch.originals.values.len(), 1);
        assert!(batch.originals.values.capacity() > 0);
        assert!(
            budget.used() > 0,
            "the original is charged before cursor observation"
        );
        assert!(batch.originals.anchor.is_some());

        let mut http = NoHttp;
        let mut clock = execution::SystemClock::default();
        let mut sink = CaptureSink::default();
        let limits = execution::Limits::default();
        let mut pins = BTreeMap::new();
        let mut runner = Runner {
            plan: &plan,
            http: &mut http,
            clock: &mut clock,
            sink: &mut sink,
            limits: &limits,
            mode: Mode::Extract,
            start: Duration::ZERO,
            now: chrono::DateTime::UNIX_EPOCH,
            config: Map::new(),
            report: execution::ExecutionReport::default(),
            usage: Arc::clone(&usage),
            retry_delay: Arc::new(Mutex::new(Duration::ZERO)),
            cursor_states: BTreeMap::new(),
            cursor_candidates: BTreeMap::new(),
            discovered_schemas: BTreeMap::new(),
            mapped_record_ordinals: BTreeMap::new(),
            record_contexts: Default::default(),
            resolved_partition_keys: BTreeMap::new(),
            async_cleanup_requests: Vec::new(),
            sample_max_records: None,
            sample_records_taken: 0,
            sample_truncated: false,
            sample_compute_cursor: false,
            tokens: Default::default(),
            budget: Arc::new(Mutex::new(execution::budget::BudgetState::new(
                plan.budget.as_ref(),
                Duration::ZERO,
            ))),
            lease_supervisor: None,
            cancellation: None,
            secrets: None,
            pinned: &mut pins,
            cursor_boundary: None,
            defer_mapping: false,
            parallel_worker: false,
            window_workers: Vec::new(),
            parent_records: BTreeMap::new(),
            parent_consumers: BTreeMap::new(),
            incremental_parents: BTreeMap::new(),
            continuations: Default::default(),
            repair_dedup: None,
            repair_source_count: None,
        };
        let window = Window {
            stream: &plan.streams[0],
            index: 0,
            partition: &empty,
            state: &empty,
            parent: false,
            auxiliary: false,
            schema_sample: false,
            client_window: None,
            repair: None,
            projection: None,
        };
        let mut parents = super::super::parent_rows::ParentRows::new(usage, usize::MAX);
        let result = runner.deliver_batch(&window, batch, Some(&carried), &mut parents);
        if should_fail {
            assert!(matches!(result, Err(ExecutionError::Response)));
            assert!(runner.sink.0.is_empty());
            assert!(runner.cursor_candidates.is_empty());
        } else {
            let delivered = result.expect("valid carried cursor must proceed");
            assert_eq!(delivered.cursor_candidate, Some(json!(7)));
            assert_eq!(runner.sink.0.len(), 1);
        }
        assert_eq!(budget.used(), 0, "batch sidecar charge was returned");
    }
}

#[test]
fn sidecar_anchor_covers_both_small_vectors_and_batch_drop() {
    let budget = execution::MemoryBudget::new(128 * 1024);
    let value = json!({"id":1});
    let charge = execution::limits::retained_value_bytes(&value) + 8 * std::mem::size_of::<Value>();
    let mut sidecar = OriginalSidecar::default();
    sidecar.push(value, budget.try_acquire(charge).unwrap());
    let mut kept = Vec::new();
    kept.push(json!({"id":1}));
    let allocation = (sidecar.values.capacity() + kept.capacity()) * std::mem::size_of::<Value>();
    assert!(
        budget.used() >= allocation,
        "both minimum-capacity vectors stay charged"
    );
    drop(kept);
    drop(sidecar);
    assert_eq!(budget.used(), 0);
}

#[test]
fn sidecar_anchor_keeps_a_large_filtered_batch_charged_until_vector_drop() {
    let budget = execution::MemoryBudget::new(128 * 1024);
    let mut sidecar = OriginalSidecar::default();
    for _ in 0..1000 {
        sidecar.push(json!({"id":1}), budget.try_acquire(100).unwrap());
    }
    let anchor = sidecar.anchor.take();
    let mut iter = std::mem::take(&mut sidecar.values).into_iter();
    for _ in 0..999 {
        drop(iter.next());
        assert_eq!(
            budget.used(),
            100_000,
            "the backing vector remains allocated"
        );
    }
    drop(iter);
    assert_eq!(budget.used(), 100_000);
    drop(anchor);
    assert_eq!(budget.used(), 0);
}

#[test]
fn filter_before_transform_drops_row_without_reserving_original_snapshot() {
    let (mut source, connection) = crate::execution::tests::documents();
    source["streams"][0]["transformations"] =
        json!([{"type":"RemoveFields","field_pointers":[["modified"]]}]);
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] =
        json!({"type":"RecordFilter", "condition":"{{ record['keep'] == true }}"});
    source["streams"][0]["retriever"]["record_selector"]["transform_before_filtering"] =
        json!(false);
    let plan = execution::compile::compile(&source, &connection).unwrap();
    let empty = Map::new();
    let context = Context {
        config: &empty,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: chrono::DateTime::from_timestamp(0, 0).unwrap(),
    };
    let none = Value::Null;
    let budget = execution::MemoryBudget::new(1024);
    let judge = Judge {
        stream: &plan.streams[0],
        client_window: None,
        repair: None,
        context: &context,
        view: PageView {
            json: &none,
            headers: &none,
            last_record: &none,
            response_record_count: 1,
        },
        provenance: Some((&budget, 64)),
    };
    let mut batch = Batch::default();
    let mut split = SplitCursor::default();
    judge
        .judge(
            &mut split,
            &mut batch,
            json!({"keep":false,"pad":"x".repeat(256)}),
        )
        .unwrap();
    assert!(batch.records.is_empty());
    assert_eq!(budget.used(), 0);
    assert!(matches!(
        judge.judge(
            &mut split,
            &mut batch,
            json!({"keep":true,"pad":"x".repeat(256)})
        ),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(budget.used(), 0);

    // A later kept row can fail during construction while an earlier
    // sidecar remains live; dropping the batch must release its anchor.
    let budget = execution::MemoryBudget::new(16 * 1024);
    let judge = Judge {
        provenance: Some((&budget, 1024)),
        ..judge
    };
    judge
        .judge(&mut split, &mut batch, json!({"keep":true,"pad":"x"}))
        .unwrap();
    assert!(budget.used() > 0);
    assert!(matches!(
        judge.judge(
            &mut split,
            &mut batch,
            json!({"keep":true,"pad":"x".repeat(4096)})
        ),
        Err(ExecutionError::Budget)
    ));
    assert!(
        budget.used() > 0,
        "the prior row's batch anchor remains held"
    );
    drop(batch);
    assert_eq!(budget.used(), 0);
}
