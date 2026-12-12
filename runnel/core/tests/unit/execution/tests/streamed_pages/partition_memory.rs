//! The original row and transformed row travel together through both page readers.
use super::*;
use std::cell::RefCell;

#[derive(Clone)]
struct Capture {
    run: String,
    rows: Rc<RefCell<Vec<Value>>>,
}
impl RecordSink for Capture {
    fn page(&mut self, _: usize, rows: &[Value]) -> Result<()> {
        self.rows.borrow_mut().extend_from_slice(rows);
        Ok(())
    }
}
impl CompletingRecordSink for Capture {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        Ok(vec![crate::commit::ObjectRef {
            path: format!("staging/test/{}/attempt/stream-00000/data.avro", self.run),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 64,
            records: self.rows.borrow().len() as u64,
        }])
    }
}

fn partition_plan(budget: &Arc<MemoryBudget>) -> ExecutionPlan {
    let (mut source, connection) = documents();
    source["streams"][0]["transformations"] = json!([{
        "type":"AddFields", "fields":[{"type":"AddedFieldDefinition", "path":["modified"], "value":"{{ record['replacement'] }}"}]
    }]);
    source["streams"][0]["retriever"]["record_selector"]["record_filter"] =
        json!({"type":"RecordFilter", "condition":"{{ record['keep'] == true }}"});
    let policy = crate::date_partitioning::DatePartitionPolicy::new(
        vec!["modified".into()],
        crate::date_partitioning::DateFieldKind::DateTime,
    )
    .unwrap();
    let schema = policy
        .output_schema(&json!({"type":"object", "properties":{
            "id":{"type":"integer"}, "modified":{"type":"string"}
        }}))
        .unwrap();
    let mapper = crate::mapping::Mapper::compile(&schema, "avro")
        .unwrap()
        .with_date_partitioning(&policy)
        .unwrap();
    let mut plan = compile_with_mapper(
        &source,
        &connection,
        Some(mapper),
        Some(DestinationConfig {
            date_partitioning: Some(policy),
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
        memory_bytes: 4 * 1024 * 1024,
        batch_records: 10,
        batch_bytes: 128 * 1024,
        record_bytes: 128 * 1024,
        parent_cache_bytes: 4 * 1024 * 1024,
    })
    .unwrap();
    plan.share_memory_budget(Arc::clone(budget));
    plan
}

fn run_partition(
    plan: &ExecutionPlan,
    store: &mut CommitStore,
    run: &str,
    streaming: bool,
    pad: usize,
) -> (
    std::result::Result<CommittedExecution, CommittedExecutionError>,
    Vec<Value>,
) {
    let body = serde_json::to_vec(&json!({"items":[
        {"id":1,"modified":"2026-09-26T23:00:00Z","replacement":"2026-10-01T00:00:00Z","keep":true,"pad":"x".repeat(pad)},
        {"id":2,"modified":"invalid","replacement":"2026-10-01T00:00:00Z","keep":false}
    ]})).unwrap();
    let mut http = Lazy::new(vec![Box::new(move |part| {
        (part == 0).then(|| body.clone())
    })]);
    http.streams = streaming;
    let rows = Rc::new(RefCell::new(Vec::new()));
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let result = plan.execute_and_commit_selected_streams(
        store,
        "test",
        run.into(),
        "attempt".into(),
        "worker",
        policy,
        &NeverCancelled,
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        Capture {
            run: run.into(),
            rows: rows.clone(),
        },
        &Limits::default(),
        &BTreeMap::new(),
    );
    let captured = rows.borrow().clone();
    (result, captured)
}

#[test]
fn partition_provenance_is_released_and_budget_failure_preserves_visible_state_in_both_readers() {
    for streaming in [false, true] {
        let budget = MemoryBudget::new(4 * 1024 * 1024);
        let plan = partition_plan(&budget);
        let mut store = CommitStore::default();
        // This row is close to the record limit and requires both source and output copies.
        let (result, rows) = run_partition(&plan, &mut store, "before", streaming, 110 * 1024);
        let outcome = result.unwrap();
        if streaming {
            assert!(outcome.outcome.report.memory.streamed_pages > 0);
        } else {
            assert!(outcome.outcome.report.memory.buffered_pages > 0);
        }
        assert_eq!(budget.used(), 0);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["modified"], "2026-10-01T00:00:00Z");
        assert_eq!(rows[0]["_runnel_partition_date"], "2026-09-26");
        let before = store.objects["connections/test/commit-pointer.json"]
            .bytes
            .clone();
        let (failed, _) = run_partition(&plan, &mut store, "too-large", streaming, 140 * 1024);
        assert!(failed.is_err());
        assert_eq!(budget.used(), 0);
        let after = crate::commit::decode_pointer(
            &store.objects["connections/test/commit-pointer.json"].bytes,
        )
        .unwrap();
        let before = crate::commit::decode_pointer(&before).unwrap();
        assert_eq!(after.streams, before.streams);
        assert_eq!(after.cursor_states, before.cursor_states);
    }
}
