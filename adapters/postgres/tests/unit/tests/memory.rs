use super::*;
use runnel_core::commit::SourceSyncMode::Incremental;
use runnel_core::execution::RecordSink;
use support::*;

#[test]
#[ignore = "measured nonretaining workload requires disposable local PostgreSQL 17"]
fn local_postgres_json_memory_workload() {
    struct Count {
        rows: usize,
        max_batch_rows: usize,
        max_batch_bytes: usize,
        expected_number: serde_json::Number,
    }
    impl RecordSink for Count {
        fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
            assert!(
                records
                    .iter()
                    .all(|record| record["doc"]["value"].as_number() == Some(&self.expected_number))
            );
            self.rows += records.len();
            self.max_batch_rows = self.max_batch_rows.max(records.len());
            let bytes = records
                .iter()
                .map(|value| serde_json::to_vec(value).unwrap().len())
                .sum();
            self.max_batch_bytes = self.max_batch_bytes.max(bytes);
            Ok(())
        }
    }
    let count: usize = std::env::var("RUNNEL_TEST_POSTGRES_ROWS")
        .unwrap_or_else(|_| "4000".into())
        .parse()
        .unwrap();
    assert!((1..=160_000).contains(&count));
    let mut db = database();
    db.batch_execute(&format!("DROP TABLE IF EXISTS runnel_json_memory; CREATE TABLE runnel_json_memory (id bigint PRIMARY KEY, doc jsonb); INSERT INTO runnel_json_memory SELECT i, jsonb_build_object('payload',repeat('x',1024),'value',18446744073709551616001::numeric) FROM generate_series(1,{count}) i")).unwrap();
    let limits = Limits {
        response_bytes: 64 * 1024,
        total_bytes: 256 * 1024 * 1024,
        records: 160_001,
        pages: 20_000,
        ..Limits::default()
    };
    let mut sink = Count {
        rows: 0,
        max_batch_rows: 0,
        max_batch_bytes: 0,
        expected_number: "18446744073709551616001".parse().unwrap(),
    };
    let outcome = execute_with(
        &plan("runnel_json_memory"),
        Incremental,
        BTreeMap::new(),
        &limits,
        &mut sink,
    )
    .unwrap();
    assert_eq!(sink.rows, count);
    assert_eq!(outcome.report.records, count);
    assert!(sink.max_batch_rows <= PAGE_ROWS);
    assert!(sink.max_batch_bytes <= limits.response_bytes);
    assert_eq!(outcome.next_cursor_states[&0], json!(count));
    println!(
        "A4_MEMORY rows={} pages={} max_batch_rows={} max_batch_bytes={} batch_limit={}",
        sink.rows,
        outcome.report.pages,
        sink.max_batch_rows,
        sink.max_batch_bytes,
        limits.response_bytes
    );
}
