//! A folder that holds files of output contract version 1 and version 2 reads as one version 2
//! table through the SQL on `docs/reference/output-contract.md`. The test runs that very text: it
//! cuts the block out of the page, so a page that drifts from what DuckDB accepts fails here.
use duckdb::Connection;
use runnel_core::{
    execution::{ExecutionError, ObjectPort, RecordSink},
    mapping::Mapper,
    output_contract::conformance,
};
use runnel_formats::{BatchLimits, ParquetRecordSink};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Default)]
struct MemoryStore(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for MemoryStore {
    fn put(&mut self, _: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push(data);
        Ok(objects.len() as u64)
    }
}

/// The SQL block under the heading "Reading old and new files together".
fn documented_sql() -> String {
    let page = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/reference/output-contract.md"),
    )
    .unwrap();
    let section = page
        .split("### Reading old and new files together")
        .nth(1)
        .expect("the page has the section");
    let block = section
        .split("```sql\n")
        .nth(1)
        .expect("the section has a SQL block");
    block.split("\n```").next().unwrap().to_owned()
}

/// A version 2 file written by the Parquet sink every object destination uses.
fn new_file() -> Vec<u8> {
    let context = conformance::context();
    let mapper = Mapper::compile_with_metadata(&conformance::schema(), "parquet").unwrap();
    let rows: Vec<_> = conformance::records()
        .iter()
        .enumerate()
        .map(|(index, record)| {
            mapper
                .map_record_with_context(0, index, record, &context, &[])
                .unwrap()
        })
        .collect();
    let store = MemoryStore::default();
    let inspect = store.clone();
    let mut sink = ParquetRecordSink::new(
        store,
        "base".to_owned(),
        context.connection_id.clone(),
        context.run_id.clone(),
        context.attempt_id.clone(),
        mapper.format_schema(),
        BatchLimits {
            records: 100,
            bytes: 1024 * 1024,
            upload_timeout: Duration::from_secs(5),
        },
    )
    .unwrap();
    sink.page(0, &rows).unwrap();
    sink.finish().unwrap();
    let objects = inspect.0.lock().unwrap();
    objects[0].clone()
}

#[test]
fn files_of_both_versions_read_as_one_version_two_table() {
    let dir = std::env::temp_dir().join(format!("runnel-old-new-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("new.parquet"), new_file()).unwrap();
    let connection = Connection::open_in_memory().unwrap();
    // A file of version 1: its payload and meta under the old names, no loaded_at.
    connection
        .execute_batch(&format!(
            "COPY (SELECT 100 AS id, 'old' AS name, \
               '{{\"id\":100,\"name\":\"old\"}}' AS payload_json, \
               '{{\"changes\":[{{\"field\":\"amount\",\"change\":\"NULLED\",\"reason\":\"DESTINATION_SERIALIZATION_ERROR\"}}],\"origin\":\"run\",\"run_id\":\"old-run\"}}' AS _runnel_meta, \
               'old-raw-id' AS _runnel_raw_id, \
               TIMESTAMPTZ '2026-01-01 00:00:00+00' AS _runnel_extracted_at, \
               1::BIGINT AS _runnel_generation_id) \
             TO '{}/old.parquet' (FORMAT parquet)",
            dir.display()
        ))
        .unwrap();
    let sql = documented_sql().replace("FOLDER", &dir.display().to_string());
    let mut statement = connection
        .prepare(&format!(
            "SELECT id, _runnel_data_json::VARCHAR, _runnel_metadata_json::VARCHAR, _runnel_loaded_at IS NULL FROM ({sql}) ORDER BY id"
        ))
        .unwrap();
    let rows: Vec<(i64, String, String, bool)> = statement
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(rows.len(), 4);
    let old = rows.iter().find(|row| row.0 == 100).unwrap();
    assert_eq!(old.1.replace(' ', ""), "{\"id\":100,\"name\":\"old\"}");
    let meta: serde_json::Value = serde_json::from_str(&old.2).unwrap();
    conformance::check_meta_shape(&meta).unwrap();
    assert_eq!(meta["run_id"], "old-run");
    assert_eq!(
        meta["field_changes"],
        serde_json::json!([{"change_type":"nulled","field_name":"amount","reason_type":"type_mismatch"}])
    );
    assert!(old.3, "a version 1 file has no loaded_at");
    for new in rows.iter().filter(|row| row.0 != 100) {
        let meta: serde_json::Value = serde_json::from_str(&new.2).unwrap();
        conformance::check_meta_shape(&meta).unwrap();
        assert_eq!(meta["run_id"], "conformance-run");
        assert!(!new.3, "a version 2 file carries loaded_at");
        assert!(new.1.contains("\"id\""));
    }
    let _ = std::fs::remove_dir_all(&dir);
}
