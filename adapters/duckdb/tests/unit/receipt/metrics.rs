//! Regression coverage for durable execution evidence and legacy receipt bytes.
use super::*;
use runnel_core::{
    commit::ActiveRun,
    execution::{DestinationRecordSink, MemoryMetrics, RecordSink},
};
use std::time::Duration;

const LEGACY_RECEIPT: &[u8] = include_bytes!("fixtures/legacy-receipt.json");
const CONNECTION: &str = "metrics-connection";
const RUN: &str = "metrics-run";
const ATTEMPT: &str = "metrics-attempt";

#[test]
fn legacy_receipt_without_memory_metrics_reads_manifest_status_and_durable_receipt() {
    register().unwrap();
    let path = format!("{DUCKDB_COMMIT_PREFIX}/{CONNECTION}/{RUN}/{ATTEMPT}.json");
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let generation = control
        .create_immutable(&path, LEGACY_RECEIPT.to_vec(), Duration::from_secs(1))
        .unwrap();
    let reference = object_ref(&path, generation, LEGACY_RECEIPT).unwrap();
    let receipt = read_durable_receipt(
        &mut control,
        CONNECTION,
        RUN,
        ATTEMPT,
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(receipt.record.memory_estimate, None);
    assert_eq!(receipt.terminal_record, reference);
    // The same receipt in the names this release writes: only the execution key differs.
    let written = String::from_utf8(LEGACY_RECEIPT.to_vec())
        .unwrap()
        .replace("\"cloud_run_execution\":", "\"runtime_execution_id\":");
    assert_eq!(
        serde_json::to_value(&receipt.record).unwrap(),
        serde_json::from_str::<serde_json::Value>(&written).unwrap(),
        "absent evidence must remain absent when a legacy receipt is serialized"
    );
    let manifest = DuckDbTerminalRecords
        .run_manifest(&reference, LEGACY_RECEIPT, CONNECTION, RUN)
        .unwrap();
    let status = DuckDbTerminalRecords
        .run_status(&reference, LEGACY_RECEIPT, CONNECTION, RUN)
        .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(status.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(manifest.memory_estimate, None);
    assert_eq!(status.memory_estimate, None);
}

#[test]
fn publication_persists_all_memory_counters_and_retry_preserves_original_receipt() {
    register().unwrap();
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let legacy: DuckDbCommitRecord = serde_json::from_slice(LEGACY_RECEIPT).unwrap();
    let now = Utc::now();
    let active = ActiveRun {
        repair_id: None,
        source_schema_observations: Default::default(),
        run_id: RUN.into(),
        attempt_id: ATTEMPT.into(),
        owner: "metrics-owner".into(),
        fence: 1,
        lease_deadline: now + chrono::Duration::minutes(5),
        created_at: Some(now),
        manifest_inputs: legacy.manifest_inputs,
        cursor_boundaries: BTreeMap::new(),
        resolved_secret_versions: BTreeMap::new(),
    };
    let config = DestinationConfig::parse(&serde_json::json!({
        "type":"duckdb", "path":"metrics.duckdb", "write_mode":"overwrite",
        "schema":{"type":"object"}
    }))
    .unwrap();
    let memory = MemoryMetrics {
        limit_bytes: 1 << 28,
        peak_bytes: 4096,
        waits: 2,
        wait_micros: 7,
        forced_admissions: 3,
        rejections: 4,
        streamed_pages: 5,
        skipped_read_ahead: 4,
        selected_pages: 6,
        buffered_pages: 8,
    };
    let publish = |control: &DuckDbControlStore, memory| {
        let mut sink = control
            .record_sink([(
                0,
                "items".into(),
                SourceSyncMode::FullRefresh,
                Vec::new(),
                None,
            )])
            .unwrap();
        sink.page(0, &[serde_json::json!({"id":1})]).unwrap();
        sink.finish_selected(&BTreeMap::new())
            .unwrap()
            .with_memory_estimate(memory)
            .publish(
                &config,
                CONNECTION,
                &active,
                &BTreeMap::new(),
                &runnel_core::execution::Limits::default(),
                &runnel_core::execution::NeverCancelled,
                &runnel_core::execution::SystemClock::default(),
                Duration::ZERO,
                Duration::from_secs(30),
            )
            .unwrap()
    };
    let published = publish(&control, memory);
    assert_eq!(published.record.memory_estimate, Some(memory));
    let durable = read_durable_receipt(
        &mut control,
        CONNECTION,
        RUN,
        ATTEMPT,
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(durable, published);
    let bytes = control
        .read(&durable.terminal_record.path, Duration::from_secs(1))
        .unwrap()
        .unwrap()
        .bytes;
    let manifest = DuckDbTerminalRecords
        .run_manifest(&durable.terminal_record, &bytes, CONNECTION, RUN)
        .unwrap();
    let status = DuckDbTerminalRecords
        .run_status(&durable.terminal_record, &bytes, CONNECTION, RUN)
        .unwrap();
    assert_eq!(manifest.memory_estimate, Some(memory));
    assert_eq!(status.memory_estimate, Some(memory));
    let retried = publish(&control, MemoryMetrics::default());
    assert_eq!(
        retried, published,
        "retries must retain the committed evidence"
    );
}
