//! Actual encoded files read by the date scan. The maintenance publication tests of this file
//! drove the removed version 1 plan and are to be ported to the resumable maintenance.
#![allow(dead_code, unused_imports)]
use runnel_core::{
    commit::*,
    date_partitioning::{self, PARTITION_COLUMN},
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
};
use runnel_formats::{
    BatchLimits, ConfiguredRecordSink, DateScanLimits, RepartitionMapping, RepartitionWriter,
    scan_visible_dates,
};
use serde_json::{Value, json};
use std::time::Duration;

#[allow(dead_code)]
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

#[path = "repartition_duckdb_qualification/mod.rs"]
mod duckdb_qualification;

#[test]
fn date_scan_reads_actual_committed_stream_write_mode_output() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut store = Store::new(&format!("mode-scan-{name}"));
        let mut project = Project::new("mode-scan", name, "append", false, true);
        project.pipeline["streams"][0]["write_mode"] = json!("append");
        let loaded = project.load().unwrap();
        let mapper = loaded.plan.mapper_of(0).unwrap();
        assert_eq!(
            mapper.identity_document()["stream_write_mode"]["mode"],
            "append"
        );
        run(
            &loaded,
            &mut store,
            "scan-source",
            "attempt",
            &mut Http::rows(vec![
                json!({"id":1,"revision":1,"modified":"2026-11-01T00:00:00Z"}),
                json!({"id":2,"revision":2,"modified":"2026-11-02T00:00:00Z"}),
            ]),
            &mut Time::new("2026-11-03T00:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let day = chrono::NaiveDate::from_ymd_opt(2026, 11, 2).unwrap();
        let mut selected = Vec::new();
        let metrics = scan_visible_dates(
            &mut store,
            "conn",
            STREAM,
            loaded.plan.output_identity_of(0).unwrap(),
            mapper.identity_document(),
            format,
            day,
            day,
            DateScanLimits {
                max_objects: 32,
                max_object_bytes: MAX_BYTES,
                max_input_bytes: 32 * MAX_BYTES as u64,
                max_records: 32,
                memory_bytes: 8 * MAX_BYTES,
            },
            TIMEOUT,
            |row| {
                selected.push(row);
                Ok(())
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(metrics.records_read, 2);
        assert_eq!(metrics.records_matched, 1);
        assert_eq!(selected[0]["id"], 2);
        assert_eq!(selected[0][PARTITION_COLUMN], "2026-11-02");
    }
}
