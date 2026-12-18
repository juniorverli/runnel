//! Exercise the date partition fallback policy through configured execution and committed files.
use runnel_core::{
    commit::*,
    date_partitioning::{self, PARTITION_COLUMN},
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};

#[allow(dead_code)]
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

#[test]
fn date_partition_fallback_preserves_payload_in_committed_avro_and_parquet() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut project = Project::new("fallback-commit", name, "append", false, true);
        project.destination["schema"] = json!({
            "type":"object", "additionalProperties":true, "properties":{}
        });
        project.destination["date_partitioning"] = json!({
            "source_path":["updated_at"], "source_type":"date-time", "fallback_invalid":true
        });
        let mut store = Store::new(&format!("fallback-commit-{name}"));
        let loaded = project.load().unwrap();
        let inputs = vec![
            json!({"id":1,"updated_at":null,"name":"null"}),
            json!({"id":2,"updated_at":"not-a-date","name":"invalid"}),
            json!({"id":3,"name":"missing"}),
            json!({"id":4,"updated_at":123,"name":"wrong-type"}),
            json!({"id":5,"updated_at":"2026-11-01T00:30:00+02:00","name":"valid"}),
        ];
        let (manifest, _) = run(
            &loaded,
            &mut store,
            "fallback",
            "attempt",
            &mut Http::rows(inputs.clone()),
            &mut Time::new("2026-11-02T23:59:59Z"),
            &NeverCancelled,
        )
        .unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded);

        let objects = store.visible().objects;
        assert!(!objects.is_empty());
        let mut seen = Vec::new();
        for object in objects {
            for row in decode(format, &store.output_bytes(&object)) {
                let payload: Value =
                    serde_json::from_str(row["_runnel_record_json"].as_str().unwrap()).unwrap();
                let id = payload["id"].as_u64().unwrap();
                let day = if id == 5 { "2026-10-31" } else { "2026-11-02" };
                let mut expected = inputs
                    .iter()
                    .find(|input| input["id"] == id)
                    .unwrap()
                    .clone();
                assert!(
                    expected
                        .as_object_mut()
                        .unwrap()
                        .insert(PARTITION_COLUMN.into(), json!(day))
                        .is_none()
                );
                assert_eq!(
                    payload, expected,
                    "original payload changed for {name} row {id}"
                );
                assert_eq!(row[PARTITION_COLUMN], day);
                assert!(
                    object.path.contains(&format!("/partition_date={day}/")),
                    "{}",
                    object.path
                );
                seen.push(id);
            }
        }
        seen.sort_unstable();
        assert_eq!(seen, vec![1, 2, 3, 4, 5]);
    }
}
