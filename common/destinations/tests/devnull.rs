use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use runnel_core::execution::RecordSink;
use runnel_core::output_contract::{ControlValues, RunLoad};
use runnel_destinations::devnull::DevNullSink;
use serde_json::json;

fn instant(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&Utc)
}

/// A sink for a run that started at `extracted_at` and began its load five seconds later, as the
/// runtime does when it reads its clock after the configuration and before the first record.
fn sink(run_id: &str, attempt_id: &str, extracted_at: &str) -> DevNullSink {
    let started = instant(extracted_at);
    DevNullSink {
        load: RunLoad::new(
            "conn-devnull",
            run_id,
            attempt_id,
            started,
            started + chrono::Duration::seconds(5),
        ),
        stream_keys: BTreeMap::from([(0, "[null,\"items\"]".into())]),
        logging: false,
        records_by_stream: BTreeMap::new(),
        bytes_processed: 0,
        last_control_values: None,
    }
}

fn derive(sink: &mut DevNullSink, id: i64) -> ControlValues {
    sink.page(0, &[json!({"id": id, "name": "alpha"})])
        .expect("devnull sink derives contract v2 values");
    sink.last_control_values.clone().expect("control values")
}

#[test]
fn the_sink_derives_the_contract_values_of_a_row() {
    let mut sink = sink("run-1", "attempt-1", "2026-06-01T00:00:00Z");
    let derived = derive(&mut sink, 1);
    assert_eq!(derived.payload, "{\"id\":1,\"name\":\"alpha\"}");
    assert_eq!(derived.extracted_at, instant("2026-06-01T00:00:00Z"));
    assert_eq!(sink.records_by_stream[&0], 1);
    assert!(derived.meta.contains("\"run_id\":\"run-1\""));
}

/// Two runs get the generation of their start instant, and neither is the constant of a default.
#[test]
fn two_runs_carry_different_generations() {
    let first = derive(&mut sink("run-1", "attempt-1", "2026-06-01T00:00:00Z"), 1);
    let second = derive(
        &mut sink("run-2", "attempt-2", "2026-06-01T00:10:00.250Z"),
        1,
    );
    let first = first.generation_id.expect("a generation");
    let second = second.generation_id.expect("a generation");
    assert!(first > 1, "the generation is not the constant 1");
    assert_eq!(
        (second >> 20) - (first >> 20),
        600_250,
        "the high bits are the start in milliseconds"
    );
    // The attempt is not part of the generation: a retry of the run keeps it.
    let retry = derive(&mut sink("run-1", "attempt-9", "2026-06-01T00:00:00Z"), 1);
    assert_eq!(retry.generation_id, Some(first));
}

/// Two different runs that start in the same millisecond do not share a generation.
#[test]
fn runs_that_start_in_the_same_millisecond_get_different_generations() {
    let a = derive(&mut sink("run-a", "attempt-1", "2026-06-01T00:00:00Z"), 1);
    let b = derive(&mut sink("run-b", "attempt-1", "2026-06-01T00:00:00Z"), 1);
    assert_ne!(a.generation_id, b.generation_id);
}

/// The record's position in the extraction is its offset: it moves the id of each record, and the
/// id is the one the shared derivation gives for that position.
#[test]
fn the_offset_of_a_record_within_the_run_increases_and_is_part_of_its_identity() {
    let mut sink = sink("run-1", "attempt-1", "2026-06-01T00:00:00Z");
    let ids: Vec<_> = (0..3).map(|n| derive(&mut sink, n).raw_id).collect();
    assert_eq!(
        ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
        3,
        "each offset has its own id"
    );
    assert_eq!(sink.records_by_stream[&0], 3);
    // A second sink of the same run that reads the same rows derives the same ids.
    let mut again = sink_again();
    let repeated: Vec<_> = (0..3).map(|n| derive(&mut again, n).raw_id).collect();
    assert_eq!(repeated, ids);
}

fn sink_again() -> DevNullSink {
    sink("run-1", "attempt-2", "2026-06-01T00:00:00Z")
}

/// `_runnel_loaded_at` is the load instant of the run, not a copy of `_runnel_extracted_at`.
#[test]
fn the_load_instant_is_not_the_extraction_instant() {
    let derived = derive(&mut sink("run-1", "attempt-7", "2026-06-01T00:00:00Z"), 1);
    assert_eq!(derived.extracted_at, instant("2026-06-01T00:00:00Z"));
    assert_eq!(derived.loaded_at, instant("2026-06-01T00:00:05Z"));
    assert_ne!(derived.loaded_at, derived.extracted_at);
}

#[test]
fn an_incremental_selection_is_refused_at_validation() {
    let _ = runnel_destinations::devnull::register_devnull();
    let contract = &runnel_core::destinations::registered("devnull")
        .expect("registered")
        .contract;
    let selection = |mode: &str| runnel_core::destinations::StreamSelection {
        index: 0,
        name: Some("items".into()),
        sync_mode: Some(mode.into()),
        primary_key: Ok(None),
        cursor: None,
    };
    for write_mode in ["append", "overwrite", "overwrite_deduped"] {
        let destination = json!({ "type": "devnull", "write_mode": write_mode });
        assert!(
            contract
                .validate(&destination, &[selection("full_refresh")])
                .is_empty(),
            "full_refresh with {write_mode}"
        );
    }
    for write_mode in ["append", "append_deduped"] {
        let destination = json!({ "type": "devnull", "write_mode": write_mode });
        let refused = contract.validate(&destination, &[selection("incremental")]);
        assert_eq!(refused.len(), 1, "incremental with {write_mode}");
        assert_eq!(refused[0].code, "RNL-SYNC-DESTINATION-INCOMPATIBLE");
    }
}
