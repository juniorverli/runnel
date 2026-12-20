//! The incremental `append_deduped` merge: which committed objects it rewrites, what it stages, and
//! that the view it leaves holds the winners the full merge picks.
use crate::dedup::{IncrementalOutcome, merge_incremental_with_progress};
use crate::retained::RetainedMeter;
use crate::{
    AvroRecordSink, BatchLimits, CsvRecordSink, JsonlRecordSink, NoopDeduplicationProgress,
    merge_output_records,
};
use runnel_core::dedup::{CursorColumn, CursorType};
use runnel_core::execution::{DestinationFormat, ExecutionError, ObjectPort, RecordSink};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MAX_RECORDS: usize = 100_000;
const MAX_BYTES: usize = 16 * 1024 * 1024;
const RUNS: usize = 25;
const SEEDS: u64 = 40;
const KEYS: u64 = 12;

#[derive(Clone, Default)]
struct Objects(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for Objects {
    fn put(
        &mut self,
        _path: &str,
        data: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push(data);
        Ok(objects.len() as u64)
    }
}

fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "active"],
        "properties": {
            "id": {"type": "integer"},
            "active": {"type": "boolean"},
            "name": {"type": "string"},
            "cursor": {"type": "integer"}
        }
    })
}

fn key() -> Vec<Vec<String>> {
    vec![vec!["id".to_owned()]]
}

fn cursor() -> CursorColumn {
    CursorColumn {
        field: "cursor".to_owned(),
        kind: CursorType::Integer,
    }
}

fn row(id: u64, name: &str, cursor: u64) -> Value {
    json!({"id": id, "active": true, "name": name, "cursor": cursor, "_runnel_record_json": "{}"})
}

/// One committed Avro object holding `rows`, as an earlier run staged it.
fn encode(rows: &[Value]) -> Vec<u8> {
    let store = Objects::default();
    let mut sink = AvroRecordSink::new(
        store.clone(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: MAX_RECORDS,
            bytes: MAX_BYTES,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap();
    sink.page(0, rows).unwrap();
    sink.finish().unwrap();
    let objects = store.0.lock().unwrap();
    assert_eq!(objects.len(), 1, "one object for one page");
    objects[0].clone()
}

fn incremental(
    committed: &[Vec<u8>],
    new_rows: Vec<Value>,
    meter: &mut RetainedMeter,
) -> Option<crate::dedup::IncrementalMerge> {
    match merge_incremental_with_progress(
        DestinationFormat::Avro,
        &schema(),
        committed,
        new_rows,
        &key(),
        Some(&cursor()),
        MAX_RECORDS,
        MAX_BYTES,
        &mut NoopDeduplicationProgress,
        meter,
    )
    .unwrap()
    {
        IncrementalOutcome::Merged(merged) => Some(merged),
        IncrementalOutcome::Whole(_) => None,
    }
}

/// The winners of `objects` in key order: the logical view a reader sees.
fn logical(objects: &[Vec<u8>]) -> Vec<Value> {
    merge_output_records(
        DestinationFormat::Avro,
        &schema(),
        objects,
        Vec::new(),
        &key(),
        Some(&cursor()),
        MAX_RECORDS,
        MAX_BYTES,
    )
    .unwrap()
}

#[test]
fn new_keys_stage_only_their_own_rows_and_replace_no_object() {
    let committed = vec![encode(&[row(1, "a", 1), row(2, "b", 1)])];
    let mut meter = RetainedMeter::unbounded();
    let merged = incremental(&committed, vec![row(3, "c", 1)], &mut meter).unwrap();
    assert!(merged.replaced.is_empty());
    assert_eq!(merged.rows, vec![row(3, "c", 1)]);
}

#[test]
fn a_changed_key_rewrites_only_the_object_that_holds_it() {
    let committed = vec![
        encode(&[row(1, "a", 1), row(2, "b", 1)]),
        encode(&[row(3, "c", 1), row(4, "d", 1)]),
    ];
    let mut meter = RetainedMeter::unbounded();
    let merged = incremental(&committed, vec![row(3, "changed", 2)], &mut meter).unwrap();
    assert_eq!(merged.replaced, vec![1]);
    // The rewritten object's rows, in key order: the changed winner, then its untouched neighbour.
    assert_eq!(merged.rows, vec![row(3, "changed", 2), row(4, "d", 1)]);
}

#[test]
fn an_unchanged_key_writes_nothing_and_releases_what_it_charged() {
    let committed = vec![encode(&[row(1, "a", 1), row(2, "b", 1)])];
    let mut meter = RetainedMeter::unbounded();
    let merged = incremental(&committed, vec![row(1, "a", 1)], &mut meter).unwrap();
    assert!(merged.replaced.is_empty());
    assert!(merged.rows.is_empty());
    assert_eq!(merged.retained_bytes, 0);
    meter.release(merged.retained_bytes);
    assert_eq!(meter.used(), 0, "the merge leaves nothing charged");
}

#[test]
fn a_losing_row_with_an_older_cursor_writes_nothing() {
    let committed = vec![encode(&[row(1, "a", 5)])];
    let mut meter = RetainedMeter::unbounded();
    let merged = incremental(&committed, vec![row(1, "older", 4)], &mut meter).unwrap();
    assert!(merged.replaced.is_empty());
    assert!(merged.rows.is_empty());
}

#[test]
fn a_tie_on_the_cursor_goes_to_the_current_run() {
    let committed = vec![encode(&[row(1, "a", 5)])];
    let mut meter = RetainedMeter::unbounded();
    let merged = incremental(&committed, vec![row(1, "same cursor", 5)], &mut meter).unwrap();
    assert_eq!(merged.replaced, vec![0]);
    assert_eq!(merged.rows, vec![row(1, "same cursor", 5)]);
}

#[test]
fn a_key_held_by_two_committed_objects_is_not_merged_incrementally() {
    let committed = vec![encode(&[row(1, "a", 1)]), encode(&[row(1, "b", 2)])];
    let mut meter = RetainedMeter::unbounded();
    let outcome = merge_incremental_with_progress(
        DestinationFormat::Avro,
        &schema(),
        &committed,
        vec![row(2, "c", 1)],
        &key(),
        Some(&cursor()),
        MAX_RECORDS,
        MAX_BYTES,
        &mut NoopDeduplicationProgress,
        &mut meter,
    )
    .unwrap();
    assert!(
        matches!(outcome, IncrementalOutcome::Whole(rows) if rows == vec![row(2, "c", 1)]),
        "an undeduplicated view is merged whole, with the run's rows handed back"
    );
}

#[test]
fn the_incremental_view_holds_the_same_winners_as_the_full_rewrite() {
    let (mut rewritten_runs, mut kept_objects, mut idle_runs) = (0_usize, 0_usize, 0_usize);
    for seed in 1..=SEEDS {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        // The oracle rewrites the whole view each run; the incremental view keeps what it can.
        let mut full_view: Vec<Vec<u8>> = Vec::new();
        let mut incremental_view: Vec<Vec<u8>> = Vec::new();
        let mut cursor_clock = 1_u64;
        for run in 0..RUNS {
            let batch: Vec<Value> = (0..next(9))
                .map(|_| {
                    cursor_clock += 1;
                    let id = next(KEYS);
                    let cursor_value = next(cursor_clock + 1);
                    let name = format!("name-{}", next(4));
                    row(id, &name, cursor_value)
                })
                .collect();
            let mut meter = RetainedMeter::unbounded();
            let full_rows = merge_output_records(
                DestinationFormat::Avro,
                &schema(),
                &full_view,
                batch.clone(),
                &key(),
                Some(&cursor()),
                MAX_RECORDS,
                MAX_BYTES,
            )
            .unwrap();
            let merged = incremental(&incremental_view, batch, &mut meter).unwrap_or_else(|| {
                panic!("seed {seed} run {run}: unique keys must merge incrementally")
            });
            let mut next_view: Vec<Vec<u8>> = incremental_view
                .iter()
                .enumerate()
                .filter(|(index, _)| !merged.replaced.contains(index))
                .map(|(_, object)| object.clone())
                .collect();
            if !merged.rows.is_empty() {
                next_view.push(encode(&merged.rows));
            }
            if merged.replaced.is_empty() && merged.rows.is_empty() {
                idle_runs += 1;
            }
            if !merged.replaced.is_empty() {
                rewritten_runs += 1;
                kept_objects += incremental_view.len() - merged.replaced.len();
            }
            incremental_view = next_view;
            full_view = if full_rows.is_empty() {
                Vec::new()
            } else {
                vec![encode(&full_rows)]
            };
            assert_eq!(
                logical(&incremental_view),
                logical(&full_view),
                "seed {seed} run {run}: incremental view must hold the full rewrite's winners"
            );
            meter.release(merged.retained_bytes);
            assert_eq!(
                meter.used(),
                0,
                "seed {seed} run {run}: merge leaves nothing charged"
            );
        }
    }
    // The walk must exercise rewritten objects, kept objects and idle runs, or it proves little.
    assert!(rewritten_runs > 0, "no run rewrote an object");
    assert!(kept_objects > 0, "no run kept an object by reference");
    assert!(idle_runs > 0, "no run was idle");
}

/// One committed CSV object holding `rows`, as an earlier run staged it.
fn encode_csv(rows: &[Value]) -> Vec<u8> {
    let store = Objects::default();
    let mut sink = CsvRecordSink::new(
        store.clone(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: MAX_RECORDS,
            bytes: MAX_BYTES,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap();
    sink.page(0, rows).unwrap();
    sink.finish().unwrap();
    let objects = store.0.lock().unwrap();
    assert_eq!(objects.len(), 1, "one object for one page");
    objects[0].clone()
}

/// One committed JSON Lines object holding `rows`, as an earlier run staged it.
fn encode_jsonl(rows: &[Value]) -> Vec<u8> {
    let store = Objects::default();
    let mut sink = JsonlRecordSink::new(
        store.clone(),
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: MAX_RECORDS,
            bytes: MAX_BYTES,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap();
    sink.page(0, rows).unwrap();
    sink.finish().unwrap();
    let objects = store.0.lock().unwrap();
    assert_eq!(objects.len(), 1, "one object for one page");
    objects[0].clone()
}

/// The stream's incremental merge of `new_rows` over `committed`: the objects it rewrites and the
/// rows it stages.
fn staged(
    format: DestinationFormat,
    committed: &[Vec<u8>],
    new_rows: Vec<Value>,
) -> (Vec<usize>, Vec<Value>) {
    let mut meter = RetainedMeter::unbounded();
    match merge_incremental_with_progress(
        format,
        &schema(),
        committed,
        new_rows,
        &key(),
        Some(&cursor()),
        MAX_RECORDS,
        MAX_BYTES,
        &mut NoopDeduplicationProgress,
        &mut meter,
    )
    .unwrap()
    {
        IncrementalOutcome::Merged(merged) => (merged.replaced, merged.rows),
        IncrementalOutcome::Whole(_) => panic!("{format:?}: unique keys must merge incrementally"),
    }
}

#[test]
fn the_incremental_merge_reads_csv_objects_like_avro_and_rewrites_only_the_changed_one() {
    let rows_of_first = [row(1, "a", 1), row(2, "b", 1)];
    let rows_of_second = [row(3, "c", 1)];
    let new_rows = vec![row(2, "changed", 2), row(4, "d", 1)];
    let csv_committed = vec![encode_csv(&rows_of_first), encode_csv(&rows_of_second)];
    let avro_committed = vec![encode(&rows_of_first), encode(&rows_of_second)];
    let csv = staged(DestinationFormat::Csv, &csv_committed, new_rows.clone());
    let avro = staged(DestinationFormat::Avro, &avro_committed, new_rows);
    assert_eq!(csv, avro);
    assert_eq!(csv.0, vec![0], "only the object holding key 2 is rewritten");
    assert_eq!(
        csv.1,
        vec![row(1, "a", 1), row(2, "changed", 2), row(4, "d", 1)]
    );
}

#[test]
fn the_incremental_merge_reads_jsonl_objects_like_avro_and_rewrites_only_the_changed_one() {
    let rows_of_first = [row(1, "a", 1), row(2, "b", 1)];
    let rows_of_second = [row(3, "c", 1)];
    let new_rows = vec![row(2, "changed", 2), row(4, "d", 1)];
    let jsonl_committed = vec![encode_jsonl(&rows_of_first), encode_jsonl(&rows_of_second)];
    let avro_committed = vec![encode(&rows_of_first), encode(&rows_of_second)];
    let jsonl = staged(DestinationFormat::Jsonl, &jsonl_committed, new_rows.clone());
    let avro = staged(DestinationFormat::Avro, &avro_committed, new_rows);
    assert_eq!(jsonl, avro);
    assert_eq!(
        jsonl.0,
        vec![0],
        "only the object holding key 2 is rewritten"
    );
    assert_eq!(
        jsonl.1,
        vec![row(1, "a", 1), row(2, "changed", 2), row(4, "d", 1)]
    );
}
