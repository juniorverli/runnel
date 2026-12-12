//! [`runnel_transform::run_streaming`]: a query pulls its input batch by batch and hands over each result
//! batch as it is made; the input limits are counted while it reads, and a refusal names the limit.
//! Synthetic data only.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use runnel_transform::{Batches, LimitKind, Limits, Relation, TransformError};

const BATCH_ROWS: usize = 100;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]))
}

fn batch(first: usize) -> RecordBatch {
    let ids = first..first + BATCH_ROWS;
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                ids.clone().map(|id| id as i64),
            )),
            Arc::new(StringArray::from_iter_values(
                ids.map(|id| format!("row {id}")),
            )),
        ],
    )
    .expect("the batch matches the schema")
}

/// A relation that makes `batches` batches on demand and counts how many it has made. `fails_at`
/// names a batch that cannot be read; `strays_at` names one made with another schema.
struct Made {
    batches: usize,
    made: Arc<AtomicUsize>,
    fails_at: Option<usize>,
    strays_at: Option<usize>,
}

impl Made {
    fn of(batches: usize) -> (Arc<AtomicUsize>, Self) {
        let made = Arc::new(AtomicUsize::new(0));
        let relation = Self {
            batches,
            made: Arc::clone(&made),
            fails_at: None,
            strays_at: None,
        };
        (made, relation)
    }
}

impl Relation for Made {
    fn schema(&self) -> SchemaRef {
        schema()
    }

    fn scan(&self) -> Batches {
        let made = Arc::clone(&self.made);
        let (fails_at, strays_at) = (self.fails_at, self.strays_at);
        Box::new((0..self.batches).map(move |index| {
            made.fetch_add(1, Ordering::Relaxed);
            if fails_at == Some(index) {
                return Err("the store closed the object".to_owned());
            }
            if strays_at == Some(index) {
                let other = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
                let ids = Int64Array::from_iter_values(0..BATCH_ROWS as i64);
                return Ok(RecordBatch::try_new(other, vec![Arc::new(ids)]).expect("batch"));
            }
            Ok(batch(index * BATCH_ROWS))
        }))
    }
}

fn inputs(relation: Made) -> BTreeMap<String, Arc<dyn Relation>> {
    let relation: Arc<dyn Relation> = Arc::new(relation);
    BTreeMap::from([("items".to_owned(), relation)])
}

fn limits() -> Limits {
    Limits {
        max_memory_bytes: 64 << 20,
        max_input_rows: 1_000_000,
        max_input_bytes: 1 << 30,
    }
}

fn never() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

/// Runs `outputs` and returns the rows each output received, or the run's error.
fn rows_of(
    inputs: &BTreeMap<String, Arc<dyn Relation>>,
    outputs: &[(&str, &str)],
    limits: &Limits,
) -> Result<BTreeMap<String, usize>, TransformError> {
    let mut rows: BTreeMap<String, usize> = BTreeMap::new();
    runnel_transform::run_streaming(inputs, outputs, limits, None, never(), |name, batch| {
        *rows.entry(name.to_owned()).or_default() += batch.num_rows();
        Ok::<(), TransformError>(())
    })?;
    Ok(rows)
}

#[test]
fn every_output_reads_the_relation_again_and_receives_its_rows() {
    let (made, relation) = Made::of(30);
    let rows = rows_of(
        &inputs(relation),
        &[
            ("kept", "SELECT id, upper(label) AS label FROM items"),
            ("counted", "SELECT CAST(count(*) AS BIGINT) AS n FROM items"),
        ],
        &limits(),
    )
    .expect("the run succeeds");

    assert_eq!(rows["kept"], 30 * BATCH_ROWS);
    assert_eq!(rows["counted"], 1);
    assert_eq!(made.load(Ordering::Relaxed), 60, "one pass for each output");
}

#[test]
fn a_query_that_needs_no_more_rows_stops_reading_its_input() {
    let (made, relation) = Made::of(10_000);
    let rows = rows_of(
        &inputs(relation),
        &[("first", "SELECT id FROM items LIMIT 5")],
        &limits(),
    )
    .expect("the run succeeds");

    assert_eq!(rows["first"], 5);
    let made = made.load(Ordering::Relaxed);
    assert!(made < 100, "the scan made {made} of 10000 batches");
}

#[test]
fn an_empty_result_still_gives_one_batch_with_its_schema() {
    let (_, relation) = Made::of(3);
    let mut received = Vec::new();
    runnel_transform::run_streaming(
        &inputs(relation),
        &[("none", "SELECT id, label FROM items WHERE id < 0")],
        &limits(),
        None,
        never(),
        |_, batch| {
            received.push(batch);
            Ok::<(), TransformError>(())
        },
    )
    .expect("the run succeeds");

    assert_eq!(received.len(), 1);
    assert_eq!(received[0].num_rows(), 0);
    assert_eq!(received[0].schema().fields().len(), 2);
}

#[test]
fn the_row_limit_stops_the_read_and_names_the_limit_and_its_value() {
    let (made, relation) = Made::of(10_000);
    let limits = Limits {
        max_input_rows: 250,
        ..limits()
    };

    let error = rows_of(
        &inputs(relation),
        &[("out", "SELECT id FROM items")],
        &limits,
    )
    .expect_err("the limit stops the run");

    assert_eq!(
        error,
        TransformError::LimitExceeded {
            kind: LimitKind::InputRows,
            max: 250,
            actual: Some(300),
            output: Some("out".to_owned()),
        }
    );
    let text = error.to_string();
    assert!(text.contains("max_input_rows"), "{text}");
    assert!(text.contains("250"), "{text}");
    assert!(text.contains("300"), "{text}");
    let made = made.load(Ordering::Relaxed);
    assert!(made < 100, "the scan made {made} of 10000 batches");
}

#[test]
fn the_input_bytes_limit_stops_the_read_and_names_the_limit_and_its_value() {
    let (_, relation) = Made::of(10_000);
    let one_batch = batch(0).get_array_memory_size() as u64;
    let limits = Limits {
        max_input_bytes: one_batch * 2,
        ..limits()
    };

    let error = rows_of(
        &inputs(relation),
        &[("out", "SELECT id FROM items")],
        &limits,
    )
    .expect_err("the limit stops the run");

    match &error {
        TransformError::LimitExceeded {
            kind: LimitKind::InputBytes,
            max,
            actual: Some(actual),
            output: Some(output),
        } => {
            assert_eq!(*max, one_batch * 2);
            assert!(*actual > *max, "{actual} > {max}");
            assert_eq!(output, "out");
        }
        other => panic!("expected the input bytes limit, got {other:?}"),
    }
    assert!(error.to_string().contains("max_input_bytes"), "{error}");
}

#[test]
fn a_self_join_counts_the_relation_once() {
    let (_, relation) = Made::of(3);
    let limits = Limits {
        max_input_rows: 3 * BATCH_ROWS as u64,
        ..limits()
    };

    let rows = rows_of(
        &inputs(relation),
        &[(
            "joined",
            "SELECT a.id FROM items a JOIN items b ON a.id = b.id",
        )],
        &limits,
    )
    .expect("two scans of one relation are one input");

    assert_eq!(rows["joined"], 3 * BATCH_ROWS);
}

#[test]
fn a_scan_that_fails_is_a_read_error_of_its_relation() {
    let (_, mut relation) = Made::of(5);
    relation.fails_at = Some(2);

    let error = rows_of(
        &inputs(relation),
        &[("out", "SELECT id FROM items")],
        &limits(),
    )
    .expect_err("the read fails");

    assert_eq!(
        error,
        TransformError::Read {
            relation: "items".to_owned(),
            message: "the store closed the object".to_owned(),
        }
    );
}

#[test]
fn a_batch_with_another_schema_is_a_schema_error_of_its_relation() {
    let (_, mut relation) = Made::of(5);
    relation.strays_at = Some(1);

    let error = rows_of(
        &inputs(relation),
        &[("out", "SELECT id FROM items")],
        &limits(),
    )
    .expect_err("the batch is refused");

    assert!(
        matches!(&error, TransformError::Schema { relation, .. } if relation == "items"),
        "got {error:?}"
    );
}

#[test]
fn an_error_of_the_sink_stops_the_run_and_is_returned_as_it_is() {
    #[derive(Debug, PartialEq)]
    enum Stop {
        Full,
        Transform(TransformError),
    }
    impl From<TransformError> for Stop {
        fn from(error: TransformError) -> Self {
            Self::Transform(error)
        }
    }
    let (made, relation) = Made::of(10_000);
    let mut received = 0;

    let result = runnel_transform::run_streaming(
        &inputs(relation),
        &[("out", "SELECT id FROM items")],
        &limits(),
        None,
        never(),
        |_, _| {
            received += 1;
            if received == 2 {
                Err(Stop::Full)
            } else {
                Ok(())
            }
        },
    );

    assert_eq!(result, Err(Stop::Full));
    assert_eq!(received, 2);
    let made = made.load(Ordering::Relaxed);
    assert!(made < 10_000, "the scan made every batch");
}

#[test]
fn a_collected_output_larger_than_the_memory_limit_is_refused() {
    let held = BTreeMap::from([("items".to_owned(), vec![batch(0)])]);
    let limits = Limits {
        max_memory_bytes: 64,
        ..limits()
    };

    let error = runnel_transform::run(&held, &[("out", "SELECT label FROM items")], &limits)
        .expect_err("the output does not fit");

    match error {
        TransformError::LimitExceeded {
            kind: LimitKind::MemoryBytes,
            max: 64,
            actual: Some(actual),
            output: Some(output),
        } => {
            assert!(actual > 64);
            assert_eq!(output, "out");
        }
        other => panic!("expected the memory limit, got {other:?}"),
    }
}
