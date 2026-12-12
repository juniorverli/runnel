use super::*;
use std::cell::RefCell;
use std::rc::Rc;

fn sink(seen: Rc<RefCell<Vec<String>>>) -> CaptureSink {
    CaptureSink::new(
        Block::TRANSFORM,
        BTreeMap::from([(0, "surveys".to_owned())]),
        1 << 20,
        Box::new(move |captured, _| {
            seen.borrow_mut().push(captured.window);
            assert!(captured.inputs.is_empty());
            Ok(())
        }),
    )
}

#[test]
fn an_empty_run_finishes_with_no_input_and_no_object() {
    let seen = Rc::new(RefCell::new(Vec::new()));
    let objects = sink(seen.clone()).finish().expect("finish");
    assert!(objects.is_empty());
    assert_eq!(seen.borrow().len(), 1);
}

#[test]
fn a_page_of_a_stream_without_an_announced_schema_is_refused() {
    let seen = Rc::new(RefCell::new(Vec::new()));
    let mut sink = sink(seen);
    let error = sink
        .page(0, &[serde_json::json!({"id": 1})])
        .expect_err("no schema");
    assert!(matches!(error, ExecutionError::Configuration));
}

#[test]
fn the_window_digest_follows_the_rows() {
    let digest = |rows: &[Value]| {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let mut sink = sink(seen.clone());
        // The digest covers the rows as the origin decoded them, so it needs no schema:
        // feed the digest directly through the stream.
        for row in rows {
            let stream = sink.streams.get_mut(&0).expect("stream");
            stream.digest.update(serde_json::to_vec(row).expect("row"));
            stream.digest.update(b"\n");
        }
        sink.finish().expect("finish");
        seen.take().remove(0)
    };
    let a = [serde_json::json!({"id": 1}), serde_json::json!({"id": 2})];
    let b = [serde_json::json!({"id": 1}), serde_json::json!({"id": 3})];
    assert_eq!(digest(&a), digest(&a));
    assert_ne!(digest(&a), digest(&b));
}

fn tiny_batch() -> arrow::array::RecordBatch {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    arrow::array::RecordBatch::try_new(
        std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![std::sync::Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .expect("batch")
}

#[test]
fn typed_pages_are_held_digested_and_an_announced_stream_without_rows_is_an_empty_relation() {
    let captured = Rc::new(RefCell::new(None));
    let seen = captured.clone();
    let mut sink = CaptureSink::new(
        Block::TRANSFORM,
        BTreeMap::from([(0, "orders".to_owned()), (1, "customers".to_owned())]),
        1 << 20,
        Box::new(move |captured, _| {
            *seen.borrow_mut() = Some((
                captured.inputs.keys().cloned().collect::<Vec<_>>(),
                captured.idle.keys().cloned().collect::<Vec<_>>(),
                captured.window,
            ));
            Ok(())
        }),
    );
    assert!(sink.typed_page(0, &tiny_batch()).expect("held"));
    assert!(
        sink.typed_page(
            1,
            &arrow::array::RecordBatch::new_empty(tiny_batch().schema())
        )
        .expect("announced")
    );
    // Anything that is not an Arrow batch is not a typed page this sink reads.
    assert!(!sink.typed_page(0, &17_u8).expect("refused"));
    sink.finish().expect("finish");
    let (inputs, idle, window) = captured.take().expect("finished");
    assert_eq!(inputs, ["orders"]);
    assert_eq!(idle, ["customers"]);
    // The same rows give the same window, however they are split into batches.
    let window_of = |batches: Vec<arrow::array::RecordBatch>| {
        let found = Rc::new(RefCell::new(String::new()));
        let into = found.clone();
        let mut sink = CaptureSink::new(
            Block::TRANSFORM,
            BTreeMap::from([(0, "orders".to_owned()), (1, "customers".to_owned())]),
            1 << 20,
            Box::new(move |captured, _| {
                *into.borrow_mut() = captured.window;
                Ok(())
            }),
        );
        for batch in &batches {
            sink.typed_page(0, batch).expect("held");
        }
        sink.finish().expect("finish");
        found.take()
    };
    let whole = tiny_batch();
    assert_eq!(window_of(vec![whole.clone()]), window);
    assert_eq!(
        window_of(vec![whole.slice(0, 1), whole.slice(1, 2)]),
        window
    );
    assert_ne!(window_of(vec![whole.slice(0, 2)]), window);
}

#[test]
fn rows_over_the_memory_budget_are_refused_with_a_registered_code() {
    let seen = Rc::new(RefCell::new(Vec::new()));
    let mut small = CaptureSink::new(
        Block::TRANSFORM,
        BTreeMap::from([(0, "surveys".to_owned())]),
        16,
        Box::new(|_, _| Ok(())),
    );
    let error = small.hold(0, tiny_batch()).expect_err("over the budget");
    assert!(matches!(error, ExecutionError::Budget));
    let refusal = small.refusal().expect("the refusal is kept");
    assert_eq!(refusal.code, "RNL-TRANSFORM-LIMIT-EXCEEDED");
    assert_eq!(refusal.path, "/transform/streams/surveys");

    // A budget that fits the batch holds it, and counts it against the next one.
    let mut roomy = sink(seen);
    roomy.hold(0, tiny_batch()).expect("fits");
    assert!(roomy.refusal().is_none());
}

fn spool(name: &str, max_bytes: u64) -> (std::path::PathBuf, Arc<SpoolSession>) {
    let dir = std::env::temp_dir().join(format!(
        "runnel-capture-sink-test-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("directory");
    let config = crate::derived::spool::SpoolConfig {
        dir: dir.clone(),
        max_bytes,
    };
    let session = SpoolSession::create(&config, name).expect("session");
    (dir, session)
}

#[test]
fn a_spooling_sink_keeps_its_pages_in_files_whatever_the_memory_budget() {
    let (dir, session) = spool("files", 1 << 20);
    let captured = Rc::new(RefCell::new(None));
    let seen = captured.clone();
    // A memory budget no batch fits: the pages are not held in memory, so it refuses nothing.
    let mut sink = CaptureSink::new(
        Block::TRANSFORM,
        BTreeMap::from([(0, "surveys".to_owned())]),
        16,
        Box::new(move |captured, _| {
            *seen.borrow_mut() = Some(captured.inputs);
            Ok(())
        }),
    )
    .spooling(session.clone());
    assert!(sink.typed_page(0, &tiny_batch()).expect("spooled"));
    assert!(sink.typed_page(0, &tiny_batch()).expect("spooled"));
    assert!(sink.refusal().is_none());
    assert!(session.used_bytes() > 0);
    sink.finish().expect("finish");
    let inputs = captured.take().expect("finished");
    let surveys = &inputs["surveys"];
    assert!(!surveys.is_held());
    assert_eq!(surveys.rows(), 6);
    assert_eq!(
        surveys.load().expect("read back"),
        [tiny_batch(), tiny_batch()]
    );
    drop(inputs);
    assert_eq!(session.used_bytes(), 0);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn pages_over_the_spool_limit_are_refused_with_a_registered_code() {
    let (dir, session) = spool("limit", 8);
    let mut sink = CaptureSink::new(
        Block::TRANSFORM,
        BTreeMap::from([(0, "surveys".to_owned())]),
        1 << 20,
        Box::new(|_, _| Ok(())),
    )
    .spooling(session);
    let error = sink
        .typed_page(0, &tiny_batch())
        .expect_err("over the limit");
    assert!(matches!(error, ExecutionError::Budget));
    let refusal = sink.refusal().expect("the refusal is kept");
    assert_eq!(refusal.code, "RNL-TRANSFORM-LIMIT-EXCEEDED");
    assert_eq!(refusal.path, "/transform/streams/surveys");
    let _ = std::fs::remove_dir_all(dir);
}
