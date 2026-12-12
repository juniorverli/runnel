use super::*;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

fn batch(first: i64, rows: usize) -> RecordBatch {
    let ids: Vec<i64> = (first..first + rows as i64).collect();
    let names: Vec<Option<String>> = ids
        .iter()
        .map(|id| (id % 3 != 0).then(|| format!("row-{id}")))
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .expect("batch")
}

fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("runnel-spool-test-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("directory");
    dir
}

fn session(name: &str, max_bytes: u64) -> (PathBuf, Arc<SpoolSession>) {
    let dir = directory(name);
    let config = SpoolConfig {
        dir: dir.clone(),
        max_bytes,
    };
    let session = SpoolSession::create(&config, name).expect("session");
    (dir, session)
}

fn entries(dir: &std::path::Path) -> usize {
    fs::read_dir(dir).map_or(0, Iterator::count)
}

#[test]
fn a_spooled_relation_reads_back_the_batches_it_took_as_often_as_it_is_scanned() {
    let (dir, session) = session("roundtrip", 1 << 20);
    let mut writer = SpoolWriter::spooling(&session);
    let taken = [batch(0, 100), batch(100, 50), batch(150, 1)];
    for batch in &taken {
        writer.push(batch).expect("push");
    }
    assert_eq!(writer.rows(), 151);
    let spooled = writer.finish().expect("finish").expect("a relation");
    assert!(!spooled.is_held());
    assert_eq!(spooled.rows(), 151);
    assert_eq!(spooled.schema(), taken[0].schema());
    for _ in 0..2 {
        let read: Vec<RecordBatch> = spooled.scan().collect::<Result<_, _>>().expect("scan");
        assert_eq!(read, taken);
    }
    assert_eq!(spooled.load().expect("load"), taken);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn a_held_relation_gives_the_same_batches_and_no_batch_gives_no_relation() {
    let mut writer = SpoolWriter::held();
    assert!(writer.is_held());
    writer.push(&batch(0, 3)).expect("push");
    let spooled = writer.finish().expect("finish").expect("a relation");
    assert!(spooled.is_held());
    assert_eq!(spooled.load().expect("load"), [batch(0, 3)]);
    assert_eq!(
        spooled.array_bytes(),
        batch(0, 3).get_array_memory_size() as u64
    );
    assert!(SpoolWriter::held().finish().expect("finish").is_none());
    assert!(Spooled::held(Vec::new()).is_none());

    let (dir, session) = session("empty", 1 << 20);
    assert!(
        SpoolWriter::spooling(&session)
            .finish()
            .expect("finish")
            .is_none()
    );
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn a_relation_with_no_row_keeps_its_schema() {
    let (dir, session) = session("no-rows", 1 << 20);
    let mut writer = SpoolWriter::spooling(&session);
    let empty = RecordBatch::new_empty(batch(0, 1).schema());
    writer.push(&empty).expect("push");
    let spooled = writer.finish().expect("finish").expect("a relation");
    assert_eq!(spooled.rows(), 0);
    assert_eq!(spooled.schema(), empty.schema());
    assert_eq!(spooled.load().expect("load"), [empty]);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn a_batch_of_another_schema_is_refused() {
    let mut writer = SpoolWriter::held();
    writer.push(&batch(0, 1)).expect("push");
    let other = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .expect("batch");
    assert_eq!(writer.push(&other), Err(SpoolError::Schema));
}

#[test]
fn the_byte_limit_refuses_with_the_limit_and_the_value() {
    let (dir, session) = session("cap", 256);
    let mut writer = SpoolWriter::spooling(&session);
    let mut refused = None;
    for index in 0..64 {
        if let Err(error) = writer.push(&batch(index * 1_000, 1_000)) {
            refused = Some(error);
            break;
        }
    }
    match refused.expect("the limit refuses") {
        SpoolError::CapExceeded { bytes, max_bytes } => {
            assert_eq!(max_bytes, 256);
            assert!(bytes > max_bytes);
        }
        other => panic!("another error: {other:?}"),
    }
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn a_file_is_removed_with_its_last_reader_and_the_directory_with_the_session() {
    let (dir, session) = session("removal", 1 << 20);
    let mut writer = SpoolWriter::spooling(&session);
    writer.push(&batch(0, 10)).expect("push");
    let spooled = writer.finish().expect("finish").expect("a relation");
    let run_dir = fs::read_dir(&dir)
        .expect("list")
        .next()
        .expect("one subdirectory")
        .expect("entry")
        .path();
    assert_eq!(entries(&run_dir), 1);
    assert!(session.used_bytes() > 0);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &std::path::Path| {
            fs::metadata(path).expect("metadata").permissions().mode() & 0o777
        };
        assert_eq!(mode(&run_dir), 0o700);
        let file = fs::read_dir(&run_dir)
            .expect("list")
            .next()
            .expect("one file")
            .expect("entry")
            .path();
        assert_eq!(mode(&file), 0o600);
    }
    // A pass that is still open keeps the file after the relation is dropped.
    let mut scan = spooled.scan();
    drop(spooled);
    assert_eq!(entries(&run_dir), 1);
    assert_eq!(scan.next().expect("a batch").expect("read"), batch(0, 10));
    drop(scan);
    assert_eq!(entries(&run_dir), 0);
    assert_eq!(session.used_bytes(), 0);
    drop(session);
    assert!(!run_dir.exists());
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn a_directory_that_does_not_exist_gives_no_session() {
    let config = SpoolConfig {
        dir: PathBuf::from("/nonexistent/runnel-spool"),
        max_bytes: 1 << 20,
    };
    assert!(matches!(
        SpoolSession::create(&config, "missing"),
        Err(SpoolError::Io(_))
    ));
    let relative = SpoolConfig {
        dir: PathBuf::from("relative"),
        max_bytes: 1 << 20,
    };
    assert!(SpoolSession::create(&relative, "relative").is_err());
}
