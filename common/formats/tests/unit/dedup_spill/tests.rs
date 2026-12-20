use super::*;
use crate::{
    AvroRecordSink, BatchLimits, CsvRecordSink, JsonlRecordSink, NoopDeduplicationProgress,
    OrcRecordSink, ParquetRecordSink,
};
use runnel_core::dedup::CursorType;
use runnel_core::execution::{ObjectPort, RecordSink};
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const WINNER_PARITY_FIXTURE: &str =
    include_str!("../../../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

static SCRATCH: AtomicUsize = AtomicUsize::new(0);

/// A fresh, empty directory for one test's spill root.
fn scratch_root() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runnel-spill-test-{}-{}",
        std::process::id(),
        SCRATCH.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn entries(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}

/// The smallest budget: every row is its own run, and runs merge two at a time.
const TINY: MergeBudget = MergeBudget {
    run_bytes: 1,
    fan_in: 2,
};

/// Run `rows` through the spill merge under `budget` and `cap`, then check that the spill
/// subdirectory is gone and that every charge was released.
fn spilled_with(
    rows: &[(Value, bool)],
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
    budget: MergeBudget,
    cap: u64,
) -> Result<Vec<Value>, ExecutionError> {
    let root = scratch_root();
    let config = DedupSpill {
        dir: root.clone(),
        max_bytes: cap,
    };
    let identity = format!("test-{}", SCRATCH.fetch_add(1, Ordering::Relaxed));
    let mut session = SpillSession::create(&config, &identity).unwrap();
    let mut meter = RetainedMeter::new(usize::MAX);
    let mut candidates = rows
        .iter()
        .map(|(row, current_run)| (serde_json::to_vec(row).unwrap(), *current_run));
    let mut out = Vec::new();
    let result = deduplicate_spilled(
        &mut |_| Ok(candidates.next()),
        primary_key,
        cursor,
        max_records,
        max_bytes,
        &mut session,
        &mut meter,
        &mut NoopDeduplicationProgress,
        budget,
        &mut |_, row| {
            out.push(row);
            Ok(())
        },
    );
    if result.is_ok() {
        assert_eq!(meter.used(), 0, "the merge releases every charge");
        assert_eq!(session.used_bytes, 0, "the merge removes its run files");
    }
    drop(session);
    assert!(
        entries(&root).is_empty(),
        "the spill subdirectory is removed"
    );
    fs::remove_dir_all(&root).unwrap();
    result.map(|winners| {
        assert_eq!(winners, out.len());
        out
    })
}

fn spilled(
    rows: &[(Value, bool)],
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
) -> Result<Vec<Value>, ExecutionError> {
    spilled_with(rows, primary_key, cursor, 1_000, 1 << 20, TINY, 1 << 30)
}

/// The in-memory merge and the spill merge, under the tiny budget and a roomy one, must agree
/// exactly: rows, order and errors.
fn assert_both_paths_agree(
    label: &str,
    rows: &[(Value, bool)],
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
) {
    let memory = crate::deduplicate_ranked(rows.to_vec(), primary_key, cursor, 1_000, 1 << 20);
    for budget in [TINY, MergeBudget::for_limit(1 << 20)] {
        let spill = spilled_with(rows, primary_key, cursor, 1_000, 1 << 20, budget, 1 << 30);
        assert_eq!(spill, memory, "{label}: {budget:?}");
    }
}

fn id_key() -> Vec<Vec<String>> {
    vec![vec!["id".to_owned()]]
}

fn fixture_kind(kind: &str) -> CursorType {
    match kind {
        "integer" => CursorType::Integer,
        "date" => CursorType::Date,
        "date-time" => CursorType::DateTime,
        other => panic!("unknown fixture cursor kind {other}"),
    }
}

#[test]
fn spill_and_memory_merges_pick_the_same_winners_on_the_parity_fixture() {
    let fixture: Value = serde_json::from_str(WINNER_PARITY_FIXTURE).unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let rows = |key: &str, current_run: bool| {
            case[key]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| (row.clone(), current_run))
                .collect::<Vec<_>>()
        };
        let current = rows("current_run", true);
        let mut merged = rows("committed", false);
        merged.extend(current.clone());
        let cursor = CursorColumn {
            field: case["cursor"]["field"].as_str().unwrap().into(),
            kind: fixture_kind(case["cursor"]["kind"].as_str().unwrap()),
        };
        for (mode, candidates) in [("append_deduped", &merged), ("overwrite_deduped", &current)] {
            for (variant, cursor) in [("with_cursor", Some(&cursor)), ("without_cursor", None)] {
                let label = format!("{} {mode} {variant}", case["name"]);
                assert_both_paths_agree(&label, candidates, &id_key(), cursor);
                // The fixture lists winners by numeric id; both merges emit them in canonical
                // key-byte order, which the agreement above already compares.
                let names = spilled(candidates, &id_key(), cursor)
                    .unwrap()
                    .iter()
                    .map(|row| row["name"].as_str().unwrap().to_owned())
                    .collect::<BTreeSet<_>>();
                let expected = case["winners"][mode][variant]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| name.as_str().unwrap().to_owned())
                    .collect::<BTreeSet<_>>();
                assert_eq!(names, expected, "{label}");
            }
        }
    }
}

#[test]
fn spill_and_memory_merges_agree_on_ties_nulls_and_key_spellings() {
    let cursor = CursorColumn {
        field: "updated_at".into(),
        kind: CursorType::DateTime,
    };
    let row = |id: Value, at: Value, name: &str| json!({"id": id, "updated_at": at, "name": name});
    let at = json!("2024-01-01T00:00:00Z");
    let later = json!("2024-01-02T00:00:00Z");
    let rows = vec![
        // Cursor tie, same origin: the later position wins.
        (row(json!(1), at.clone(), "tie-first"), true),
        (row(json!(1), at.clone(), "tie-later"), true),
        // Cursor tie across origins: the current-run row wins.
        (row(json!(2), at.clone(), "committed"), false),
        (row(json!(2), at.clone(), "current"), true),
        // Null and missing cursors rank below a present one, even a committed one.
        (row(json!(3), later.clone(), "committed-present"), false),
        (row(json!(3), Value::Null, "current-null"), true),
        (json!({"id": 3, "name": "current-missing"}), true),
        // Two null cursors: the later position wins.
        (row(json!(4), Value::Null, "null-first"), true),
        (row(json!(4), Value::Null, "null-later"), true),
        // Integral spellings of one key share its identity; 1.5 is another key.
        (row(json!(5), at.clone(), "five"), true),
        (
            row(
                serde_json::from_str("5.0").unwrap(),
                at.clone(),
                "five-point-zero",
            ),
            true,
        ),
        (
            row(serde_json::from_str("5e0").unwrap(), at.clone(), "five-e"),
            true,
        ),
        (
            row(
                serde_json::from_str("1.5").unwrap(),
                at.clone(),
                "one-and-a-half",
            ),
            true,
        ),
        // String and number keys differ.
        (row(json!("5"), at.clone(), "string-five"), true),
        (row(json!(-0), at, "minus-zero"), true),
        (row(json!(0), later, "zero"), true),
    ];
    for (label, cursor) in [("with cursor", Some(&cursor)), ("without", None)] {
        assert_both_paths_agree(label, &rows, &id_key(), cursor);
        let reversed = rows.iter().rev().cloned().collect::<Vec<_>>();
        assert_both_paths_agree(label, &reversed, &id_key(), cursor);
    }
}

#[test]
fn spill_and_memory_merges_agree_on_composite_nested_keys() {
    let key = vec![vec!["id".into()], vec!["tenant".into(), "id".into()]];
    let rows = vec![
        (
            json!({"id":1,"tenant":"{\"id\":\"north\"}","value":"old","_runnel_record_json":"{}"}),
            false,
        ),
        (
            json!({"id":2,"value":"other","_runnel_record_json":"{\"tenant\":{\"id\":\"south\"}}"}),
            true,
        ),
        (
            json!({"id":1,"tenant":"{\"id\":\"north\"}","value":"new","_runnel_record_json":"{}"}),
            true,
        ),
        (
            json!({"id":1,"tenant":"{\"id\":\"south\"}","value":"other-tenant","_runnel_record_json":"{}"}),
            true,
        ),
    ];
    assert_both_paths_agree("composite", &rows, &key, None);
}

#[test]
fn spill_and_memory_merges_fail_alike() {
    let cursor = CursorColumn {
        field: "updated_at".into(),
        kind: CursorType::Integer,
    };
    // A missing or null key part.
    let missing = vec![(json!({"id": 1}), true), (json!({"name": "no id"}), true)];
    assert_both_paths_agree("missing key", &missing, &id_key(), None);
    let null = vec![(json!({"id": null}), true)];
    assert_both_paths_agree("null key", &null, &id_key(), None);
    // A cursor that does not parse fails even when its key never competes.
    let bad = vec![
        (json!({"id": 1, "updated_at": 1}), true),
        (json!({"id": 2, "updated_at": "x"}), true),
    ];
    assert_both_paths_agree("bad cursor", &bad, &id_key(), Some(&cursor));
    // The record and byte quotas.
    let rows = (0..10)
        .map(|id| (json!({"id": id}), true))
        .collect::<Vec<_>>();
    for (max_records, max_bytes) in [(9, 1 << 20), (10, 50), (10, 1 << 20)] {
        let memory =
            crate::deduplicate_ranked(rows.clone(), &id_key(), None, max_records, max_bytes);
        let spill = spilled_with(
            &rows,
            &id_key(),
            None,
            max_records,
            max_bytes,
            TINY,
            1 << 30,
        );
        assert_eq!(spill, memory, "{max_records} records, {max_bytes} bytes");
    }
    // An empty or blank key is a configuration error on both paths.
    for key in [vec![], vec![vec![]]] {
        let memory = crate::deduplicate_ranked(rows.clone(), &key, None, 100, 1 << 20);
        assert_eq!(memory, Err(ExecutionError::Configuration));
        assert_eq!(spilled(&rows, &key, None), memory);
    }
}

#[test]
fn a_spill_session_is_private_and_removed_when_dropped() {
    let root = scratch_root();
    let config = DedupSpill {
        dir: root.clone(),
        max_bytes: 1 << 20,
    };
    let mut session = SpillSession::create(&config, "run\nattempt").unwrap();
    let dir = session.dir().to_owned();
    assert_eq!(dir.parent(), Some(root.as_path()));
    let name = dir.file_name().unwrap().to_str().unwrap().to_owned();
    assert!(name.starts_with("runnel-dedup-"), "{name}");
    assert!(!name.contains("attempt"), "the ids are digested: {name}");
    // The same run and attempt in the same process never share a live directory: a second
    // session takes its own, and removes only its own.
    let second = SpillSession::create(&config, "run\nattempt").unwrap();
    let second_dir = second.dir().to_owned();
    assert_ne!(second_dir, dir);
    assert!(second_dir.exists());
    drop(second);
    assert!(!second_dir.exists());
    assert!(dir.exists());
    let mut file = session.create_file().unwrap();
    FrameWriter::open(&mut file)
        .unwrap()
        .write_row(&mut session, b"{\"id\":1}")
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&file.path), 0o600);
    }
    drop(session);
    assert!(!dir.exists());
    assert!(entries(&root).is_empty());
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn an_unusable_spill_directory_is_refused_with_its_own_error() {
    let root = scratch_root();
    let file = root.join("not-a-directory");
    fs::write(&file, b"x").unwrap();
    for config in [
        DedupSpill {
            dir: PathBuf::from("relative/spill"),
            max_bytes: 1 << 20,
        },
        DedupSpill {
            dir: root.join("missing"),
            max_bytes: 1 << 20,
        },
        DedupSpill {
            dir: file,
            max_bytes: 1 << 20,
        },
        DedupSpill {
            dir: root.clone(),
            max_bytes: 0,
        },
    ] {
        assert_eq!(
            SpillSession::create(&config, "run").err(),
            Some(ExecutionError::DedupSpillUnusable),
            "{config:?}"
        );
    }
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn spill_files_past_their_byte_cap_stop_the_merge_and_are_removed() {
    let rows = (0..200)
        .map(|id| (json!({"id": id, "name": "x".repeat(40)}), true))
        .collect::<Vec<_>>();
    // Each row is its own run, so the files outgrow a 1 KiB cap.
    assert_eq!(
        spilled_with(&rows, &id_key(), None, 1_000, 1 << 20, TINY, 1024),
        Err(ExecutionError::DedupSpillCapExceeded)
    );
    // The same rows fit a roomy cap, with the in-memory result.
    assert_eq!(
        spilled_with(&rows, &id_key(), None, 1_000, 1 << 20, TINY, 1 << 30),
        crate::deduplicate_ranked(rows.clone(), &id_key(), None, 1_000, 1 << 20)
    );
}

#[test]
fn the_merge_budget_is_a_quarter_of_the_limit_and_a_bounded_fan_in() {
    let budget = MergeBudget::for_limit(64 * 1024 * 1024);
    assert_eq!(budget.run_bytes, 16 * 1024 * 1024);
    assert_eq!(budget.fan_in, MAX_FAN_IN);
    let small = MergeBudget::for_limit(256 * 1024);
    assert_eq!(small.run_bytes, 64 * 1024);
    assert_eq!(small.fan_in, 4);
    assert_eq!(MergeBudget::for_limit(1).fan_in, 2);
}

#[derive(Clone, Default)]
struct Objects(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for Objects {
    fn put(&mut self, _path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push(data);
        Ok(objects.len() as u64)
    }
}

/// The one committed object of `rows`, as the sink of `format` writes it.
fn committed_object(format: DestinationFormat, schema: &Value, rows: &[Value]) -> Vec<u8> {
    let store = Objects::default();
    let limits = BatchLimits {
        records: 1_000,
        bytes: 1 << 20,
        upload_timeout: Duration::from_secs(1),
    };
    let names = (
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
    );
    match format {
        DestinationFormat::Avro => {
            let mut sink = AvroRecordSink::new(
                store.clone(),
                names.0,
                names.1,
                names.2,
                names.3,
                schema,
                limits,
            )
            .unwrap();
            sink.page(0, rows).unwrap();
            sink.finish().unwrap();
        }
        DestinationFormat::Parquet => {
            let mut sink = ParquetRecordSink::new(
                store.clone(),
                names.0,
                names.1,
                names.2,
                names.3,
                schema,
                limits,
            )
            .unwrap();
            sink.page(0, rows).unwrap();
            sink.finish().unwrap();
        }
        DestinationFormat::Csv => {
            let mut sink = CsvRecordSink::new(
                store.clone(),
                names.0,
                names.1,
                names.2,
                names.3,
                schema,
                limits,
            )
            .unwrap();
            sink.page(0, rows).unwrap();
            sink.finish().unwrap();
        }
        DestinationFormat::Orc => {
            let mut sink = OrcRecordSink::new(
                store.clone(),
                names.0,
                names.1,
                names.2,
                names.3,
                schema,
                limits,
            )
            .unwrap();
            sink.page(0, rows).unwrap();
            sink.finish().unwrap();
        }
        DestinationFormat::Jsonl => {
            let mut sink = JsonlRecordSink::new(
                store.clone(),
                names.0,
                names.1,
                names.2,
                names.3,
                schema,
                limits,
            )
            .unwrap();
            sink.page(0, rows).unwrap();
            sink.finish().unwrap();
        }
    }
    let mut objects = store.0.lock().unwrap().clone();
    assert_eq!(objects.len(), 1, "one committed object for one page");
    objects.remove(0)
}

#[test]
fn a_committed_object_spills_and_merges_the_same_winners_in_every_format() {
    let schema = json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    });
    let rows: Vec<Value> = (0..6)
        .map(
            |id| json!({"id": id, "name": format!("row, {id} \"q\""), "_runnel_record_json": "{}"}),
        )
        .collect();
    let mut first: Option<Vec<Value>> = None;
    for format in [
        DestinationFormat::Avro,
        DestinationFormat::Parquet,
        DestinationFormat::Csv,
        DestinationFormat::Orc,
        DestinationFormat::Jsonl,
    ] {
        let object = committed_object(format, &schema, &rows);
        let root = scratch_root();
        let config = DedupSpill {
            dir: root.clone(),
            max_bytes: 1 << 30,
        };
        let identity = format!("committed-{}", SCRATCH.fetch_add(1, Ordering::Relaxed));
        let mut spill = SpillState::new(SpillSession::create(&config, &identity).unwrap());
        let mut meter = RetainedMeter::new(usize::MAX);
        spill
            .spill_committed(
                format,
                &schema,
                0,
                object,
                1_000,
                1 << 20,
                &mut NoopDeduplicationProgress,
                &mut meter,
            )
            .unwrap();
        let mut out = Vec::new();
        let winners = spill
            .deduplicate_stream(
                0,
                &id_key(),
                None,
                1_000,
                &mut meter,
                &mut NoopDeduplicationProgress,
                &mut |_, row| {
                    out.push(row);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(winners, rows.len(), "{format:?}");
        assert_eq!(meter.used(), 0, "{format:?} releases every charge");
        drop(spill);
        assert!(entries(&root).is_empty(), "{format:?} removes its files");
        fs::remove_dir_all(&root).unwrap();
        match &first {
            None => first = Some(out),
            Some(expected) => assert_eq!(&out, expected, "{format:?}"),
        }
    }
    let first = first.unwrap();
    assert_eq!(first, rows);
}
