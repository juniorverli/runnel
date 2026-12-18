//! Explicitly opted-in external engine qualification, using only verified captured bytes.
use super::*;
use runnel_core::mapping::OutputIdentity;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};

const MAX_OBJECTS: u64 = 32;
const MAX_INPUT: u64 = 32 * MAX_BYTES as u64;
const MAX_RECORDS: u64 = 32;

struct Export {
    dir: PathBuf,
    files: Vec<PathBuf>,
    refs: Vec<ObjectRef>,
}

impl Drop for Export {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

// This is deliberately a fixture adapter, not a production object-store reader. No
// directory listing supplies query inputs, and failures discard every partial file.
fn with_capture<T>(
    store: &mut Store,
    identity: &OutputIdentity,
    max_objects: u64,
    query: impl FnOnce(&Export) -> T,
) -> Result<T, CommitError> {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "runnel-duckdb-capture-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).map_err(|_| CommitError::StoreFailure)?;
    let mut export = Export {
        dir,
        files: Vec::new(),
        refs: Vec::new(),
    };
    let mut bytes = 0_u64;
    let mut records = 0_u64;
    let found = visit_stream_view_for_read(
        store,
        "conn",
        STREAM,
        TIMEOUT,
        |store, actual, refs, history| {
            if actual != identity {
                return Err(CommitError::InvalidPreparedOutput);
            }
            for reference in refs {
                history.check()?;
                if export.refs.len() as u64 >= max_objects || reference.bytes > MAX_BYTES as u64 {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                bytes = bytes
                    .checked_add(reference.bytes)
                    .filter(|n| *n <= MAX_INPUT)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                records = records
                    .checked_add(reference.records)
                    .filter(|n| *n <= MAX_RECORDS)
                    .ok_or(CommitError::InvalidPreparedOutput)?;
                let data = history.complete(store.read_output(
                    reference,
                    MAX_BYTES,
                    history.timeout(TIMEOUT)?,
                ))?;
                let path = export
                    .dir
                    .join(format!("part-{:04}.parquet", export.files.len()));
                std::fs::write(&path, data).map_err(|_| CommitError::StoreFailure)?;
                history.check()?;
                export.files.push(path);
                export.refs.push(reference.clone());
            }
            Ok(())
        },
    )?;
    if !found || export.files.is_empty() {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(query(&export))
}

fn sql_string(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn sql(engine: &Path, export: &Export, projection: &str, predicate: &str) -> Vec<Value> {
    let files = export
        .files
        .iter()
        .map(|path| sql_string(path.to_str().unwrap()))
        .collect::<Vec<_>>()
        .join(",");
    let statement = format!(
        "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; \
         SELECT {projection} FROM read_parquet([{files}], hive_partitioning=false) {predicate}"
    );
    let result = Command::new(engine)
        .args(["-no-init", "-batch", "-bail", "-json", "-c", &statement])
        .output()
        .expect("start DuckDB");
    assert!(
        result.status.success(),
        "DuckDB failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let output = String::from_utf8(result.stdout).unwrap();
    if output.trim().is_empty() {
        Vec::new()
    } else {
        serde_json::from_str(&output).unwrap()
    }
}

fn sorted_without_date(mut rows: Vec<Value>) -> Vec<String> {
    let mut rows = rows
        .drain(..)
        .map(|mut row| {
            row.as_object_mut().unwrap().remove(PARTITION_COLUMN);
            serde_json::to_string(&row).unwrap()
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

fn capture_rows(
    store: &mut Store,
    target: &runnel_core::ValidatedConfiguration,
    engine: &Path,
    partitioned: bool,
    hidden: &[String],
) -> Vec<Value> {
    with_capture(
        store,
        target.plan.output_identity_of(0).unwrap(),
        MAX_OBJECTS,
        |export| {
            for path in hidden {
                assert!(store_contains_reference_excluded(export, path));
            }
            let rows = sql(engine, export, "*", "");
            if partitioned {
                let types = sql(
                    engine,
                    export,
                    "DISTINCT typeof(_runnel_partition_date) AS kind",
                    "",
                );
                assert_eq!(types, vec![json!({"kind":"DATE"})]);
            }
            rows
        },
    )
    .unwrap()
}

fn store_contains_reference_excluded(export: &Export, path: &str) -> bool {
    export.refs.iter().all(|reference| reference.path != path)
}

#[test]
fn capture_refuses_bad_output_without_running_query() {
    let mut store = Store::new("duckdb-refusal");
    let project = Project::new("duckdb-refusal", "parquet", "append", true, true);
    let loaded = project.load().unwrap();
    run(
        &loaded,
        &mut store,
        "extract",
        "original",
        &mut Http::rows(vec![
            json!({"id":1,"revision":1,"modified":"2026-11-01T00:00:00Z"}),
            json!({"id":2,"revision":2,"modified":"2026-11-02T00:00:00Z"}),
        ]),
        &mut Time::new("2026-10-31T23:59:59Z"),
        &NeverCancelled,
    )
    .unwrap();
    let visible = store.visible();
    assert!(visible.objects.len() >= 2);
    let identity = loaded.plan.output_identity_of(0).unwrap();
    let mut queries = 0;
    assert!(with_capture(&mut store, identity, 1, |_| queries += 1).is_err());
    let reference = &visible.objects[1];
    let original = store.replace_for_test(&reference.path, None).unwrap();
    assert!(with_capture(&mut store, identity, MAX_OBJECTS, |_| queries += 1).is_err());
    let mut wrong = original.clone();
    wrong.generation += 1;
    store.replace_for_test(&reference.path, Some(wrong));
    assert!(with_capture(&mut store, identity, MAX_OBJECTS, |_| queries += 1).is_err());
    let mut corrupt = original.clone();
    corrupt.bytes.push(0);
    store.replace_for_test(&reference.path, Some(corrupt));
    assert!(with_capture(&mut store, identity, MAX_OBJECTS, |_| queries += 1).is_err());
    store.replace_for_test(&reference.path, Some(original));
    let pointer_path = "pipelines/conn/commit-pointer.json";
    let original_pointer = store.replace_for_test(pointer_path, None).unwrap();
    let mut pointer = decode_pointer(&original_pointer.bytes).unwrap();
    pointer.schema_version = pointer
        .schema_version
        .max(POINTER_SCHEMA_VERSION_VIEW_SEGMENTS);
    let digest = "0".repeat(64);
    pointer
        .streams
        .get_mut(STREAM)
        .unwrap()
        .segments
        .push(ViewSegmentRef {
            path: view_segment_path("conn", &digest),
            generation: 1,
            sha256: digest,
            bytes: 100,
            objects: 1,
        });
    let mut missing_segment = original_pointer.clone();
    missing_segment.bytes = serde_json::to_vec(&pointer).unwrap();
    store.replace_for_test(pointer_path, Some(missing_segment));
    assert!(with_capture(&mut store, identity, MAX_OBJECTS, |_| queries += 1).is_err());

    let segment = ViewSegment {
        schema_version: VIEW_SEGMENT_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        stream: STREAM.into(),
        objects: vec![visible.objects[0].clone()],
    };
    let bytes = serde_json::to_vec(&segment).unwrap();
    let digest = hex::encode(Sha256::digest(&bytes));
    let segment_path = view_segment_path("conn", &digest);
    let generation = store
        .create_immutable(&segment_path, bytes, TIMEOUT)
        .unwrap();
    pointer.streams.get_mut(STREAM).unwrap().segments[0] = ViewSegmentRef {
        path: segment_path.clone(),
        generation,
        sha256: digest,
        bytes: store
            .read(&segment_path, TIMEOUT)
            .unwrap()
            .unwrap()
            .bytes
            .len() as u64,
        objects: 1,
    };
    let mut corrupted_segment = store.replace_for_test(&segment_path, None).unwrap();
    corrupted_segment.bytes.push(0);
    store.replace_for_test(&segment_path, Some(corrupted_segment));
    let mut corrupt_pointer = original_pointer.clone();
    corrupt_pointer.bytes = serde_json::to_vec(&pointer).unwrap();
    store.replace_for_test(pointer_path, Some(corrupt_pointer));
    assert!(with_capture(&mut store, identity, MAX_OBJECTS, |_| queries += 1).is_err());
    store.replace_for_test(pointer_path, Some(original_pointer));
    assert_eq!(queries, 0);
}
