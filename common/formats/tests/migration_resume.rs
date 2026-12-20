//! The resume of an object-store migration with the real Avro encoder, in memory.
//!
//! A migration that stopped after it stored a rewritten part is run again: it rewrites the part a
//! second time, and the store accepts a part that exists already only when it holds exactly those
//! bytes (`write_part` in `runnel-core` verifies it by its digest). The core tests rewrite with a
//! function of fixed bytes; this one uses `rename_columns` on parts the Avro sink wrote, whose
//! container header and sync marker the Avro library draws at random. Without a rewrite that is the
//! same bytes every time, the second attempt fails on the part the first stored and the destination
//! stays under version 2.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_core::commit::store_contract::MemoryObjectStore;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, ObjectMigration, ObjectRef,
    POINTER_SCHEMA_VERSION, STEPS, Step, StreamView, migrate_object_streams, migrated_part_path,
    pointer_path, record_output_schema, step_from,
};
use runnel_core::execution::{
    CompletingRecordSink, Compression, ExecutionError, ObjectPort, RecordSink,
};
use runnel_core::mapping::{OutputIdentity, schema_document_identity};
use runnel_formats::{AvroRecordSink, BatchLimits, rename_columns};
use serde_json::{Value, json};

const T: Duration = Duration::from_secs(5);
const PIPELINE: &str = "p";

/// The parts a sink stored, with their paths.
type StoredParts = Vec<(String, Vec<u8>)>;

#[derive(Clone, Default)]
struct Collected(Arc<Mutex<StoredParts>>);

impl ObjectPort for Collected {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut all = self.0.lock().unwrap();
        all.push((path.to_owned(), data));
        Ok(all.len() as u64)
    }
}

fn schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "name"],
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
    })
}

/// The Avro parts a run of this build writes: two streams, so more than one part.
fn current_parts() -> StoredParts {
    let collected = Collected::default();
    let inspect = collected.clone();
    let mut sink = AvroRecordSink::new(
        collected,
        "base".into(),
        "pipeline".into(),
        "run".into(),
        "attempt".into(),
        &schema(),
        BatchLimits {
            records: 2,
            bytes: 1024 * 1024,
            upload_timeout: Duration::from_secs(5),
        },
    )
    .unwrap();
    sink.page(
        0,
        &[
            json!({"id": 1, "name": "Ada", "_runnel_record_json": "{\"a\":1}"}),
            json!({"id": 2, "name": "Grace", "_runnel_record_json": "{}"}),
            json!({"id": 3, "name": "Linus", "_runnel_record_json": "{\"n\":3}"}),
        ],
    )
    .unwrap();
    sink.page(
        2,
        &[json!({"id": 10, "name": "Edsger", "_runnel_record_json": "{\"x\":true}"})],
    )
    .unwrap();
    sink.finish().unwrap();
    let stored = inspect.0.lock().unwrap();
    stored
        .iter()
        .filter(|(path, _)| path.ends_with(".avro"))
        .cloned()
        .collect()
}

fn rewrite_part(path: &str, bytes: &[u8], step: &Step) -> Result<(Vec<u8>, u64), CommitError> {
    rename_columns(path, bytes, step.renames, step.to, Compression::Default)
        .map_err(|_| CommitError::InvalidPreparedOutput)
}

/// The store of a version 2 destination and the parts it holds, with their bytes.
type V2Destination = (MemoryObjectStore, Vec<(ObjectRef, Vec<u8>)>);

/// What the release before the version record left: the parts of `parts` under the retired column
/// name, in a store whose pointer names them, with the schema document of their identity.
fn v2_destination(parts: &[(String, Vec<u8>)]) -> V2Destination {
    let mut store = MemoryObjectStore::default();
    let (old, new) = STEPS[0].renames[0];
    let document = json!({
        "mapping_policy": format!("{}x-in-{old};y", STEPS[0].policy.0),
        "columns": ["id"],
    });
    let identity = OutputIdentity {
        schema: schema_document_identity(&document).unwrap(),
        format: "avro".into(),
    };
    record_output_schema(&mut store, PIPELINE, &identity, &document, T).unwrap();
    let mut written = Vec::new();
    for (path, bytes) in parts {
        let (retired, records) = rename_columns(
            path,
            bytes,
            &[(new, old)],
            STEPS[0].from,
            Compression::Default,
        )
        .unwrap();
        let generation = store.put(path, retired.clone(), T).unwrap();
        written.push((
            ObjectRef {
                path: path.clone(),
                generation,
                sha256: runnel_core::digest::sha256_hex(&retired),
                bytes: retired.len() as u64,
                records,
            },
            retired,
        ));
    }
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    };
    pointer.streams.insert(
        "items".into(),
        StreamView {
            identity,
            objects: written.iter().map(|(object, _)| object.clone()).collect(),
            segments: Vec::new(),
            identity_reset: false,
            previous_identities: Vec::new(),
        },
    );
    let swapped = store
        .compare_and_swap(
            &pointer_path(PIPELINE),
            None,
            serde_json::to_vec(&pointer).unwrap(),
            T,
        )
        .unwrap();
    assert!(matches!(swapped, CasResult::Written { .. }));
    (store, written)
}

fn migrate(store: &mut MemoryObjectStore) -> Result<ObjectMigration, CommitError> {
    let mut objects = store.clone();
    let mut rewrite = rewrite_part;
    migrate_object_streams(
        store,
        &mut objects,
        PIPELINE,
        step_from(2).unwrap(),
        &mut rewrite,
        false,
        T,
    )
}

fn snapshot(store: &mut MemoryObjectStore) -> Vec<(String, u64)> {
    let mut all = store
        .list_objects("", 10_000, T)
        .unwrap()
        .into_iter()
        .map(|object| (object.path, object.generation))
        .collect::<Vec<_>>();
    all.sort();
    all
}

fn pointer(store: &mut MemoryObjectStore) -> CommitPointer {
    let object = store.read(&pointer_path(PIPELINE), T).unwrap().unwrap();
    serde_json::from_slice(&object.bytes).unwrap()
}

/// The migration finished: every part rewritten under its new name and readable as Avro with its
/// rows, the old parts gone, and a second migration changing nothing.
fn assert_migrated(store: &mut MemoryObjectStore, old: &[(ObjectRef, Vec<u8>)]) {
    let view = pointer(store).streams["items"].clone();
    assert_eq!(view.objects.len(), old.len());
    for (new, (before, _)) in view.objects.iter().zip(old) {
        assert_eq!(new.path, migrated_part_path(&before.path, 3));
        assert_eq!(new.records, before.records);
        store.verify_output(new, T).unwrap();
        let bytes = store.read_output(new, 1 << 20, T).unwrap();
        let rows = apache_avro::Reader::new(bytes.as_slice())
            .unwrap()
            .map(Result::unwrap)
            .count();
        assert_eq!(rows as u64, new.records);
        assert!(
            store.read(&before.path, T).unwrap().is_none(),
            "the superseded part {} is deleted",
            before.path
        );
    }
    let settled = snapshot(store);
    let again = migrate(store).unwrap();
    assert!(again.streams[0].already_current, "{again:?}");
    assert_eq!(snapshot(store), settled, "a second migration wrote");
}

#[test]
fn an_avro_migration_stopped_after_storing_one_part_finishes_on_the_next_run() {
    let (mut store, old) = v2_destination(&current_parts());
    assert!(old.len() >= 2, "the destination holds more than one part");
    // The first attempt stored the first part and stopped: the same rewrite, made in another call.
    let (stored, _) = rewrite_part(&old[0].0.path, &old[0].1, step_from(2).unwrap()).unwrap();
    store
        .put(&migrated_part_path(&old[0].0.path, 3), stored, T)
        .unwrap();

    let report = migrate(&mut store).expect("the second attempt finishes");
    assert_eq!(report.streams[0].parts_rewritten, old.len() as u64);
    assert_eq!(report.streams[0].parts_deleted, old.len() as u64);
    assert_migrated(&mut store, &old);
}

#[test]
fn an_avro_migration_stopped_after_storing_every_part_finishes_on_the_next_run() {
    let (mut store, old) = v2_destination(&current_parts());
    for (object, bytes) in &old {
        let (stored, _) = rewrite_part(&object.path, bytes, step_from(2).unwrap()).unwrap();
        store
            .put(&migrated_part_path(&object.path, 3), stored, T)
            .unwrap();
    }
    let report = migrate(&mut store).expect("the second attempt finishes");
    assert_eq!(report.streams[0].parts_rewritten, old.len() as u64);
    assert_migrated(&mut store, &old);
}
