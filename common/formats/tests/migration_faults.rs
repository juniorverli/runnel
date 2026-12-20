//! A migration of an object store that stops at any store call, with the real encoders of the four
//! formats, in memory.
//!
//! The destination is made of parts the writers of this build wrote (Parquet, Avro, CSV, ORC) and
//! that `rename_columns` turned back into what version 2 wrote: two streams, four parts, and a
//! history that names them. A first migration runs without a fault to count its store calls, and
//! then it runs again once for every call: the call fails before it takes effect (the process died
//! there), or fails after it took effect (the store did what was asked and the answer was lost). That
//! covers a stop after some parts were moved, after all of them, between the swap of the pointer and
//! the deletion of the superseded parts, and in the middle of that deletion.
//!
//! At the moment of the fault, and again after each interrupted attempt, every view must still be
//! readable whole, on one side of the migration: all its parts verify, are the parts of version 2
//! or all the parts of version 3, hold the rows the destination holds, and its identity's schema
//! document is there. After the migration that finishes the work, the destination is what an
//! uninterrupted migration leaves: each part under its new name with the bytes of the rewrite, every
//! row of every part there once, the history naming the parts that took the place of the old ones,
//! the old parts gone, no object that an uninterrupted migration would not have written, and a
//! second migration that changes nothing.
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use runnel_core::commit::store_contract::MemoryObjectStore;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, CommittedRun, ListedObject,
    ObjectMigration, ObjectRef, POINTER_SCHEMA_VERSION, STEPS, SourceSyncMode, Step, StreamView,
    VersionedObject, WriteMode, migrate_object_streams, migrated_part_path, pointer_path,
    read_schema_document, record_output_schema, step_from,
};
use runnel_core::execution::{Compression, ExecutionError, ObjectPort, RecordSink};
use runnel_core::mapping::{Mapper, OutputIdentity, RecordContext, schema_document_identity};
use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN, conformance};
use runnel_formats::{
    AvroRecordSink, BatchLimits, CsvRecordSink, OrcRecordSink, ParquetRecordSink, rename_columns,
};
use serde_json::{Value, json};

const T: Duration = Duration::from_secs(5);
const PIPELINE: &str = "p";
const FORMATS: [&str; 4] = ["parquet", "avro", "csv", "orc"];
/// The parts of the two streams: `items` holds three, `events` one.
const STREAMS: [(&str, usize); 2] = [("items", 3), ("events", 1)];

// ---- the store that fails at one call -------------------------------------------------------------

/// When the store fails: the call with this index, counted from the last `arm`, and whether the
/// call takes effect before it reports the failure.
#[derive(Default)]
struct Plan {
    calls: usize,
    fail_at: Option<usize>,
    after_effect: bool,
}

enum Strike {
    Proceed,
    Before,
    After,
}

/// A handle to the shared in-memory store that counts every call of the control and object ports
/// and fails the one the plan names. Clones share the store and the plan, as the two ports of one
/// destination share one bucket.
#[derive(Clone)]
struct Faulty {
    inner: MemoryObjectStore,
    plan: Arc<Mutex<Plan>>,
}

impl Faulty {
    fn new(inner: MemoryObjectStore) -> Self {
        Self {
            inner,
            plan: Arc::default(),
        }
    }

    fn plan(&self) -> MutexGuard<'_, Plan> {
        self.plan.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Fails the call with index `fail_at` of the next migration.
    fn arm(&self, fail_at: usize, after_effect: bool) {
        let mut plan = self.plan();
        *plan = Plan {
            calls: 0,
            fail_at: Some(fail_at),
            after_effect,
        };
    }

    /// Fails nothing, and counts from zero.
    fn disarm(&self) {
        *self.plan() = Plan::default();
    }

    fn calls(&self) -> usize {
        self.plan().calls
    }

    fn strike(&self) -> Strike {
        let mut plan = self.plan();
        let index = plan.calls;
        plan.calls += 1;
        match plan.fail_at {
            Some(at) if at == index && plan.after_effect => Strike::After,
            Some(at) if at == index => Strike::Before,
            _ => Strike::Proceed,
        }
    }
}

impl CommitControlPort for Faulty {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        match self.strike() {
            Strike::Proceed => self.inner.read(path, timeout),
            _ => Err(CommitError::StoreFailure),
        }
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.strike() {
            Strike::Proceed => self.inner.create_immutable(path, bytes, timeout),
            Strike::Before => Err(CommitError::StoreFailure),
            Strike::After => {
                let _ = self.inner.create_immutable(path, bytes, timeout);
                Err(CommitError::StoreFailure)
            }
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        match self.strike() {
            Strike::Proceed => {
                self.inner
                    .compare_and_swap(path, expected_generation, bytes, timeout)
            }
            Strike::Before => Err(CommitError::StoreFailure),
            Strike::After => {
                let _ = self
                    .inner
                    .compare_and_swap(path, expected_generation, bytes, timeout);
                Err(CommitError::StoreFailure)
            }
        }
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        match self.strike() {
            Strike::Proceed => self.inner.verify_output(object, timeout),
            _ => Err(CommitError::StoreFailure),
        }
    }

    fn collects_objects(&self) -> bool {
        true
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        match self.strike() {
            Strike::Proceed => self.inner.list_objects(prefix, max_objects, timeout),
            _ => Err(CommitError::StoreFailure),
        }
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        match self.strike() {
            Strike::Proceed => self
                .inner
                .delete_object_generation(path, generation, timeout),
            Strike::Before => Err(CommitError::StoreFailure),
            Strike::After => {
                let _ = self
                    .inner
                    .delete_object_generation(path, generation, timeout);
                Err(CommitError::StoreFailure)
            }
        }
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        match self.strike() {
            Strike::Proceed => self.inner.read_output(object, max_bytes, timeout),
            _ => Err(CommitError::StoreFailure),
        }
    }
}

impl ObjectPort for Faulty {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        match self.strike() {
            Strike::Proceed => self.inner.put(path, data, timeout),
            Strike::Before => Err(ExecutionError::Sink),
            Strike::After => {
                let _ = self.inner.put(path, data, timeout);
                Err(ExecutionError::Sink)
            }
        }
    }
}

// ---- the parts of each format ---------------------------------------------------------------------

#[derive(Clone, Default)]
struct Collected(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for Collected {
    fn put(&mut self, _: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.push(data);
        Ok(all.len() as u64)
    }
}

/// One file of `format` that this build writes: the conformance records, mapped under `context`.
fn current_part(format: &str, context: &RecordContext) -> Vec<u8> {
    let mapper = Mapper::compile_with_metadata(&conformance::schema(), format).unwrap();
    let rows: Vec<Value> = conformance::records()
        .iter()
        .enumerate()
        .map(|(index, record)| {
            mapper
                .map_record_with_context(0, index, record, context, &[])
                .unwrap()
        })
        .collect();
    let store = Collected::default();
    let inspect = store.clone();
    let (base, pipeline, run, attempt) = (
        "base".to_owned(),
        context.pipeline_id.clone(),
        context.run_id.clone(),
        context.attempt_id.clone(),
    );
    let limits = BatchLimits {
        records: 100,
        bytes: 1024 * 1024,
        upload_timeout: Duration::from_secs(5),
    };
    match format {
        "parquet" => {
            let mut sink = ParquetRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        "avro" => {
            let mut sink = AvroRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        "csv" => {
            let mut sink = CsvRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        "orc" => {
            let mut sink = OrcRecordSink::new(
                store,
                base,
                pipeline,
                run,
                attempt,
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }
        other => panic!("{other} has no writer"),
    }
    let objects = inspect.0.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(objects.len(), 1, "{format} wrote one file");
    objects[0].clone()
}

/// The column names of a file of `format` and the number of rows it holds, read with the library
/// of the format and not with this crate's decoders.
fn inspect(format: &str, bytes: &[u8]) -> (Vec<String>, u64) {
    match format {
        "parquet" => {
            let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                Bytes::from(bytes.to_vec()),
            )
            .unwrap();
            let names = builder
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
            let rows = builder.metadata().file_metadata().num_rows();
            (names, u64::try_from(rows).unwrap())
        }
        "avro" => {
            let reader = apache_avro::Reader::new(bytes).unwrap();
            let mut names = Vec::new();
            let mut rows = 0_u64;
            for value in reader {
                if let apache_avro::types::Value::Record(fields) = value.unwrap() {
                    if rows == 0 {
                        names = fields.into_iter().map(|(name, _)| name).collect();
                    }
                    rows += 1;
                }
            }
            (names, rows)
        }
        "csv" => {
            let mut reader = csv::ReaderBuilder::new().from_reader(bytes);
            let names = reader
                .headers()
                .unwrap()
                .iter()
                .map(str::to_owned)
                .collect();
            let mut rows = 0_usize;
            for record in reader.records() {
                record.unwrap();
                rows += 1;
            }
            (names, rows as u64)
        }
        "orc" => {
            let reader =
                orc_rust::arrow_reader::ArrowReaderBuilder::try_new(Bytes::from(bytes.to_vec()))
                    .unwrap()
                    .build();
            let mut names = Vec::new();
            let mut rows = 0_u64;
            for batch in reader {
                let batch = batch.unwrap();
                names = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect();
                rows += batch.num_rows() as u64;
            }
            (names, rows)
        }
        other => panic!("{other} has no reader"),
    }
}

// ---- the destination ------------------------------------------------------------------------------

/// One part of the destination of version 2.
#[derive(Clone)]
struct Old {
    stream: &'static str,
    object: ObjectRef,
    /// What the migration stores under the new name.
    new_path: String,
    new_bytes: Vec<u8>,
    new_records: u64,
}

/// The destination of one format: the store as the release before the version record left it, and
/// the parts it holds.
struct Destination {
    format: &'static str,
    store: MemoryObjectStore,
    parts: Vec<Old>,
}

fn rewrite_part(path: &str, bytes: &[u8], step: &Step) -> Result<(Vec<u8>, u64), CommitError> {
    rename_columns(path, bytes, step.renames, step.to, Compression::Default)
        .map_err(|_| CommitError::InvalidPreparedOutput)
}

/// The parts of `format` as version 2 wrote them: `(stream, path, bytes, records)`. The parts of a
/// stream differ by their run id, so their bytes and their raw ids differ.
fn version_two_parts(format: &str) -> Vec<(&'static str, String, Vec<u8>, u64)> {
    let (old, new) = STEPS[0].renames[0];
    let mut parts = Vec::new();
    let mut run = 0;
    for (stream, count) in STREAMS {
        for number in 0..count {
            run += 1;
            let context = RecordContext {
                run_id: format!("run-{run}"),
                attempt_id: format!("attempt-{run}"),
                ..conformance::context()
            };
            let current = current_part(format, &context);
            let path = format!("pipelines/{PIPELINE}/out/{stream}/part-{number:05}.{format}");
            let (retired, records) = rename_columns(
                &path,
                &current,
                &[(new, old)],
                STEPS[0].from,
                Compression::Default,
            )
            .unwrap();
            parts.push((stream, path, retired, records));
        }
    }
    parts
}

/// A destination of version 2 holding `parts`, with a history of one run for each part.
fn version_two_destination(
    format: &'static str,
    parts: &[(&'static str, String, Vec<u8>, u64)],
) -> Destination {
    let mut store = MemoryObjectStore::default();
    let (old, _) = STEPS[0].renames[0];
    let document = json!({
        "mapping_policy": format!("{}x-in-{old};y", STEPS[0].policy.0),
        "columns": ["id"],
    });
    let identity = OutputIdentity {
        schema: schema_document_identity(&document).unwrap(),
        format: format.into(),
    };
    record_output_schema(&mut store, PIPELINE, &identity, &document, T).unwrap();
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    };
    let mut written = Vec::new();
    for (index, (stream, path, bytes, records)) in parts.iter().enumerate() {
        let generation = store.put(path, bytes.clone(), T).unwrap();
        let object = ObjectRef {
            path: path.clone(),
            generation,
            sha256: runnel_core::digest::sha256_hex(bytes),
            bytes: bytes.len() as u64,
            records: *records,
        };
        let (new_bytes, new_records) =
            rewrite_part(path, bytes, step_from(2).unwrap()).expect("the part is rewritten");
        written.push(Old {
            stream,
            object: object.clone(),
            new_path: migrated_part_path(path, 3),
            new_bytes,
            new_records,
        });
        let view = pointer
            .streams
            .entry((*stream).to_owned())
            .or_insert_with(|| StreamView {
                identity: identity.clone(),
                objects: Vec::new(),
                segments: Vec::new(),
                identity_reset: false,
                previous_identities: Vec::new(),
            });
        view.objects.push(object.clone());
        pointer.history.push(CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: format!("run-{}", index + 1),
            attempt_id: "a".into(),
            stream: (*stream).to_owned(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::FullRefresh,
            objects: vec![object],
            prepared_record: None,
        });
    }
    let swapped = store
        .compare_and_swap(
            &pointer_path(PIPELINE),
            None,
            serde_json::to_vec(&pointer).unwrap(),
            T,
        )
        .unwrap();
    assert!(matches!(swapped, CasResult::Written { .. }));
    Destination {
        format,
        store,
        parts: written,
    }
}

fn migrate(control: &Faulty) -> Result<ObjectMigration, CommitError> {
    let mut store = control.clone();
    let mut objects = control.clone();
    let mut rewrite = rewrite_part;
    migrate_object_streams(
        &mut store,
        &mut objects,
        PIPELINE,
        step_from(2).unwrap(),
        &mut rewrite,
        false,
        T,
    )
}

fn pointer(store: &mut MemoryObjectStore) -> CommitPointer {
    let object = store.read(&pointer_path(PIPELINE), T).unwrap().unwrap();
    serde_json::from_slice(&object.bytes).unwrap()
}

fn listing(store: &mut MemoryObjectStore) -> Vec<(String, u64)> {
    let mut all: Vec<(String, u64)> = store
        .list_objects("", 100_000, T)
        .unwrap()
        .into_iter()
        .map(|object| (object.path, object.generation))
        .collect();
    all.sort();
    all
}

fn paths(store: &mut MemoryObjectStore) -> BTreeSet<String> {
    listing(store).into_iter().map(|(path, _)| path).collect()
}

/// Which side of the migration a part is on.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Side {
    Two,
    Three,
}

/// Every part a view or the history names verifies and holds its rows, and says which side of the
/// migration it is on by the name of its payload column.
fn side_of(destination: &mut Destination, object: &ObjectRef) -> Side {
    let store = &mut destination.store;
    store
        .verify_output(object, T)
        .unwrap_or_else(|error| panic!("{} does not verify: {error:?}", object.path));
    let bytes = store.read_output(object, 64 << 20, T).unwrap();
    let (names, rows) = inspect(destination.format, &bytes);
    assert_eq!(rows, object.records, "{} holds other rows", object.path);
    let retired = names.iter().any(|name| name == RETIRED_PAYLOAD_COLUMN);
    let current = names.iter().any(|name| name == PAYLOAD_COLUMN);
    match (retired, current) {
        (true, false) => Side::Two,
        (false, true) => Side::Three,
        _ => panic!("{} has the columns {names:?}", object.path),
    }
}

/// The destination is readable whole at this moment, on one side of the migration for each view:
/// every part of a view and of the history verifies, a view's parts are all of version 2 or all of
/// version 3 and hold the rows the destination holds, and the schema document of the view's
/// identity is stored.
fn assert_readable(destination: &mut Destination, when: &str) {
    let found = pointer(&mut destination.store);
    for (stream, expected) in STREAMS {
        let view = &found.streams[stream];
        assert_eq!(view.objects.len(), expected, "{when}: {stream}");
        let sides: BTreeSet<_> = view
            .objects
            .iter()
            .map(|object| format!("{:?}", side_of(destination, object)))
            .collect();
        assert_eq!(sides.len(), 1, "{when}: {stream} mixes sides: {sides:?}");
        let records: u64 = view.objects.iter().map(|object| object.records).sum();
        let held: u64 = destination
            .parts
            .iter()
            .filter(|part| part.stream == stream)
            .map(|part| part.object.records)
            .sum();
        assert_eq!(records, held, "{when}: {stream} lost or repeats rows");
        let document =
            read_schema_document(&mut destination.store, PIPELINE, &view.identity.schema, T)
                .unwrap();
        assert!(
            document.is_some(),
            "{when}: the schema document of {stream} is missing"
        );
    }
    for run in &found.history {
        for object in &run.objects {
            side_of(destination, object);
        }
    }
}

/// The migration is finished: each part under its new name with the bytes of the rewrite and its
/// rows, in the order it had, the history naming the parts that took the place of the old ones, and
/// the old parts gone.
fn assert_migrated(destination: &mut Destination, when: &str) {
    let found = pointer(&mut destination.store);
    for (stream, _) in STREAMS {
        let expected: Vec<Old> = destination
            .parts
            .iter()
            .filter(|part| part.stream == stream)
            .cloned()
            .collect();
        let view = &found.streams[stream];
        assert_eq!(
            view.objects
                .iter()
                .map(|object| object.path.as_str())
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|part| part.new_path.as_str())
                .collect::<Vec<_>>(),
            "{when}: {stream}"
        );
        for (object, part) in view.objects.iter().zip(&expected) {
            assert_eq!(object.records, part.new_records, "{when}: {}", object.path);
            assert_eq!(side_of(destination, object), Side::Three, "{when}");
            let bytes = destination.store.read_output(object, 64 << 20, T).unwrap();
            assert_eq!(bytes, part.new_bytes, "{when}: {}", object.path);
        }
    }
    let migrated: Vec<String> = destination
        .parts
        .iter()
        .map(|part| part.new_path.clone())
        .collect();
    for run in &found.history {
        for object in &run.objects {
            assert!(
                migrated.contains(&object.path),
                "{when}: the history names {}",
                object.path
            );
            assert_eq!(side_of(destination, object), Side::Three, "{when}");
        }
    }
    for part in &destination.parts {
        assert!(
            destination
                .store
                .read(&part.object.path, T)
                .unwrap()
                .is_none(),
            "{when}: the superseded part {} is not deleted",
            part.object.path
        );
    }
}

/// What an uninterrupted migration of `format` leaves: the paths of the store, and how many store
/// calls it made.
fn uninterrupted(format: &'static str) -> (BTreeSet<String>, usize) {
    let mut destination = version_two_destination(format, &version_two_parts(format));
    let control = Faulty::new(destination.store.clone());
    let report = migrate(&control).expect("an uninterrupted migration finishes");
    let calls = control.calls();
    assert_eq!(report.streams.len(), STREAMS.len());
    for stream in &report.streams {
        assert_eq!(stream.parts_deleted, stream.parts, "{stream:?}");
        assert_eq!(stream.parts_kept, 0, "{stream:?}");
    }
    assert_migrated(&mut destination, "uninterrupted");
    (paths(&mut destination.store), calls)
}

/// The migration that finishes the work after the faults: it succeeds, leaves what the
/// uninterrupted migration leaves, and a second one changes nothing.
fn finish(destination: &mut Destination, control: &Faulty, golden: &BTreeSet<String>, when: &str) {
    control.disarm();
    migrate(control)
        .unwrap_or_else(|error| panic!("{when}: the migration does not finish: {error:?}"));
    assert_migrated(destination, when);
    assert_eq!(
        &paths(&mut destination.store),
        golden,
        "{when}: the destination holds other objects than an uninterrupted migration leaves"
    );
    let settled = listing(&mut destination.store);
    control.disarm();
    let again = migrate(control)
        .unwrap_or_else(|error| panic!("{when}: a second migration fails: {error:?}"));
    assert!(
        again.streams.iter().all(|stream| stream.already_current),
        "{when}: {again:?}"
    );
    assert_eq!(again.pointer_generation, None, "{when}");
    assert_eq!(
        listing(&mut destination.store),
        settled,
        "{when}: a second migration wrote"
    );
}

/// Stops the migration at every store call, before and after the call takes effect, and finishes it.
fn a_migration_stopped_at_every_store_call_is_finished_by_the_next_one(format: &'static str) {
    let (golden, total) = uninterrupted(format);
    assert!(
        total > 20,
        "{format}: the migration made {total} store calls, too few to cover its steps"
    );
    let parts = version_two_parts(format);
    let mut interrupted = 0;
    for after_effect in [false, true] {
        for at in 0..total {
            let when = format!(
                "{format}, call {at} {}",
                if after_effect {
                    "after its effect"
                } else {
                    "before its effect"
                }
            );
            let mut destination = version_two_destination(format, &parts);
            let control = Faulty::new(destination.store.clone());
            control.arm(at, after_effect);
            if migrate(&control).is_err() {
                interrupted += 1;
            }
            control.disarm();
            assert_readable(&mut destination, &when);
            finish(&mut destination, &control, &golden, &when);
        }
    }
    assert!(
        interrupted >= total,
        "{format}: only {interrupted} of {} faults stopped the migration",
        total * 2
    );
}

/// A second fault in the attempt that follows the first: the destination is readable after each,
/// and the third attempt finishes.
fn a_migration_stopped_twice_is_finished_by_the_third(format: &'static str) {
    let (golden, total) = uninterrupted(format);
    let parts = version_two_parts(format);
    for first in (0..total).step_by(9) {
        for second in (0..total).step_by(13) {
            let when = format!("{format}, calls {first} then {second}");
            let mut destination = version_two_destination(format, &parts);
            let control = Faulty::new(destination.store.clone());
            control.arm(first, false);
            let _ = migrate(&control);
            assert_readable(&mut destination, &when);
            control.arm(second, true);
            let _ = migrate(&control);
            assert_readable(&mut destination, &when);
            finish(&mut destination, &control, &golden, &when);
        }
    }
}

#[test]
fn a_parquet_migration_stopped_at_every_store_call_is_finished_by_the_next_one() {
    a_migration_stopped_at_every_store_call_is_finished_by_the_next_one("parquet");
}

#[test]
fn an_avro_migration_stopped_at_every_store_call_is_finished_by_the_next_one() {
    a_migration_stopped_at_every_store_call_is_finished_by_the_next_one("avro");
}

#[test]
fn a_csv_migration_stopped_at_every_store_call_is_finished_by_the_next_one() {
    a_migration_stopped_at_every_store_call_is_finished_by_the_next_one("csv");
}

#[test]
fn an_orc_migration_stopped_at_every_store_call_is_finished_by_the_next_one() {
    a_migration_stopped_at_every_store_call_is_finished_by_the_next_one("orc");
}

#[test]
fn a_migration_of_every_format_stopped_twice_is_finished_by_the_third() {
    for format in FORMATS {
        a_migration_stopped_twice_is_finished_by_the_third(format);
    }
}

/// The part an earlier attempt of an ORC migration stored is the part the next attempt would store:
/// the resume test of the Avro encoder, for ORC.
#[test]
fn an_orc_migration_stopped_after_storing_one_part_finishes_on_the_next_run() {
    let mut destination = version_two_destination("orc", &version_two_parts("orc"));
    let first = destination.parts[0].clone();
    destination
        .store
        .put(&first.new_path, first.new_bytes.clone(), T)
        .unwrap();
    let control = Faulty::new(destination.store.clone());
    let report = migrate(&control).expect("the second attempt finishes");
    let rewritten: u64 = report
        .streams
        .iter()
        .map(|stream| stream.parts_rewritten)
        .sum();
    assert_eq!(rewritten, destination.parts.len() as u64);
    assert_migrated(&mut destination, "resumed");
}
