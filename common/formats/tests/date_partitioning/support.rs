//! Bounded fixture ports; all publication decisions use the real core coordinator.
use super::date_partitioning::{DatePartitionPolicy, PARTITION_COLUMN};
use chrono::{DateTime, Utc};
use runnel_core::{
    commit::*,
    destinations::{
        DestinationFlags, DestinationRegistration, ObjectDestinationContract, register,
    },
    execution::{DestinationConfig, DestinationFormat, ExecutionError, ObjectPort, RecordSink},
    mapping::{Mapper, OutputIdentity, RecordContext},
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink, StagedObject};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Once},
    time::Duration,
};

pub const TIMEOUT: Duration = Duration::from_secs(1);
pub const MAX_ROWS: usize = 32;
pub const MAX_BYTES: usize = 2 << 20;
pub const STREAM: &str = "[null,\"items\"]";
const POINTER: &str = "pipelines/conn/commit-pointer.json";

#[derive(Clone)]
pub struct Store(Arc<Mutex<State>>);

struct State {
    objects: BTreeMap<String, VersionedObject>,
    generation: u64,
    label: String,
    fail_verification: bool,
    output_reads: usize,
    last_read_limit: Option<usize>,
    fail_output_read: Option<usize>,
    output_puts: usize,
    fail_output_put: Option<usize>,
}

impl Store {
    pub fn new(label: &str) -> Self {
        static REGISTER: Once = Once::new();
        REGISTER.call_once(|| {
            register(DestinationRegistration {
                destination_type: "date-fixture",
                contract: Arc::new(ObjectDestinationContract::new("date-fixture")),
                flags: DestinationFlags {
                    retries_expired_runs: true,
                    ..DestinationFlags::default()
                },
                terminal_records: None,
            })
            .unwrap();
        });
        Self(Arc::new(Mutex::new(State {
            objects: BTreeMap::new(),
            generation: 0,
            label: label.into(),
            fail_verification: false,
            output_reads: 0,
            last_read_limit: None,
            fail_output_read: None,
            output_puts: 0,
            fail_output_put: None,
        })))
    }

    fn insert(&self, path: &str, bytes: Vec<u8>) -> Result<u64, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.objects.len() >= 128
            || state
                .objects
                .values()
                .map(|object| object.bytes.len())
                .sum::<usize>()
                + bytes.len()
                > 4 * MAX_BYTES
        {
            return Err(CommitError::StoreFailure);
        }
        state.generation += 1;
        let generation = state.generation;
        state
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    pub fn pointer(&self) -> CommitPointer {
        decode_pointer(&self.0.lock().unwrap().objects[POINTER].bytes).unwrap()
    }

    pub fn output_bytes(&self, object: &ObjectRef) -> Vec<u8> {
        let mut store = self.clone();
        store.read_output(object, MAX_BYTES, TIMEOUT).unwrap()
    }

    pub fn contains(&self, path: &str) -> bool {
        self.0.lock().unwrap().objects.contains_key(path)
    }

    pub fn object_count(&self) -> usize {
        self.0.lock().unwrap().objects.len()
    }

    pub fn fail_verification(&self, fail: bool) {
        self.0.lock().unwrap().fail_verification = fail;
    }

    #[allow(dead_code)]
    pub fn output_reads(&self) -> usize {
        self.0.lock().unwrap().output_reads
    }

    #[allow(dead_code)]
    pub fn fail_output_read_after(&self, successful_reads: usize) {
        let mut state = self.0.lock().unwrap();
        state.fail_output_read = Some(state.output_reads + successful_reads + 1);
    }

    #[allow(dead_code)]
    pub fn fail_output_put_after(&self, successful_puts: usize) {
        let mut state = self.0.lock().unwrap();
        state.fail_output_put = Some(state.output_puts + successful_puts + 1);
    }

    #[allow(dead_code)]
    pub fn last_read_limit(&self) -> Option<usize> {
        self.0.lock().unwrap().last_read_limit
    }

    #[allow(dead_code)] // Used by the committed-reader suite sharing this fixture.
    pub fn replace_for_test(
        &self,
        path: &str,
        object: Option<VersionedObject>,
    ) -> Option<VersionedObject> {
        let mut state = self.0.lock().unwrap();
        match object {
            Some(object) => state.objects.insert(path.into(), object),
            None => state.objects.remove(path),
        }
    }

    pub fn visible(&mut self) -> VisibleStream {
        resolve_stream_view(self, "conn", STREAM, TIMEOUT)
            .unwrap()
            .unwrap()
    }
}

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.lock().unwrap().objects.get(path).cloned())
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.contains(path) {
            return Err(CommitError::StoreFailure);
        }
        self.insert(path, bytes)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if self
            .0
            .lock()
            .unwrap()
            .objects
            .get(path)
            .map(|object| object.generation)
            != expected
        {
            return Ok(CasResult::Conflict);
        }
        self.insert(path, bytes)
            .map(|generation| CasResult::Written { generation })
    }
    fn verify_output(&mut self, reference: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        let state = self.0.lock().unwrap();
        let object = state
            .objects
            .get(&reference.path)
            .ok_or(CommitError::StoreFailure)?;
        if state.fail_verification
            || object.generation != reference.generation
            || object.bytes.len() as u64 != reference.bytes
            || hex::encode(Sha256::digest(&object.bytes)) != reference.sha256
        {
            return Err(CommitError::StoreFailure);
        }
        Ok(())
    }
    fn read_output(
        &mut self,
        reference: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        {
            let mut state = self.0.lock().unwrap();
            state.output_reads += 1;
            state.last_read_limit = Some(max_bytes);
            if state.fail_output_read == Some(state.output_reads) {
                state.fail_output_read = None;
                return Err(CommitError::StoreFailure);
            }
        }
        self.verify_output(reference, timeout)?;
        let state = self.0.lock().unwrap();
        let bytes = &state.objects[&reference.path].bytes;
        if bytes.len() > max_bytes {
            return Err(CommitError::StoreFailure);
        }
        Ok(bytes.clone())
    }
}

impl ObjectPort for Store {
    fn put(&mut self, path: &str, bytes: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        {
            let mut state = self.0.lock().unwrap();
            state.output_puts += 1;
            if state.fail_output_put == Some(state.output_puts) {
                state.fail_output_put = None;
                return Err(ExecutionError::Sink);
            }
        }
        if self.contains(path) {
            return Err(ExecutionError::Sink);
        }
        if let Some(root) = std::env::var_os("RUNNEL_DATE_PARTITION_EVIDENCE_DIR") {
            let label = self.0.lock().unwrap().label.clone();
            let file = std::path::PathBuf::from(root).join(label).join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, &bytes).unwrap();
        }
        self.insert(path, bytes).map_err(|_| ExecutionError::Sink)
    }
}

pub fn at(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text).unwrap().to_utc()
}

pub fn claim(store: &mut Store, run: &str, attempt: &str, now: DateTime<Utc>) -> (u64, u64) {
    claim_run_with_manifest_inputs(
        store,
        "conn",
        run,
        attempt,
        "worker",
        now,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
        TIMEOUT,
        ManifestInputs {
            schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256: "a".repeat(64),
            source_semantic_sha256: "b".repeat(64),
            pipeline_sha256: "c".repeat(64),
            pipeline_semantic_sha256: "d".repeat(64),
            destination_sha256: "e".repeat(64),
            destination_semantic_sha256: "f".repeat(64),
            source_type: None,
            destination_type: "date-fixture".into(),
            destination_bucket: "disposable-memory".into(),
            selected_streams: 1,
            selected_stream_names: vec![STREAM.into()],
            runtime_execution_id: None,
        },
    )
    .unwrap()
}

pub fn reserve(
    store: &mut Store,
    run: &str,
    attempt: &str,
    fence: u64,
    now: DateTime<Utc>,
) -> (u64, RecordContext) {
    let (generation, mut contexts) = reserve_record_metadata(
        store,
        "conn",
        run,
        attempt,
        "worker",
        fence,
        now,
        TIMEOUT,
        BTreeMap::from([(STREAM.into(), true)]),
    )
    .unwrap();
    (generation, contexts.remove(STREAM).unwrap())
}

pub fn context() -> RecordContext {
    RecordContext {
        pipeline_id: "conn".into(),
        stream_key: STREAM.into(),
        record_offset: 0,
        generation_id: 1,
        extracted_at: at("2026-10-31T23:59:59Z"),
        loaded_at: at("2026-10-31T23:59:59Z"),
        run_id: "run".into(),
        attempt_id: "attempt".into(),
    }
}

pub fn schema(partitioned: bool) -> Value {
    let mut schema = json!({"type":"object", "required":["id"], "properties":{
        "id":{"type":"integer"}, "revision":{"type":"integer"},
        "modified":{"type":"string"}, "name":{"type":"string"}
    }});
    if partitioned {
        schema["properties"][PARTITION_COLUMN] = json!({"type":"string","format":"date"});
        schema["required"]
            .as_array_mut()
            .unwrap()
            .push(json!(PARTITION_COLUMN));
    }
    schema
}

pub fn mapped(
    mapper: &Mapper,
    policy: &DatePartitionPolicy,
    input: &[Value],
    context: &RecordContext,
) -> Result<Vec<Value>, super::date_partitioning::DatePartitionError> {
    // Validate the complete bounded input first: no fixture effects on a bad date.
    assert!(input.len() <= MAX_ROWS);
    input
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let day = policy.partition(row, context)?;
            let mut row = row.clone();
            row[PARTITION_COLUMN] = json!(day.column_value());
            Ok(mapper.map_record(0, index, &row).unwrap())
        })
        .collect()
}

pub fn stage(
    store: &Store,
    format: DestinationFormat,
    run: &str,
    attempt: &str,
    mapper: &Mapper,
    rows: &[Value],
    partitioned: bool,
) -> Vec<ObjectRef> {
    assert!(rows.len() <= MAX_ROWS);
    let mut groups: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for row in rows {
        let directory = if partitioned {
            format!(
                "stream=items/partition_date={}",
                row[PARTITION_COLUMN].as_str().unwrap()
            )
        } else {
            "stream-00000".into()
        };
        groups.entry(directory).or_default().push(row.clone());
    }
    let mut objects: Vec<StagedObject> = Vec::new();
    for (directory, rows) in groups {
        let config = DestinationConfig {
            date_partitioning: None,
            bucket: "disposable-memory".into(),
            prefix: "fixture".into(),
            format,
            write_mode: runnel_core::execution::WriteMode::Append,
            schema: mapper.format_schema().clone(),
            stream_overrides: BTreeMap::new(),
            stream_schemas: BTreeMap::new(),
            stream_dirs: BTreeMap::from([(0, directory)]),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: runnel_core::execution::Compression::Default,
            reject_empty_overwrite: false,
        };
        let mut sink = ConfiguredRecordSink::new(
            store.clone(),
            &config,
            "conn".into(),
            run.into(),
            attempt.into(),
            BatchLimits {
                records: 2,
                bytes: MAX_BYTES,
                upload_timeout: TIMEOUT,
            },
        )
        .unwrap()
        .with_buffer_limit(MAX_BYTES)
        .unwrap();
        sink.page(0, &rows).unwrap();
        objects.extend(sink.finish().unwrap().objects);
    }
    objects.into_iter().map(StagedObject::object_ref).collect()
}

pub fn prepared(
    run: &str,
    identity: OutputIdentity,
    mode: WriteMode,
    generation: u64,
    objects: Vec<ObjectRef>,
    cursor: Option<i64>,
) -> PreparedStream {
    PreparedStream {
        source_schema_observation: None,
        pipeline_id: "conn".into(),
        run_id: run.into(),
        attempt_id: "attempt".into(),
        stream: STREAM.into(),
        identity,
        mode,
        source_mode: if cursor.is_some() {
            SourceSyncMode::Incremental
        } else {
            SourceSyncMode::FullRefresh
        },
        cursor_checkpoint: cursor.map(|value| CursorCheckpoint {
            boundary_records: Default::default(),
            http_validators: None,
            schema_version: CURSOR_STATE_SCHEMA_VERSION,
            kind: CursorStateKind::Incrementing,
            identity: CursorIdentity {
                manifest_version: "v1".into(),
                manifest_sha256: "b".repeat(64),
                cursor_definition_sha256: "c".repeat(64),
                cursor_meaning: None,
            },
            sync_mode: SourceSyncMode::Incremental,
            value: json!(value),
            previous: None,
        }),
        expected_pointer_generation: Some(generation),
        objects,
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    }
}

pub fn decode(format: DestinationFormat, bytes: &[u8]) -> Vec<Value> {
    match format {
        DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Avro => runnel_formats::decode_avro_records(bytes, MAX_BYTES, MAX_ROWS),
        DestinationFormat::Parquet => {
            runnel_formats::decode_parquet_records(bytes, MAX_BYTES, MAX_ROWS)
        }
    }
    .unwrap()
}

pub fn visible_rows(store: &mut Store, format: DestinationFormat) -> Vec<Value> {
    let view = store.visible();
    view.objects
        .iter()
        .flat_map(|object| decode(format, &store.output_bytes(object)))
        .collect()
}
