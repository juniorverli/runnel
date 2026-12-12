use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use runnel_core::commit::{
    self, CasResult, CommitControlPort, CommitError, LeasePolicy, ObjectRef, TerminalStatus,
    VersionedObject,
};
use runnel_core::execution::{ExecutionError, Limits, NeverCancelled, ObjectPort};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::*;
use crate::transform::family;
use crate::transform::run::{NestedRun, OutputConfig, OutputRunner, OutputSpec, output_documents};
use crate::transform::shared::SharedControl;

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 2 * 1024 * 1024;

/// One in-memory store for control state and objects.
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<(BTreeMap<String, VersionedObject>, u64)>>);

impl CommitControlPort for Memory {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.lock().unwrap().0.get(path).cloned())
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.compare_and_swap(path, None, bytes, timeout)? {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => Err(CommitError::ConcurrentModification),
        }
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.0.get(path).map(|object| object.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        state.1 += 1;
        let generation = state.1;
        state
            .0
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.read_output(object, MAX_BYTES, timeout).map(|_| ())
    }
    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let state = self.0.lock().unwrap();
        let stored = state
            .0
            .get(&object.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stored.generation != object.generation
            || stored.bytes.len() > max_bytes
            || hex::encode(Sha256::digest(&stored.bytes)) != object.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(stored.bytes.clone())
    }
}

impl ObjectPort for Memory {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.create_immutable(path, bytes, timeout)
            .map_err(|_| ExecutionError::Sink)
    }
}

static REGISTER: Once = Once::new();

/// The output run of table `surveys` of `connection`, keyed on `id`, to a GCS destination of
/// in-memory ports. Each test names its own connection: the staged rows are held by connection.
fn output(connection: &str) -> OutputConfig {
    REGISTER.call_once(|| {
        runnel_gcs::register_gcs().expect("the GCS destination registers");
        runnel_iceberg::register();
        family::register().expect("the output family registers");
    });
    let schema = json!({"type": "object", "properties": {
        "id": {"type": "integer"}, "name": {"type": "string"}
    }});
    let spec = OutputSpec {
        table: "surveys".to_owned(),
        sql: String::new(),
        primary_key: vec!["id".to_owned()],
        order_by: None,
        schema: schema.clone(),
    };
    let destination = json!({
        "type": "gcs", "bucket": "runner-test", "prefix": "derived", "format": "parquet",
        "write_mode": "append_deduped", "schema": schema,
    });
    let connection_id = format!("{connection}--surveys");
    let documents = output_documents(&connection_id, &destination, &spec);
    let loaded = runnel_core::load_connection_with_family(
        &documents.connection,
        std::path::Path::new("connection.json"),
        &documents.family,
        std::path::Path::new("source.json"),
        runnel_runtime::derived::family::SOURCE_TYPE,
    )
    .unwrap_or_else(|failure| panic!("the output loads: {failure:?}"));
    OutputConfig {
        table: "surveys".to_owned(),
        connection_id,
        loaded,
    }
}

fn lease_policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(300),
        Duration::from_secs(10),
    )
    .unwrap()
}

fn run_once(
    runner: &mut OutputRunner<Memory>,
    memory: &Memory,
    output: &OutputConfig,
    run_id: &str,
    rows: Vec<Value>,
) -> commit::RunManifest {
    family::stage_rows(&output.connection_id, rows);
    let mut control = SharedControl::new(memory.clone());
    let manifest = runner(NestedRun {
        control: &mut control,
        output,
        run_id,
        attempt_id: "attempt",
        owner: "worker",
        limits: &Limits {
            records: 64,
            total_bytes: MAX_BYTES,
            ..Limits::default()
        },
        lease_policy: lease_policy(),
        cancellation: &NeverCancelled,
        publication: runnel_runtime::budget::AfterRunBudget::unbounded(),
    })
    .expect("the output run starts");
    family::clear_rows(&output.connection_id);
    manifest
}

/// The production runner, on in-memory ports, writes the rows of an output and keeps one row
/// per key across two runs, as a retry over a larger window needs.
#[test]
fn the_production_runner_writes_an_output_deduplicated_on_its_key() {
    let output = output("runner-writes");
    let memory = Memory::default();
    let objects = memory.clone();
    let mut runner: OutputRunner<Memory> = output_runner(move || Ok(objects.clone()));

    let first = run_once(
        &mut runner,
        &memory,
        &output,
        "11111111-1111-4111-8111-111111111111",
        vec![json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})],
    );
    assert_eq!(first.status, TerminalStatus::Succeeded, "{first:?}");
    // The next window repeats key 2 and adds key 3.
    let second = run_once(
        &mut runner,
        &memory,
        &output,
        "22222222-2222-4222-8222-222222222222",
        vec![json!({"id": 2, "name": "b"}), json!({"id": 3, "name": "c"})],
    );
    assert_eq!(second.status, TerminalStatus::Succeeded, "{second:?}");

    let mut store = memory.clone();
    let view = commit::resolve_stream_view(
        &mut store,
        &output.connection_id,
        r#"[null,"surveys"]"#,
        TIMEOUT,
    )
    .unwrap()
    .expect("the output has a view");
    let mut ids: Vec<i64> = view
        .objects
        .iter()
        .flat_map(|object| {
            let bytes = store.read_output(object, MAX_BYTES, TIMEOUT).unwrap();
            runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 64).unwrap()
        })
        .map(|row| row["id"].as_i64().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3]);
}

/// A failure to build the object port is a failed start, not a panic.
#[test]
fn an_object_port_that_cannot_be_built_fails_the_output_run_to_start() {
    let output = output("runner-no-port");
    let memory = Memory::default();
    let mut runner: OutputRunner<Memory> =
        output_runner(|| Err::<Memory, _>("gcs_client_unavailable"));
    family::stage_rows(&output.connection_id, vec![json!({"id": 1, "name": "a"})]);
    let mut control = SharedControl::new(memory);
    let failure = runner(NestedRun {
        control: &mut control,
        output: &output,
        run_id: "33333333-3333-4333-8333-333333333333",
        attempt_id: "attempt",
        owner: "worker",
        limits: &Limits::default(),
        lease_policy: lease_policy(),
        cancellation: &NeverCancelled,
        publication: runnel_runtime::budget::AfterRunBudget::unbounded(),
    })
    .expect_err("no object port");
    family::clear_rows(&output.connection_id);
    assert_eq!(failure.safe_code(), "gcs_client_unavailable");
}
