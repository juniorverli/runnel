//! `runnel-transform run` over a `files` source: Parquet that any writer put under an object-storage prefix,
//! with no Runnel commit and no `_runnel_*` column, transformed into committed output tables.
//!
//! Every test runs the command in process, as the binary does, over in-memory stores: one control and
//! object store for the transform pipeline and its outputs, and one in-memory bucket per test that
//! the `files` family lists with generations and update times.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use runnel_core::commit::{
    self, CasResult, CommitControlPort, CommitError, ObjectRef, StagedListing, VersionedObject,
};
use runnel_core::execution::{ExecutionError, NeverCancelled, ObjectPort};
use runnel_core::sources::SourceObjectStore;
use runnel_transform_cli::command::{self, Collect, RunArgs, StoreDestination, Stores};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 4 * 1024 * 1024;

// ---- the stores --------------------------------------------------------------------------------

#[derive(Default)]
struct Objects {
    objects: BTreeMap<String, VersionedObject>,
    generation: u64,
    /// Staged objects whose path holds this text fail their verification: that output's commit fails.
    refuse_verification_of: Option<String>,
}

/// The control state and the objects of the transform pipeline and its outputs.
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<Objects>>);

impl CommitControlPort for Memory {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.lock().unwrap().objects.get(path).cloned())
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
        if state.objects.get(path).map(|object| object.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        state.generation += 1;
        let generation = state.generation;
        state
            .objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        let refused = self
            .0
            .lock()
            .unwrap()
            .refuse_verification_of
            .as_ref()
            .is_some_and(|text| object.path.contains(text.as_str()));
        if refused {
            return Err(CommitError::StoreFailure);
        }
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
            .objects
            .get(&object.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stored.generation != object.generation
            || stored.bytes.len() > max_bytes
            || stored.bytes.len() as u64 != object.bytes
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

impl runnel_iceberg::TableObjectRead for Memory {
    fn read_table_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        let state = self.0.lock().unwrap();
        let stored = state.objects.get(path).ok_or(ExecutionError::Sink)?;
        if stored.bytes.len() > max_bytes {
            return Err(ExecutionError::Budget);
        }
        Ok(stored.bytes.clone())
    }
}

struct MemoryStores(Memory);

impl Stores for MemoryStores {
    type Control = Memory;
    type Objects = Memory;

    fn control(
        &self,
        _destination: StoreDestination<'_>,
        bucket: &str,
        _prefix: &str,
    ) -> Result<Memory, &'static str> {
        assert_eq!(bucket, "derived-bucket");
        Ok(self.0.clone())
    }

    fn objects(
        &self,
        _destination: StoreDestination<'_>,
        bucket: &str,
    ) -> Box<dyn Fn() -> Result<Memory, &'static str>> {
        assert_eq!(bucket, "derived-bucket");
        let store = self.0.clone();
        Box::new(move || Ok(store.clone()))
    }
}

/// Each name's generation, update time and bytes, the last generation given, and the reads so far.
type Names = (BTreeMap<String, (u64, DateTime<Utc>, Vec<u8>)>, u64, usize);

/// An in-memory bucket that other writers fill.
#[derive(Clone, Default)]
struct Bucket(Arc<Mutex<Names>>);

impl Bucket {
    fn put(&self, name: &str, updated_at: &str, bytes: Vec<u8>) {
        let mut state = self.0.lock().unwrap();
        state.1 += 1;
        let generation = state.1;
        let at = DateTime::parse_from_rfc3339(updated_at)
            .unwrap()
            .with_timezone(&Utc);
        state.0.insert(name.to_owned(), (generation, at, bytes));
    }

    /// How many objects were read so far.
    fn reads(&self) -> usize {
        self.0.lock().unwrap().2
    }
}

impl SourceObjectStore for Bucket {
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        let state = self.0.lock().unwrap();
        let listed: Vec<_> = state
            .0
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, (generation, updated_at, data))| StagedListing {
                path: name.clone(),
                generation: *generation,
                updated_at: *updated_at,
                bytes: data.len() as u64,
            })
            .collect();
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        Ok(listed)
    }

    fn read_generation(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        let mut state = self.0.lock().unwrap();
        state.2 += 1;
        match state.0.get(name) {
            Some((current, _, bytes)) if *current == generation => {
                if bytes.len() > max_bytes {
                    return Err(CommitError::ViewMaterializationLimitExceeded);
                }
                Ok(Some(bytes.clone()))
            }
            _ => Ok(None),
        }
    }
}

static BUCKETS: Mutex<BTreeMap<String, Bucket>> = Mutex::new(BTreeMap::new());
static REGISTER: Once = Once::new();

/// The `files` family over the test buckets, registered before `runnel-transform run` registers its own.
fn register() {
    REGISTER.call_once(|| {
        runnel_files::register(
            &["gs"],
            Arc::new(|scheme: &str, bucket: &str| {
                assert_eq!(scheme, "gs");
                BUCKETS
                    .lock()
                    .unwrap()
                    .get(bucket)
                    .cloned()
                    .map(|bucket| Box::new(bucket) as Box<dyn SourceObjectStore>)
                    .ok_or(ExecutionError::Configuration)
            }),
        )
        .unwrap();
        command::register();
    });
}

// ---- the project -------------------------------------------------------------------------------

/// One test's world: its bucket of Parquet, its store and its project directory.
struct World {
    name: String,
    bucket: Bucket,
    store: Memory,
    dir: PathBuf,
}

impl World {
    /// The files manifest of the bundle. YAML reads the JSON text the tests write.
    fn files_manifest(&self) -> PathBuf {
        self.dir.join("../manifests/raw-orders/manifest.yaml")
    }
    fn pipeline_id(&self) -> String {
        format!("orders-{}", self.name)
    }
    fn output_id(&self, table: &str) -> String {
        format!("{}--{table}", self.pipeline_id())
    }
    fn bucket_name(&self) -> String {
        format!("raw-{}", self.name)
    }
}

const ORDERS_SQL: &str = "SELECT order_id, customer, amount FROM orders";
const WINDOW_SQL: &str = "SELECT 'window' AS k, COUNT(*) AS n FROM orders";

fn orders_schema() -> Value {
    json!({"type": "object", "properties": {
        "order_id": {"type": "integer"},
        "customer": {"type": "string"},
        "amount": {"type": "integer"},
    }, "required": ["order_id"]})
}

fn window_schema() -> Value {
    json!({"type": "object", "properties": {"k": {"type": "string"}, "n": {"type": "integer"}}})
}

/// A world whose files source reads `gs://raw-<name>/exports/orders/` as the stream `orders`,
/// with two outputs: the orders, keyed by `order_id`, and the size of each run's window.
fn world(name: &str) -> World {
    register();
    let bucket = Bucket::default();
    BUCKETS
        .lock()
        .unwrap()
        .insert(format!("raw-{name}"), bucket.clone());
    // The project directory is the `pipelines` folder of a bundle, beside its `manifests`.
    let bundle =
        std::env::temp_dir().join(format!("transform-files-{name}-{}", uuid::Uuid::new_v4()));
    let dir = bundle.join("pipelines");
    std::fs::create_dir_all(dir.join("transform")).unwrap();
    std::fs::create_dir_all(bundle.join("manifests/raw-orders")).unwrap();
    let world = World {
        name: name.to_owned(),
        bucket,
        store: Memory::default(),
        dir,
    };
    write_project(
        &world,
        json!({
            "orders_clean": {"sql": "transform/orders_clean.sql", "primary_key": ["order_id"]},
            "window_size": {"sql": "transform/window_size.sql", "primary_key": ["k"]},
        }),
        json!({"orders_clean": orders_schema(), "window_size": window_schema()}),
        json!("parquet"),
    );
    world
}

/// Writes the project: the files source, the SQL, and a Pipeline whose one stage, named by the
/// Pipeline's id, has `outputs` (each table's `sql` and `primary_key`) and gives each its schema.
fn write_project(world: &World, mut outputs: Value, schemas: Value, format: Value) {
    for (table, schema) in schemas.as_object().unwrap() {
        outputs[table]["schema"] = schema.clone();
    }
    let write = |file: &str, value: &Value| {
        std::fs::write(world.dir.join(file), serde_json::to_vec(value).unwrap()).unwrap();
    };
    write_files_document(world, format, None);
    write(
        "pipeline.json",
        &json!({
            "api_version": "runnel/v1",
            "kind": "pipeline",
            "id": world.pipeline_id(),
            "source": {"manifest": "raw-orders"},
            "destination": {
                "manifest": "gcs",
                "config": {"bucket": "derived-bucket", "format": "parquet"},
            },
            "streams": [{"name": "orders", "sync_mode": "incremental"}],
            "transform": {(world.pipeline_id()): {
                "inputs": [{"stream": "orders"}],
                "outputs": outputs,
                "output": {"prefix": "derived"},
            }},
        }),
    );
    std::fs::write(world.dir.join("transform/orders_clean.sql"), ORDERS_SQL).unwrap();
    std::fs::write(world.dir.join("transform/window_size.sql"), WINDOW_SQL).unwrap();
}

/// The files source document of `world`, whose one stream declares `columns` when there are some.
fn write_files_document(world: &World, format: Value, columns: Option<Value>) {
    let mut stream = json!({
        "name": "orders",
        "path": format!("gs://{}/exports/orders/", world.bucket_name()),
        "primary_key": ["order_id"],
    });
    if let Some(columns) = columns {
        stream["columns"] = columns;
    }
    std::fs::write(
        world.files_manifest(),
        serde_json::to_vec(&json!({"api_version": "runnel/v1", "kind": "files", "format": format, "streams": [stream]}))
            .unwrap(),
    )
    .unwrap();
}

/// A Parquet object of orders as an outside writer makes it: plain columns, no `_runnel_*` one.
fn orders(rows: &[(i64, &str, i64)]) -> Vec<u8> {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    parquet(&batch)
}

fn parquet(batch: &RecordBatch) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    bytes
}

fn args(world: &World, key: &str) -> RunArgs {
    RunArgs {
        pipeline: Some(world.dir.join("pipeline.json")),
        idempotency_key: Some(key.to_owned()),
        json: true,
        ..RunArgs::default()
    }
}

/// Runs `runnel-transform run` for `world` under `key`: its exit code, its JSON result, and its error text.
fn transform_run(world: &World, key: &str) -> (u8, Value, String) {
    let mut console = Collect::default();
    let code = command::execute(
        &args(world, key),
        &MemoryStores(world.store.clone()),
        &NeverCancelled,
        &mut console,
    );
    let result = serde_json::from_str(console.stdout.trim()).unwrap_or(Value::Null);
    (code, result, console.stderr)
}

/// Every row of one output table's committed view.
fn table_rows(world: &World, table: &str) -> Vec<Value> {
    let mut store = world.store.clone();
    let key = format!(r#"[null,"{table}"]"#);
    let Some(view) =
        commit::resolve_stream_view(&mut store, &world.output_id(table), &key, TIMEOUT).unwrap()
    else {
        return Vec::new();
    };
    view.objects
        .iter()
        .flat_map(|object| {
            let bytes = store.read_output(object, MAX_BYTES, TIMEOUT).unwrap();
            runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 1_000).unwrap()
        })
        .collect()
}

/// The orders table as `(order_id, customer, amount)`, sorted by key.
fn order_rows(world: &World) -> Vec<(i64, String, i64)> {
    let mut rows: Vec<_> = table_rows(world, "orders_clean")
        .iter()
        .map(|row| {
            (
                row["order_id"].as_i64().unwrap(),
                row["customer"].as_str().unwrap_or_default().to_owned(),
                row["amount"].as_i64().unwrap_or_default(),
            )
        })
        .collect();
    rows.sort();
    rows
}

/// How many input rows the last run that wrote `window_size` read.
fn last_window(world: &World) -> i64 {
    table_rows(world, "window_size")
        .first()
        .and_then(|row| row["n"].as_i64())
        .expect("a window row")
}

/// The raw ID of each order, by key.
fn raw_ids(world: &World) -> BTreeMap<i64, String> {
    table_rows(world, "orders_clean")
        .iter()
        .map(|row| {
            (
                row["order_id"].as_i64().unwrap(),
                row["_runnel_raw_id"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// The run IDs of the committed history of one output pipeline, oldest first.
fn output_runs(world: &World, table: &str) -> Vec<String> {
    let mut store = world.store.clone();
    let Some(pointer) = store
        .read(&commit::pointer_path(&world.output_id(table)), TIMEOUT)
        .unwrap()
    else {
        return Vec::new();
    };
    commit::decode_pointer(&pointer.bytes)
        .unwrap()
        .history
        .iter()
        .map(|entry| entry.run_id.clone())
        .collect()
}

fn succeeded(code: u8, result: &Value, stderr: &str) {
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(result["status"], "succeeded", "{result} {stderr}");
}

// ---- incremental reading -----------------------------------------------------------------------

#[test]
fn a_first_run_reads_every_object_and_the_next_reads_only_the_new_one() {
    let world = world("incremental");
    world.bucket.put(
        "exports/orders/2026-11-01.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10), (2, "bo", 20)]),
    );
    world.bucket.put(
        "exports/orders/2026-11-02.parquet",
        "2026-11-02T00:00:00Z",
        orders(&[(3, "cy", 30)]),
    );
    world.bucket.put(
        "exports/orders/_SUCCESS",
        "2026-11-02T00:00:00Z",
        Vec::new(),
    );

    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 3);
    assert_eq!(
        order_rows(&world),
        [
            (1, "ana".into(), 10),
            (2, "bo".into(), 20),
            (3, "cy".into(), 30)
        ]
    );
    assert_eq!(world.bucket.reads(), 2, "the marker object is not read");

    world.bucket.put(
        "exports/orders/2026-11-03.parquet",
        "2026-11-03T00:00:00Z",
        orders(&[(4, "di", 40)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 1, "only the new object's row");
    assert_eq!(world.bucket.reads(), 3, "only the new object was read");
    assert_eq!(order_rows(&world).len(), 4);

    // Nothing new: the run is idle and reads nothing.
    let (code, result, stderr) = transform_run(&world, "run-3");
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(result["idle"], true, "{result}");
    assert_eq!(world.bucket.reads(), 3);
}

#[test]
fn an_object_that_appears_in_the_past_of_the_order_is_still_consumed() {
    let world = world("past");
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-05T00:00:00Z",
        orders(&[(2, "bo", 20)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    // Written after the run, with an older update time and a name that sorts first: a high-water
    // mark on (update time, name) would skip it.
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-10-01T00:00:00Z",
        orders(&[(1, "ana", 10)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 1);
    assert_eq!(
        order_rows(&world),
        [(1, "ana".into(), 10), (2, "bo".into(), 20)]
    );
}

#[test]
fn a_rewritten_object_is_read_again_and_the_deduplicated_output_converges() {
    let world = world("rewrite");
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10), (2, "bo", 20)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    // The writer replaces the object under the same name: a new generation.
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-02T00:00:00Z",
        orders(&[(1, "ana", 10), (2, "bo", 25)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 2, "the whole object is read again");
    assert_eq!(
        order_rows(&world),
        [(1, "ana".into(), 10), (2, "bo".into(), 25)],
        "one row per key, the rewritten value wins"
    );
}

#[test]
fn a_failed_run_consumes_nothing_and_its_retry_reads_the_same_objects_under_the_same_output_keys() {
    let world = world("failed");
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10)]),
    );
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-02T00:00:00Z",
        orders(&[(2, "bo", 20)]),
    );
    // The second output (in table order) fails its commit; the first has committed.
    world.store.0.lock().unwrap().refuse_verification_of = Some(world.output_id("window_size"));
    let (code, result, stderr) = transform_run(&world, "run-1");
    assert_eq!(code, 3, "{result} {stderr}");
    assert_eq!(result["status"], "failed", "{result}");
    let first = output_runs(&world, "orders_clean");
    assert_eq!(first.len(), 1, "the first output committed");
    assert!(output_runs(&world, "window_size").is_empty());
    let reads = world.bucket.reads();

    world.store.0.lock().unwrap().refuse_verification_of = None;
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    assert_eq!(
        world.bucket.reads(),
        reads + 2,
        "the same two objects are read again"
    );
    assert_eq!(last_window(&world), 2);
    assert_eq!(
        output_runs(&world, "orders_clean"),
        first,
        "the same window gives the same output key, found committed and not written twice"
    );
    assert_eq!(
        order_rows(&world),
        [(1, "ana".into(), 10), (2, "bo".into(), 20)]
    );
    // The cursor moved with the second run's commit: nothing is left.
    let (code, result, _) = transform_run(&world, "run-3");
    assert_eq!((code, &result["idle"]), (0, &json!(true)), "{result}");
}

#[test]
fn objects_of_one_stream_with_other_columns_stop_the_run_naming_the_object() {
    let world = world("mismatch");
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10)]),
    );
    let other = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Utf8, false),
            Field::new("customer", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["2"])),
            Arc::new(StringArray::from(vec!["bo"])),
            Arc::new(Int64Array::from(vec![20])),
        ],
    )
    .unwrap();
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-02T00:00:00Z",
        parquet(&other),
    );
    let _ = runnel_files::take_refusal();
    let (code, result, stderr) = transform_run(&world, "run-1");
    assert_eq!(code, 3, "{result} {stderr}");
    let refusal = runnel_files::take_refusal().expect("the refusal");
    assert_eq!(refusal.code, "RNL-FILES-SCHEMA-MISMATCH");
    let detail = refusal.detail.unwrap();
    assert!(detail.contains("exports/orders/b.parquet"), "{detail}");
    assert!(detail.contains("order_id"), "{detail}");
    assert!(
        table_rows(&world, "orders_clean").is_empty(),
        "nothing committed"
    );
}

// ---- no control columns on the input -----------------------------------------------------------

#[test]
fn rows_without_control_columns_are_deduplicated_by_the_declared_key_later_object_winning() {
    let world = world("dedup");
    // One run reads both objects; key 1 is in both, and the later object of the order wins. Within an
    // object the later row wins.
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "first", 10), (1, "second", 11)]),
    );
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-02T00:00:00Z",
        orders(&[(1, "third", 12), (2, "bo", 20)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 4);
    assert_eq!(
        order_rows(&world),
        [(1, "third".into(), 12), (2, "bo".into(), 20)]
    );
    // A later run wins over the committed row of the key.
    world.bucket.put(
        "exports/orders/c.parquet",
        "2026-11-03T00:00:00Z",
        orders(&[(2, "bo-again", 21)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    assert_eq!(
        order_rows(&world),
        [(1, "third".into(), 12), (2, "bo-again".into(), 21)]
    );
    // Output rows carry Runnel's own control columns, as any output does.
    let row = &table_rows(&world, "orders_clean")[0];
    for column in [
        "_runnel_raw_id",
        "_runnel_extracted_at",
        "_runnel_metadata_json",
        "_runnel_generation_id",
    ] {
        assert!(row.get(column).is_some(), "{column} in {row}");
    }
}

#[test]
fn an_output_row_has_the_same_raw_id_in_every_window_and_a_changed_row_another() {
    let world = world("identity");
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10), (2, "bo", 20)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    let before = raw_ids(&world);
    // The object is rewritten: row 1 is unchanged and comes back in another window (another output
    // run); row 2 changed.
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-02T00:00:00Z",
        orders(&[(1, "ana", 10), (2, "bo", 21)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    let after = raw_ids(&world);
    assert_eq!(
        output_runs(&world, "orders_clean").len(),
        2,
        "two output runs wrote the table"
    );
    assert_eq!(
        after[&1], before[&1],
        "an unchanged row keeps its raw ID, so its event ID"
    );
    assert_ne!(after[&2], before[&2], "a changed row has another");

    // Another world that reads row 1 in a different window gives it the same raw ID too.
    let other = world_named_like(&world, "identity-other");
    other.bucket.put(
        "exports/orders/z.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10), (3, "cy", 30)]),
    );
    let (code, result, stderr) = transform_run(&other, "run-1");
    succeeded(code, &result, &stderr);
    assert_eq!(raw_ids(&other)[&1], before[&1]);
}

/// A second world with the same pipeline ID as `like`, in its own store and bucket.
fn world_named_like(like: &World, name: &str) -> World {
    let other = world(name);
    let pipeline = std::fs::read_to_string(other.dir.join("pipeline.json")).unwrap();
    std::fs::write(
        other.dir.join("pipeline.json"),
        pipeline.replace(&other.pipeline_id(), &like.pipeline_id()),
    )
    .unwrap();
    World {
        name: like.name.clone(),
        bucket: other.bucket,
        store: other.store,
        dir: other.dir,
    }
}

#[test]
fn an_order_column_makes_the_latest_value_win_across_runs() {
    let world = world("order-by");
    write_project(
        &world,
        json!({
            "orders_clean": {"sql": "transform/orders_clean.sql", "primary_key": ["order_id"], "order_by": "updated_at"},
            "window_size": {"sql": "transform/window_size.sql", "primary_key": ["k"]},
        }),
        json!({
            "orders_clean": {"type": "object", "properties": {
                "order_id": {"type": "integer"},
                "customer": {"type": "string"},
                "updated_at": {"type": "string", "format": "date-time"},
            }, "required": ["order_id"]},
            "window_size": window_schema(),
        }),
        json!("parquet"),
    );
    std::fs::write(
        world.dir.join("transform/orders_clean.sql"),
        "SELECT order_id, customer, updated_at FROM orders",
    )
    .unwrap();
    let versioned = |rows: &[(i64, &str, i64)]| {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("order_id", DataType::Int64, false),
                Field::new("customer", DataType::Utf8, true),
                Field::new(
                    "updated_at",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true,
                ),
            ])),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
                Arc::new(
                    TimestampMicrosecondArray::from(
                        rows.iter().map(|row| row.2 * 1_000_000).collect::<Vec<_>>(),
                    )
                    .with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();
        parquet(&batch)
    };
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        versioned(&[(1, "newer", 2_000)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    // A later object holds an older version of key 1: the greater order value stays.
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-02T00:00:00Z",
        versioned(&[(1, "older", 1_000)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    let rows = table_rows(&world, "orders_clean");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["customer"], "newer", "{rows:?}");
}

// ---- offline refusals --------------------------------------------------------------------------

#[test]
fn an_unsupported_format_or_a_bad_uri_is_refused_before_any_store_is_opened() {
    let world = world("offline");
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10)]),
    );
    for (format, path, code) in [
        (json!("xml"), None, "RNL-FILES-FORMAT-UNSUPPORTED"),
        (
            json!("parquet"),
            Some("gs://raw-offline/exports/orders"),
            "RNL-FILES-PATH-INVALID",
        ),
        (
            json!("parquet"),
            Some("gs://key:secret@raw-offline/exports/orders/"),
            "RNL-FILES-PATH-CREDENTIALS",
        ),
        (
            json!("parquet"),
            Some("s3://raw-offline/exports/orders/"),
            "RNL-FILES-SCHEME-UNSUPPORTED",
        ),
    ] {
        let mut source: Value =
            serde_json::from_slice(&std::fs::read(world.files_manifest()).unwrap()).unwrap();
        source["format"] = format;
        if let Some(path) = path {
            source["streams"][0]["path"] = json!(path);
        }
        std::fs::write(world.files_manifest(), serde_json::to_vec(&source).unwrap()).unwrap();
        let (exit, failure, stderr) = transform_run(&world, "run-1");
        assert_eq!(exit, 2, "{code}: {stderr}");
        assert_eq!(failure["code"], "configuration_invalid", "{failure}");
        assert_eq!(failure["diagnostics"][0]["code"], code, "{failure}");
        // Put the document back for the next case.
        source["format"] = json!("parquet");
        source["streams"][0]["path"] = json!("gs://raw-offline/exports/orders/");
        std::fs::write(world.files_manifest(), serde_json::to_vec(&source).unwrap()).unwrap();
    }
    assert_eq!(world.bucket.reads(), 0, "no object was read");
    assert!(
        world.store.0.lock().unwrap().objects.is_empty(),
        "nothing was written"
    );
}

// ---- domain events -----------------------------------------------------------------------------

#[cfg(feature = "events")]
mod events {
    use super::*;
    use runnel_transform_cli::runner::PublicationDriver;

    #[derive(Clone, Default)]
    struct Publisher(Arc<Mutex<Vec<(String, String)>>>);

    impl runnel_core::events::EventPublisher for Publisher {
        fn limits(&self) -> runnel_core::events::PublishLimits {
            runnel_core::events::PublishLimits {
                max_messages: 1000,
                max_bytes: 10 * 1024 * 1024,
                request_overhead: 16,
            }
        }
        fn encoded_bytes(&self, message: &runnel_core::events::EventMessage) -> usize {
            message.payload.len() + 32
        }
        fn publish(
            &mut self,
            _topic: &str,
            messages: &[runnel_core::events::EventMessage],
        ) -> Result<(), runnel_core::events::PublishFailure> {
            let mut recorded = self.0.lock().unwrap();
            for message in messages {
                let payload: Value = serde_json::from_slice(&message.payload).unwrap();
                let id = message
                    .attributes
                    .values()
                    .next()
                    .cloned()
                    .unwrap_or_default();
                recorded.push((payload["key"].as_str().unwrap().to_owned(), id));
            }
            Ok(())
        }
    }

    #[derive(Clone)]
    struct Publication {
        publisher: Publisher,
        #[cfg(feature = "iceberg")]
        objects: Memory,
    }

    impl PublicationDriver for Publication {
        fn prepare_catalog<S: runnel_core::execution::SecretPort>(
            &mut self,
            loaded: &runnel_core::ValidatedConfiguration,
            secrets: &mut S,
        ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, commit::RunFailure>
        {
            runnel_runtime::object::prepare_iceberg_catalog(loaded, secrets)
        }

        fn publish_after_run<C: CommitControlPort>(
            &mut self,
            control: &mut C,
            loaded: &runnel_core::ValidatedConfiguration,
            manifest: &mut commit::RunManifest,
            run_id: &str,
            events_before: runnel_runtime::object::EventsBefore,
            _budget: runnel_runtime::budget::AfterRunBudget,
        ) {
            #[cfg(feature = "iceberg")]
            runnel_runtime::object::publish_after_run_with(
                control,
                loaded,
                manifest,
                run_id,
                events_before,
                &mut self.objects,
                &mut self.publisher,
            );
            #[cfg(not(feature = "iceberg"))]
            runnel_runtime::object::publish_after_run_with_publisher(
                control,
                loaded,
                manifest,
                run_id,
                events_before,
                &mut self.publisher,
            );
        }
    }

    fn events_world(name: &str) -> World {
        let world = world(name);
        write_project(
            &world,
            json!({
                "orders_clean": {"sql": "transform/orders_clean.sql", "primary_key": ["order_id"]},
            }),
            json!({"orders_clean": orders_schema()}),
            json!("parquet"),
        );
        let path = world.dir.join("pipeline.json");
        let mut pipeline: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        pipeline["transform"][world.pipeline_id()]["output"]["events"] = json!({
            "topic": "projects/example-project/topics/order-events",
            "key": "{{ record['order_id'] }}",
            "source": "urn:runnel:example-org:pipelines:example-pipeline",
        });
        std::fs::write(&path, serde_json::to_vec(&pipeline).unwrap()).unwrap();
        world
    }

    fn run(world: &World, key: &str, publisher: &Publisher) {
        let mut console = Collect::default();
        let code = command::execute_with(
            &args(world, key),
            &MemoryStores(world.store.clone()),
            &NeverCancelled,
            &mut console,
            Publication {
                publisher: publisher.clone(),
                #[cfg(feature = "iceberg")]
                objects: world.store.clone(),
            },
        );
        assert_eq!(code, 0, "{}", console.stderr);
    }

    #[test]
    fn events_of_rows_without_control_columns_keep_their_id_across_reruns() {
        let first = events_world("events-a");
        first.bucket.put(
            "exports/orders/a.parquet",
            "2026-11-01T00:00:00Z",
            orders(&[(1, "ana", 10)]),
        );
        let publisher = Publisher::default();
        run(&first, "run-1", &publisher);
        let published = publisher.0.lock().unwrap().clone();
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].0, "1");

        // The same row, read again in another window by a rerun from nothing (a new store, the same
        // pipeline), publishes the same event ID.
        let rerun = world_named_like(&first, "events-b");
        std::fs::copy(
            first.dir.join("pipeline.json"),
            rerun.dir.join("pipeline.json"),
        )
        .unwrap();
        rerun.bucket.put(
            "exports/orders/a.parquet",
            "2026-11-01T00:00:00Z",
            orders(&[(1, "ana", 10)]),
        );
        rerun.bucket.put(
            "exports/orders/b.parquet",
            "2026-11-02T00:00:00Z",
            orders(&[(2, "bo", 20)]),
        );
        let again = Publisher::default();
        run(&rerun, "run-1", &again);
        let republished = again.0.lock().unwrap().clone();
        let one = republished
            .iter()
            .find(|(key, _)| key == "1")
            .expect("an event of key 1");
        assert_eq!(one.1, published[0].1, "the event ID is stable");

        // A changed row is another version: another event ID.
        let changed = world_named_like(&first, "events-c");
        std::fs::copy(
            first.dir.join("pipeline.json"),
            changed.dir.join("pipeline.json"),
        )
        .unwrap();
        changed.bucket.put(
            "exports/orders/a.parquet",
            "2026-11-01T00:00:00Z",
            orders(&[(1, "ana", 11)]),
        );
        let other = Publisher::default();
        run(&changed, "run-1", &other);
        assert_ne!(other.0.lock().unwrap()[0].1, published[0].1);
    }
}

// ---- declared columns ----------------------------------------------------------------------------

fn order_columns() -> Value {
    json!([
        {"name": "order_id", "type": "integer", "nullable": false},
        {"name": "customer", "type": "string"},
        {"name": "amount", "type": "integer"},
    ])
}

/// A world whose stream declares its columns and whose orders SQL is `SELECT *`: the output has
/// exactly the declared columns.
fn declaring_world(name: &str) -> World {
    let world = world(name);
    write_files_document(&world, json!("parquet"), Some(order_columns()));
    std::fs::write(
        world.dir.join("transform/orders_clean.sql"),
        "SELECT * FROM orders",
    )
    .unwrap();
    world
}

/// An orders object whose columns are in another order, narrower than the declaration for the
/// order id (Int32), and with a column the declaration does not name.
fn shuffled_orders(rows: &[(i32, &str, i64)]) -> Vec<u8> {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("noise", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
            Field::new("order_id", DataType::Int32, false),
            Field::new("customer", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["x"; rows.len()])),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(arrow::array::Int32Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    parquet(&batch)
}

#[test]
fn a_stream_with_declared_columns_runs_end_to_end_as_a_projection() {
    let world = declaring_world("declared");
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        shuffled_orders(&[(1, "ana", 10), (2, "bo", 20)]),
    );
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-02T00:00:00Z",
        orders(&[(3, "cy", 30)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 3);
    assert_eq!(
        order_rows(&world),
        [
            (1, "ana".into(), 10),
            (2, "bo".into(), 20),
            (3, "cy".into(), 30)
        ]
    );
    // `SELECT *` has the declared columns and no other: `noise` is hidden, the order is declared.
    let rows = table_rows(&world, "orders_clean");
    assert!(
        rows.iter().all(|row| row.get("noise").is_none()),
        "{rows:?}"
    );

    // A later run reads only the new object, still as the projection.
    world.bucket.put(
        "exports/orders/c.parquet",
        "2026-11-03T00:00:00Z",
        shuffled_orders(&[(4, "di", 40)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 1);
    assert_eq!(order_rows(&world).len(), 4);
}

#[test]
fn an_object_that_lacks_a_declared_column_stops_the_run_naming_the_object_and_the_column() {
    let world = declaring_world("declared-missing");
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10)]),
    );
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringArray::from(vec!["bo"])),
        ],
    )
    .unwrap();
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-02T00:00:00Z",
        parquet(&batch),
    );
    let _ = runnel_files::take_refusal();
    let (code, result, stderr) = transform_run(&world, "run-1");
    assert_eq!(code, 3, "{result} {stderr}");
    let refusal = runnel_files::take_refusal().expect("the refusal");
    assert_eq!(refusal.code, "RNL-FILES-SCHEMA-MISMATCH");
    let detail = refusal.detail.unwrap();
    assert!(detail.contains("exports/orders/b.parquet"), "{detail}");
    assert!(
        detail.contains("column amount is missing where the declared type is integer"),
        "{detail}"
    );
    assert!(
        table_rows(&world, "orders_clean").is_empty(),
        "nothing committed"
    );
}

/// Resets the cursor of the stream `orders`, as `runnel state reset` does.
fn reset_orders_cursor(world: &World, reset_id: &str) {
    commit::reset_stream_state(
        &mut world.store.clone(),
        &world.pipeline_id(),
        r#"[null,"orders"]"#,
        reset_id,
        Utc::now(),
        TIMEOUT,
    )
    .unwrap();
}

/// Declaring `columns` on a stream that has a cursor, or changing them, edits the source document,
/// but not what the stored cursor means, so it never stops the stream: the run goes on from the
/// stored cursor. `runnel state reset` still clears the cursor, and the next run reads the whole
/// prefix again under the declaration.
#[test]
fn declaring_or_changing_columns_on_a_stream_with_a_cursor_never_stops_the_stream() {
    let world = declaring_world("declared-change");
    write_files_document(&world, json!("parquet"), None);
    world.bucket.put(
        "exports/orders/a.parquet",
        "2026-11-01T00:00:00Z",
        orders(&[(1, "ana", 10)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-1");
    succeeded(code, &result, &stderr);
    assert_eq!(world.bucket.reads(), 1);

    // Adding `columns`: the run goes on and reads the new object.
    write_files_document(&world, json!("parquet"), Some(order_columns()));
    world.bucket.put(
        "exports/orders/b.parquet",
        "2026-11-02T00:00:00Z",
        orders(&[(2, "bo", 20)]),
    );
    let (code, result, stderr) = transform_run(&world, "run-2");
    succeeded(code, &result, &stderr);
    assert_eq!(order_rows(&world).len(), 2);

    // The document as it was keeps working.
    write_files_document(&world, json!("parquet"), None);
    let (code, result, stderr) = transform_run(&world, "run-3");
    succeeded(code, &result, &stderr);
    assert_eq!(order_rows(&world).len(), 2);

    // After a reset the declaration applies, and the prefix is read again in full.
    write_files_document(&world, json!("parquet"), Some(order_columns()));
    reset_orders_cursor(&world, "reset-1");
    let (code, result, stderr) = transform_run(&world, "run-4");
    succeeded(code, &result, &stderr);
    assert_eq!(last_window(&world), 2, "both objects, read again");
    assert_eq!(
        order_rows(&world).len(),
        2,
        "the deduplicated output converges"
    );

    // Changing the declared columns goes on the same way.
    write_files_document(
        &world,
        json!("parquet"),
        Some(json!([
            {"name": "order_id", "type": "integer", "nullable": false},
            {"name": "customer", "type": "string"},
            {"name": "amount", "type": "number"},
        ])),
    );
    world.bucket.put(
        "exports/orders/c.parquet",
        "2026-11-03T00:00:00Z",
        orders(&[(3, "cy", 30)]),
    );
    // The source now reads `amount` as a number; the derived table keeps its declared integer,
    // so its query says so.
    std::fs::write(
        world.dir.join("transform/orders_clean.sql"),
        "SELECT order_id, customer, CAST(amount AS BIGINT) AS amount FROM orders",
    )
    .unwrap();
    let (code, result, stderr) = transform_run(&world, "run-5");
    succeeded(code, &result, &stderr);
    assert_eq!(order_rows(&world).len(), 3);
}
