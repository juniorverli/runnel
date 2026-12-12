//! `runnel-transform run` over an origin laid out as a flat-parts prefixed service writes it: a GCS
//! destination with a `prefix`, `layout: flat_parts`, a `raw_path`, a stream published under a
//! `raw_name`, a stream with its own date partitioning, so the committed schema binds the
//! write mode around the date-partitioned document, and parts published under `dt=YYYY-MM-DD/`.
//!
//! The origin runs through the real object run path into an in-memory bucket, its control records
//! under `<prefix>/_runnel/` as the GCS store keeps them, and its flat parts are published after the
//! commit. The derived connection is defined inline in this fixture: its connection, its SQL and its
//! destination, read once through a `runnel-view` source over the committed view and once through a
//! `files` source over the published `raw/` folder.

#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::hidden_area::{control_object_name, hidden_root};
use runnel_core::commit::{
    self, CasResult, CommitControlPort, CommitError, ObjectRef, StagedListing, TerminalStatus,
    VersionedObject,
};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled, ObjectPort,
    SecretPort, SecretValue,
};
use runnel_core::sources::SourceObjectStore;
use runnel_gcs::flat_parts::PublishedObjectPort;
use runnel_transform_cli::command::{self, Collect, RunArgs, StoreDestination, Stores};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 8 * 1024 * 1024;
/// The origin connection, its destination prefix and its raw folders, as a prefixed service names them.
const ORIGIN: &str = "herbarium-surveys";
const ORIGIN_BUCKET: &str = "example-bucket";
const ORIGIN_PREFIX: &str = "surveys";
const RAW_PATH: &str = "surveys";
const STREAM: &str = "survey_details";
const RAW_NAME: &str = "surveys";
/// The derived connection's bucket.
const DERIVED_BUCKET: &str = "derived-bucket";

const DERIVED_CONNECTION_YAML: &str = "\
id: herbarium-surveys-derived
streams:
  - name: survey_details
    sync_mode: incremental
transform:
  outputs:
    survey_readings:
      sql: survey_readings.sql
      # The origin keeps every read of a survey; the newest read of a leg wins.
      primary_key: [survey_id, reading_id, segment_type, segment_start]
      order_by: extracted_at
";

const DERIVED_SQL: &str = r#"-- survey_readings: one row per segment of each reading of each observer of each survey.
-- DataFusion dialect: camel-case column names are quoted, and a NULL list unnests to one NULL row,
-- so each stage drops those rows before the next one.
WITH observers AS (
  SELECT "surveyId", "surveyStart", "surveyEnd", "originDirection",
         _runnel_extracted_at,
         unnest(json_get_array(_runnel_data_json, 'observers')) AS observer
  FROM survey_details
),
observers_present AS (
  SELECT * FROM observers WHERE observer IS NOT NULL
),
readings AS (
  SELECT "surveyId", "surveyStart", "surveyEnd", "originDirection",
         _runnel_extracted_at,
         json_get_str(observer, 'observerId') AS observer_id,
         json_get_str(observer, 'role') AS observer_role,
         unnest(json_get_array(observer, 'readings')) AS reading
  FROM observers_present
),
readings_present AS (
  SELECT * FROM readings WHERE reading IS NOT NULL
),
segments AS (
  SELECT "surveyId", "surveyStart", "surveyEnd", "originDirection",
         _runnel_extracted_at, observer_id, observer_role,
         json_get_str(reading, 'readingId') AS reading_id,
         json_get_str(reading, 'instrument') AS instrument,
         json_get_str(reading, 'direction') AS reading_direction,
         unnest(json_get_array(reading, 'segments')) AS segment
  FROM readings_present
),
segments_present AS (
  SELECT * FROM segments WHERE segment IS NOT NULL
)
SELECT coalesce("surveyId", '') AS survey_id,
       "originDirection" AS survey_direction,
       observer_id,
       observer_role,
       coalesce(reading_id, '') AS reading_id,
       instrument,
       reading_direction,
       coalesce(json_get_str(segment, 'segmentType'), '') AS segment_type,
       coalesce(json_get_str(segment, 'segmentStart'), '') AS segment_start,
       json_get_str(segment, 'segmentEnd') AS segment_end,
       json_get_str(segment, 'bedId') AS bed_id,
       json_get_str(segment, 'disconnectType') AS disconnect_type,
       json_get_str(segment, 'outcomeCode') AS outcome_code,
       arrow_cast(_runnel_extracted_at, 'Timestamp(Microsecond, Some("UTC"))') AS extracted_at
FROM segments_present
"#;

const DERIVED_DESTINATION_YAML: &str = "\
type: gcs
bucket: example-bucket
prefix: herbarium-surveys-derived/
format: parquet
write_mode: append_deduped
schema:
  type: object
  properties:
    surveyId: {type: string}
stream_schemas:
  survey_readings:
    type: object
    properties:
      survey_id: {type: string}
      survey_direction: {type: string}
      observer_id: {type: string}
      observer_role: {type: string}
      reading_id: {type: string}
      instrument: {type: string}
      reading_direction: {type: string}
      segment_type: {type: string}
      segment_start: {type: string}
      segment_end: {type: string}
      bed_id: {type: string}
      disconnect_type: {type: string}
      outcome_code: {type: string}
      extracted_at: {type: string, format: date-time}
    required: [survey_id, reading_id, segment_type, segment_start]
";

const DERIVED_ORIGIN_YAML: &str = "\
api_version: runnel/v1
kind: runnel-view
origin:
  connection_id: herbarium-surveys
  bucket: example-bucket
  format: parquet
streams:
  - name: survey_details
";

// ---- the bucket ----------------------------------------------------------------------------------

/// Each object name's bytes, generation and update time, and the last generation given.
type Objects = (BTreeMap<String, (VersionedObject, DateTime<Utc>)>, u64);

/// One in-memory bucket, addressed by full object names.
#[derive(Clone, Default)]
struct Bucket(Arc<Mutex<Objects>>);

impl Bucket {
    fn insert(&self, path: &str, bytes: Vec<u8>) -> u64 {
        let mut state = self.0.lock().unwrap();
        state.1 += 1;
        let generation = state.1;
        // Each write is a second later than the one before, as a store would report it.
        let at = DateTime::UNIX_EPOCH + chrono::Duration::seconds(generation as i64);
        state
            .0
            .insert(path.to_owned(), (VersionedObject { bytes, generation }, at));
        generation
    }

    fn get(&self, path: &str) -> Option<VersionedObject> {
        self.0
            .lock()
            .unwrap()
            .0
            .get(path)
            .map(|(object, _)| object.clone())
    }

    fn names_under(&self, prefix: &str) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .0
            .keys()
            .filter(|name| name.starts_with(prefix))
            .cloned()
            .collect()
    }

    fn listing(&self, prefix: &str) -> Vec<StagedListing> {
        self.0
            .lock()
            .unwrap()
            .0
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, (object, at))| StagedListing {
                path: name.clone(),
                generation: object.generation,
                updated_at: *at,
                bytes: object.bytes.len() as u64,
            })
            .collect()
    }

    /// The control store of a destination with `prefix`: its logical control paths lie under
    /// `[<prefix>/]_runnel/`, as `GcsObjectStore::in_prefix` keeps them.
    fn control(&self, prefix: &str) -> Prefixed {
        Prefixed {
            root: hidden_root(prefix),
            bucket: self.clone(),
        }
    }

    fn read_checked(&self, object: &ObjectRef, max_bytes: usize) -> Result<Vec<u8>, CommitError> {
        let stored = self
            .get(&object.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stored.generation != object.generation
            || stored.bytes.len() > max_bytes
            || stored.bytes.len() as u64 != object.bytes
            || hex::encode(Sha256::digest(&stored.bytes)) != object.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(stored.bytes)
    }

    fn cas(&self, path: &str, expected: Option<u64>, bytes: Vec<u8>) -> CasResult {
        if self.get(path).map(|object| object.generation) != expected {
            return CasResult::Conflict;
        }
        CasResult::Written {
            generation: self.insert(path, bytes),
        }
    }
}

impl ObjectPort for Bucket {
    fn put(&mut self, path: &str, bytes: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        match self.cas(path, None, bytes) {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => Err(ExecutionError::Sink),
        }
    }
}

impl PublishedObjectPort for Bucket {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        _: Duration,
    ) -> Result<Option<u64>, CommitError> {
        let stored = self
            .get(&source.path)
            .filter(|stored| stored.generation == source.generation)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if self.get(name).is_some() {
            return Ok(None);
        }
        Ok(Some(self.insert(name, stored.bytes)))
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        _: Duration,
    ) -> Result<bool, CommitError> {
        Ok(self.get(name).is_some_and(|stored| {
            stored.bytes.len() as u64 == bytes
                && hex::encode(Sha256::digest(&stored.bytes)) == sha256
        }))
    }

    fn list_published(
        &mut self,
        prefix: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        Ok(self.listing(prefix))
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        _: Duration,
    ) -> Result<bool, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.0.get(name).map(|(object, _)| object.generation) == Some(generation) {
            state.0.remove(name);
            return Ok(true);
        }
        Ok(false)
    }
}

impl SourceObjectStore for Bucket {
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        let listed = self.listing(prefix);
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
        match self.get(name) {
            Some(object) if object.generation == generation => {
                if object.bytes.len() > max_bytes {
                    return Err(CommitError::ViewMaterializationLimitExceeded);
                }
                Ok(Some(object.bytes))
            }
            _ => Ok(None),
        }
    }
}

/// A bucket's control store under one destination prefix.
#[derive(Clone)]
struct Prefixed {
    root: String,
    bucket: Bucket,
}

impl CommitControlPort for Prefixed {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.bucket.get(&control_object_name(&self.root, path)))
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
        Ok(self
            .bucket
            .cas(&control_object_name(&self.root, path), expected, bytes))
    }

    fn verify_output(&mut self, object: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        self.bucket.read_checked(object, usize::MAX).map(|_| ())
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.bucket.read_checked(object, max_bytes)
    }
}

impl ObjectPort for Prefixed {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.bucket.put(path, bytes, timeout)
    }
}

impl runnel_iceberg::TableObjectRead for Prefixed {
    fn read_table_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        let stored = self.bucket.get(path).ok_or(ExecutionError::Sink)?;
        if stored.bytes.len() > max_bytes {
            return Err(ExecutionError::Budget);
        }
        Ok(stored.bytes)
    }
}

/// The derived connection's stores: the control records under its destination prefix, the objects
/// by their full names.
struct DerivedStores(Bucket);

impl Stores for DerivedStores {
    type Control = Prefixed;
    type Objects = Prefixed;

    fn control(
        &self,
        _destination: StoreDestination<'_>,
        bucket: &str,
        prefix: &str,
    ) -> Result<Prefixed, &'static str> {
        assert_eq!(bucket, DERIVED_BUCKET);
        Ok(self.0.control(prefix))
    }

    fn objects(
        &self,
        _destination: StoreDestination<'_>,
        bucket: &str,
    ) -> Box<dyn Fn() -> Result<Prefixed, &'static str>> {
        assert_eq!(bucket, DERIVED_BUCKET);
        let bucket = self.0.clone();
        Box::new(move || Ok(bucket.control("")))
    }
}

// ---- registration --------------------------------------------------------------------------------

/// The origin bucket of the test running now. Tests in this file share one process, so each holds
/// the lock for its whole run.
static ORIGIN_STORE: Mutex<Option<Bucket>> = Mutex::new(None);
static SERIAL: Mutex<()> = Mutex::new(());
static REGISTER: Once = Once::new();

fn origin_store() -> Result<Bucket, ExecutionError> {
    ORIGIN_STORE
        .lock()
        .unwrap()
        .clone()
        .ok_or(ExecutionError::Configuration)
}

/// The `runnel-view` and `files` families over the origin bucket, registered before `runnel-transform run`
/// registers its own.
fn register() {
    REGISTER.call_once(|| {
        runnel_gcs::register_gcs().unwrap();
        runnel_view::register(Arc::new(
            |origin: &runnel_view::OriginLocation| -> Result<Box<dyn CommitControlPort>, ExecutionError> {
                match origin {
                    runnel_view::OriginLocation::Bucket { bucket, prefix } if bucket == ORIGIN_BUCKET => {
                        Ok(Box::new(origin_store()?.control(prefix)))
                    }
                    _ => Err(ExecutionError::Configuration),
                }
            },
        ))
        .unwrap();
        runnel_files::register(
            &["gs"],
            Arc::new(|_scheme: &str, bucket: &str| {
                if bucket != ORIGIN_BUCKET {
                    return Err(ExecutionError::Configuration);
                }
                Ok(Box::new(origin_store()?) as Box<dyn SourceObjectStore>)
            }),
        )
        .unwrap();
        command::register();
    });
}

// ---- the origin ----------------------------------------------------------------------------------

struct Replies(VecDeque<Value>);
impl HttpPort for Replies {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let body = self.0.pop_front().expect("a scripted reply");
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

struct At(DateTime<Utc>);
impl Clock for At {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

/// One survey as the export query returns it: two observers, each with one camera
/// reading; the visitor's reading has two segments, the curator's one.
fn survey(number: usize, day: &str) -> Value {
    let id = format!("survey-{number}");
    let start = format!("{day}T10:{:02}:00.000Z", number % 60);
    json!({
        "surveyId": id,
        "surveyStart": start,
        "surveyEnd": format!("{day}T11:{:02}:00.000Z", number % 60),
        "originDirection": "inbound",
        "observers": [
            {"observerId": format!("{id}-visitor"), "role": "visitor", "readings": [
                {"readingId": format!("{id}-s1"), "instrument": "camera", "direction": "inbound", "segments": [
                    {"segmentType": "interact", "segmentStart": start, "segmentEnd": start, "bedId": "queue-1"},
                    {"segmentType": "outcomeCode", "segmentStart": start, "segmentEnd": start, "outcomeCode": "done", "disconnectType": "client"}
                ]}
            ]},
            {"observerId": format!("{id}-curator"), "role": "curator", "readings": [
                {"readingId": format!("{id}-s2"), "instrument": "camera", "direction": "inbound", "segments": [
                    {"segmentType": "interact", "segmentStart": start, "segmentEnd": start}
                ]}
            ]},
            // A observer without readings: the SQL drops its NULL unnest row.
            {"observerId": format!("{id}-kiosk"), "role": "kiosk"}
        ]
    })
}

/// The segments `survey` holds: the derived rows of one survey.
const LEGS_PER_SURVEY: usize = 3;

fn write_json(dir: &Path, name: &str, value: &Value) {
    std::fs::write(dir.join(name), serde_json::to_vec(value).unwrap()).unwrap();
}

/// The origin connection, loaded as the deployed service's documents shape it.
fn origin_loaded(dir: &Path) -> runnel_core::ValidatedConfiguration {
    let schema = json!({"type": "object", "additionalProperties": true, "properties": {
        "surveyId": {"type": "string"},
        "surveyStart": {"type": "string"},
        "surveyEnd": {"type": "string"},
        "originDirection": {"type": "string"},
    }});
    write_json(
        dir,
        "source.json",
        &json!({
            "api_version": "runnel/v1",
            "kind": "manifest",
            "id": "origin-source",
            "version": "0.1.0",
            "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
            "base_url": "https://api.example.com/",
            "auth": {"type": "none"},
            "check": {"stream_names": [STREAM]},
            "streams": [{
                "name": STREAM,
                "path": "surveys",
                "method": "GET",
                "records_path": ["surveys"],
                "schema": schema,
            }],
        }),
    );
    write_json(
        dir,
        "connection.json",
        &json!({
            "id": ORIGIN,
            "streams": [{
                "name": STREAM, "raw_name": RAW_NAME, "sync_mode": "full_refresh",
                "schema": schema,
                "date_partitioning": {
                    "source_path": ["surveyStart"], "source_type": "date-time"
                }
            }]
        }),
    );
    write_json(
        dir,
        "destination.json",
        &json!({
            "type": "gcs", "bucket": ORIGIN_BUCKET, "prefix": ORIGIN_PREFIX, "format": "parquet",
            "layout": "flat_parts", "raw_path": RAW_PATH,
            "write_mode": "append", "schema": {"type": "object", "additionalProperties": true}
        }),
    );
    fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.json"),
        &dir.join("destination.json"),
    )
    .unwrap_or_else(|failure| panic!("origin admission failed: {failure:?}"))
}

/// One committed origin run of `surveys`, then the publication of its flat parts.
fn run_origin(
    bucket: &Bucket,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    surveys: Vec<Value>,
) {
    let mut control = bucket.control(ORIGIN_PREFIX);
    let (manifest, _) = runnel_runtime::object::run_staging_parts(
        loaded,
        run_id,
        &format!("{run_id}-attempt"),
        "worker",
        &Limits::default(),
        runnel_formats::BatchLimits::run_default(),
        bucket.clone(),
        &mut control,
        &mut Replies(VecDeque::from([json!({"surveys": surveys})])),
        &mut NoSecrets,
        &mut At("2026-11-21T12:00:00Z".parse().unwrap()),
        &NeverCancelled,
        commit::object_run_lease_policy(60).unwrap(),
    )
    .expect("the origin run starts");
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
    let after = runnel_runtime::flat_parts::publish_after_run_with(
        &mut control,
        &mut bucket.clone(),
        loaded,
        &manifest,
        run_id,
    );
    assert!(after.published > 0, "the run's parts are published");
}

// ---- the derived project --------------------------------------------------------------------------

struct World {
    origin: Bucket,
    derived: Bucket,
    dir: PathBuf,
    _serial: std::sync::MutexGuard<'static, ()>,
}

impl Drop for World {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A world whose origin committed `days`, each with `per_day` surveys, in one run per day.
fn world(days: &[&str], per_day: usize) -> World {
    let serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    register();
    let origin = Bucket::default();
    *ORIGIN_STORE.lock().unwrap() = Some(origin.clone());
    // The world directory is the `connections` folder of a bundle: each project is a folder of
    // it, and its manifest is `manifests/<project>/manifest.yaml` beside the folder.
    let dir = std::env::temp_dir()
        .join(format!("transform-raw-layout-{}", uuid::Uuid::new_v4()))
        .join("connections");
    std::fs::create_dir_all(dir.join("origin")).unwrap();
    let loaded = origin_loaded(&dir.join("origin"));
    let mut number = 0;
    for (index, day) in days.iter().enumerate() {
        let rows = (0..per_day)
            .map(|_| {
                number += 1;
                survey(number, day)
            })
            .collect();
        run_origin(&origin, &loaded, &format!("origin-run-{index}"), rows);
    }
    World {
        origin,
        derived: Bucket::default(),
        dir,
        _serial: serial,
    }
}

fn example(file: &str) -> String {
    match file {
        "connection.yaml" => DERIVED_CONNECTION_YAML.to_owned(),
        "survey_readings.sql" => DERIVED_SQL.to_owned(),
        "destination.yaml" => DERIVED_DESTINATION_YAML.to_owned(),
        "origin.yaml" => DERIVED_ORIGIN_YAML.to_owned(),
        other => panic!("unexpected fixture file {other}"),
    }
}

/// The example project in `dir` (a folder of the bundle's `connections`), with the example's
/// connection, SQL and destination values (in the test bucket), over `source`: a `runnel-view` or
/// `files` manifest, kept under the id of the project folder.
fn write_project(dir: &Path, source: &str) {
    use runnel_core::documents::{CONNECTION_OWNED_DESTINATION_FIELDS, read_document_value};
    std::fs::write(dir.join("raw-connection.yaml"), example("connection.yaml")).unwrap();
    std::fs::write(
        dir.join("survey_readings.sql"),
        example("survey_readings.sql"),
    )
    .unwrap();
    let destination_yaml = example("destination.yaml").replace(
        "bucket: example-bucket",
        &format!("bucket: {DERIVED_BUCKET}"),
    );
    std::fs::write(dir.join("raw-destination.yaml"), destination_yaml).unwrap();
    let id = dir.file_name().unwrap().to_str().unwrap();
    let manifest = dir.join("../../manifests").join(id);
    std::fs::create_dir_all(&manifest).unwrap();
    std::fs::write(manifest.join("manifest.yaml"), source).unwrap();
    let mut connection =
        read_document_value(&dir.join("raw-connection.yaml"), "connection").unwrap();
    let mut settings =
        read_document_value(&dir.join("raw-destination.yaml"), "destination").unwrap();
    if let (Some(fields), Some(settings)) = (connection.as_object_mut(), settings.as_object_mut()) {
        fields.insert("api_version".into(), json!("runnel/v1"));
        fields.insert("kind".into(), json!("connection"));
        fields.insert("source".into(), json!({"manifest": id}));
        for field in CONNECTION_OWNED_DESTINATION_FIELDS {
            if let Some(value) = settings.remove(*field) {
                fields.entry("output").or_insert_with(|| json!({}))[field] = value;
            }
        }
        let manifest = settings.remove("type").unwrap_or(Value::Null);
        fields.insert(
            "destination".into(),
            json!({"manifest": manifest, "config": settings}),
        );
    }
    std::fs::write(
        dir.join("connection.json"),
        serde_json::to_vec(&connection).unwrap(),
    )
    .unwrap();
}

/// The example's origin document, pointed at the origin's destination prefix.
fn view_source() -> String {
    let origin = example("origin.yaml");
    assert!(origin.contains("  bucket: example-bucket\n"), "{origin}");
    origin.replace(
        "  bucket: example-bucket\n",
        &format!("  bucket: {ORIGIN_BUCKET}\n  prefix: {ORIGIN_PREFIX}\n"),
    )
}

/// A `files` source over the published raw folder of the surveys stream, keyed by the raw-id
/// column the origin wrote, as a deduplicating destination requires.
fn files_source() -> String {
    format!(
        "api_version: runnel/v1\nkind: files\nformat: parquet\nstreams:\n  - name: {STREAM}\n    path: gs://{ORIGIN_BUCKET}/{ORIGIN_PREFIX}/raw/{RAW_PATH}/{RAW_NAME}/\n    primary_key: [_runnel_raw_id]\n"
    )
}

fn transform_run(world: &World, project: &str, key: &str) -> (u8, Value, String) {
    let mut console = Collect::default();
    let args = RunArgs {
        connection: Some(world.dir.join(project).join("connection.json")),
        idempotency_key: Some(key.to_owned()),
        json: true,
        ..RunArgs::default()
    };
    let code = command::execute(
        &args,
        &DerivedStores(world.derived.clone()),
        &NeverCancelled,
        &mut console,
    );
    let result = serde_json::from_str(console.stdout.trim()).unwrap_or(Value::Null);
    (code, result, console.stderr)
}

/// The production publication with the in-memory derived bucket as its data store.
#[derive(Clone)]
struct BucketPublication(Bucket);

impl runnel_runtime::derived::publication::PublicationDriver for BucketPublication {
    fn prepare_catalog<S: runnel_core::execution::SecretPort>(
        &mut self,
        _: &runnel_core::ValidatedConfiguration,
        _: &mut S,
    ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, commit::RunFailure> {
        Ok(None)
    }

    fn publish_after_run<C: CommitControlPort>(
        &mut self,
        control: &mut C,
        loaded: &runnel_core::ValidatedConfiguration,
        manifest: &mut commit::RunManifest,
        run_id: &str,
        events_before: runnel_runtime::object::EventsBefore,
        budget: runnel_runtime::budget::AfterRunBudget,
    ) {
        runnel_runtime::object::publish_after_run_with_flat_parts_within(
            control,
            &mut self.0,
            loaded,
            manifest,
            run_id,
            events_before,
            budget,
        );
    }
}

/// [`transform_run`] with the derived output published through [`BucketPublication`].
fn transform_run_published(world: &World, project: &str, key: &str) -> (u8, Value, String) {
    let mut console = Collect::default();
    let args = RunArgs {
        connection: Some(world.dir.join(project).join("connection.json")),
        idempotency_key: Some(key.to_owned()),
        json: true,
        ..RunArgs::default()
    };
    let code = command::execute_with(
        &args,
        &DerivedStores(world.derived.clone()),
        &NeverCancelled,
        &mut console,
        BucketPublication(world.derived.clone()),
    );
    let result = serde_json::from_str(console.stdout.trim()).unwrap_or(Value::Null);
    (code, result, console.stderr)
}

fn project(world: &World, name: &str, adapter: &str, source: &str) {
    let dir = world.dir.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    let _ = adapter;
    write_project(&dir, source);
}

/// Every row of the derived `survey_readings` table of the connection `connection`.
fn readings(world: &World, connection: &str) -> Vec<Value> {
    let mut control = world.derived.control("herbarium-surveys-derived/");
    let output = format!("{connection}--survey_readings");
    let Some(view) = commit::resolve_stream_view(
        &mut control,
        &output,
        r#"[null,"survey_readings"]"#,
        TIMEOUT,
    )
    .unwrap() else {
        return Vec::new();
    };
    view.objects
        .iter()
        .flat_map(|object| {
            let bytes = control.read_output(object, MAX_BYTES, TIMEOUT).unwrap();
            runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 100_000).unwrap()
        })
        .collect()
}

fn surveys_of(rows: &[Value]) -> BTreeSet<String> {
    rows.iter()
        .map(|row| row["survey_id"].as_str().unwrap().to_owned())
        .collect()
}

// ---- the layout ----------------------------------------------------------------------------------

#[test]
fn the_fixture_has_the_deployed_layout() {
    let world = world(&["2026-11-20", "2026-11-21"], 2);
    let raw = world
        .origin
        .names_under(&format!("{ORIGIN_PREFIX}/raw/{RAW_PATH}/{RAW_NAME}/"));
    assert!(!raw.is_empty());
    for name in &raw {
        let rest = name
            .strip_prefix(&format!(
                "{ORIGIN_PREFIX}/raw/{RAW_PATH}/{RAW_NAME}/dt=2026-11-2"
            ))
            .unwrap_or_else(|| panic!("{name} is under a dt= folder of the raw name"));
        assert!(rest.ends_with(".parquet"), "{name}");
    }
    assert!(
        world
            .origin
            .get(&format!(
                "{ORIGIN_PREFIX}/_runnel/control/connections/{ORIGIN}/commit-pointer.json"
            ))
            .is_some(),
        "the control records lie under the prefix's hidden root"
    );
    // The committed schema binds the write mode around the date-partitioned document.
    let mut control = world.origin.control(ORIGIN_PREFIX);
    let pointer = commit::decode_pointer(
        &control
            .read(&commit::pointer_path(ORIGIN), TIMEOUT)
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    let identity = &pointer.streams[&format!(r#"[null,"{STREAM}"]"#)].identity;
    let document = commit::read_schema_document(&mut control, ORIGIN, &identity.schema, TIMEOUT)
        .unwrap()
        .unwrap();
    assert!(document.get("stream_write_mode").is_some(), "{document}");
    assert!(
        document["base_output"].get("date_partitioning").is_some(),
        "{document}"
    );
}

// ---- runnel-view -----------------------------------------------------------------------------------

#[test]
fn the_example_derived_reads_a_prefixed_flat_parts_origin_through_runnel_view() {
    let world = world(&["2026-11-20", "2026-11-21"], 3);
    project(&world, "view", "view", &view_source());
    let (code, result, stderr) = transform_run(&world, "view", "view-1");
    assert_eq!(code, 0, "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result} {stderr}");
    let rows = readings(&world, "herbarium-surveys-derived");
    assert_eq!(rows.len(), 6 * LEGS_PER_SURVEY, "{stderr}");
    assert_eq!(surveys_of(&rows).len(), 6);
    // Nothing new: the next run is idle.
    let (code, result, stderr) = transform_run(&world, "view", "view-2");
    assert_eq!(code, 0, "{result} {stderr}");
    assert_eq!(
        rows.len(),
        readings(&world, "herbarium-surveys-derived").len()
    );
}

// ---- a new connection over an older one's raw folder -----------------------------------------------

/// The example derived, published as flat parts under `raw_path`, in the project `name`.
fn flat_parts_project(world: &World, name: &str, connection_id: &str, raw_path: &str) {
    flat_parts_project_over(world, name, connection_id, raw_path, "view", &view_source());
}

/// [`flat_parts_project`] over the source `adapter` reads from `source`.
fn flat_parts_project_over(
    world: &World,
    name: &str,
    connection_id: &str,
    raw_path: &str,
    adapter: &str,
    source: &str,
) {
    project(world, name, adapter, source);
    let dir = world.dir.join(name);
    let edit = |file: &str, change: &dyn Fn(&mut Value)| {
        let path = dir.join(file);
        let mut document: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        change(&mut document);
        std::fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
    };
    edit("connection.json", &|connection| {
        connection["destination"]["config"]["layout"] = json!("flat_parts");
        connection["id"] = json!(connection_id);
        connection["output"]["raw_path"] = json!(raw_path);
    });
}

// The derived output is published as flat parts. This harness has no storage that a client could
// reach, so the connection publishes through `BucketPublication`: the production driver's
// publication, with the in-memory derived bucket as the data store, under the budget the stage gives
// it. Against an unreachable store the production driver ends its publication by that budget and the
// run succeeds with the publication pending; `transform_run.rs` and the runtime's `flat_parts_run.rs`
// hold that proof. What this test holds is the refusal of a second connection over the same raw folder.
#[test]
fn a_new_connection_over_an_older_ones_raw_folder_is_refused_naming_the_cause_and_the_fix() {
    let world = world(&["2026-11-20", "2026-11-21"], 3);
    flat_parts_project(&world, "first", "derived-first", "derived-readings");
    let (code, result, stderr) = transform_run_published(&world, "first", "first-1");
    assert_eq!(code, 0, "{result} {stderr}");
    let rows = readings(&world, "derived-first");
    assert_eq!(rows.len(), 6 * LEGS_PER_SURVEY, "{stderr}");
    let owner = world
        .derived
        .get("herbarium-surveys-derived/_runnel/control/owners/derived-readings/survey_readings.json")
        .expect("the first connection owns the raw folder")
        .bytes;

    // Another connection ID writes the same raw folder: refused, with the cause and the fix named.
    flat_parts_project(&world, "second", "derived-second", "derived-readings");
    let (code, result, stderr) = transform_run_published(&world, "second", "second-1");
    assert_eq!(code, 3, "{result} {stderr}");
    assert_eq!(
        result["execution_failure"]["kind"], "configuration",
        "{result}"
    );
    assert_eq!(
        result["execution_failure"]["step"], "dedup_finish",
        "{result}"
    );
    // The refusal itself (code, output and fix) is printed to the process stderr by the stage, which
    // the in-process console does not carry; the registry guard keeps its code registered.
    // The protection holds: the owner is unchanged and the second connection wrote no row.
    assert_eq!(
        world
            .derived
            .get("herbarium-surveys-derived/_runnel/control/owners/derived-readings/survey_readings.json")
            .unwrap()
            .bytes,
        owner
    );
    assert!(readings(&world, "derived-second").is_empty());
    assert_eq!(readings(&world, "derived-first").len(), rows.len());

    // The fix the message names: the new connection's own raw_path.
    flat_parts_project(&world, "third", "derived-second", "derived-readings-second");
    let (code, result, stderr) = transform_run_published(&world, "third", "third-1");
    assert_eq!(code, 0, "{result} {stderr}");
    assert_eq!(
        readings(&world, "derived-second").len(),
        rows.len(),
        "{stderr}"
    );
}

/// The refusal prints its code, the output and the fix to the process stderr, which the in-process
/// console does not carry. The test binary runs the refusal test again as a child and reads that
/// stderr, so the text the page promises is the text a person sees.
#[test]
fn the_refusal_of_a_second_connection_prints_its_code_and_the_fix_to_stderr() {
    const CHILD: &str =
        "a_new_connection_over_an_older_ones_raw_folder_is_refused_naming_the_cause_and_the_fix";
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([CHILD, "--exact", "--nocapture", "--test-threads=1"])
        .output()
        .expect("the test binary runs itself");
    assert!(output.status.success(), "the child test passes");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let line = stderr
        .lines()
        .find(|line| line.contains("RNL-TRANSFORM-OUTPUT-RAW-FOLDER-OWNED"))
        .unwrap_or_else(|| panic!("the refusal is printed: {stderr}"));
    assert!(
        line.contains("/raw_path (output survey_readings)"),
        "{line}"
    );
    assert!(line.contains("belongs to another connection"), "{line}");
    assert!(
        line.contains("Set a raw_path of its own in the connection's output block"),
        "{line}"
    );
}

// ---- a raw publication that did not finish is finished by a run that stages nothing ----------------

/// The derived bucket as a flat-parts data store whose copies a test can refuse.
#[derive(Clone)]
struct SwitchedBucket {
    bucket: Bucket,
    refuse_copies: Arc<std::sync::atomic::AtomicBool>,
}

impl PublishedObjectPort for SwitchedBucket {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        if self.refuse_copies.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(CommitError::StoreFailure);
        }
        self.bucket.copy_create_only(source, name, timeout)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.bucket.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.bucket.list_published(prefix, max, timeout)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.bucket.delete_published(name, generation, timeout)
    }
}

/// The production publication of flat parts over [`SwitchedBucket`].
#[derive(Clone)]
struct SwitchedPublication(SwitchedBucket);

impl runnel_runtime::derived::publication::PublicationDriver for SwitchedPublication {
    fn prepare_catalog<S: runnel_core::execution::SecretPort>(
        &mut self,
        _: &runnel_core::ValidatedConfiguration,
        _: &mut S,
    ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, commit::RunFailure> {
        Ok(None)
    }

    fn publish_after_run<C: CommitControlPort>(
        &mut self,
        control: &mut C,
        loaded: &runnel_core::ValidatedConfiguration,
        manifest: &mut commit::RunManifest,
        run_id: &str,
        events_before: runnel_runtime::object::EventsBefore,
        budget: runnel_runtime::budget::AfterRunBudget,
    ) {
        runnel_runtime::object::publish_after_run_with_flat_parts_within(
            control,
            &mut self.0,
            loaded,
            manifest,
            run_id,
            events_before,
            budget,
        );
    }
}

fn transform_run_switched(
    world: &World,
    driver: &SwitchedPublication,
    project: &str,
    key: &str,
) -> (u8, Value, String) {
    let mut console = Collect::default();
    let args = RunArgs {
        connection: Some(world.dir.join(project).join("connection.json")),
        idempotency_key: Some(key.to_owned()),
        json: true,
        ..RunArgs::default()
    };
    let code = command::execute_with(
        &args,
        &DerivedStores(world.derived.clone()),
        &NeverCancelled,
        &mut console,
        driver.clone(),
    );
    let result = serde_json::from_str(console.stdout.trim()).unwrap_or(Value::Null);
    (code, result, console.stderr)
}

/// The names of the published raw parts of the derived connection.
fn derived_raw_parts(world: &World) -> Vec<String> {
    world
        .derived
        .names_under("herbarium-surveys-derived/raw/derived-readings/")
}

/// The rows of the published raw parts, in the order of their names.
fn derived_raw_rows(world: &World) -> Vec<Value> {
    derived_raw_parts(world)
        .iter()
        .flat_map(|name| {
            let bytes = world.derived.get(name).expect("a listed part").bytes;
            runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 100_000).unwrap()
        })
        .collect()
}

fn history_length(world: &World, connection: &str) -> usize {
    let mut control = world.derived.control("herbarium-surveys-derived/");
    let pointer = control
        .read(
            &commit::pointer_path(&format!("{connection}--survey_readings")),
            TIMEOUT,
        )
        .unwrap()
        .expect("the output committed");
    commit::decode_pointer(&pointer.bytes)
        .unwrap()
        .history
        .len()
}

/// The run's result names the output whose raw publication is pending, and why.
fn assert_pending_reported(result: &Value, stderr: &str) {
    let warnings = result["publication_warnings"]
        .as_array()
        .unwrap_or_else(|| panic!("the result carries the pending publication: {result}"));
    let named = warnings
        .iter()
        .filter_map(Value::as_str)
        .find(|warning| warning.contains("survey_readings") && warning.contains("derived-first"))
        .unwrap_or_else(|| panic!("a warning names the output: {warnings:?}"));
    assert!(
        named.contains("Flat parts publication pending (storage_failed)"),
        "the warning names its reason: {named}"
    );
    let _ = stderr;
}

fn pending_raw_world(refused_key: &str) -> (World, SwitchedPublication, usize) {
    let world = world(&["2026-11-20", "2026-11-21"], 3);
    flat_parts_project(&world, "first", "derived-first", "derived-readings");
    let driver = SwitchedPublication(SwitchedBucket {
        bucket: world.derived.clone(),
        refuse_copies: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    });
    let (code, result, stderr) = transform_run_switched(&world, &driver, "first", refused_key);
    assert_eq!(code, 0, "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    assert!(
        derived_raw_parts(&world).is_empty(),
        "no copy happened: {:?}",
        derived_raw_parts(&world)
    );
    assert_pending_reported(&result, &stderr);
    let committed = readings(&world, "derived-first");
    assert_eq!(committed.len(), 6 * LEGS_PER_SURVEY, "{stderr}");
    let history = history_length(&world, "derived-first");
    driver
        .0
        .refuse_copies
        .store(false, std::sync::atomic::Ordering::SeqCst);
    (world, driver, history)
}

fn assert_raw_equals_committed(world: &World) {
    let committed = readings(world, "derived-first");
    let mut published = derived_raw_rows(world);
    assert_eq!(
        published.len(),
        committed.len(),
        "the raw folder holds the committed view: {:?}",
        derived_raw_parts(world)
    );
    let key = |row: &Value| row["_runnel_raw_id"].to_string();
    published.sort_by_key(key);
    let mut expected = committed;
    expected.sort_by_key(key);
    assert_eq!(
        published
            .iter()
            .map(|row| row["_runnel_raw_id"].clone())
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|row| row["_runnel_raw_id"].clone())
            .collect::<Vec<_>>()
    );
}

#[test]
fn an_idle_run_finishes_the_raw_publication_a_flat_parts_output_left_pending() {
    let (world, driver, history) = pending_raw_world("first-1");
    // A new key over the same origin stages nothing: the run is idle.
    let (code, result, stderr) = transform_run_switched(&world, &driver, "first", "first-2");
    assert_eq!(code, 0, "{result} {stderr}");
    assert_raw_equals_committed(&world);
    assert_eq!(
        history_length(&world, "derived-first"),
        history,
        "nothing was extracted again: {stderr}"
    );
}

#[test]
fn a_reused_key_finishes_the_raw_publication_a_flat_parts_output_left_pending() {
    let (world, driver, history) = pending_raw_world("first-1");
    let (code, result, stderr) = transform_run_switched(&world, &driver, "first", "first-1");
    assert_eq!(code, 0, "{result} {stderr}");
    assert_raw_equals_committed(&world);
    assert_eq!(
        history_length(&world, "derived-first"),
        history,
        "nothing was extracted again: {stderr}"
    );
}

/// The derived control, failing the commit of the connection's own pointer while `fail` is set: the
/// outputs have committed by then, and the connection's run has not.
struct FailOuterCommit {
    inner: Prefixed,
    fail: Arc<std::sync::atomic::AtomicBool>,
}

impl CommitControlPort for FailOuterCommit {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if path == commit::pointer_path("derived-first")
            && self.fail.load(std::sync::atomic::Ordering::SeqCst)
            && commit::decode_pointer(&bytes).is_ok_and(|pointer| !pointer.history.is_empty())
        {
            return Err(CommitError::StoreFailure);
        }
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.inner.read_output(object, max_bytes, timeout)
    }
}

struct FailOuterStores {
    inner: DerivedStores,
    fail: Arc<std::sync::atomic::AtomicBool>,
}

impl Stores for FailOuterStores {
    type Control = FailOuterCommit;
    type Objects = Prefixed;

    fn control(
        &self,
        destination: StoreDestination<'_>,
        bucket: &str,
        prefix: &str,
    ) -> Result<FailOuterCommit, &'static str> {
        Ok(FailOuterCommit {
            inner: self.inner.control(destination, bucket, prefix)?,
            fail: Arc::clone(&self.fail),
        })
    }

    fn objects(
        &self,
        destination: StoreDestination<'_>,
        bucket: &str,
    ) -> Box<dyn Fn() -> Result<Prefixed, &'static str>> {
        self.inner.objects(destination, bucket)
    }
}

/// The retry of an output committed earlier (`Key::Done`), through the production predicate and the
/// production retry. With no time left it makes no storage call and says so, and the pending raw
/// publication stays for the run that has time.
#[test]
fn the_retry_of_a_committed_output_with_no_time_is_reported_pending_and_touches_nothing() {
    use runnel_runtime::derived::publication::{Catalogs, output_retry_shared};
    let (world, driver, history) = pending_raw_world("first-1");
    let loaded = runnel_core::load_connection(
        &world.dir.join("first").join("connection.json"),
        runnel_core::LoadScope::All,
        None,
    )
    .expect("the connection loads");
    let plan = runnel_transform_cli::transform::run::plan_of(&loaded)
        .expect("the block is valid")
        .expect("the connection has a block");
    let outputs = runnel_transform_cli::transform::run::output_configurations(&loaded, &plan)
        .expect("the outputs load");
    assert!(
        runnel_runtime::derived::publication::output_needs_publication(&outputs[0].loaded),
        "a flat-parts output has a publication to finish"
    );
    let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
    let mut retry = output_retry_shared(
        Arc::new(Mutex::new(Catalogs::new())),
        Arc::clone(&warnings),
        driver.clone(),
    );
    let mut control = runnel_transform_cli::transform::shared::SharedControl::new(
        world.derived.control("herbarium-surveys-derived/"),
    );

    retry(
        &mut control,
        &outputs[0],
        "attempt",
        Utc::now(),
        Duration::ZERO,
        &NeverCancelled,
    );

    let reported = warnings.lock().unwrap().clone();
    assert_eq!(reported.len(), 1, "{reported:?}");
    assert!(
        reported[0].contains("survey_readings") && reported[0].contains("deadline_exceeded"),
        "{reported:?}"
    );
    assert!(
        derived_raw_parts(&world).is_empty(),
        "no storage call was made"
    );
    assert_eq!(history_length(&world, "derived-first"), history);

    // With time, the same retry finishes the raw publication and reports nothing.
    warnings.lock().unwrap().clear();
    retry(
        &mut control,
        &outputs[0],
        "attempt",
        Utc::now(),
        Duration::from_secs(30),
        &NeverCancelled,
    );
    assert!(
        warnings.lock().unwrap().is_empty(),
        "{:?}",
        warnings.lock().unwrap()
    );
    assert_raw_equals_committed(&world);
}

#[test]
fn an_output_committed_earlier_gets_its_raw_publication_finished_by_the_next_run() {
    let world = world(&["2026-11-20", "2026-11-21"], 3);
    flat_parts_project(&world, "first", "derived-first", "derived-readings");
    let driver = SwitchedPublication(SwitchedBucket {
        bucket: world.derived.clone(),
        refuse_copies: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    });
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let stores = FailOuterStores {
        inner: DerivedStores(world.derived.clone()),
        fail: Arc::clone(&fail),
    };
    let run = |key: &str| {
        let mut console = Collect::default();
        let args = RunArgs {
            connection: Some(world.dir.join("first").join("connection.json")),
            idempotency_key: Some(key.to_owned()),
            json: true,
            ..RunArgs::default()
        };
        let code = command::execute_with(
            &args,
            &stores,
            &NeverCancelled,
            &mut console,
            driver.clone(),
        );
        (code, console.stdout, console.stderr)
    };
    // The output commits and its raw copy is refused; the connection's own commit then fails.
    let (code, stdout, stderr) = run("first-1");
    assert_eq!(code, 3, "{stdout} {stderr}");
    assert!(derived_raw_parts(&world).is_empty());
    let history = history_length(&world, "derived-first");
    assert_eq!(history, 1, "the output committed once");

    // The next run finds the output committed (`Key::Done`) and finishes its raw publication.
    fail.store(false, std::sync::atomic::Ordering::SeqCst);
    driver
        .0
        .refuse_copies
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let (code, stdout, stderr) = run("first-2");
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_raw_equals_committed(&world);
    assert_eq!(history_length(&world, "derived-first"), history);
}

// ---- the outer lease bounds the publications whatever the write mode of the input ------------------

/// The production publication of flat parts that records the time each output's publication was
/// given.
#[derive(Clone)]
struct Timed {
    inner: BucketPublication,
    given: Arc<Mutex<Vec<Duration>>>,
}

impl runnel_runtime::derived::publication::PublicationDriver for Timed {
    fn prepare_catalog<S: runnel_core::execution::SecretPort>(
        &mut self,
        loaded: &runnel_core::ValidatedConfiguration,
        secrets: &mut S,
    ) -> Result<Option<Box<dyn runnel_iceberg::IcebergCatalog + Send>>, commit::RunFailure> {
        self.inner.prepare_catalog(loaded, secrets)
    }

    fn publish_after_run<C: CommitControlPort>(
        &mut self,
        control: &mut C,
        loaded: &runnel_core::ValidatedConfiguration,
        manifest: &mut commit::RunManifest,
        run_id: &str,
        events_before: runnel_runtime::object::EventsBefore,
        budget: runnel_runtime::budget::AfterRunBudget,
    ) {
        if let Some(left) = budget.left() {
            self.given.lock().unwrap().push(left);
        }
        self.inner
            .publish_after_run(control, loaded, manifest, run_id, events_before, budget);
    }
}

/// An input stream that is not deduplicated has the same lease as one that is: the outputs'
/// publications end by the lease window, not by the hour the invocation has left. The capture
/// of such a stream used to finish with no supervision, so no window reached the stage.
#[test]
fn a_non_deduplicating_input_still_bounds_each_publication_by_the_outer_lease() {
    // A view source requires a deduplicating mode; a files source may write without one.
    for (adapter, source, write_mode) in [
        ("view", view_source(), "append_deduped"),
        ("files", files_source(), "append"),
    ] {
        let world = world(&["2026-11-20", "2026-11-21"], 3);
        flat_parts_project_over(
            &world,
            "first",
            "derived-first",
            "derived-readings",
            adapter,
            &source,
        );
        let path = world.dir.join("first").join("connection.json");
        let mut connection: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        connection["output"]["write_mode"] = json!(write_mode);
        std::fs::write(&path, serde_json::to_vec(&connection).unwrap()).unwrap();
        let given = Arc::new(Mutex::new(Vec::new()));
        let driver = Timed {
            inner: BucketPublication(world.derived.clone()),
            given: Arc::clone(&given),
        };
        let mut console = Collect::default();
        let args = RunArgs {
            connection: Some(path),
            idempotency_key: Some("first-1".to_owned()),
            json: true,
            ..RunArgs::default()
        };
        let code = command::execute_with(
            &args,
            &DerivedStores(world.derived.clone()),
            &NeverCancelled,
            &mut console,
            driver,
        );
        assert_eq!(code, 0, "{write_mode}: {}", console.stderr);
        let given = given.lock().unwrap().clone();
        assert!(!given.is_empty(), "{write_mode}: the output published");
        // A fresh 90 s lease leaves 60 s before the last third; the invocation has far more.
        assert!(
            given.iter().all(|left| *left <= Duration::from_secs(61)),
            "{write_mode}: the publication was given {given:?}, not the lease window"
        );
    }
}

/// An idle run that cannot finish the raw publication says so: the warning the publication
/// itself reported used to be dropped, leaving the run to look clean.
#[test]
fn an_idle_retry_that_stays_pending_reports_why_in_its_result() {
    let world = world(&["2026-11-20", "2026-11-21"], 3);
    flat_parts_project(&world, "first", "derived-first", "derived-readings");
    let driver = SwitchedPublication(SwitchedBucket {
        bucket: world.derived.clone(),
        refuse_copies: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    });
    let (code, result, stderr) = transform_run_switched(&world, &driver, "first", "first-1");
    assert_eq!(code, 0, "{result} {stderr}");
    // A new key stages nothing, and the copies are still refused.
    let (code, result, stderr) = transform_run_switched(&world, &driver, "first", "first-2");
    assert_eq!(code, 0, "{result} {stderr}");
    assert!(result.get("idle").is_some(), "the run is idle: {result}");
    assert_pending_reported(&result, &stderr);
    assert!(derived_raw_parts(&world).is_empty());
}

// ---- files -----------------------------------------------------------------------------------------

#[test]
fn the_example_derived_reads_the_published_raw_folder_through_a_files_source() {
    let world = world(&["2026-11-20", "2026-11-21"], 3);
    project(&world, "files", "files", &files_source());
    let (code, result, stderr) = transform_run(&world, "files", "files-1");
    assert_eq!(code, 0, "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result} {stderr}");
    let rows = readings(&world, "herbarium-surveys-derived");
    assert_eq!(rows.len(), 6 * LEGS_PER_SURVEY, "{stderr}");
    assert_eq!(surveys_of(&rows).len(), 6);
}

// ---- a failure names its step ------------------------------------------------------------------

#[test]
fn a_view_failure_prints_its_component_step_and_code() {
    let world = world(&["2026-11-21"], 1);
    // The origin's committed schema document no longer holds the bytes its identity names.
    let schemas = world
        .origin
        .names_under(&format!("{ORIGIN_PREFIX}/_runnel/control/"));
    let schema = schemas
        .iter()
        .find(|name| name.contains("/schemas/"))
        .expect("the origin committed a schema document");
    world.origin.insert(schema, b"{}".to_vec());
    project(&world, "view", "view", &view_source());
    let (code, result, stderr) = transform_run(&world, "view", "view-schema");
    assert_eq!(code, 3, "{result} {stderr}");
    assert!(
        stderr.contains(
            "Failure: view step=origin_schema code=RNL-EXECUTION-SOURCE-OBJECT-INTEGRITY"
        ),
        "{stderr}"
    );
}

#[test]
fn a_files_failure_prints_its_component_step_and_code() {
    let world = world(&["2026-11-21"], 1);
    world.origin.insert(
        &format!("{ORIGIN_PREFIX}/raw/{RAW_PATH}/{RAW_NAME}/dt=2026-11-21/part-zz.parquet"),
        b"not parquet".to_vec(),
    );
    project(&world, "files", "files", &files_source());
    let (code, result, stderr) = transform_run(&world, "files", "files-unreadable");
    assert_eq!(code, 3, "{result} {stderr}");
    assert_eq!(result["error_code"], "execution_failed", "{result}");
    assert!(
        stderr.contains(
            "Failure: files step=object_decode code=RNL-EXECUTION-SOURCE-OBJECT-INTEGRITY"
        ),
        "{stderr}"
    );
}
