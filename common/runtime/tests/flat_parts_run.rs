//! `layout: flat_parts` through the real object run path: runs commit through the core's protocol
//! into an in-memory bucket, and checkpoint and final publication copy only committed objects to
//! `<prefix>/raw/<connection>/<stream>/`. A process that dies between a commit and its
//! publication leaves the run's objects unpublished; the next run publishes them under the names
//! they would have had.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ObjectRef, StagedListing, TerminalStatus,
    VersionedObject,
};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled, ObjectPort,
    SecretPort, SecretValue,
};
use runnel_gcs::flat_parts::PublishedObjectPort;
use serde_json::{Value, json};
use sha2::Digest;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

const CONNECTION: &str = "flat-parts-run";
const RAW: &str = "base/raw/flat-parts-run/items/";

/// One in-memory bucket: the control store and the data store are two handles on it.
#[derive(Clone, Default)]
struct Bucket {
    objects: Arc<Mutex<(BTreeMap<String, VersionedObject>, u64)>>,
    refuse_copies: Arc<AtomicBool>,
    /// A copy the client gave up on and the store carried out after it: while set, a copy fails as
    /// cut and is kept in `in_flight`, and [`Bucket::land_in_flight`] applies it later.
    cut_copies: Arc<AtomicBool>,
    in_flight: Arc<Mutex<Vec<(ObjectRef, String)>>>,
    /// The cut copies land just before the next copy is carried out.
    land_before_next_copy: Arc<AtomicBool>,
    raw_counts_after_copy: Arc<Mutex<Vec<usize>>>,
}

impl Bucket {
    fn insert(&self, path: &str, bytes: Vec<u8>) -> u64 {
        let mut state = self.objects.lock().unwrap();
        state.1 += 1;
        let generation = state.1;
        state
            .0
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        generation
    }

    fn get(&self, path: &str) -> Option<VersionedObject> {
        self.objects.lock().unwrap().0.get(path).cloned()
    }

    /// The store carries out the copies the client had cut, now: each creates its name only when
    /// nothing is there, as the real copy does.
    fn land_in_flight(&self) -> usize {
        let landing = std::mem::take(&mut *self.in_flight.lock().unwrap());
        let mut landed = 0;
        for (source, name) in landing {
            let Some(stored) = self
                .get(&source.path)
                .filter(|stored| stored.generation == source.generation)
            else {
                continue;
            };
            if self.get(&name).is_none() {
                self.insert(&name, stored.bytes);
                landed += 1;
            }
        }
        landed
    }

    fn under(&self, prefix: &str) -> Vec<(String, Vec<u8>)> {
        self.objects
            .lock()
            .unwrap()
            .0
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(|(path, object)| (path.clone(), object.bytes.clone()))
            .collect()
    }
}

impl CommitControlPort for Bucket {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.get(path))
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
        if self.get(path).map(|object| object.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        Ok(CasResult::Written {
            generation: self.insert(path, bytes),
        })
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.read_output(object, usize::MAX, timeout).map(|_| ())
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        _: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let stored = self
            .get(&object.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stored.generation != object.generation
            || hex::encode(sha2::Sha256::digest(&stored.bytes)) != object.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(stored.bytes)
    }
}

impl ObjectPort for Bucket {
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

impl PublishedObjectPort for Bucket {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        _: Duration,
    ) -> Result<Option<u64>, CommitError> {
        if self.refuse_copies.load(Ordering::Relaxed) {
            return Err(CommitError::StoreFailure);
        }
        if self.land_before_next_copy.swap(false, Ordering::Relaxed) {
            self.land_in_flight();
        }
        if self.cut_copies.load(Ordering::Relaxed) {
            self.in_flight
                .lock()
                .unwrap()
                .push((source.clone(), name.to_owned()));
            return Err(CommitError::StoreFailure);
        }
        let stored = self
            .get(&source.path)
            .filter(|stored| stored.generation == source.generation)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if self.get(name).is_some() {
            return Ok(None);
        }
        let generation = self.insert(name, stored.bytes);
        let count = self.under("base/raw/").len();
        self.raw_counts_after_copy.lock().unwrap().push(count);
        Ok(Some(generation))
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
                && hex::encode(sha2::Sha256::digest(&stored.bytes)) == sha256
        }))
    }

    fn list_published(
        &mut self,
        prefix: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        Ok(self
            .objects
            .lock()
            .unwrap()
            .0
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(|(path, object)| StagedListing {
                path: path.clone(),
                generation: object.generation,
                updated_at: chrono::DateTime::UNIX_EPOCH,
                bytes: object.bytes.len() as u64,
            })
            .collect())
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        _: Duration,
    ) -> Result<bool, CommitError> {
        let mut state = self.objects.lock().unwrap();
        if state.0.get(name).map(|object| object.generation) == Some(generation) {
            state.0.remove(name);
            return Ok(true);
        }
        Ok(false)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.get(name).is_some() {
            return Err(CommitError::ConcurrentModification);
        }
        Ok(self.insert(name, bytes))
    }
}

/// Answers each request with the next scripted reply.
struct Replies(VecDeque<(u16, Value)>);
impl HttpPort for Replies {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let (status, body) = self.0.pop_front().expect("a scripted reply");
        Ok(HttpResponse {
            status,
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

struct At(chrono::DateTime<chrono::Utc>);
impl Clock for At {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

fn loaded() -> runnel_core::ValidatedConfiguration {
    loaded_with_checkpoints(false)
}

fn loaded_with_checkpoints(checkpoint: bool) -> runnel_core::ValidatedConfiguration {
    runnel_gcs::register_gcs().unwrap();
    let mut schema = json!({
        "type": "object", "required": ["id"],
        "properties": {"id": {"type": "integer"}}
    });
    let mut source = json!({
        "type": "DeclarativeSource", "version": "7.32.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream", "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "items"},
                "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": ["items"]}}
            },
            "schema_loader": {"type": "InlineSchemaLoader", "schema": schema}
        }]
    });
    let mut connection = json!({
        "id": CONNECTION,
        "streams": [{"name": "items", "sync_mode": "full_refresh"}]
    });
    let mut destination = json!({
        "type": "gcs", "bucket": "example-bucket", "prefix": "base", "format": "parquet",
        "write_mode": "append", "schema": schema,
        "layout": "flat_parts"
    });
    if checkpoint {
        schema["properties"]["updated_at"] = json!({"type": "string"});
        source["streams"][0]["schema_loader"]["schema"] = schema.clone();
        source["streams"][0]["incremental_sync"] = json!({
            "type": "DatetimeBasedCursor",
            "cursor_field": "updated_at",
            "datetime_format": "%Y-%m-%dT%H:%M:%SZ",
            "start_datetime": {
                "type": "MinMaxDatetime",
                "datetime": "2026-11-20T07:00:00Z",
                "datetime_format": "%Y-%m-%dT%H:%M:%SZ"
            },
            "start_time_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "from"},
            "end_time_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "to"},
            "step": "PT1H",
            "cursor_granularity": "PT1S"
        });
        connection["commit_granularity"] = json!("window");
        connection["streams"][0]["sync_mode"] = json!("incremental");
        connection["streams"][0]["raw_name"] = json!("published-items");
        destination["schema"] = schema;
        destination["date_partitioning"] = json!({
            "source_path": ["updated_at"], "source_type": "date-time"
        });
    }
    // Tests of this file run in parallel: each load has a folder of its own.
    static LOADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "runnel-flat-parts-run-{}-{checkpoint}-{}",
        std::process::id(),
        LOADS.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, value) in [
        ("source.json", source),
        ("connection.json", connection),
        ("destination.json", destination),
    ] {
        std::fs::write(dir.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.json"),
        &dir.join("destination.json"),
    )
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    loaded
}

/// One run of the connection against `bucket`, answered by `replies`.
fn run(
    bucket: &Bucket,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    minute: u32,
    replies: Vec<(u16, Value)>,
) -> Result<runnel_core::commit::RunManifest, runnel_core::commit::RunFailure> {
    let mut control = bucket.clone();
    runnel_runtime::object::run_staging_parts(
        loaded,
        run_id,
        &format!("{run_id}-attempt"),
        "worker",
        &Limits::default(),
        runnel_formats::BatchLimits::run_default(),
        bucket.clone(),
        &mut control,
        &mut Replies(replies.into()),
        &mut NoSecrets,
        &mut At(format!("2026-11-20T10:{minute:02}:00Z").parse().unwrap()),
        &NeverCancelled,
        runnel_core::commit::object_run_lease_policy(60).unwrap(),
    )
    .map(|(manifest, _)| manifest)
}

fn publish(
    bucket: &Bucket,
    loaded: &runnel_core::ValidatedConfiguration,
    manifest: &runnel_core::commit::RunManifest,
) -> runnel_runtime::flat_parts::AfterCommit {
    let (mut control, mut data) = (bucket.clone(), bucket.clone());
    runnel_runtime::flat_parts::publish_after_run_with(
        &mut control,
        &mut data,
        loaded,
        manifest,
        &manifest.run_id,
    )
}

#[test]
fn only_committed_runs_reach_the_raw_prefix_and_a_missed_publication_is_finished_by_the_next_run() {
    let loaded = loaded();
    let bucket = Bucket::default();

    // Run 1 commits, and its process dies before the publication.
    let first = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": [{"id": 1}, {"id": 2}]}))],
    )
    .unwrap();
    assert_eq!(first.status, TerminalStatus::Succeeded);
    assert!(bucket.under("base/raw/").is_empty());
    assert!(
        bucket
            .under("base/_runnel/staging/flat-parts-run/run-1/")
            .len()
            == 1,
        "the run staged its part in the hidden area"
    );

    // Run 2 fails at the source: it commits nothing, and nothing of it is published.
    let second = run(&bucket, &loaded, "run-2", 1, vec![(400, json!({}))]);
    assert!(
        second
            .as_ref()
            .is_ok_and(|manifest| manifest.status == TerminalStatus::Failed)
            || second.is_err()
    );
    if let Ok(failed) = &second {
        assert_eq!(publish(&bucket, &loaded, failed).published, 0);
        assert!(bucket.under("base/raw/").is_empty());
    }

    // Run 3 commits and publishes: run 1's part first, under the name it always had, then its own.
    let third = run(
        &bucket,
        &loaded,
        "run-3",
        2,
        vec![(200, json!({"items": [{"id": 3}]}))],
    )
    .unwrap();
    let after = publish(&bucket, &loaded, &third);
    assert_eq!(after.published, 1);
    assert!(after.pending_events.is_empty());
    let published = bucket.under(RAW);
    assert_eq!(
        published
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        [
            "base/raw/flat-parts-run/items/part-00000000.parquet",
            "base/raw/flat-parts-run/items/part-00000001.parquet"
        ]
    );
    // Each published object is byte for byte the committed object of its run.
    let staged = |run: &str| {
        bucket
            .under(&format!("base/_runnel/staging/flat-parts-run/{run}/"))
            .remove(0)
            .1
    };
    assert_eq!(published[0].1, staged("run-1"));
    assert_eq!(published[1].1, staged("run-3"));
    assert!(
        bucket
            .under("base/_runnel/staging/flat-parts-run/run-2/")
            .is_empty()
    );

    // Publishing again changes nothing.
    let again = publish(&bucket, &loaded, &third);
    assert_eq!(again.published, 0);
    assert_eq!(bucket.under(RAW), published);
}

fn loaded_with(
    connection_id: &str,
    write_mode: &str,
    partitioned: bool,
    empty_part: bool,
    reject_empty_overwrite: bool,
) -> runnel_core::ValidatedConfiguration {
    runnel_gcs::register_gcs().unwrap();
    let schema = json!({
        "type": "object", "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": "string", "format": "date-time"}
        }
    });
    let source = json!({
        "type": "DeclarativeSource", "version": "7.32.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream", "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "items"},
                "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": ["items"]}}
            },
            "schema_loader": {"type": "InlineSchemaLoader", "schema": schema}
        }]
    });
    let connection = json!({
        "id": connection_id,
        "streams": [{"name": "items", "sync_mode": "full_refresh"}]
    });
    let mut destination = json!({
        "type": "gcs", "bucket": "example-bucket", "prefix": "base", "format": "parquet",
        "write_mode": write_mode, "schema": schema,
        "layout": "flat_parts", "empty_part": empty_part,
        "reject_empty_overwrite": reject_empty_overwrite
    });
    if partitioned {
        destination["date_partitioning"] = json!({
            "source_path": ["updated_at"],
            "source_type": "date-time"
        });
    }
    static CONFIGURATIONS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "runnel-flat-parts-empty-{}-{}-{}-{}",
        connection_id,
        partitioned,
        std::process::id(),
        CONFIGURATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, value) in [
        ("source.json", source),
        ("connection.json", connection),
        ("destination.json", destination),
    ] {
        std::fs::write(dir.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.json"),
        &dir.join("destination.json"),
    )
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    loaded
}

fn pointer_of(bucket: &Bucket, connection_id: &str) -> runnel_core::commit::CommitPointer {
    let stored = bucket
        .get(&format!("connections/{connection_id}/commit-pointer.json"))
        .expect("pointer exists");
    runnel_core::commit::parse_pointer_object(&stored).unwrap()
}

#[test]
fn empty_overwrite_publishes_zero_row_parquet_with_schema_and_replaces_when_rows_arrive() {
    let loaded = loaded_with("empty-overwrite", "overwrite", false, true, false);
    let bucket = Bucket::default();
    let raw_prefix = "base/raw/empty-overwrite/items/";

    // Run 1: 200 with zero rows commits an empty view and publishes one zero-row Parquet part.
    let first = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": []}))],
    )
    .unwrap();
    assert_eq!(first.status, TerminalStatus::Succeeded);
    assert!(
        bucket.get("owners/empty-overwrite/items.json").is_some(),
        "raw owner marker is claimed"
    );
    let after = publish(&bucket, &loaded, &first);
    assert_eq!(after.published, 1);
    let published = bucket.under(raw_prefix);
    assert_eq!(
        published
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["base/raw/empty-overwrite/items/part-00000000.parquet"]
    );
    // The commit pointer view remains empty (zero objects).
    let pointer = pointer_of(&bucket, "empty-overwrite");
    let view = &pointer.streams["[null,\"items\"]"];
    assert!(view.objects.is_empty());
    // The published part is readable by runnel-formats with the stream's output schema and 0 rows.
    let mapper = loaded.plan.mapper_of(0).unwrap();
    assert_eq!(runnel_formats::parquet_rows(&published[0].1).unwrap(), 0);
    assert!(
        runnel_formats::decode_committed_records(
            runnel_core::execution::DestinationFormat::Parquet,
            &published[0].1,
            mapper.identity_document(),
            &mapper.identity(),
            1 << 20,
            1000,
            1 << 30,
        )
        .unwrap()
        .is_empty()
    );

    // Idempotent re-run: running again with 0 rows leaves the exact same zero-row part in raw/,
    // and calling publish again writes nothing.
    let second = run(
        &bucket,
        &loaded,
        "run-2",
        1,
        vec![(200, json!({"items": []}))],
    )
    .unwrap();
    assert_eq!(second.status, TerminalStatus::Succeeded);
    let _ = publish(&bucket, &loaded, &second);
    assert_eq!(bucket.under(raw_prefix), published);
    assert_eq!(publish(&bucket, &loaded, &second).published, 0);

    // Run 3: rows arrive; overwrite replaces the empty part under a new sequence.
    let third = run(
        &bucket,
        &loaded,
        "run-3",
        2,
        vec![(
            200,
            json!({"items": [{"id": 7, "updated_at": "2026-11-20T10:00:00Z"}]}),
        )],
    )
    .unwrap();
    assert_eq!(publish(&bucket, &loaded, &third).published, 1);
    let after_rows = bucket.under(raw_prefix);
    assert_eq!(
        after_rows
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["base/raw/empty-overwrite/items/part-00000001.parquet"]
    );
    assert_eq!(runnel_formats::parquet_rows(&after_rows[0].1).unwrap(), 1);
}

#[test]
fn partitioned_empty_overwrite_publishes_under_epoch_hive_day_and_crash_is_caught_up() {
    let loaded = loaded_with("empty-part-hive", "overwrite", true, true, false);
    let bucket = Bucket::default();
    let raw_prefix = "base/raw/empty-part-hive/items/";

    // Run 1 commits empty, then crashes before flat_parts publication.
    let _first = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": []}))],
    )
    .unwrap();
    assert!(bucket.under(raw_prefix).is_empty());

    // Run 2 runs with 0 rows and catches up the missed empty-part publication.
    let second = run(
        &bucket,
        &loaded,
        "run-2",
        1,
        vec![(200, json!({"items": []}))],
    )
    .unwrap();
    assert_eq!(second.status, TerminalStatus::Succeeded);
    let after = publish(&bucket, &loaded, &second);
    assert_eq!(after.published, 1);
    let published = bucket.under(raw_prefix);
    assert_eq!(
        published
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["base/raw/empty-part-hive/items/dt=1970-01-01/part-00000000.parquet"]
    );
    let mapper = loaded.plan.mapper_of(0).unwrap();
    assert!(
        runnel_formats::decode_committed_records(
            runnel_core::execution::DestinationFormat::Parquet,
            &published[0].1,
            mapper.identity_document(),
            &mapper.identity(),
            1 << 20,
            1000,
            1 << 30,
        )
        .unwrap()
        .is_empty()
    );

    // Run 3 with rows retires the dt=1970-01-01 empty part and publishes dt=2026-11-20.
    let third = run(
        &bucket,
        &loaded,
        "run-3",
        2,
        vec![(
            200,
            json!({"items": [{"id": 9, "updated_at": "2026-11-20T10:00:00Z"}]}),
        )],
    )
    .unwrap();
    assert_eq!(publish(&bucket, &loaded, &third).published, 1);
    assert_eq!(
        bucket
            .under(raw_prefix)
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["base/raw/empty-part-hive/items/dt=2026-11-20/part-00000000.parquet"]
    );
}

#[test]
fn append_mode_is_unaffected_after_rows_and_retires_initial_empty_part() {
    let loaded = loaded_with("empty-append", "append", false, true, false);
    let bucket = Bucket::default();
    let raw_prefix = "base/raw/empty-append/items/";

    // Initial empty append commits empty view -> publishes zero-row part.
    let first = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": []}))],
    )
    .unwrap();
    assert_eq!(publish(&bucket, &loaded, &first).published, 1);
    assert_eq!(
        bucket
            .under(raw_prefix)
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["base/raw/empty-append/items/part-00000000.parquet"]
    );

    // Rows arrive in append mode -> retires the zero-row part and publishes the real part.
    let second = run(
        &bucket,
        &loaded,
        "run-2",
        1,
        vec![(
            200,
            json!({"items": [{"id": 1, "updated_at": "2026-11-20T10:00:00Z"}]}),
        )],
    )
    .unwrap();
    assert_eq!(publish(&bucket, &loaded, &second).published, 1);
    let after_rows = bucket.under(raw_prefix);
    assert_eq!(
        after_rows
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["base/raw/empty-append/items/part-00000001.parquet"]
    );

    // Subsequent empty run in append mode leaves the existing part untouched.
    let third = run(
        &bucket,
        &loaded,
        "run-3",
        2,
        vec![(200, json!({"items": []}))],
    )
    .unwrap();
    assert_eq!(third.status, TerminalStatus::Succeeded);
    let _ = publish(&bucket, &loaded, &third);
    assert_eq!(bucket.under(raw_prefix), after_rows);
    assert_eq!(publish(&bucket, &loaded, &third).published, 0);
}

#[test]
fn reject_empty_overwrite_still_refuses_before_commit_when_empty_part_is_enabled() {
    let loaded = loaded_with("empty-rejected", "overwrite", false, true, true);
    let bucket = Bucket::default();
    let rejected = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": []}))],
    )
    .unwrap();
    assert_eq!(rejected.status, TerminalStatus::Failed);
    assert_eq!(
        rejected.safe_error_code.as_deref(),
        Some("empty_overwrite_rejected")
    );
    assert_eq!(publish(&bucket, &loaded, &rejected).published, 0);
    assert!(bucket.under("base/raw/").is_empty());
}

fn run_checkpointed(
    bucket: &Bucket,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    time: &str,
    http: &mut impl HttpPort,
    publisher: Option<runnel_runtime::progress::CheckpointPublication>,
) -> runnel_core::commit::RunManifest {
    runnel_runtime::object::run_staging_parts_prepared_with_checkpoint_publication(
        loaded,
        run_id,
        "attempt",
        "worker",
        &Limits::default(),
        runnel_formats::BatchLimits::run_default(),
        bucket.clone(),
        &mut bucket.clone(),
        http,
        &mut NoSecrets,
        &mut At(time.parse().unwrap()),
        &NeverCancelled,
        runnel_core::commit::object_run_lease_policy(60).unwrap(),
        &[],
        None,
        publisher,
    )
    .unwrap()
    .0
}

#[test]
fn checkpoint_parquet_parts_are_visible_before_the_next_window_and_survive_failure() {
    const RAW_DAY: &str = "base/raw/flat-parts-run/published-items/dt=2026-11-20/";

    struct Windows {
        bucket: Bucket,
        read: usize,
    }

    impl HttpPort for Windows {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            // Observe the bucket on entry to each new window, while the run is still active.
            let published = self.bucket.under(RAW_DAY);
            assert_eq!(published.len(), self.read);
            assert_eq!(self.bucket.under("base/raw/").len(), self.read);
            for (number, (name, bytes)) in published.iter().enumerate() {
                assert_eq!(*name, format!("{RAW_DAY}part-{number:08}.parquet"));
                let rows = runnel_formats::decode_parquet_records(bytes, 1 << 20, 10).unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["id"], number + 1);
            }
            self.read += 1;
            let status = if self.read == 3 { 400 } else { 200 };
            let body = json!({"items": [{
                "id": self.read,
                "updated_at": format!("2026-11-20T{:02}:15:00Z", self.read + 6)
            }]});
            Ok(HttpResponse {
                status,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
    }

    let loaded = loaded_with_checkpoints(true);
    let bucket = Bucket::default();
    let mut windows = Windows {
        bucket: bucket.clone(),
        read: 0,
    };
    let data = bucket.clone();
    let publisher =
        runnel_runtime::flat_parts::checkpoint_publication(&loaded, "interrupted", move || {
            Ok(data.clone())
        });
    let manifest = run_checkpointed(
        &bucket,
        &loaded,
        "interrupted",
        "2026-11-20T09:59:59Z",
        &mut windows,
        publisher,
    );
    assert_eq!(windows.read, 3);
    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert_eq!(manifest.checkpoint_outputs.len(), 2);
    assert_eq!(bucket.under(RAW_DAY).len(), 2);
    assert_eq!(publish(&bucket, &loaded, &manifest).published, 0);

    // Final publication of a later successful run recognizes both checkpoint parts and keeps
    // their bytes and generations. A missed checkpoint copy would use the same names.
    let first_two = (0..2)
        .map(|number| {
            bucket
                .get(&format!("{RAW_DAY}part-{number:08}.parquet"))
                .unwrap()
        })
        .collect::<Vec<_>>();
    bucket.refuse_copies.store(true, Ordering::Relaxed);
    let data = bucket.clone();
    let unavailable =
        runnel_runtime::flat_parts::checkpoint_publication(&loaded, "resumed", move || {
            Ok(data.clone())
        });
    let mut replies = Replies(VecDeque::from([
        (
            200,
            json!({"items": [{"id": 3, "updated_at": "2026-11-20T09:15:00Z"}]}),
        ),
        (200, json!({"items": []})),
    ]));
    let resumed = run_checkpointed(
        &bucket,
        &loaded,
        "resumed",
        "2026-11-20T10:00:00Z",
        &mut replies,
        unavailable,
    );
    assert_eq!(
        bucket.under(RAW_DAY).len(),
        2,
        "the failed copy was deferred"
    );
    assert_eq!(resumed.status, TerminalStatus::Succeeded);
    bucket.refuse_copies.store(false, Ordering::Relaxed);
    assert!(
        publish(&bucket, &loaded, &resumed)
            .pending_events
            .is_empty()
    );
    assert_eq!(bucket.under(RAW_DAY).len(), 3);
    for (number, expected) in first_two.into_iter().enumerate() {
        let current = bucket
            .get(&format!("{RAW_DAY}part-{number:08}.parquet"))
            .unwrap();
        assert_eq!(current.generation, expected.generation);
        assert_eq!(current.bytes, expected.bytes);
    }
}

#[test]
fn data_integrity_raw_globs_can_see_both_overwrites_before_retirement() {
    let loaded = loaded_with(CONNECTION, "overwrite", false, false, false);
    let bucket = Bucket::default();
    for (minute, id) in [(0, 1), (1, 2)] {
        let manifest = run(
            &bucket,
            &loaded,
            &format!("run-{id}"),
            minute,
            vec![(200, json!({"items":[{"id":id}]}))],
        )
        .unwrap();
        assert!(
            publish(&bucket, &loaded, &manifest)
                .pending_events
                .is_empty()
        );
        assert_eq!(bucket.under(RAW).len(), 1);
    }
    assert_eq!(*bucket.raw_counts_after_copy.lock().unwrap(), [1, 2]);
}

// ---- a call the client cut that the store carried out -----------------------------------------------

/// The ids the parquet files under the raw prefix hold, in name order.
fn raw_ids(bucket: &Bucket) -> Vec<i64> {
    bucket
        .under(RAW)
        .into_iter()
        .flat_map(|(_, bytes)| {
            runnel_formats::decode_parquet_records(&bytes, 1 << 26, 100_000).unwrap()
        })
        .map(|row| row["id"].as_i64().unwrap())
        .collect()
}

/// Finding 2 of the lease review, flat parts, the copy of the same view: the client gave up on a copy
/// the store carried out. The retry finds the name taken by the bytes it meant to copy and reuses
/// them, so the raw prefix holds each row once and no row is lost.
#[test]
fn a_copy_the_client_cut_and_the_store_carried_out_is_reused_by_the_retry() {
    let loaded = loaded_with(CONNECTION, "append", false, false, false);
    let bucket = Bucket::default();

    bucket.cut_copies.store(true, Ordering::Relaxed);
    let first = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": [{"id": 1}, {"id": 2}]}))],
    )
    .unwrap();
    let cut = publish(&bucket, &loaded, &first);
    assert!(!cut.pending_events.is_empty(), "the cut copy is pending");
    bucket.cut_copies.store(false, Ordering::Relaxed);
    assert_eq!(bucket.land_in_flight(), 1, "the store carried it out");
    assert_eq!(raw_ids(&bucket), [1, 2]);
    let landed = bucket.under(RAW);

    let retried = publish(&bucket, &loaded, &first);
    assert!(
        retried.pending_events.is_empty(),
        "{:?}",
        retried.pending_events
    );
    assert_eq!(
        bucket.under(RAW),
        landed,
        "the same object stays, nothing is copied twice"
    );
    assert_eq!(raw_ids(&bucket), [1, 2], "each row once");

    // The next run appends id 3 and leaves the first view as it is.
    let second = run(
        &bucket,
        &loaded,
        "run-2",
        1,
        vec![(200, json!({"items": [{"id": 3}]}))],
    )
    .unwrap();
    assert!(publish(&bucket, &loaded, &second).pending_events.is_empty());
    assert_eq!(raw_ids(&bucket), [1, 2, 3]);
}

/// Finding 2 of the lease review, flat parts, a view that was replaced: its copy was cut, run 2's
/// overwrite replaced the view, and the store then carried the copy out onto the name run 2 had fixed
/// for its part. Create-only keeps run 2's copy from overwriting it, so the raw prefix shows the
/// replaced view and every later publication of the stream stays pending (`published_name_taken`).
/// The state is loud, not silent, and it does not heal itself. Healing it needs a design decision (a
/// new number for the list moves object paths); see the report of the lease-fix corrections.
#[test]
fn a_copy_that_lands_after_the_view_it_belongs_to_was_replaced_does_not_keep_the_stream_pending() {
    let loaded = loaded_with(CONNECTION, "overwrite", false, false, false);
    let bucket = Bucket::default();

    bucket.cut_copies.store(true, Ordering::Relaxed);
    let first = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": [{"id": 1}, {"id": 2}]}))],
    )
    .unwrap();
    publish(&bucket, &loaded, &first);
    bucket.cut_copies.store(false, Ordering::Relaxed);

    // Run 2's overwrite replaces the view; the cut copy reaches the store as run 2 copies.
    bucket.land_before_next_copy.store(true, Ordering::Relaxed);
    let second = run(
        &bucket,
        &loaded,
        "run-2",
        1,
        vec![(200, json!({"items": [{"id": 3}]}))],
    )
    .unwrap();
    publish(&bucket, &loaded, &second);
    let third = run(
        &bucket,
        &loaded,
        "run-3",
        2,
        vec![(200, json!({"items": [{"id": 4}]}))],
    )
    .unwrap();
    let after = publish(&bucket, &loaded, &third);

    assert!(
        after.pending_events.is_empty(),
        "{:?}",
        after.pending_events
    );
    assert_eq!(raw_ids(&bucket), [4], "raw holds the newest view only");
}

// ---- the publication ends by its budget ------------------------------------------------------------

use runnel_runtime::budget::AfterRunBudget;
use std::time::Instant;

/// How a store answers: every call counted, then either at once, after `delay`, or (an unreachable
/// store) by waiting out the whole timeout it was given and failing, as a client does that
/// retries a refused connection until its timeout.
#[derive(Clone, Copy)]
enum Pace {
    Prompt,
    Slow(Duration),
    Unreachable,
}

/// Wraps the bucket as the control store and the data store of one publication.
struct Paced {
    bucket: Bucket,
    pace: Pace,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl Paced {
    fn new(bucket: &Bucket, pace: Pace) -> Self {
        Self {
            bucket: bucket.clone(),
            pace,
            calls: Arc::default(),
        }
    }

    /// The store's answer to a call that may take `timeout`: wait, then fail when the wait ran out
    /// the timeout.
    fn call(&self, timeout: Duration) -> Result<(), CommitError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.pace {
            Pace::Prompt => Ok(()),
            Pace::Slow(delay) if delay <= timeout => {
                std::thread::sleep(delay);
                Ok(())
            }
            Pace::Slow(_) | Pace::Unreachable => {
                // A test that reaches the old fixed timeout would wait two minutes: stop at ten
                // seconds, which is already past every budget these tests give.
                std::thread::sleep(timeout.min(Duration::from_secs(10)));
                Err(CommitError::StoreFailure)
            }
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl CommitControlPort for Paced {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.call(timeout)?;
        self.bucket.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.call(timeout)?;
        self.bucket.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.call(timeout)?;
        self.bucket.compare_and_swap(path, expected, bytes, timeout)
    }
}

impl PublishedObjectPort for Paced {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.call(timeout)?;
        self.bucket.copy_create_only(source, name, timeout)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.call(timeout)?;
        self.bucket.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.call(timeout)?;
        self.bucket.list_published(prefix, max_objects, timeout)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.call(timeout)?;
        self.bucket.delete_published(name, generation, timeout)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.call(timeout)?;
        self.bucket.put_create_only(name, bytes, timeout)
    }
}

fn publish_within(
    control: &mut impl CommitControlPort,
    data: &mut impl PublishedObjectPort,
    loaded: &runnel_core::ValidatedConfiguration,
    manifest: &runnel_core::commit::RunManifest,
    budget: AfterRunBudget,
) -> runnel_runtime::flat_parts::AfterCommit {
    runnel_runtime::flat_parts::publish_after_run_with_budget(
        control,
        data,
        loaded,
        manifest,
        &manifest.run_id,
        budget,
    )
}

/// A committed run of the connection whose publication has not run, and its bucket.
fn committed_unpublished(
    id: u64,
) -> (
    Bucket,
    runnel_core::ValidatedConfiguration,
    runnel_core::commit::RunManifest,
) {
    let loaded = loaded();
    let bucket = Bucket::default();
    let manifest = run(
        &bucket,
        &loaded,
        "run-1",
        0,
        vec![(200, json!({"items": [{"id": id}, {"id": id + 1}]}))],
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert!(bucket.under("base/raw/").is_empty());
    (bucket, loaded, manifest)
}

#[test]
fn a_publication_with_no_budget_calls_no_store_and_the_next_run_finishes_it() {
    let (bucket, loaded, manifest) = committed_unpublished(1);
    let (mut control, mut data) = (
        Paced::new(&bucket, Pace::Prompt),
        Paced::new(&bucket, Pace::Prompt),
    );

    let after = publish_within(
        &mut control,
        &mut data,
        &loaded,
        &manifest,
        AfterRunBudget::within(Duration::ZERO),
    );

    assert_eq!(after.published, 0);
    assert_eq!(after.pending_events.len(), 1, "{:?}", after.pending_events);
    assert_eq!(after.pending_events[0]["reason"], "deadline_exceeded");
    assert_eq!(
        (control.calls(), data.calls()),
        (0, 0),
        "an output with no budget reaches no store"
    );
    assert!(bucket.under("base/raw/").is_empty());

    // The next run, with time, publishes the same view under the same names.
    let next = publish(&bucket, &loaded, &manifest);
    assert_eq!(next.published, 1);
    assert!(next.pending_events.is_empty());
    assert_eq!(bucket.under(RAW).len(), 1);
}

#[test]
fn an_unreachable_store_ends_the_publication_at_its_budget_as_pending() {
    let (bucket, loaded, manifest) = committed_unpublished(1);
    let (mut control, mut data) = (
        Paced::new(&bucket, Pace::Unreachable),
        Paced::new(&bucket, Pace::Unreachable),
    );
    let budget = Duration::from_millis(600);

    let started = Instant::now();
    let after = publish_within(
        &mut control,
        &mut data,
        &loaded,
        &manifest,
        AfterRunBudget::within(budget),
    );
    let took = started.elapsed();

    assert!(
        took < budget + Duration::from_millis(900),
        "the publication ran {took:?} on a budget of {budget:?}"
    );
    assert_eq!(after.published, 0);
    assert_eq!(after.pending_events.len(), 1, "{:?}", after.pending_events);
    assert_eq!(after.pending_events[0]["reason"], "storage_failed");
    assert!(bucket.under("base/raw/").is_empty());

    // The store comes back: the next run finishes the publication.
    assert_eq!(publish(&bucket, &loaded, &manifest).published, 1);
    assert_eq!(bucket.under(RAW).len(), 1);
}

#[test]
fn a_slow_store_that_answers_still_ends_the_publication_at_its_budget_as_pending() {
    let (bucket, loaded, manifest) = committed_unpublished(1);
    let pace = Pace::Slow(Duration::from_millis(250));
    let (mut control, mut data) = (Paced::new(&bucket, pace), Paced::new(&bucket, pace));
    let budget = Duration::from_millis(700);

    let started = Instant::now();
    let after = publish_within(
        &mut control,
        &mut data,
        &loaded,
        &manifest,
        AfterRunBudget::within(budget),
    );
    let took = started.elapsed();

    assert!(
        took < budget + Duration::from_millis(500),
        "the publication ran {took:?} on a budget of {budget:?}"
    );
    assert_eq!(after.pending_events.len(), 1, "{:?}", after.pending_events);
    assert!(
        control.calls() + data.calls() >= 2,
        "the store answered some calls before the budget ran out"
    );

    // The next run, with time, completes the view.
    let next = publish(&bucket, &loaded, &manifest);
    assert!(next.pending_events.is_empty(), "{:?}", next.pending_events);
    assert_eq!(bucket.under(RAW).len(), 1);
}

/// The same publication through the real client of a port nobody listens on, which retries a
/// refused connection until its timeout. The budget ends it; the old fixed timeout is two minutes.
#[test]
fn the_real_client_on_a_closed_port_ends_the_publication_at_its_budget_as_pending() {
    let (bucket, loaded, manifest) = committed_unpublished(1);
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let client =
        runnel_runtime::composition::gcs_client_from(Some(&format!("http://127.0.0.1:{closed}")))
            .expect("a loopback client");
    let mut data = runnel_gcs::GcsObjectStore::new("closed-port-bucket".to_owned(), client);
    let mut control = bucket.clone();
    let budget = Duration::from_secs(2);

    let started = Instant::now();
    let after = publish_within(
        &mut control,
        &mut data,
        &loaded,
        &manifest,
        AfterRunBudget::within(budget),
    );
    let took = started.elapsed();

    assert!(
        took < budget + Duration::from_secs(3),
        "the publication ran {took:?} on a budget of {budget:?}"
    );
    assert_eq!(after.published, 0);
    assert_eq!(after.pending_events.len(), 1, "{:?}", after.pending_events);
    assert!(bucket.under("base/raw/").is_empty());
}

/// The upload of a small object through the real client of a port nobody listens on. The upload and
/// the check that follows it (an upload whose answer was lost may have created the object) share the
/// one timeout the caller gave, so the call fails by it and does not wait twice.
#[test]
fn the_real_client_on_a_closed_port_ends_an_upload_and_its_check_by_the_one_timeout() {
    use runnel_core::execution::ObjectPort;
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let client =
        runnel_runtime::composition::gcs_client_from(Some(&format!("http://127.0.0.1:{closed}")))
            .expect("a loopback client");
    let mut store = runnel_gcs::GcsObjectStore::new("closed-port-bucket".to_owned(), client);
    let timeout = Duration::from_secs(2);

    let started = Instant::now();
    let result = store.put("base/raw/part-00000000.parquet", vec![1, 2, 3], timeout);
    let took = started.elapsed();

    assert!(result.is_err(), "nothing listens, so nothing was created");
    assert!(
        took < timeout + Duration::from_secs(1),
        "the upload and its check ran {took:?} on a timeout of {timeout:?}"
    );
}

// ---- events follow the raw publication of the rows they announce ------------------------------------

#[cfg(feature = "events")]
mod events {
    use super::*;
    use runnel_core::events::{EventMessage, EventPublisher, PublishFailure, PublishLimits};

    /// Keeps the key of every event it is given, and the `ce-id` it carried.
    #[derive(Default)]
    struct Published {
        keys: Vec<String>,
        ids: Vec<String>,
    }

    impl EventPublisher for Published {
        fn limits(&self) -> PublishLimits {
            PublishLimits {
                max_messages: 1000,
                max_bytes: 10 * 1024 * 1024,
                request_overhead: 16,
            }
        }
        fn encoded_bytes(&self, message: &EventMessage) -> usize {
            message.payload.len() + 32
        }
        fn publish(&mut self, _: &str, messages: &[EventMessage]) -> Result<(), PublishFailure> {
            for message in messages {
                let payload: Value = serde_json::from_slice(&message.payload).unwrap();
                self.keys.push(payload["key"].as_str().unwrap().to_owned());
                self.ids.push(message.attributes["ce-id"].clone());
            }
            Ok(())
        }
    }

    fn with_events(
        mut loaded: runnel_core::ValidatedConfiguration,
    ) -> runnel_core::ValidatedConfiguration {
        let mut destination: Value = serde_json::from_slice(&loaded.destination_bytes).unwrap();
        destination["events"] = json!({
            "topic": "projects/example-project/topics/items",
            "source": "urn:runnel:example-org:connections:example-connection",
            "key": "{{ record['id'] }}"
        });
        loaded.destination_bytes = serde_json::to_vec(&destination).unwrap();
        loaded
    }

    /// One run and its publication, flat parts and events, over `bucket`.
    fn run_and_publish(
        bucket: &Bucket,
        loaded: &runnel_core::ValidatedConfiguration,
        run_id: &str,
        minute: u32,
        rows: Value,
        publisher: &mut Published,
    ) -> runnel_core::commit::RunManifest {
        let mut control = bucket.clone();
        let before = runnel_runtime::object::events_prepare_run(
            &mut control,
            CONNECTION,
            &loaded.destination_bytes,
        )
        .unwrap();
        let mut manifest = run(
            bucket,
            loaded,
            run_id,
            minute,
            vec![(200, json!({"items": rows}))],
        )
        .unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
        let mut data = bucket.clone();
        runnel_runtime::object::publish_after_run_with_flat_parts_and_publisher(
            &mut control,
            &mut data,
            loaded,
            &mut manifest,
            run_id,
            before,
            publisher,
        );
        manifest
    }

    // Events that get no time are pending, and the run says so: a zero budget used to return
    // without a word, so the result and the log showed nothing.
    #[test]
    fn events_that_get_no_time_are_reported_as_pending() {
        let mut loaded = with_events(loaded_with(CONNECTION, "append", false, false, false));
        let mut destination: Value = serde_json::from_slice(&loaded.destination_bytes).unwrap();
        // No flat parts: only the events are left to publish.
        destination.as_object_mut().unwrap().remove("layout");
        loaded.destination_bytes = serde_json::to_vec(&destination).unwrap();
        let bucket = Bucket::default();
        let mut control = bucket.clone();
        let before = runnel_runtime::object::events_prepare_run(
            &mut control,
            CONNECTION,
            &loaded.destination_bytes,
        )
        .unwrap();
        let mut manifest = run(
            &bucket,
            &loaded,
            "run-1",
            0,
            vec![(200, json!({"items": [{"id": 1}]}))],
        )
        .unwrap();
        runnel_runtime::object::publish_after_run_within(
            &mut control,
            &loaded,
            &mut manifest,
            "run-1",
            before,
            runnel_runtime::budget::AfterRunBudget::within(Duration::ZERO),
        );
        assert!(
            manifest.publication_warnings.iter().any(|warning| warning
                .contains("Domain events publication pending (")
                && warning.contains("deadline_exceeded")),
            "{:?}",
            manifest.publication_warnings
        );
    }

    // The rule this pins: events announce committed rows. An overwrite stream's raw prefix holds
    // the newest view only, so a consumer treats an event as a signal to read the raw prefix
    // again, not as a promise that its row is there. Run 1's raw copy never happens: run 2's
    // overwrite replaces its view first, and run 2's publication then releases the events of
    // both runs.
    #[test]
    fn an_overwrite_whose_raw_copy_never_happened_still_announces_its_rows_once() {
        let loaded = with_events(loaded_with(CONNECTION, "overwrite", false, false, false));
        let bucket = Bucket::default();
        let mut published = Published::default();

        // Run 1 overwrites with ids 1 and 2, and every copy of its raw publication fails.
        bucket.refuse_copies.store(true, Ordering::Relaxed);
        let first = run_and_publish(
            &bucket,
            &loaded,
            "run-1",
            0,
            json!([{"id": 1}, {"id": 2}]),
            &mut published,
        );
        assert!(
            !first.publication_warnings.is_empty(),
            "the run reports its raw publication as pending"
        );
        assert!(bucket.under(RAW).is_empty());
        assert!(
            published.keys.is_empty(),
            "no event before the rows are raw"
        );

        // Run 2 overwrites with id 3: its view replaces run 1's, which never reached raw.
        bucket.refuse_copies.store(false, Ordering::Relaxed);
        run_and_publish(
            &bucket,
            &loaded,
            "run-2",
            1,
            json!([{"id": 3}]),
            &mut published,
        );

        let newest = |bucket: &Bucket| -> Vec<String> {
            bucket
                .under(RAW)
                .into_iter()
                .map(|(name, _)| name)
                .collect()
        };
        assert_eq!(
            newest(&bucket),
            ["base/raw/flat-parts-run/items/part-00000001.parquet"],
            "raw holds run 2's view only, under the number above the one run 1 recorded"
        );
        let mut keys = published.keys.clone();
        keys.sort();
        assert_eq!(
            keys,
            ["1", "2", "3"],
            "the events of run 1 are announced although its rows never reached raw"
        );

        // A further run announces its own row, and nothing announced before is announced again.
        run_and_publish(
            &bucket,
            &loaded,
            "run-3",
            2,
            json!([{"id": 4}]),
            &mut published,
        );
        let mut keys = published.keys.clone();
        keys.sort();
        assert_eq!(keys, ["1", "2", "3", "4"]);
        let mut ids = published.ids.clone();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), published.ids.len(), "no event id repeats");
        assert_eq!(bucket.under(RAW).len(), 1, "raw holds the newest view only");
    }
}
