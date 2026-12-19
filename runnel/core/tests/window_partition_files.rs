//! A child of an incremental parent that lands files and reads its partitions at once: each worker
//! lands the files of its own partitions, the rows reach the destination in partition order under
//! the names a serial read gives, a run that dies after its files landed finds them again, and the
//! memory a pool of downloads holds is reserved before the first request. The API and the file host
//! are scripted; the destination keeps the files in memory.
mod common;

use chrono::{DateTime, Utc};
use runnel_core::ValidatedConfiguration;
use runnel_core::execution::{
    Clock, ExecutionError, FileSinkProvider, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, Limits, RecordSink, ResourceLimits,
};
use runnel_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const START: &str = "2026-11-21T12:00:00Z";
const MEDIA: &str = "https://media.example.com";
static NEXT: AtomicUsize = AtomicUsize::new(0);

const MANIFEST: &str = r#"api_version: runnel/v1
kind: manifest
id: memos
version: 0.1.0
base_url: https://api.example.com/
config_schema:
  type: object
  additionalProperties: false
  required: [start_date]
  properties:
    start_date:
      type: string
check:
  stream_names: [items]
parent_streams:
  - name: closed_groups
    path: groups
    primary_key: [groupId]
    records_path: [groups]
    incremental:
      cursor_field: closedAt
      format: "%Y-%m-%dT%H:%M:%SZ"
      start:
        datetime: "{{ config['start_date'] }}"
        format: "%Y-%m-%dT%H:%M:%SZ"
      start_param: closed_after
    schema:
      type: object
streams:
  - name: items
    path: "groups/{{ stream_partition.group_id }}/items"
    primary_key: [groupId, id]
    records_path: []
    incremental:
      cursor_field: createdAt
      format: "%Y-%m-%dT%H:%M:%SZ"
      start:
        datetime: "{{ config['start_date'] }}"
        format: "%Y-%m-%dT%H:%M:%SZ"
    partitions:
      resolve:
        parent_stream: closed_groups
        parent_key: groupId
        param: group_id
        inject_into: path
        incremental_dependency: true
      concurrency: __POOL__
    files:
      url_path: [fileUri]
      filename: "{{ record.groupId }}/{{ record.id }}.bin"
    schema:
      type: object
      additionalProperties: true
      properties:
        id: {type: string}
        groupId: {type: string}
        createdAt: {type: string}
      required: [id, groupId]
"#;

const PIPELINE: &str = r#"api_version: runnel/v1
kind: pipeline
id: group-items-example
source:
  manifest: memos
  config:
    start_date: "2026-11-21T00:00:00Z"
destination:
  manifest: gcs
  config:
    bucket: example-bucket
    format: parquet
streams:
  - name: items
    sync_mode: incremental
    files:
      allowed_origins: ["https://media.example.com"]
      content_types: [application/octet-stream]
      max_file_bytes: 1048576
      max_run_bytes: 104857600
      max_files_per_run: 100
      concurrency: __FILES__
      upload_chunk_bytes: 262144
      timeouts: {first_byte_seconds: 30, idle_seconds: 30, file_seconds: 60}
output:
  prefix: items/
  write_mode: append
  schema:
    type: object
    properties:
      id: {type: string}
      groupId: {type: string}
      createdAt: {type: string}
    required: [id, groupId]
"#;

/// The documents of a pipeline whose child reads up to `pool` partitions at once.
fn load(pool: usize) -> ValidatedConfiguration {
    load_with(pool, 1)
}

/// The same, with `files.concurrency` of `files`: each partition lands up to that many files of a
/// page at once.
fn load_with(pool: usize, files: usize) -> ValidatedConfiguration {
    common::register_objects();
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "window-partition-files-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let manifest = dir.join("manifests/memos/manifest.yaml");
    let pipeline = dir.join("pipelines/pipeline.yaml");
    for (path, text) in [
        (&manifest, MANIFEST.replace("__POOL__", &pool.to_string())),
        (&pipeline, PIPELINE.replace("__FILES__", &files.to_string())),
    ] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    runnel_core::load_pipeline(&pipeline, runnel_core::LoadScope::All, None)
        .unwrap_or_else(|error| panic!("{error}"))
}

/// The scripted API: groups `g1` to `g6`, each with `per_group` items (one when zero) and the file
/// each points to. The file host keeps each download in flight a moment and counts how many are at
/// once.
#[derive(Default)]
struct World {
    per_group: usize,
    requests: AtomicUsize,
    active: AtomicUsize,
    maximum: AtomicUsize,
    downloads_active: AtomicUsize,
    downloads_maximum: AtomicUsize,
    /// File requests, by file name.
    media: Mutex<Vec<String>>,
}

impl World {
    fn with_items(per_group: usize) -> Arc<Self> {
        Arc::new(Self {
            per_group,
            ..Self::default()
        })
    }

    fn api(&self, url: &url::Url) -> HttpResponse {
        let path = url.path();
        if path == "/groups" {
            let groups = (1..=6)
                .map(|n| json!({"groupId": format!("g{n}"), "closedAt": "2026-11-21T01:00:00Z"}))
                .collect::<Vec<_>>();
            return common::scripted::reply(200, json!({"groups": groups}));
        }
        let group = path
            .strip_prefix("/groups/")
            .and_then(|rest| rest.strip_suffix("/items"))
            .unwrap_or_else(|| panic!("unexpected request {path}"))
            .to_owned();
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.maximum.fetch_max(active, Ordering::AcqRel);
        std::thread::sleep(Duration::from_millis(30));
        self.active.fetch_sub(1, Ordering::AcqRel);
        let items = (1..=self.per_group.max(1))
            .map(|n| {
                json!({
                    "id": format!("item-{group}-{n}"),
                    "groupId": group,
                    "createdAt": "2026-11-21T02:00:00Z",
                    "fileUri": format!("{MEDIA}/{group}-{n}.bin"),
                })
            })
            .collect::<Vec<_>>();
        common::scripted::reply(200, json!(items))
    }
}

#[derive(Clone)]
struct Network(Arc<World>);

impl HttpPort for Network {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.0.requests.fetch_add(1, Ordering::AcqRel);
        let url = url::Url::parse(&request.url).unwrap();
        assert_eq!(url.host_str(), Some("api.example.com"), "{url}");
        Ok(self.0.api(&url))
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        let Some(name) = request.url.strip_prefix(&format!("{MEDIA}/")) else {
            return self
                .send(request, max_bytes, timeout)
                .map(HttpStreamResponse::buffered);
        };
        // A file download is not a request of the API: `limits.requests` does not count it.
        self.0
            .media
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(name.to_owned());
        let in_flight = self.0.downloads_active.fetch_add(1, Ordering::AcqRel) + 1;
        self.0
            .downloads_maximum
            .fetch_max(in_flight, Ordering::AcqRel);
        std::thread::sleep(Duration::from_millis(150));
        self.0.downloads_active.fetch_sub(1, Ordering::AcqRel);
        let body = format!("bytes-of-{name}").into_bytes();
        Ok(HttpStreamResponse {
            status: 200,
            headers: BTreeMap::from([
                (
                    "content-type".to_owned(),
                    "application/octet-stream".to_owned(),
                ),
                ("content-length".to_owned(), body.len().to_string()),
            ]),
            body: Box::new(Cursor::new(body)),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

/// The landed files, by name, shared by the runs of one test.
type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;

struct MemoryFiles(Objects);

impl FileSink for MemoryFiles {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        Ok(self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .map(|bytes| ExistingFile {
                path: format!("mem://{name}"),
                generation: Some(1),
                bytes: bytes.len() as u64,
                sha256: Some(runnel_core::digest::sha256_hex(bytes)),
                content_type: Some("application/octet-stream".into()),
            }))
    }

    fn adopt(&mut self, file: &ExistingFile, _: u64) -> Result<FileObject, FileSinkError> {
        Ok(FileObject {
            path: file.path.clone(),
            generation: file.generation,
            bytes: file.bytes,
            sha256: file.sha256.clone().unwrap_or_default(),
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        let mut bytes = Vec::new();
        source
            .read_to_end(&mut bytes)
            .map_err(|_| FileSinkError::Source)?;
        let mut objects = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if objects.contains_key(request.name) {
            return Err(FileSinkError::Exists);
        }
        objects.insert(request.name.to_owned(), bytes);
        Ok(CreatedFile {
            path: format!("mem://{}", request.name),
            generation: Some(1),
        })
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        Ok(FileObject {
            path: created.path.clone(),
            generation: created.generation,
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }
}

struct Provider(Objects);

impl FileSinkProvider for Provider {
    fn open(&self, _: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(MemoryFiles(self.0.clone())))
    }
}

struct Destination {
    rows: Vec<Value>,
    objects: Objects,
    /// The first page with a row fails: the run dies after its files landed.
    fail_page: bool,
}

impl RecordSink for Destination {
    fn file_sinks(&self) -> Option<Arc<dyn FileSinkProvider>> {
        Some(Arc::new(Provider(self.objects.clone())))
    }

    fn page(&mut self, _: usize, rows: &[Value]) -> Result<(), ExecutionError> {
        if self.fail_page && !rows.is_empty() {
            return Err(ExecutionError::Sink);
        }
        self.rows.extend_from_slice(rows);
        Ok(())
    }
}

struct RunClock(Duration);

impl Clock for RunClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(START)
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::from_std(self.0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, delay: Duration) {
        self.0 += delay;
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(RunClock(self.0)))
    }
}

/// What one run left: the rows it delivered, the state it committed and the result.
struct Ran {
    result: Result<(), ExecutionError>,
    rows: Vec<Value>,
    state: BTreeMap<usize, Value>,
}

fn run(
    loaded: &ValidatedConfiguration,
    world: &Arc<World>,
    objects: &Objects,
    limits: &Limits,
    fail_page: bool,
) -> Ran {
    let mut destination = Destination {
        rows: Vec::new(),
        objects: objects.clone(),
        fail_page,
    };
    let outcome = loaded.plan.execute_from_state(
        &mut Network(world.clone()),
        &mut common::scripted::Secrets,
        &mut RunClock(Duration::ZERO),
        &mut destination,
        limits,
        BTreeMap::new(),
    );
    let (result, state) = match outcome {
        Ok(outcome) => (Ok(()), outcome.next_cursor_states),
        Err(error) => (Err(error), BTreeMap::new()),
    };
    Ran {
        result,
        rows: destination.rows,
        state,
    }
}

fn status(row: &Value) -> &str {
    row["_runnel_file_status"].as_str().unwrap()
}

fn limits() -> Limits {
    Limits {
        elapsed: Duration::from_secs(900),
        ..Limits::default()
    }
}

#[test]
fn files_land_under_the_names_a_serial_read_gives_whether_partitions_are_read_in_turn_or_at_once() {
    let (serial_world, pooled_world) = (Arc::new(World::default()), Arc::new(World::default()));
    let (serial_objects, pooled_objects) = (Objects::default(), Objects::default());
    let serial = run(&load(1), &serial_world, &serial_objects, &limits(), false);
    let pooled = run(&load(4), &pooled_world, &pooled_objects, &limits(), false);
    serial.result.as_ref().unwrap();
    pooled.result.as_ref().unwrap();
    assert_eq!(serial_world.maximum.load(Ordering::Acquire), 1);
    assert!(
        pooled_world.maximum.load(Ordering::Acquire) > 1,
        "the partitions were read in turn"
    );
    assert_eq!(serial.rows.len(), 6);
    assert!(serial.rows.iter().all(|row| status(row) == "stored"));
    // The rows keep the order of the partitions, and carry the columns of their own file.
    assert_eq!(pooled.rows, serial.rows);
    assert_eq!(
        pooled
            .rows
            .iter()
            .map(|row| row["groupId"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["g1", "g2", "g3", "g4", "g5", "g6"]
    );
    // The same files, under the same names, with the same bytes, each landed once.
    let names = |objects: &Objects| objects.lock().unwrap().clone();
    assert_eq!(names(&pooled_objects), names(&serial_objects));
    assert_eq!(names(&pooled_objects).len(), 6);
    let mut requested = pooled_world.media.lock().unwrap().clone();
    requested.sort();
    assert_eq!(
        requested,
        [
            "g1-1.bin", "g2-1.bin", "g3-1.bin", "g4-1.bin", "g5-1.bin", "g6-1.bin"
        ]
    );
    assert_eq!(pooled.state, serial.state);
}

#[test]
fn a_run_that_dies_after_its_workers_landed_files_finds_them_again() {
    let world = Arc::new(World::default());
    let objects = Objects::default();
    let loaded = load(4);
    let died = run(&loaded, &world, &objects, &limits(), true);
    assert!(died.result.is_err(), "the failed page ends the run");
    assert!(died.state.is_empty(), "a failed run committed state");
    let landed = objects.lock().unwrap().len();
    assert!(
        landed >= 1,
        "no worker landed a file before the page failed"
    );
    let requests_before = world.media.lock().unwrap().len();

    let rerun = run(&loaded, &world, &objects, &limits(), false);
    rerun.result.as_ref().unwrap();
    assert_eq!(rerun.rows.len(), 6);
    assert_eq!(objects.lock().unwrap().len(), 6);
    assert_eq!(
        rerun
            .rows
            .iter()
            .filter(|row| status(row) == "reused")
            .count(),
        landed,
        "a file that landed was fetched again"
    );
    assert_eq!(
        world.media.lock().unwrap().len(),
        requests_before + (6 - landed)
    );
    // Whatever the first run landed, the rows are those of a read that never failed.
    let clean = run(
        &load(1),
        &Arc::new(World::default()),
        &Objects::default(),
        &limits(),
        false,
    );
    assert_eq!(
        rerun
            .rows
            .iter()
            .map(|row| row["id"].clone())
            .collect::<Vec<_>>(),
        clean
            .rows
            .iter()
            .map(|row| row["id"].clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(rerun.state, clean.state);
}

#[test]
fn the_requests_of_every_worker_count_against_one_limit() {
    let world = Arc::new(World::default());
    let limits = Limits {
        requests: 5,
        ..limits()
    };
    let _ = run(&load(4), &world, &Objects::default(), &limits, false);
    let sent = world.requests.load(Ordering::Acquire);
    assert!(
        sent <= 5,
        "{sent} API requests were sent against a limit of 5"
    );
}

#[test]
fn a_memory_limit_without_room_for_every_workers_downloads_is_refused_before_a_request() {
    // A download holds its upload chunk and read buffers (about 1.3 MiB); four workers hold four.
    let small = ResourceLimits {
        memory_bytes: 4 * 1024 * 1024,
        batch_bytes: 64 * 1024,
        record_bytes: 64 * 1024,
        parent_cache_bytes: 1024 * 1024,
        ..ResourceLimits::default()
    };
    let mut serial = load(1);
    serial.plan.set_resources(small).unwrap();
    let mut pooled = load(4);
    assert_eq!(
        pooled.plan.set_resources(small).err(),
        Some(ExecutionError::FilePoolMemory)
    );
    pooled
        .plan
        .set_resources(ResourceLimits {
            memory_bytes: 16 * 1024 * 1024,
            ..small
        })
        .unwrap();
}

/// Run `per_group` items to a partition, with `pool` partitions read at once and `files` downloads
/// at once for each, and return what the file host saw at most at once, the rows and the files.
fn files_in_flight(pool: usize, files: usize, per_group: usize) -> (usize, Ran, Objects) {
    let world = World::with_items(per_group);
    let objects = Objects::default();
    let ran = run(&load_with(pool, files), &world, &objects, &limits(), false);
    ran.result.as_ref().unwrap();
    (
        world.downloads_maximum.load(Ordering::Acquire),
        ran,
        objects,
    )
}

#[test]
fn a_worker_lands_the_files_of_its_page_with_the_file_stages_own_pool() {
    // Three files to a page, three downloads at once for each of two workers: more than one
    // worker's three are in flight at once, and never more than both workers' share.
    let (most, pooled, pooled_objects) = files_in_flight(2, 3, 3);
    assert!(
        (4..=6).contains(&most),
        "{most} downloads at once: the files of a page were landed in turn inside a worker, or the \
         pool grew past partitions.concurrency x files.concurrency"
    );
    // Whatever the overlap, the rows and the files are those of a read in turn.
    let (_, serial, serial_objects) = files_in_flight(1, 1, 3);
    assert_eq!(pooled.rows.len(), 18);
    assert_eq!(pooled.rows, serial.rows);
    assert_eq!(
        pooled_objects.lock().unwrap().clone(),
        serial_objects.lock().unwrap().clone()
    );
    assert_eq!(pooled.state, serial.state);
}

#[test]
fn a_stream_read_in_turn_keeps_its_parallel_downloads_exactly() {
    // `partitions.concurrency` 1: the run lands the files of a page with the file stage's pool, as
    // 0.1.7 did: `files.concurrency` downloads at once, no more, and all of them are of one page.
    let (most, ran, objects) = files_in_flight(1, 3, 3);
    assert_eq!(most, 3, "{most} downloads at once with files.concurrency 3");
    assert_eq!(ran.rows.len(), 18);
    assert_eq!(objects.lock().unwrap().len(), 18);
    // `files.concurrency` 1 downloads one file at a time.
    let (one, _, _) = files_in_flight(1, 1, 3);
    assert_eq!(one, 1);
}
