#![cfg(all(feature = "http", feature = "localfs"))]
//! `runnel repair` of two stream shapes, through the real `runnel` binary and a loopback source,
//! on the `local` destination (always) and on `duckdb` (with its feature):
//!
//! 1. A child of parent records: `partitions.resolve` with `incremental_dependency: true`, a
//!    datetime cursor that sends both window bounds, and a live cursor for each partition. A
//!    repair reads every window through every partition the parent range yields, commits the
//!    window once, and never writes a live cursor.
//! 2. A stream whose API takes no end bound (and two list partitions): refused without
//!    `--client-side-range`, and with it read to the present once for each partition, keeping the
//!    rows of the range and counting the others as outside it.
//!
//! Until now these shapes were proven only by core tests with fake sinks.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tiny_http::{Header, Response, Server};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Longest one `runnel` child may run before the test kills it and fails with its output.
const CHILD_TIMEOUT: Duration = Duration::from_secs(240);

/// The pipeline of both shapes and the file that holds it, from the workspace directory.
const PIPELINE_ID: &str = "shape-repair";
const PIPELINE_FILE: &str = "pipelines/shape-repair/pipeline.yaml";

/// One row of the destination: id, day, value.
type Row = (i64, String, String);

fn day(n: u32) -> String {
    format!("2026-02-{n:02}")
}

/// The day of a bound: the source compares days.
fn day_of(bound: &str) -> &str {
    bound.get(..10).unwrap_or(bound)
}

// ---- The source ----

/// A row the source serves: the partition it belongs to (a parent's id, or a region), its id, day
/// and value.
#[derive(Clone)]
struct Item {
    partition: String,
    id: i64,
    day: String,
    val: String,
}

/// Six days of two rows in each partition: the id is the partition's base plus ten times the day
/// plus one or two.
fn seeded_items(partitions: &[(&str, i64)]) -> Vec<Item> {
    partitions
        .iter()
        .flat_map(|(partition, base)| {
            (1..=6_u32).flat_map(move |n| {
                (1..=2_i64).map(move |k| Item {
                    partition: (*partition).to_owned(),
                    id: base + i64::from(n) * 10 + k,
                    day: day(n),
                    val: "v1".to_owned(),
                })
            })
        })
        .collect()
}

/// A data request the source saw: the partition it names (empty for the parents' own list) and its
/// start bound.
struct Seen {
    partition: String,
    since: String,
}

struct SourceState {
    items: Mutex<Vec<Item>>,
    /// Every request of a data endpoint, in the order the source received them.
    log: Mutex<Vec<Seen>>,
    /// A request of this partition is answered with a server error.
    fail_partition: Mutex<Option<String>>,
    /// A request whose start bound is this day or later is answered with a server error.
    fail_from: Mutex<Option<String>>,
}

/// The parents the child shape lists: all updated after every range the tests repair, so that a
/// parent read from the range's first instant still names them.
const PARENTS: [&str; 2] = ["p1", "p2"];
const PARENT_UPDATED_AT: &str = "2026-02-06";

fn serve(request: tiny_http::Request, state: &SourceState) {
    let url = request.url().to_owned();
    let (path, query) = url.split_once('?').unwrap_or((url.as_str(), ""));
    let (mut since, mut until, mut region) = (String::new(), String::new(), String::new());
    for pair in query.split('&') {
        match pair.split_once('=') {
            Some(("updated_since", value)) => since = value.to_owned(),
            Some(("updated_until", value)) => until = value.to_owned(),
            Some(("region", value)) => region = value.to_owned(),
            _ => {}
        }
    }
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    let partition = match segments.as_slice() {
        ["parents", parent, "children"] => (*parent).to_owned(),
        ["items"] => region,
        _ => String::new(),
    };
    state.log.lock().unwrap().push(Seen {
        partition: partition.clone(),
        since: since.clone(),
    });
    let header = Header::from_bytes("Content-Type", "application/json").unwrap();
    if matches!(segments.as_slice(), ["parents"]) {
        let parents: Vec<Value> = PARENTS
            .iter()
            .filter(|_| since.is_empty() || day_of(&since) <= PARENT_UPDATED_AT)
            .map(|id| json!({"id": id, "updated_at": PARENT_UPDATED_AT}))
            .collect();
        let body = serde_json::to_vec(&json!({ "items": parents })).unwrap();
        let _ = request.respond(Response::from_data(body).with_header(header));
        return;
    }
    let partition_down = !partition.is_empty()
        && state.fail_partition.lock().unwrap().as_deref() == Some(partition.as_str());
    let from_down = state
        .fail_from
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|from| !since.is_empty() && day_of(&since) >= from.as_str());
    if partition_down || from_down {
        let _ = request.respond(Response::from_string("unavailable").with_status_code(500));
        return;
    }
    let rows: Vec<Value> = state
        .items
        .lock()
        .unwrap()
        .iter()
        .filter(|item| {
            item.partition == partition
                && (since.is_empty() || item.day.as_str() >= day_of(&since))
                && (until.is_empty() || item.day.as_str() <= day_of(&until))
        })
        .map(|item| json!({"id": item.id, "updated_at": item.day, "val": item.val}))
        .collect();
    let body = serde_json::to_vec(&json!({ "items": rows })).unwrap();
    let _ = request.respond(Response::from_data(body).with_header(header));
}

struct Source {
    host: String,
    base_url: String,
    state: Arc<SourceState>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Source {
    fn start(items: Vec<Item>) -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind loopback source");
        let addr = server.server_addr().to_ip().expect("ip addr");
        let host = format!("127.0.0.1:{}", addr.port());
        let state = Arc::new(SourceState {
            items: Mutex::new(items),
            log: Mutex::new(Vec::new()),
            fail_partition: Mutex::new(None),
            fail_from: Mutex::new(None),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let (served, stop) = (Arc::clone(&state), Arc::clone(&shutdown));
        let handle = thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                let served = Arc::clone(&served);
                thread::spawn(move || serve(request, &served));
            }
        });
        Self {
            base_url: format!("http://{host}"),
            host,
            state,
            shutdown,
            handle: Some(handle),
        }
    }

    /// Replace the rows of one partition and one day with `rows`.
    fn set_day(&self, partition: &str, n: u32, rows: &[(i64, &str)]) {
        let mut items = self.state.items.lock().unwrap();
        items.retain(|item| !(item.partition == partition && item.day == day(n)));
        items.extend(rows.iter().map(|(id, val)| Item {
            partition: partition.to_owned(),
            id: *id,
            day: day(n),
            val: (*val).to_owned(),
        }));
    }

    /// The rows the source serves now, ordered by id.
    fn served(&self) -> Vec<Row> {
        let mut rows: Vec<Row> = self
            .state
            .items
            .lock()
            .unwrap()
            .iter()
            .map(|item| (item.id, item.day.clone(), item.val.clone()))
            .collect();
        rows.sort();
        rows
    }

    /// How many requests the source has answered or refused, parents' lists included.
    fn requests(&self) -> usize {
        self.state.log.lock().unwrap().len()
    }

    /// How many requests of `partition` named `since` as their start bound so far.
    fn requests_of(&self, partition: &str, since: &str) -> usize {
        self.state
            .log
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| seen.partition == partition && seen.since == since)
            .count()
    }

    fn fail_partition(&self, partition: Option<&str>) {
        *self.state.fail_partition.lock().unwrap() = partition.map(str::to_owned);
    }

    fn fail_from(&self, from: Option<&str>) {
        *self.state.fail_from.lock().unwrap() = from.map(str::to_owned);
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

// ---- Running the binary ----

fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = pipe.read_to_end(&mut bytes);
        }
        bytes
    })
}

/// Waits for a child for at most `limit`; a child still running then is killed and the test fails
/// with what it printed.
fn finish(mut child: std::process::Child, what: &str, limit: Duration) -> std::process::Output {
    let stdout = drain(child.stdout.take());
    let stderr = drain(child.stderr.take());
    let deadline = Instant::now() + limit;
    let status = loop {
        match child.try_wait().expect("poll child") {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{what} did not end within {limit:?}\nstdout: {}\nstderr: {}",
                    String::from_utf8_lossy(&stdout.join().unwrap_or_default()),
                    String::from_utf8_lossy(&stderr.join().unwrap_or_default())
                );
            }
            None => thread::sleep(Duration::from_millis(50)),
        }
    };
    std::process::Output {
        status,
        stdout: stdout.join().unwrap_or_default(),
        stderr: stderr.join().unwrap_or_default(),
    }
}

// ---- The destinations ----

/// How the test reaches what a destination holds.
trait Dest {
    fn label(&self) -> &'static str;
    /// The `destination:` block of the pipeline.
    fn destination(&self) -> String;
    /// What the output schema adds to the cursor column's type: a date column for a table.
    fn date_column(&self) -> &'static str;
    /// Every row of the stream, ordered by id.
    fn rows(&mut self, stream: &str) -> Vec<Row>;
    /// The commit pointer of the pipeline.
    fn pointer(&mut self) -> Value;
}

/// The stream's key as the commit pointer stores it.
fn stream_key(stream: &str) -> String {
    serde_json::to_string(&(None::<&str>, stream)).expect("a stream key serializes")
}

/// The name, generation and body of a local object file, or `None` when its size does not agree
/// with its header: generation (u64), name length (u32) and body length (u64), big-endian.
fn parse_local_object(bytes: &[u8]) -> Option<(String, i64, Vec<u8>)> {
    if bytes.len() < 20 {
        return None;
    }
    let generation = u64::from_be_bytes(bytes[0..8].try_into().ok()?);
    let name_len = u32::from_be_bytes(bytes[8..12].try_into().ok()?) as usize;
    let body_len = u64::from_be_bytes(bytes[12..20].try_into().ok()?) as usize;
    if 20 + name_len + body_len != bytes.len() {
        return None;
    }
    let name = String::from_utf8(bytes[20..20 + name_len].to_vec()).ok()?;
    Some((name, generation as i64, bytes[20 + name_len..].to_vec()))
}

/// The objects of a `local` destination directory, by name: one file each under `objects/`.
fn local_objects(root: &Path) -> BTreeMap<String, (i64, Vec<u8>)> {
    let mut objects = BTreeMap::new();
    if let Ok(entries) = fs::read_dir(root.join("objects")) {
        for entry in entries.flatten() {
            // A file that starts with a dot is a write that never reached its rename.
            if entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let Ok(bytes) = fs::read(entry.path()) else {
                continue;
            };
            if let Some((name, generation, body)) = parse_local_object(&bytes) {
                objects.insert(name, (generation, body));
            }
        }
    }
    objects
}

/// A `local` destination: a directory, Parquet objects, the commit pointer beside them.
struct Local {
    dir: PathBuf,
}

impl Local {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-repair-shapes-local-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("create the destination directory");
        Self { dir }
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl Dest for Local {
    fn label(&self) -> &'static str {
        "local"
    }

    fn destination(&self) -> String {
        format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            self.dir.display()
        )
    }

    fn date_column(&self) -> &'static str {
        ""
    }

    fn rows(&mut self, stream: &str) -> Vec<Row> {
        let objects = local_objects(&self.dir);
        let pointer = self.pointer();
        let view = &pointer["streams"][stream_key(stream).as_str()];
        let mut listed: Vec<Value> = Vec::new();
        for segment in view["segments"].as_array().into_iter().flatten() {
            let path = segment["path"].as_str().unwrap_or("");
            let (_, body) = objects
                .get(path)
                .unwrap_or_else(|| panic!("the view segment {path} is missing"));
            let document: Value = serde_json::from_slice(body).expect("a view segment is JSON");
            listed.extend(document["objects"].as_array().cloned().unwrap_or_default());
        }
        listed.extend(view["objects"].as_array().cloned().unwrap_or_default());
        let mut rows: Vec<Row> = Vec::new();
        for object in &listed {
            let path = object["path"].as_str().unwrap_or("");
            let (_, body) = objects
                .get(path)
                .unwrap_or_else(|| panic!("the view object {path} is missing"));
            let decoded = runnel_formats::decode_parquet_records(body, 64 << 20, 1_000_000)
                .unwrap_or_else(|error| panic!("{path} is not readable Parquet: {error:?}"));
            for row in decoded {
                rows.push((
                    row["id"].as_i64().expect("a row has an integer id"),
                    row["updated_at"]
                        .as_str()
                        .expect("a row has a day")
                        .to_owned(),
                    row["val"].as_str().expect("a row has a value").to_owned(),
                ));
            }
        }
        rows.sort();
        rows
    }

    fn pointer(&mut self) -> Value {
        let name = format!("pipelines/{PIPELINE_ID}/commit-pointer.json");
        let objects = local_objects(&self.dir);
        let (_, body) = objects
            .get(&name)
            .unwrap_or_else(|| panic!("local: no commit pointer {name}"));
        serde_json::from_slice(body).expect("the pointer is JSON")
    }
}

/// A DuckDB file: one table for the stream, the commit pointer in the control table.
#[cfg(feature = "duckdb")]
struct DuckDb {
    path: PathBuf,
    dir: PathBuf,
}

#[cfg(feature = "duckdb")]
impl DuckDb {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-repair-shapes-duckdb-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("create the database directory");
        Self {
            path: dir.join("warehouse.duckdb"),
            dir,
        }
    }
}

#[cfg(feature = "duckdb")]
impl Drop for DuckDb {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[cfg(feature = "duckdb")]
impl Dest for DuckDb {
    fn label(&self) -> &'static str {
        "duckdb"
    }

    fn destination(&self) -> String {
        format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            self.path.display()
        )
    }

    fn date_column(&self) -> &'static str {
        ", format: date"
    }

    fn rows(&mut self, stream: &str) -> Vec<Row> {
        let connection = runnel_duckdb::open(&self.path).expect("open the database file");
        let mut statement = connection
            .prepare(&format!(
                "SELECT id, CAST(updated_at AS VARCHAR), val FROM runnel_{stream} ORDER BY id"
            ))
            .expect("prepare");
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect()
    }

    fn pointer(&mut self) -> Value {
        let connection = runnel_duckdb::open(&self.path).expect("open the database file");
        let mut statement = connection
            .prepare("SELECT decode(bytes) FROM runnel_control_objects")
            .expect("prepare");
        let texts: Vec<String> = statement
            .query_map([], |row| row.get::<_, String>(0))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect();
        texts
            .into_iter()
            .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
            .filter(|value| {
                value.get("cursor_states").is_some()
                    && value.get("streams").is_some()
                    && value.get("history").is_some()
            })
            // The control table holds earlier copies of the pointer's parts too: the pointer is
            // the one with the longest history.
            .max_by_key(|value| value["history"].as_array().map_or(0, Vec::len))
            .expect("duckdb: no commit pointer in the control table")
    }
}

// ---- The documents ----

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// `children`: a child of the records of `parents`, read through `incremental_dependency`.
    Children,
    /// `items`: two list partitions, a start bound and no end bound.
    ClientSide,
}

impl Shape {
    fn stream(self) -> &'static str {
        match self {
            Self::Children => "children",
            Self::ClientSide => "items",
        }
    }
}

const CHILDREN_MANIFEST: &str = r#"api_version: runnel/v1
kind: manifest
id: shape
version: "1.0.0"
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date: { type: string }
    end_date: { type: string }
  required: [start_date, end_date]
base_url: "@BASE@"
auth:
  type: none
streams:
  - name: parents
    path: /parents
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      additionalProperties: true
  - name: children
    path: "/parents/{{ stream_partition['parent_id'] }}/children"
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      end: "{{ config.end_date }}"
      start_param: updated_since
      end_param: updated_until
      inject_into: request_parameter
      step: P10D
      granularity: P1D
    partitions:
      resolve:
        parent_stream: parents
        parent_key: id
        param: parent_id
        inject_into: path
        incremental_dependency: true
    schema:
      type: object
      properties:
        id: { type: integer }
        updated_at: { type: string }
        val: { type: string }
      required: [id, updated_at, val]
"#;

const CLIENT_SIDE_MANIFEST: &str = r#"api_version: runnel/v1
kind: manifest
id: shape
version: "1.0.0"
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date: { type: string }
  required: [start_date]
base_url: "@BASE@"
auth:
  type: none
streams:
  - name: items
    path: /items
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      start_param: updated_since
      inject_into: request_parameter
    partitions:
      values: [a, b]
      param: region
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: { type: integer }
        updated_at: { type: string }
        val: { type: string }
      required: [id, updated_at, val]
"#;

const PIPELINE: &str = r#"api_version: runnel/v1
kind: pipeline
id: @ID@
source:
  manifest: shape
  config:
@CONFIG@  network:
    insecure_http_hosts: ["@HOST@"]
@DESTINATION@limits:
  deadline_seconds: 20
streams:
  - name: @STREAM@
    sync_mode: incremental
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: { type: integer }
      updated_at: { type: string@DATE@ }
      val: { type: string }
    required: [id, updated_at, val]
"#;

struct Workspace {
    dir: PathBuf,
    shape: Shape,
}

impl Workspace {
    fn new(dest: &dyn Dest, api: &Source, shape: Shape) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-repair-shapes-{}-{}-{}",
            dest.label(),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("manifests/shape")).expect("create the manifest directory");
        fs::create_dir_all(dir.join("pipelines/shape-repair"))
            .expect("create the pipeline directory");
        let (manifest, config) = match shape {
            Shape::Children => (
                CHILDREN_MANIFEST,
                "    start_date: \"2026-02-01\"\n    end_date: \"2026-02-07\"\n",
            ),
            Shape::ClientSide => (CLIENT_SIDE_MANIFEST, "    start_date: \"2026-02-01\"\n"),
        };
        fs::write(
            dir.join("manifests/shape/manifest.yaml"),
            manifest.replace("@BASE@", &api.base_url),
        )
        .expect("write the manifest");
        fs::write(
            dir.join(PIPELINE_FILE),
            PIPELINE
                .replace("@ID@", PIPELINE_ID)
                .replace("@CONFIG@", config)
                .replace("@HOST@", &api.host)
                .replace("@DESTINATION@", &dest.destination())
                .replace("@STREAM@", shape.stream())
                .replace("@DATE@", dest.date_column()),
        )
        .expect("write the pipeline");
        Self { dir, shape }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
        command
            .current_dir(&self.dir)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("TMPDIR", std::env::temp_dir())
            .envs(
                ["LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH"]
                    .into_iter()
                    .filter_map(|name| std::env::var(name).ok().map(|value| (name, value))),
            )
            .stdin(Stdio::null());
        command
    }

    /// Run `runnel` with `args`: its exit code, the JSON document on standard output (`Null` when
    /// there is none) and standard error.
    fn exec(&self, args: &[&str]) -> (Option<i32>, Value, String) {
        let child = self
            .command()
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start runnel");
        let out = finish(child, &format!("runnel {}", args.join(" ")), CHILD_TIMEOUT);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        (
            out.status.code(),
            serde_json::from_str(stdout.trim()).unwrap_or(Value::Null),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }

    fn live(&self) -> (Option<i32>, Value, String) {
        self.exec(&["run", "--pipeline", PIPELINE_FILE, "--json"])
    }

    /// The arguments of `repair <verb>` over `[from, to)` in windows of one day.
    fn repair_args<'a>(
        &self,
        verb: &'a str,
        from: &'a str,
        to: &'a str,
        dedup: &'a str,
        extra: &[&'a str],
    ) -> Vec<&'a str> {
        let mut args = vec![
            "repair",
            verb,
            "--pipeline",
            PIPELINE_FILE,
            "--stream",
            self.shape.stream(),
            "--from",
            from,
            "--to",
            to,
            "--dedup",
            dedup,
            "--step",
            "P1D",
            "--json",
        ];
        args.extend_from_slice(extra);
        args
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// What a refused command printed, whichever stream it used.
fn printed(result: &(Option<i32>, Value, String)) -> String {
    format!("{} {}", result.1, result.2)
}

fn by_day(rows: &[Row], n: u32) -> Vec<(i64, String)> {
    rows.iter()
        .filter(|(_, date, _)| *date == day(n))
        .map(|(id, _, val)| (*id, val.clone()))
        .collect()
}

fn pairs(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|(id, val)| (*id, (*val).to_owned()))
        .collect()
}

/// The live cursors of every stream, as the pointer holds them.
fn cursors(dest: &mut dyn Dest) -> Value {
    dest.pointer()["cursor_states"].clone()
}

// ---- A child of parent records ----

/// The whole scenario of a child of parent records, on one destination.
fn run_children_scenario(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::Children.stream();
    let api = Source::start(seeded_items(&[("p1", 1000), ("p2", 2000)]));
    let ws = Workspace::new(dest, &api, Shape::Children);

    // 1. The live run reads both parents' children and keeps a live cursor for each partition.
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = dest.rows(stream);
    assert_eq!(seeded, api.served(), "{label}: the live run's rows");
    assert_eq!(seeded.len(), 24, "{label}: two parents, six days, two rows");
    let cursor_before = cursors(dest);
    assert!(
        cursor_before
            .as_object()
            .is_some_and(|states| !states.is_empty()),
        "{label}: the live run set a cursor: {cursor_before}"
    );

    // 2. The plan names the parent stream and the cursor of each partition, and sends no request.
    let requests = api.requests();
    let (code, plan, err) =
        ws.exec(&ws.repair_args("plan", "2026-02-03", "2026-02-05", "replace", &[]));
    assert_eq!(code, Some(0), "{label}: plan: {plan} {err}");
    assert_eq!(plan["windows"], 2, "{label}: {plan}");
    assert_eq!(plan["partitions"]["known"], Value::Null, "{label}: {plan}");
    assert_eq!(
        plan["partitions"]["parents"],
        json!(["parents"]),
        "{label}: {plan}"
    );
    assert_eq!(
        plan["partitions"]["cursor_per_partition"], true,
        "{label}: {plan}"
    );
    assert_eq!(
        plan["partitions"]["requests_bounded"], false,
        "{label}: {plan}"
    );
    assert_eq!(api.requests(), requests, "{label}: a plan sends no request");

    // 3. One parent is down: the window commits nothing for either, and no cursor moves.
    api.set_day("p1", 3, &[(1031, "v2")]);
    api.set_day("p2", 3, &[(2031, "v1"), (2032, "v1"), (2033, "v1")]);
    api.fail_partition(Some("p2"));
    let args = ws.repair_args("run", "2026-02-03", "2026-02-04", "replace", &[]);
    let (code, failed, err) = ws.exec(&args);
    assert_ne!(code, Some(0), "{label}: a partition failed: {failed} {err}");
    assert_eq!(
        dest.rows(stream),
        seeded,
        "{label}: a window with one partition down changes no row of either"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );

    // 4. The parent is back: the day holds the rows of both partitions, once each.
    api.fail_partition(None);
    let (code, repair, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(repair["repair_status"], "complete", "{label}: {repair}");
    assert_eq!(repair["rows"]["written"], 4, "{label}: {repair}");
    let rows = dest.rows(stream);
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(1031, "v2"), (2031, "v1"), (2032, "v1"), (2033, "v1")]),
        "{label}: the day holds the source's rows of both partitions"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: a repair never moves a live cursor"
    );

    // 5. The same repair again is answered as complete, reads nothing and changes nothing.
    let requests = api.requests();
    let (code, again, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repeated repair: {again} {err}");
    assert_eq!(again["ran"], false, "{label}: {again}");
    assert_eq!(
        api.requests(),
        requests,
        "{label}: a complete repair sends no request"
    );
    assert_eq!(
        dest.rows(stream),
        rows,
        "{label}: a repeated repair converges"
    );

    // 6. A failure at the second window keeps the first, and the next run never reads it again.
    api.set_day("p1", 4, &[(1041, "v3"), (1042, "v1")]);
    api.set_day("p1", 5, &[(1051, "v3")]);
    api.set_day("p2", 5, &[(2051, "v3"), (2052, "v1")]);
    api.fail_from(Some("2026-02-05"));
    let args = ws.repair_args("run", "2026-02-04", "2026-02-06", "replace", &[]);
    let (code, failed, err) = ws.exec(&args);
    assert_ne!(
        code,
        Some(0),
        "{label}: the second window fails: {failed} {err}"
    );
    let partial = dest.rows(stream);
    assert_eq!(
        by_day(&partial, 4),
        pairs(&[(1041, "v3"), (1042, "v1"), (2041, "v1"), (2042, "v1")]),
        "{label}: the first window stayed, for both partitions"
    );
    assert_eq!(
        by_day(&partial, 5),
        by_day(&rows, 5),
        "{label}: the failed window changed nothing"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );
    let first_window_reads: usize = ["p1", "p2"]
        .iter()
        .map(|partition| api.requests_of(partition, "2026-02-04"))
        .sum();
    assert!(
        first_window_reads >= 2,
        "{label}: the first window read both partitions: {first_window_reads}"
    );
    api.fail_from(None);
    let (code, resumed, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: resumed repair: {resumed} {err}");
    assert_eq!(resumed["repair_status"], "complete", "{label}: {resumed}");
    assert_eq!(
        resumed["windows"]["committed_total"], 2,
        "{label}: {resumed}"
    );
    let completed = dest.rows(stream);
    assert_eq!(
        by_day(&completed, 5),
        pairs(&[(1051, "v3"), (2051, "v3"), (2052, "v1")]),
        "{label}: the re-run repaired the second window for both partitions"
    );
    assert_eq!(by_day(&completed, 4), by_day(&partial, 4), "{label}");
    let reads_after: usize = ["p1", "p2"]
        .iter()
        .map(|partition| api.requests_of(partition, "2026-02-04"))
        .sum();
    assert_eq!(
        reads_after, first_window_reads,
        "{label}: the committed window was not read again"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );

    // 7. `skip_existing` adds the row a day lacks, in either partition, and keeps the ones it has.
    api.set_day("p1", 2, &[(1021, "v1"), (1022, "v9"), (1023, "v1")]);
    let (code, skipped, err) =
        ws.exec(&ws.repair_args("run", "2026-02-02", "2026-02-03", "skip_existing", &[]));
    assert_eq!(code, Some(0), "{label}: skip_existing: {skipped} {err}");
    assert_eq!(skipped["rows"]["written"], 1, "{label}: {skipped}");
    assert_eq!(skipped["rows"]["skipped_existing"], 4, "{label}: {skipped}");
    assert_eq!(
        by_day(&dest.rows(stream), 2),
        pairs(&[
            (1021, "v1"),
            (1022, "v1"),
            (1023, "v1"),
            (2021, "v1"),
            (2022, "v1")
        ]),
        "{label}: skip_existing kept 1022 and added 1023"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );
}

#[test]
fn local_repair_of_a_child_of_parent_records_replaces_each_window_once_for_every_partition() {
    run_children_scenario(&mut Local::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_of_a_child_of_parent_records_replaces_each_window_once_for_every_partition() {
    run_children_scenario(&mut DuckDb::new());
}

// ---- A stream whose API takes no end bound ----

/// The whole scenario of `--client-side-range`, on one destination.
fn run_client_side_scenario(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::ClientSide.stream();
    let api = Source::start(seeded_items(&[("a", 1000), ("b", 2000)]));
    let ws = Workspace::new(dest, &api, Shape::ClientSide);

    // 1. The live run reads each region to the present and keeps a cursor for each.
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = dest.rows(stream);
    assert_eq!(seeded, api.served(), "{label}: the live run's rows");
    let cursor_before = cursors(dest);
    assert!(
        cursor_before
            .as_object()
            .is_some_and(|states| !states.is_empty()),
        "{label}: the live run set a cursor: {cursor_before}"
    );

    // 2. Without the flag, plan and run are refused before any request, and change nothing.
    let requests = api.requests();
    for verb in ["plan", "run"] {
        let result = ws.exec(&ws.repair_args(verb, "2026-02-03", "2026-02-05", "replace", &[]));
        assert_eq!(
            result.0,
            Some(2),
            "{label}: {verb} refuses: {}",
            printed(&result)
        );
        assert!(
            printed(&result).contains("RNL-REPAIR-NO-END-BOUND"),
            "{label}: {verb} names the code: {}",
            printed(&result)
        );
    }
    assert_eq!(
        api.requests(),
        requests,
        "{label}: no request before the refusal"
    );
    assert_eq!(dest.rows(stream), seeded, "{label}: nothing was written");
    assert_eq!(cursors(dest), cursor_before, "{label}");

    // 3. With the flag, the plan is one window for each partition, and says so.
    let (code, plan, err) = ws.exec(&ws.repair_args(
        "plan",
        "2026-02-03",
        "2026-02-05",
        "replace",
        &["--client-side-range"],
    ));
    assert_eq!(code, Some(0), "{label}: plan: {plan} {err}");
    assert_eq!(plan["whole_range"], true, "{label}: {plan}");
    assert_eq!(plan["windows"], 1, "{label}: {plan}");
    assert_eq!(plan["partitions"]["known"], 2, "{label}: {plan}");
    assert_eq!(
        plan["partitions"]["windows_per_partition"], 1,
        "{label}: {plan}"
    );
    assert_eq!(
        plan["run_arguments"]["client_side_range"], true,
        "{label}: the plan gives the flag back: {plan}"
    );
    assert_eq!(api.requests(), requests, "{label}: a plan sends no request");

    // 4. The run reads each region once, from the range's start, keeps the rows of the range and
    //    counts the rows after it as outside; the period ends as the source has it.
    api.set_day("a", 3, &[(1031, "v2")]);
    api.set_day("b", 3, &[(2031, "v1"), (2032, "v1"), (2033, "v1")]);
    let args = ws.repair_args(
        "run",
        "2026-02-03",
        "2026-02-05",
        "replace",
        &["--client-side-range"],
    );
    let (code, repair, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(repair["repair_status"], "complete", "{label}: {repair}");
    assert_eq!(repair["rows"]["written"], 8, "{label}: {repair}");
    assert_eq!(
        repair["rows"]["outside_range"], 8,
        "{label}: the rows of days 5 and 6 the source returned: {repair}"
    );
    for partition in ["a", "b"] {
        assert_eq!(
            api.requests_of(partition, "2026-02-03"),
            1,
            "{label}: region {partition} was read once, in one window"
        );
    }
    let rows = dest.rows(stream);
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(1031, "v2"), (2031, "v1"), (2032, "v1"), (2033, "v1")]),
        "{label}: day 3 holds the source's rows of both regions"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: a repair never moves a live cursor"
    );

    // 5. The same repair again is answered as complete and reads nothing.
    let requests = api.requests();
    let (code, again, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repeated repair: {again} {err}");
    assert_eq!(again["ran"], false, "{label}: {again}");
    assert_eq!(
        api.requests(),
        requests,
        "{label}: a complete repair sends no request"
    );
    assert_eq!(
        dest.rows(stream),
        rows,
        "{label}: a repeated repair converges"
    );
}

#[test]
fn local_repair_without_an_end_bound_is_refused_and_with_client_side_range_reads_each_partition_once()
 {
    run_client_side_scenario(&mut Local::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_without_an_end_bound_is_refused_and_with_client_side_range_reads_each_partition_once()
 {
    run_client_side_scenario(&mut DuckDb::new());
}
