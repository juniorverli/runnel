#![cfg(all(feature = "http", any(feature = "localfs", feature = "duckdb")))]
#![allow(dead_code, unused_imports)]
//! `runnel repair` of an asynchronous job stream, through the real `runnel` binary, on the `local`
//! destination (a directory, a commit pointer) and the `duckdb` destination (a table, a
//! transaction), against a loopback source that implements the three requests of a job: a request
//! creates a job for the window it carries, a poll answers the job's status, and a download
//! returns the report of the days the job covers.
//!
//! Each window of a repair is one job, created with the window's own start and end
//! (`stream_interval.start_time` and `stream_interval.end_time` in the creation request's body).
//! The scenario:
//! 1. A live run seeds six days of two rows each and sets the live cursor.
//! 2. `repair plan` creates no job.
//! 3. A repair of one day with `--dedup replace` creates one job, with that day as its start and
//!    end, and the day then holds exactly what the source returns; the other days and the live
//!    cursor are untouched, and the same repair again creates no job.
//! 4. A repair of two days whose second job fails (the source answers the job's status as an
//!    error) keeps the first day replaced and the second as it was; the same command, run again,
//!    creates the second window's job only and completes.
//! 5. A manifest whose creation request sends no window is refused, with no job created.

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
use tiny_http::{Header, Method, Response, Server};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Longest one `runnel` child may run before the test kills it and fails with its output.
const CHILD_TIMEOUT: Duration = Duration::from_secs(240);

const PIPELINE_ID: &str = "async-repair";
const PIPELINE_FILE: &str = "pipelines/async-repair/pipeline.yaml";
/// The key of the stream in the commit pointer: no namespace, the stream's name.
const STREAM_KEY: &str = "[null,\"events\"]";

/// The creation request's body when it sends the window of the job.
const WINDOW_BODY: &str =
    "{ since: \"{{ stream_interval.start_time }}\", until: \"{{ stream_interval.end_time }}\" }";
/// The creation request's body when it sends no window at all.
const NO_WINDOW_BODY: &str = "{ kind: daily }";

/// One row of the stream: id, day, value.
type Row = (i64, String, String);

fn day(n: u32) -> String {
    format!("2026-02-{n:02}")
}

fn day_rows(n: u32, rows: &[(i64, &str)]) -> Vec<Row> {
    rows.iter()
        .map(|(id, val)| (*id, day(n), (*val).to_owned()))
        .collect()
}

fn initial_rows() -> Vec<Row> {
    (1..=6_u32)
        .flat_map(|n| {
            let base = i64::from(n) * 10;
            day_rows(n, &[(base + 1, "v1"), (base + 2, "v1")])
        })
        .collect()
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

// ---- The loopback source ----------------------------------------------------------------------

struct SourceState {
    rows: Mutex<Vec<Row>>,
    /// The `since` and `until` of each job created, in order; the job's number is its index.
    jobs: Mutex<Vec<(String, String)>>,
    /// A job created with this start day reports an error when it is polled.
    fail_since: Mutex<Option<String>>,
    polls: AtomicUsize,
    downloads: AtomicUsize,
}

struct Source {
    host: String,
    base_url: String,
    state: Arc<SourceState>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

fn respond_json(request: tiny_http::Request, status: u16, body: &Value) {
    let header = Header::from_bytes("Content-Type", "application/json").unwrap();
    let _ = request.respond(
        Response::from_data(serde_json::to_vec(body).unwrap())
            .with_status_code(status)
            .with_header(header),
    );
}

fn serve(mut request: tiny_http::Request, state: &SourceState) {
    let url = request.url().to_owned();
    let path = url
        .split_once('?')
        .map_or(url.as_str(), |(path, _)| path)
        .to_owned();
    // Create: the body names the window the job covers.
    if *request.method() == Method::Post && path == "/exports" {
        let mut body = String::new();
        let _ = request.as_reader().read_to_string(&mut body);
        let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
        let (Some(since), Some(until)) = (parsed["since"].as_str(), parsed["until"].as_str())
        else {
            return respond_json(
                request,
                400,
                &json!({"error": "a job needs the window it covers"}),
            );
        };
        let id = {
            let mut jobs = state.jobs.lock().unwrap();
            jobs.push((since.to_owned(), until.to_owned()));
            jobs.len() - 1
        };
        return respond_json(request, 200, &json!({ "id": format!("job-{id}") }));
    }
    // Poll: the job is ready at once, or failed when its start day is the one set to fail.
    if let Some(id) = path
        .strip_prefix("/exports/job-")
        .and_then(|id| id.parse::<usize>().ok())
    {
        state.polls.fetch_add(1, Ordering::Relaxed);
        let since = state
            .jobs
            .lock()
            .unwrap()
            .get(id)
            .map(|(since, _)| since.clone());
        let Some(since) = since else {
            return respond_json(request, 404, &json!({"error": "no such job"}));
        };
        let failing = state.fail_since.lock().unwrap().as_deref() == Some(since.as_str());
        let body = if failing {
            json!({"status": "ERROR"})
        } else {
            json!({"status": "READY", "result_id": format!("res-{id}")})
        };
        return respond_json(request, 200, &body);
    }
    // Download: the rows of the days from the job's start to its end, both included.
    if let Some(id) = path
        .strip_prefix("/results/res-")
        .and_then(|id| id.parse::<usize>().ok())
    {
        state.downloads.fetch_add(1, Ordering::Relaxed);
        let window = state.jobs.lock().unwrap().get(id).cloned();
        let Some((since, until)) = window else {
            return respond_json(request, 404, &json!({"error": "no such report"}));
        };
        let items: Vec<Value> = state
            .rows
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, date, _)| {
                date.as_str() >= since.as_str() && date.as_str() <= until.as_str()
            })
            .map(|(id, date, val)| json!({"id": id, "occurred_at": date, "val": val}))
            .collect();
        return respond_json(request, 200, &json!({ "items": items }));
    }
    respond_json(request, 404, &json!({"error": "not found"}));
}

impl Source {
    fn start(rows: Vec<Row>) -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind loopback source");
        let addr = server.server_addr().to_ip().expect("ip addr");
        let host = format!("127.0.0.1:{}", addr.port());
        let state = Arc::new(SourceState {
            rows: Mutex::new(rows),
            jobs: Mutex::new(Vec::new()),
            fail_since: Mutex::new(None),
            polls: AtomicUsize::new(0),
            downloads: AtomicUsize::new(0),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let (st, sd) = (Arc::clone(&state), Arc::clone(&shutdown));
        let handle = thread::spawn(move || {
            while !sd.load(Ordering::Relaxed) {
                let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                let st = Arc::clone(&st);
                thread::spawn(move || serve(request, &st));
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

    /// Replace the rows of one day with `rows`.
    fn set_day(&self, n: u32, rows: &[(i64, &str)]) {
        let mut all = self.state.rows.lock().unwrap();
        all.retain(|(_, date, _)| *date != day(n));
        all.extend(day_rows(n, rows));
    }

    /// The window of every job created so far, in order.
    fn jobs(&self) -> Vec<(String, String)> {
        self.state.jobs.lock().unwrap().clone()
    }

    /// The jobs created after the first `before`.
    fn jobs_since(&self, before: usize) -> Vec<(String, String)> {
        self.jobs().split_off(before.min(self.jobs().len()))
    }

    fn fail_jobs_starting(&self, day: Option<&str>) {
        *self.state.fail_since.lock().unwrap() = day.map(str::to_owned);
    }

    fn polls(&self) -> usize {
        self.state.polls.load(Ordering::Relaxed)
    }

    fn downloads(&self) -> usize {
        self.state.downloads.load(Ordering::Relaxed)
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

// ---- Child processes --------------------------------------------------------------------------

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

// ---- The destinations -------------------------------------------------------------------------

/// How the test reaches what a destination holds.
trait Target {
    /// The text of the `destination:` block of the pipeline.
    fn destination(&self) -> String;
    /// The schema of the `occurred_at` column in the pipeline's `output`: a table needs a date to
    /// replace a period by it, a directory keeps the text.
    fn occurred_at_schema(&self) -> &'static str;
    /// Every row of the stream the destination holds, ordered by id.
    fn rows(&mut self) -> Vec<Row>;
    /// The live cursors of the commit pointer.
    fn cursor_states(&mut self) -> Value;
    fn label(&self) -> &'static str;
}

/// A directory: one file per object, each with a header of generation (u64), name length (u32)
/// and body length (u64), big-endian.
fn parse_local_object(bytes: &[u8]) -> Option<(String, Vec<u8>)> {
    if bytes.len() < 20 {
        return None;
    }
    let name_len = u32::from_be_bytes(bytes[8..12].try_into().ok()?) as usize;
    let body_len = u64::from_be_bytes(bytes[12..20].try_into().ok()?) as usize;
    if 20 + name_len + body_len != bytes.len() {
        return None;
    }
    let name = String::from_utf8(bytes[20..20 + name_len].to_vec()).ok()?;
    Some((name, bytes[20 + name_len..].to_vec()))
}

#[cfg(feature = "localfs")]
struct Local {
    base: PathBuf,
}

#[cfg(feature = "localfs")]
impl Local {
    fn new() -> Self {
        let base = std::env::temp_dir().join(format!(
            "runnel-async-repair-local-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&base).expect("create the destination directory");
        Self { base }
    }

    fn root(&self) -> PathBuf {
        self.base.join("data")
    }

    /// The commit pointer and the rows of the stream's committed view.
    fn view(&self) -> (Vec<Row>, Value) {
        let mut objects: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        if let Ok(entries) = fs::read_dir(self.root().join("objects")) {
            for entry in entries.flatten() {
                // The temporary file of a write that did not finish starts with a dot.
                if entry.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let Ok(bytes) = fs::read(entry.path()) else {
                    continue;
                };
                if let Some((name, body)) = parse_local_object(&bytes) {
                    objects.insert(name, body);
                }
            }
        }
        let Some(body) = objects.get(&format!("pipelines/{PIPELINE_ID}/commit-pointer.json"))
        else {
            return (Vec::new(), Value::Null);
        };
        let pointer: Value = serde_json::from_slice(body).expect("the pointer is JSON");
        let view = &pointer["streams"][STREAM_KEY];
        let mut listed: Vec<Value> = Vec::new();
        for segment in view["segments"].as_array().into_iter().flatten() {
            let path = segment["path"].as_str().unwrap_or("");
            let body = objects
                .get(path)
                .unwrap_or_else(|| panic!("the view segment {path} is missing"));
            let document: Value = serde_json::from_slice(body).expect("a view segment is JSON");
            listed.extend(document["objects"].as_array().cloned().unwrap_or_default());
        }
        listed.extend(view["objects"].as_array().cloned().unwrap_or_default());
        let mut rows: Vec<Row> = Vec::new();
        for object in &listed {
            let path = object["path"].as_str().unwrap_or("");
            let body = objects
                .get(path)
                .unwrap_or_else(|| panic!("the view object {path} is missing"));
            let records = runnel_formats::decode_parquet_records(body, 64 << 20, 1_000_000)
                .unwrap_or_else(|error| panic!("{path} is not readable Parquet: {error:?}"));
            for record in records {
                rows.push((
                    record["id"].as_i64().expect("a row has an integer id"),
                    record["occurred_at"]
                        .as_str()
                        .expect("a row has a day")
                        .to_owned(),
                    record["val"]
                        .as_str()
                        .expect("a row has a value")
                        .to_owned(),
                ));
            }
        }
        rows.sort();
        (rows, pointer["cursor_states"].clone())
    }
}

#[cfg(feature = "localfs")]
impl Drop for Local {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.base);
    }
}

#[cfg(feature = "localfs")]
impl Target for Local {
    fn destination(&self) -> String {
        format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            self.root().display()
        )
    }

    fn occurred_at_schema(&self) -> &'static str {
        "{ type: string }"
    }

    fn rows(&mut self) -> Vec<Row> {
        self.view().0
    }

    fn cursor_states(&mut self) -> Value {
        self.view().1
    }

    fn label(&self) -> &'static str {
        "local"
    }
}

#[cfg(feature = "duckdb")]
struct DuckDb {
    path: PathBuf,
    dir: PathBuf,
}

#[cfg(feature = "duckdb")]
impl DuckDb {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-async-repair-duckdb-{}-{}",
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
impl Target for DuckDb {
    fn destination(&self) -> String {
        format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            self.path.display()
        )
    }

    fn occurred_at_schema(&self) -> &'static str {
        "{ type: string, format: date }"
    }

    fn rows(&mut self) -> Vec<Row> {
        let connection = runnel_duckdb::open(&self.path).expect("open the database file");
        let mut statement = connection
            .prepare("SELECT id, CAST(occurred_at AS VARCHAR), val FROM runnel_events ORDER BY id")
            .expect("prepare");
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect()
    }

    fn cursor_states(&mut self) -> Value {
        let connection = runnel_duckdb::open(&self.path).expect("open the database file");
        let mut statement = connection
            .prepare("SELECT decode(bytes) FROM runnel_control_objects")
            .expect("prepare");
        let texts: Vec<String> = statement
            .query_map([], |row| row.get::<_, String>(0))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect();
        // The control table holds earlier copies of the pointer's parts too: the pointer is the
        // one with the longest history.
        texts
            .into_iter()
            .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
            .filter(|value| {
                value.get("cursor_states").is_some()
                    && value.get("streams").is_some()
                    && value.get("history").is_some()
            })
            .max_by_key(|value| value["history"].as_array().map_or(0, Vec::len))
            .map(|value| value["cursor_states"].clone())
            .expect("a commit pointer in the control table")
    }

    fn label(&self) -> &'static str {
        "duckdb"
    }
}

// ---- The documents and the binary -------------------------------------------------------------

struct Workspace {
    dir: PathBuf,
}

impl Workspace {
    /// A project directory whose job creation request has `create_body`.
    fn new(target: &dyn Target, source: &Source, create_body: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-async-repair-{}-{}-{}",
            target.label(),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("manifests/exports")).expect("create the manifest directory");
        fs::create_dir_all(dir.join("pipelines/async-repair"))
            .expect("create the pipeline directory");
        fs::create_dir_all(dir.join("home")).expect("create the home directory");
        let workspace = Self { dir };
        workspace.write_manifest(source, create_body);
        let pipeline = r#"api_version: runnel/v1
kind: pipeline
id: async-repair
source:
  manifest: exports
  config:
    start_date: "2026-02-01"
    end_date: "2026-02-07"
  network:
    insecure_http_hosts: ["@HOST@"]
@DESTINATION@limits:
  deadline_seconds: 20
streams:
  - name: events
    sync_mode: incremental
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: { type: integer }
      occurred_at: @OCCURRED_AT@
      val: { type: string }
    required: [id, occurred_at, val]
"#
        .replace("@HOST@", &source.host)
        .replace("@DESTINATION@", &target.destination())
        .replace("@OCCURRED_AT@", target.occurred_at_schema());
        fs::write(workspace.dir.join(PIPELINE_FILE), pipeline).expect("write the pipeline");
        workspace
    }

    /// The manifest of a source whose stream is an asynchronous job: one job for each window of
    /// one day, created with `create_body`, polled, and downloaded by the result's id.
    fn write_manifest(&self, source: &Source, create_body: &str) {
        let manifest = r#"api_version: runnel/v1
kind: manifest
id: exports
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
  - name: events
    primary_key: [id]
    incremental:
      cursor_field: occurred_at
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      end: "{{ config.end_date }}"
      step: P1D
      granularity: P1D
    job:
      create:
        path: /exports
        method: POST
        body: @BODY@
      poll:
        request: { path: "/exports/{{ creation_response.id }}" }
        status_path: [status]
        statuses: { running: [QUEUED], completed: [READY], failed: [ERROR], timeout: [EXPIRED] }
      target_path: [result_id]
      download:
        request: { base_url: "@BASE@", path: "/results/{{ download_target }}" }
        records_path: [items]
        decoder: json
    schema:
      type: object
      properties:
        id: { type: integer }
        occurred_at: { type: string }
        val: { type: string }
      required: [id, occurred_at, val]
"#
        .replace("@BASE@", &source.base_url)
        .replace("@BODY@", create_body);
        fs::write(self.dir.join("manifests/exports/manifest.yaml"), manifest)
            .expect("write the manifest");
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
        command
            .current_dir(&self.dir)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("TMPDIR", std::env::temp_dir())
            .env("HOME", self.dir.join("home"))
            .envs(
                ["LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH"]
                    .into_iter()
                    .filter_map(|name| std::env::var(name).ok().map(|value| (name, value))),
            )
            .stdin(Stdio::null());
        command
    }

    /// The exit code, the JSON the command printed on its standard output (`Null` when it printed
    /// none) and what it printed on its standard error.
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

    /// `repair <verb>` of the stream over `[from, to)` in windows of one day, replacing the period.
    fn repair(&self, verb: &str, from: &str, to: &str) -> (Option<i32>, Value, String) {
        self.exec(&[
            "repair",
            verb,
            "--pipeline",
            PIPELINE_FILE,
            "--stream",
            "events",
            "--from",
            from,
            "--to",
            to,
            "--dedup",
            "replace",
            "--step",
            "P1D",
            "--json",
        ])
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// What a command printed, whichever stream it used.
fn printed(result: &(Option<i32>, Value, String)) -> String {
    format!("{} {}", result.1, result.2)
}

// ---- The scenarios ----------------------------------------------------------------------------

/// A window of one day is one job: created with the window's own start and end, polled and
/// downloaded; a job that fails fails its window and commits nothing; the live cursor stays.
fn run_job_scenario(target: &mut dyn Target) {
    let label = target.label();
    let source = Source::start(initial_rows());
    let ws = Workspace::new(target, &source, WINDOW_BODY);

    // 1. The live run seeds six days, one job for each window it reads.
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    assert_eq!(live["status"], "succeeded", "{label}: {live}");
    let seeded = target.rows();
    assert_eq!(seeded, initial_rows(), "{label}: the live run's rows");
    assert!(
        source.jobs().len() >= 6,
        "{label}: the live run created a job for each window: {:?}",
        source.jobs()
    );
    let cursor_before = target.cursor_states();
    assert!(
        cursor_before.as_object().is_some_and(|map| !map.is_empty()),
        "{label}: the live run set a cursor: {cursor_before}"
    );

    // 2. A plan reads no data: it creates no job.
    let created = source.jobs().len();
    let plan = ws.repair("plan", "2026-02-03", "2026-02-06");
    assert_eq!(plan.0, Some(0), "{label}: plan: {}", printed(&plan));
    assert_eq!(plan.1["windows"], 3, "{label}: three days: {}", plan.1);
    assert_eq!(
        source.jobs().len(),
        created,
        "{label}: a plan creates no job"
    );

    // 3. A repair of day 3: one job, with day 3 as its start and end.
    source.set_day(3, &[(31, "v2"), (33, "v1")]);
    let (polls, downloads) = (source.polls(), source.downloads());
    let repair = ws.repair("run", "2026-02-03", "2026-02-04");
    assert_eq!(repair.0, Some(0), "{label}: repair: {}", printed(&repair));
    assert_eq!(
        repair.1["repair_status"], "complete",
        "{label}: {}",
        repair.1
    );
    assert_eq!(
        repair.1["windows"]["committed_this_run"], 1,
        "{label}: {}",
        repair.1
    );
    assert_eq!(repair.1["rows"]["written"], 2, "{label}: {}", repair.1);
    assert_eq!(
        source.jobs_since(created),
        vec![(day(3), day(3))],
        "{label}: one job, created with the window's own start and end"
    );
    assert!(
        source.polls() > polls && source.downloads() == downloads + 1,
        "{label}: the job was polled and its report downloaded once"
    );
    let rows = target.rows();
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(31, "v2"), (33, "v1")]),
        "{label}: day 3 holds exactly what the source returned"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        target.cursor_states(),
        cursor_before,
        "{label}: a repair never moves the live cursor"
    );

    // The same repair again finds itself complete: no job, no change.
    let created = source.jobs().len();
    let again = ws.repair("run", "2026-02-03", "2026-02-04");
    assert_eq!(
        again.0,
        Some(0),
        "{label}: repeated repair: {}",
        printed(&again)
    );
    assert_eq!(
        source.jobs().len(),
        created,
        "{label}: no job for a complete repair"
    );
    assert_eq!(target.rows(), rows, "{label}: a repeated repair converges");

    // 4. Two days; the second window's job fails. The first window stays, the second changes
    // nothing, and the live cursor stays.
    source.set_day(4, &[(41, "v3"), (42, "v1")]);
    source.set_day(5, &[(51, "v3"), (52, "v1")]);
    source.fail_jobs_starting(Some(&day(5)));
    let created = source.jobs().len();
    let failed = ws.repair("run", "2026-02-04", "2026-02-06");
    assert_ne!(
        failed.0,
        Some(0),
        "{label}: the second job fails: {}",
        printed(&failed)
    );
    let jobs = source.jobs_since(created);
    assert_eq!(
        jobs.iter()
            .filter(|window| **window == (day(4), day(4)))
            .count(),
        1,
        "{label}: day 4 had one job: {jobs:?}"
    );
    assert!(
        jobs.iter().any(|window| *window == (day(5), day(5))),
        "{label}: day 5 had a job: {jobs:?}"
    );
    let partial = target.rows();
    assert_eq!(
        by_day(&partial, 4),
        pairs(&[(41, "v3"), (42, "v1")]),
        "{label}: the first window stayed"
    );
    assert_eq!(
        by_day(&partial, 5),
        by_day(&rows, 5),
        "{label}: the failed window changed nothing"
    );
    assert_eq!(target.cursor_states(), cursor_before, "{label}");

    // The job succeeds now: the same command goes on at day 5 and reads day 4 no more.
    source.fail_jobs_starting(None);
    let created = source.jobs().len();
    let resumed = ws.repair("run", "2026-02-04", "2026-02-06");
    assert_eq!(
        resumed.0,
        Some(0),
        "{label}: resumed repair: {}",
        printed(&resumed)
    );
    assert_eq!(
        resumed.1["repair_status"], "complete",
        "{label}: {}",
        resumed.1
    );
    assert_eq!(
        resumed.1["windows"]["committed_this_run"], 1,
        "{label}: {}",
        resumed.1
    );
    assert_eq!(
        source.jobs_since(created),
        vec![(day(5), day(5))],
        "{label}: the committed window is not read again"
    );
    let completed = target.rows();
    assert_eq!(
        by_day(&completed, 5),
        pairs(&[(51, "v3"), (52, "v1")]),
        "{label}: day 5 holds what the source returned"
    );
    assert_eq!(by_day(&completed, 4), by_day(&partial, 4), "{label}");
    for n in [1, 2, 3, 6] {
        assert_eq!(
            by_day(&completed, n),
            by_day(&rows, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(target.cursor_states(), cursor_before, "{label}");
}

/// A creation request that sends no window cannot be asked for one: every window would create the
/// same job. The repair is refused before it creates any.
fn run_refusal_scenario(target: &mut dyn Target) {
    let label = target.label();
    let source = Source::start(initial_rows());
    let ws = Workspace::new(target, &source, WINDOW_BODY);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = target.rows();
    let cursor_before = target.cursor_states();
    let created = source.jobs().len();

    // The manifest now sends the same body for every window.
    ws.write_manifest(&source, NO_WINDOW_BODY);
    for verb in ["plan", "run"] {
        let result = ws.repair(verb, "2026-02-03", "2026-02-05");
        assert_eq!(
            result.0,
            Some(2),
            "{label}: {verb} is refused: {}",
            printed(&result)
        );
        assert!(
            printed(&result).contains("RNL-REPAIR-NO-END-BOUND"),
            "{label}: {verb} names the missing window bound: {}",
            printed(&result)
        );
    }
    assert_eq!(source.jobs().len(), created, "{label}: no job was created");
    assert_eq!(target.rows(), seeded, "{label}: nothing was written");
    assert_eq!(target.cursor_states(), cursor_before, "{label}");
}

#[cfg(feature = "localfs")]
#[test]
fn local_repair_of_an_asynchronous_job_stream_creates_one_job_for_each_window() {
    run_job_scenario(&mut Local::new());
}

#[cfg(feature = "localfs")]
#[test]
fn local_repair_refuses_a_job_stream_whose_creation_request_sends_no_window() {
    run_refusal_scenario(&mut Local::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_of_an_asynchronous_job_stream_creates_one_job_for_each_window() {
    run_job_scenario(&mut DuckDb::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_refuses_a_job_stream_whose_creation_request_sends_no_window() {
    run_refusal_scenario(&mut DuckDb::new());
}
