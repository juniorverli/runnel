#![cfg(all(
    feature = "http",
    any(
        feature = "duckdb",
        feature = "postgres-destination",
        feature = "mysql",
        feature = "mssql"
    )
))]
//! End-to-end `runnel repair` on the table destinations, through the real `runnel`
//! binary and a loopback source whose rows the test changes between runs.
//!
//! DuckDB runs against a file, always. PostgreSQL, MySQL and SQL Server run against the disposable
//! servers the other destination tests use, and are ignored without them:
//!
//! - PostgreSQL: `RUNNEL_TEST_POSTGRES_DISPOSABLE=1`, `RUNNEL_TEST_POSTGRES_PORT`, and
//!   `RUNNEL_TEST_POSTGRES_PASSWORD` when it is not the hosted fixture's.
//! - MySQL: `RUNNEL_TEST_MYSQL_DISPOSABLE=1`, `RUNNEL_TEST_MYSQL_PORT`, `RUNNEL_TEST_MYSQL_PASSWORD`.
//! - SQL Server: `RUNNEL_TEST_MSSQL_DISPOSABLE=1`, `RUNNEL_TEST_MSSQL_PORT`, `RUNNEL_TEST_MSSQL_PASSWORD`.
//!
//! Every backend runs the same scenario:
//! 1. A live run seeds six days of two rows each and sets the live cursor.
//! 2. `repair plan --count metadata` counts the rows per day in the table, with no request.
//! 3. A repair of the middle day with `--dedup replace` replaces that day only: a row the source no
//!    longer has goes, a changed row changes, a new row arrives, and the other days stay.
//! 4. The same repair again changes nothing.
//! 5. A repair whose second window fails at the source keeps the first window; running it again
//!    completes it. The live cursor never moves.
//! 6. A live run started while a repair holds the pipeline is refused, and changes nothing.
//! 7. `--dedup skip_existing` adds the rows a day lacks and keeps the ones it has; `--dedup
//!    when_changed` also replaces the ones whose content changed.

use std::fs;
use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tiny_http::{Header, Response, Server};

#[cfg(feature = "otel-otlp")]
#[allow(dead_code)]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Longest one `runnel` child may run before the test kills it and fails with its output.
const CHILD_TIMEOUT: Duration = Duration::from_secs(240);
/// Longest the test waits for the source to see the first request of a repair.
const GATE_TIMEOUT: Duration = Duration::from_secs(60);

/// One row of the table: id, day, value.
type Row = (i64, String, String);

fn day(n: u32) -> String {
    format!("2026-02-{n:02}")
}

/// The rows of a day, as the source serves them.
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

/// One-shot gate that pauses a request until released.
struct Gate {
    state: Mutex<(bool, bool)>,
    cvar: Condvar,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((false, false)),
            cvar: Condvar::new(),
        })
    }

    fn arrive_and_wait(&self) {
        let deadline = Instant::now() + GATE_TIMEOUT;
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        self.cvar.notify_all();
        while !state.1 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            state = self.cvar.wait_timeout(state, left).unwrap().0;
        }
    }

    fn wait_entered(&self, mut abandoned: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + GATE_TIMEOUT;
        let mut state = self.state.lock().unwrap();
        while !state.0 {
            if abandoned() || Instant::now() >= deadline {
                return false;
            }
            state = self
                .cvar
                .wait_timeout(state, Duration::from_millis(100))
                .unwrap()
                .0;
        }
        true
    }

    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.cvar.notify_all();
    }
}

struct SourceState {
    rows: Mutex<Vec<Row>>,
    /// A request whose start bound is this day or later is answered with a server error.
    fail_from: Mutex<Option<String>>,
    /// The first request whose start bound is this day waits at the gate.
    pause_on_start: Mutex<Option<(String, Arc<Gate>)>>,
    requests: AtomicUsize,
    /// The start bound of every request, in the order the source received them.
    starts: Mutex<Vec<String>>,
    /// When `true`, the source serves two partitions through the `region` parameter: `a` holds the
    /// rows of even ids and `b` those of odd ids.
    partitioned: AtomicBool,
    /// A request of this partition (`a` or `b`) is answered with a server error.
    fail_region: Mutex<Option<String>>,
}

struct MockApi {
    host: String,
    base_url: String,
    state: Arc<SourceState>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

fn serve(request: tiny_http::Request, state: &SourceState) {
    state.requests.fetch_add(1, Ordering::Relaxed);
    let url = request.url().to_owned();
    let query = url.split_once('?').map_or("", |(_, query)| query);
    let (mut start, mut end, mut region) = (String::new(), String::new(), String::new());
    for pair in query.split('&') {
        match pair.split_once('=') {
            Some(("updated_since", value)) => start = value.to_owned(),
            Some(("updated_until", value)) => end = value.to_owned(),
            Some(("region", value)) => region = value.to_owned(),
            _ => {}
        }
    }
    state.starts.lock().unwrap().push(start.clone());
    let pause = {
        let mut guard = state.pause_on_start.lock().unwrap();
        if guard.as_ref().is_some_and(|(day, _)| *day == start) {
            guard.take()
        } else {
            None
        }
    };
    if let Some((_, gate)) = pause {
        gate.arrive_and_wait();
    }
    let failing = state
        .fail_from
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|from| start.as_str() >= from.as_str());
    let region_down =
        !region.is_empty() && state.fail_region.lock().unwrap().as_deref() == Some(region.as_str());
    if failing || region_down {
        let _ = request.respond(Response::from_string("unavailable").with_status_code(500));
        return;
    }
    let partitioned = state.partitioned.load(Ordering::Relaxed);
    let rows: Vec<Value> = state
        .rows
        .lock()
        .unwrap()
        .iter()
        .filter(|(id, date, _)| {
            (!partitioned || (id % 2 == 0) == (region.as_str() == "a")) && {
                // The source compares days: a bound with a time of day is read as its day.
                let day = |bound: &str| bound.get(..10).unwrap_or(bound).to_owned();
                (start.is_empty() || date.as_str() >= day(&start).as_str())
                    && (end.is_empty() || date.as_str() <= day(&end).as_str())
            }
        })
        .map(|(id, date, val)| json!({"id": id, "occurred_at": date, "val": val}))
        .collect();
    let body = serde_json::to_vec(&json!({ "items": rows })).unwrap();
    let header = Header::from_bytes("Content-Type", "application/json").unwrap();
    let _ = request.respond(Response::from_data(body).with_header(header));
}

impl MockApi {
    fn start(rows: Vec<Row>) -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind loopback source");
        let addr = server.server_addr().to_ip().expect("ip addr");
        let host = format!("127.0.0.1:{}", addr.port());
        let state = Arc::new(SourceState {
            rows: Mutex::new(rows),
            fail_from: Mutex::new(None),
            pause_on_start: Mutex::new(None),
            requests: AtomicUsize::new(0),
            starts: Mutex::new(Vec::new()),
            partitioned: AtomicBool::new(false),
            fail_region: Mutex::new(None),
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

    fn set_rows(&self, rows: Vec<Row>) {
        *self.state.rows.lock().unwrap() = rows;
    }

    /// Replace the rows of one day with `rows`.
    fn set_day(&self, n: u32, rows: &[(i64, &str)]) {
        let mut all = self.state.rows.lock().unwrap();
        all.retain(|(_, date, _)| *date != day(n));
        all.extend(day_rows(n, rows));
    }

    fn requests(&self) -> usize {
        self.state.requests.load(Ordering::Relaxed)
    }

    /// How many requests named `start` as their window start so far.
    fn requests_starting(&self, start: &str) -> usize {
        self.state
            .starts
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| seen.as_str() == start)
            .count()
    }
}

impl Drop for MockApi {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some((_, gate)) = self.state.pause_on_start.lock().unwrap().take() {
            gate.release();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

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

/// How the test reaches the destination's tables.
trait Db {
    /// The text of the `destination:` block of the pipeline.
    fn destination(&self) -> String;
    /// Environment the child needs (the password).
    fn env(&self) -> Vec<(&'static str, String)>;
    /// Every row of the stream's table, ordered by id.
    fn rows(&mut self) -> Vec<Row>;
    /// The bytes of every row of the control table, as text.
    fn control_texts(&mut self) -> Vec<String>;
    fn label(&self) -> &'static str;
    /// Whether another process can read the database while a run holds it. A DuckDB file is held by
    /// one process: a second one cannot open it, and that lock is the fence of this destination.
    fn shared_between_processes(&self) -> bool {
        true
    }
    /// Hold a row lock on the table's rows of one day from a second session, until
    /// `release_lock`, so that a repair window's `DELETE` waits inside its transaction. `false`
    /// when the destination cannot (a file database).
    fn lock_day(&mut self, _n: u32) -> bool {
        false
    }
    fn release_lock(&mut self) {}
    /// Whether a repair statement is waiting on that lock now.
    fn window_blocked(&mut self) -> bool {
        false
    }
    /// End, from the server, the sessions whose statement waits on the lock.
    fn kill_blocked(&mut self) -> bool {
        false
    }
}

fn pointer_of(db: &mut dyn Db) -> Value {
    db.control_texts()
        .into_iter()
        .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
        .filter(|value| {
            value.get("cursor_states").is_some()
                && value.get("streams").is_some()
                && value.get("history").is_some()
        })
        // The control table holds earlier copies of the pointer's parts too: the pointer is the
        // one with the longest history.
        .max_by_key(|value| value["history"].as_array().map_or(0, Vec::len))
        .unwrap_or_else(|| panic!("{}: no commit pointer in the control table", db.label()))
}

/// The cursor of the manifest and the dates the pipeline reads: whole days by default.
#[derive(Clone, Copy)]
struct Variant {
    /// The format the request writes its bounds in.
    format: &'static str,
    /// Extra formats the cursor reads from records, as a YAML line (or nothing).
    read_formats: &'static str,
    granularity: &'static str,
    start: &'static str,
    end: &'static str,
}

impl Variant {
    const DAYS: Self = Self {
        format: "%Y-%m-%d",
        read_formats: "",
        granularity: "P1D",
        start: "2026-02-01",
        end: "2026-02-07",
    };
    /// Seconds in the request, dates in the records, and a DATE column in the table.
    #[cfg(any(
        feature = "duckdb",
        feature = "postgres-destination",
        feature = "mysql"
    ))]
    const SECONDS_OVER_DATES: Self = Self {
        format: "%Y-%m-%dT%H:%M:%SZ",
        read_formats: "      read_formats: [\"%Y-%m-%d\"]\n",
        granularity: "PT1S",
        start: "2026-02-01T00:00:00Z",
        end: "2026-02-07T00:00:00Z",
    };
}

struct Workspace {
    dir: PathBuf,
    envs: Vec<(&'static str, String)>,
}

impl Workspace {
    fn new(db: &dyn Db, api: &MockApi) -> Self {
        Self::with_variant(db, api, Variant::DAYS)
    }

    fn with_variant(db: &dyn Db, api: &MockApi, variant: Variant) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-table-repair-{}-{}-{}",
            db.label(),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("manifests/events")).expect("create manifest dir");
        fs::create_dir_all(dir.join("pipelines/table-repair")).expect("create pipeline dir");
        let manifest = format!(
            r#"api_version: runnel/v1
kind: manifest
id: events
version: "1.0.0"
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date: {{ type: string }}
    end_date: {{ type: string }}
  required: [start_date, end_date]
base_url: "{}"
auth:
  type: none
streams:
  - name: events
    path: /events
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: occurred_at
      format: "{}"
{}      start: "{{{{ config.start_date }}}}"
      end: "{{{{ config.end_date }}}}"
      start_param: updated_since
      end_param: updated_until
      inject_into: request_parameter
      step: P10D
      granularity: {}
    schema:
      type: object
      properties:
        id: {{ type: integer }}
        occurred_at: {{ type: string }}
        val: {{ type: string }}
      required: [id, occurred_at, val]
"#,
            api.base_url, variant.format, variant.read_formats, variant.granularity
        );
        fs::write(dir.join("manifests/events/manifest.yaml"), manifest).expect("write manifest");
        let workspace = Self {
            dir,
            envs: db.env(),
        };
        workspace.write_pipeline(db, &api.host, variant);
        workspace
    }

    fn write_pipeline(&self, db: &dyn Db, api_host: &str, variant: Variant) {
        let pipeline = format!(
            r#"api_version: runnel/v1
kind: pipeline
id: table-repair
source:
  manifest: events
  config:
    start_date: "{}"
    end_date: "{}"
  network:
    insecure_http_hosts: ["{api_host}"]
{}limits:
  deadline_seconds: 20
streams:
  - name: events
    sync_mode: incremental
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: {{ type: integer }}
      occurred_at: {{ type: string, format: date }}
      val: {{ type: string }}
    required: [id, occurred_at, val]
"#,
            variant.start,
            variant.end,
            db.destination()
        );
        fs::write(
            self.dir.join("pipelines/table-repair/pipeline.yaml"),
            pipeline,
        )
        .expect("write pipeline");
    }

    /// Gives the stream two partitions, `a` and `b`, read through the `region` parameter.
    fn use_partitions(&self) {
        let path = self.dir.join("manifests/events/manifest.yaml");
        let text = fs::read_to_string(&path).expect("read manifest");
        assert!(text.contains("    schema:\n"));
        fs::write(
            &path,
            text.replacen(
                "    schema:\n",
                "    partitions:\n      values: [a, b]\n      param: region\n      inject_into: request_parameter\n    schema:\n",
                1,
            ),
        )
        .expect("write manifest");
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
        for (name, value) in &self.envs {
            command.env(name, value);
        }
        command
    }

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
        self.exec(&[
            "run",
            "--pipeline",
            "pipelines/table-repair/pipeline.yaml",
            "--json",
        ])
    }

    /// The arguments of a repair of an `append_deduped` stream, which takes no `--dedup`.
    fn merge_args<'a>(verb: &'a str, from: &'a str, to: &'a str) -> Vec<&'a str> {
        vec![
            "repair",
            verb,
            "--pipeline",
            "pipelines/table-repair/pipeline.yaml",
            "--stream",
            "events",
            "--from",
            from,
            "--to",
            to,
            "--step",
            "P1D",
            "--json",
        ]
    }

    fn repair_args<'a>(verb: &'a str, from: &'a str, to: &'a str, dedup: &'a str) -> Vec<&'a str> {
        vec![
            "repair",
            verb,
            "--pipeline",
            "pipelines/table-repair/pipeline.yaml",
            "--stream",
            "events",
            "--from",
            from,
            "--to",
            to,
            "--dedup",
            dedup,
            "--step",
            "P1D",
            "--json",
        ]
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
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

/// The whole scenario, on one destination.
fn run_scenario(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);

    // 1. The live run seeds six days.
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    assert_eq!(live["status"], "succeeded", "{label}: {live}");
    let seeded = db.rows();
    assert_eq!(seeded, initial_rows(), "{label}: the live run's rows");
    let cursor_before = pointer_of(db)["cursor_states"].clone();
    assert!(
        cursor_before.is_object() && !cursor_before.as_object().unwrap().is_empty(),
        "{label}: the live run set a cursor: {cursor_before}"
    );

    // 2. The plan counts the table's rows by day, and sends no request.
    let requests = api.requests();
    let (code, plan, err) = ws.exec(&[
        "repair",
        "plan",
        "--pipeline",
        "pipelines/table-repair/pipeline.yaml",
        "--stream",
        "events",
        "--from",
        "2026-02-01",
        "--to",
        "2026-02-06",
        "--count",
        "metadata",
        "--json",
    ]);
    assert_eq!(code, Some(0), "{label}: plan: {plan} {err}");
    assert_eq!(plan["count"]["basis"], "metadata", "{label}: {plan}");
    assert_eq!(api.requests(), requests, "{label}: a plan sends no request");
    let planned: u64 = plan["days"]
        .as_array()
        .unwrap_or_else(|| panic!("{label}: plan days: {plan}"))
        .iter()
        .map(|entry| entry["rows"].as_u64().unwrap_or(0))
        .sum();
    assert_eq!(planned, 10, "{label}: five days of two rows: {plan}");

    // 3. A repair of the middle day replaces that day only.
    api.set_day(3, &[(31, "v2"), (33, "v1")]);
    let (code, repair, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-03",
        "2026-02-04",
        "replace",
    ));
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(
        repair["repair_status"],
        "complete",
        "{label}: {repair} {err} rows={:?} list={:?}",
        db.rows(),
        ws.exec(&[
            "repair",
            "list",
            "--pipeline",
            "pipelines/table-repair/pipeline.yaml",
            "--json"
        ])
    );
    let rows = db.rows();
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(31, "v2"), (33, "v1")]),
        "{label}: day 3 was replaced"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        pointer_of(db)["cursor_states"],
        cursor_before,
        "{label}: a repair never moves the live cursor"
    );

    // 4. The same repair again changes nothing.
    let (code, again, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-03",
        "2026-02-04",
        "replace",
    ));
    assert_eq!(code, Some(0), "{label}: repeated repair: {again} {err}");
    assert_eq!(db.rows(), rows, "{label}: a repeated repair converges");

    // 5. A failure at the second window keeps the first; running again completes.
    api.set_day(4, &[(41, "v3"), (42, "v1")]);
    api.set_day(5, &[(51, "v3"), (52, "v1")]);
    *api.state.fail_from.lock().unwrap() = Some(day(5));
    let (code, failed, _) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04",
        "2026-02-06",
        "replace",
    ));
    assert_ne!(code, Some(0), "{label}: the second window fails: {failed}");
    let partial = db.rows();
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
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");
    *api.state.fail_from.lock().unwrap() = None;
    let (code, resumed, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04",
        "2026-02-06",
        "replace",
    ));
    assert_eq!(code, Some(0), "{label}: resumed repair: {resumed} {err}");
    assert_eq!(resumed["repair_status"], "complete", "{label}: {resumed}");
    let completed = db.rows();
    assert_eq!(
        by_day(&completed, 5),
        pairs(&[(51, "v3"), (52, "v1")]),
        "{label}: the re-run repaired the second window"
    );
    assert_eq!(by_day(&completed, 4), by_day(&partial, 4), "{label}");
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");

    // 6. A live run during a repair is fenced.
    let gate = Gate::new();
    *api.state.pause_on_start.lock().unwrap() = Some((day(1), Arc::clone(&gate)));
    let mut child = ws
        .command()
        .args(Workspace::repair_args(
            "run",
            "2026-02-01",
            "2026-02-02",
            "replace",
        ))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn repair");
    let reached = gate.wait_entered(|| child.try_wait().expect("poll repair").is_some());
    assert!(reached, "{label}: the repair reached the source");
    thread::sleep(Duration::from_millis(1100));
    let shared = db.shared_between_processes();
    let before_live = if shared { db.rows() } else { completed.clone() };
    let (code, blocked, err) = ws.live();
    if shared {
        assert_eq!(
            code,
            Some(75),
            "{label}: live run while repairing: {blocked} {err}"
        );
        assert!(
            blocked["error_code"] == "pipeline_active" || err.contains("pipeline_active"),
            "{label}: pipeline_active expected: {blocked} {err}"
        );
        assert_eq!(
            db.rows(),
            before_live,
            "{label}: the fenced run wrote nothing"
        );
    } else {
        assert_ne!(
            code,
            Some(0),
            "{label}: the file lock refuses a second process: {blocked} {err}"
        );
    }
    gate.release();
    let out = finish(child, "the fenced repair", CHILD_TIMEOUT);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{label}: repair after the fence: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");
    assert_eq!(
        db.rows(),
        before_live,
        "{label}: the repair of day 1 left the same rows"
    );

    // 7. skip_existing adds the missing row and keeps the row it has; when_changed replaces it.
    api.set_day(2, &[(21, "v1"), (22, "v9"), (23, "v1")]);
    let (code, skipped, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-02",
        "2026-02-03",
        "skip_existing",
    ));
    assert_eq!(code, Some(0), "{label}: skip_existing: {skipped} {err}");
    assert_eq!(
        by_day(&db.rows(), 2),
        pairs(&[(21, "v1"), (22, "v1"), (23, "v1")]),
        "{label}: skip_existing kept 22 and added 23"
    );
    let (code, changed, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-02",
        "2026-02-03",
        "when_changed",
    ));
    assert_eq!(code, Some(0), "{label}: when_changed: {changed} {err}");
    assert_eq!(
        by_day(&db.rows(), 2),
        pairs(&[(21, "v1"), (22, "v9"), (23, "v1")]),
        "{label}: when_changed replaced 22"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");

    // 8. The source returning nothing for a day leaves the day alone.
    api.set_rows(Vec::new());
    let before_empty = db.rows();
    let (code, empty, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-05",
        "2026-02-06",
        "replace",
    ));
    assert_eq!(code, Some(0), "{label}: empty window: {empty} {err}");
    assert_eq!(
        db.rows(),
        before_empty,
        "{label}: an empty window deletes nothing"
    );
}

/// The `repair list --json` entries of the pipeline.
fn listed(ws: &Workspace) -> Value {
    ws.exec(&[
        "repair",
        "list",
        "--pipeline",
        "pipelines/table-repair/pipeline.yaml",
        "--json",
    ])
    .1
}

/// Run a repair again until the lease a killed process left behind has run out: a re-run is
/// refused as `pipeline_active` (exit 75, retry later) until then, which is the fence working as
/// designed.
fn rerun_after_kill(ws: &Workspace, label: &str, from: &str, to: &str) -> Value {
    let started = Instant::now();
    loop {
        let (code, out, err) = ws.exec(&Workspace::repair_args("run", from, to, "replace"));
        if code == Some(0) {
            return out;
        }
        assert!(
            code == Some(75)
                && (out["error_code"] == "pipeline_active" || err.contains("pipeline_active")),
            "{label}: the re-run failed for another reason: {code:?} {out} {err}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(240),
            "{label}: the killed repair's lease did not run out: {out} {err}"
        );
        thread::sleep(Duration::from_secs(5));
    }
}

/// Spawn a repair of `from..to` with `--dedup replace`.
fn spawn_repair(ws: &Workspace, from: &str, to: &str) -> std::process::Child {
    ws.command()
        .args(Workspace::repair_args("run", from, to, "replace"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn repair")
}

/// Abandon, and a crash or lost connection around a window: the table is as it was before the
/// window, the live cursor never moves, and a re-run converges.
fn run_recovery_scenario(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = db.rows();
    assert_eq!(seeded, initial_rows(), "{label}: the live run's rows");
    let cursor_before = pointer_of(db)["cursor_states"].clone();

    // A. A repair that stops after its first window is open; abandoning it ends it, keeps the
    // committed window, and lets a new repair of the range run to the end.
    api.set_day(4, &[(41, "v3"), (42, "v1")]);
    api.set_day(5, &[(51, "v3"), (52, "v1")]);
    *api.state.fail_from.lock().unwrap() = Some(day(5));
    let (code, failed, _) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04",
        "2026-02-06",
        "replace",
    ));
    assert_ne!(code, Some(0), "{label}: the second window fails: {failed}");
    let open = listed(&ws);
    let entries = open["repairs"].as_array().expect("repairs");
    assert_eq!(entries.len(), 1, "{label}: one open repair: {open}");
    assert_eq!(entries[0]["status"], "open", "{label}: {open}");
    let id = entries[0]["id"].as_str().expect("repair id").to_owned();
    let (code, abandoned, err) = ws.exec(&[
        "repair",
        "abandon",
        "--pipeline",
        "pipelines/table-repair/pipeline.yaml",
        &id,
        "--json",
    ]);
    assert_eq!(code, Some(0), "{label}: abandon: {abandoned} {err}");
    assert_eq!(abandoned["previous_status"], "open", "{label}: {abandoned}");
    let after_list = listed(&ws);
    assert!(
        after_list["active_repair_id"].is_null()
            && after_list["repairs"]
                .as_array()
                .is_none_or(|items| items.iter().all(|item| item["status"] != "open")),
        "{label}: nothing stays open: {after_list}"
    );
    let after_abandon = db.rows();
    assert_eq!(
        by_day(&after_abandon, 4),
        pairs(&[(41, "v3"), (42, "v1")]),
        "{label}: the committed window stays after an abandon"
    );
    assert_eq!(
        by_day(&after_abandon, 5),
        by_day(&seeded, 5),
        "{label}: the window whose source failed is untouched: its period is not emptied"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");
    *api.state.fail_from.lock().unwrap() = None;
    let (code, redone, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04",
        "2026-02-06",
        "replace",
    ));
    assert_eq!(
        code,
        Some(0),
        "{label}: repair after abandon: {redone} {err}"
    );
    assert_eq!(redone["repair_status"], "complete", "{label}: {redone}");
    let after_redo = db.rows();
    assert_eq!(
        by_day(&after_redo, 5),
        pairs(&[(51, "v3"), (52, "v1")]),
        "{label}: the new repair finished the range"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");

    // B. The process is killed (SIGKILL) while the source is still answering the window: the
    // table is as before, and a re-run converges.
    api.set_day(1, &[(11, "v7"), (13, "v7")]);
    let gate = Gate::new();
    *api.state.pause_on_start.lock().unwrap() = Some((day(1), Arc::clone(&gate)));
    let mut child = spawn_repair(&ws, "2026-02-01", "2026-02-02");
    let reached = gate.wait_entered(|| child.try_wait().expect("poll repair").is_some());
    assert!(reached, "{label}: the repair reached the source");
    child.kill().expect("kill the repair");
    let _ = child.wait();
    gate.release();
    assert_eq!(
        db.rows(),
        after_redo,
        "{label}: a killed repair changed nothing"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");
    let rerun = rerun_after_kill(&ws, label, "2026-02-01", "2026-02-02");
    assert_eq!(rerun["repair_status"], "complete", "{label}: {rerun}");
    let after_b = db.rows();
    assert_eq!(
        by_day(&after_b, 1),
        pairs(&[(11, "v7"), (13, "v7")]),
        "{label}: the re-run replaced the day"
    );
    let (code, _, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-01",
        "2026-02-02",
        "replace",
    ));
    assert_eq!(code, Some(0), "{label}: converging re-run: {err}");
    assert_eq!(db.rows(), after_b, "{label}: the re-run converged");

    // C. Inside the window's transaction: a second session holds the day's rows, the window's
    // DELETE waits, and the connection is lost (C1: the server ends it; C2: the process is
    // killed). The window's transaction never commits; nothing of it is in the table.
    for (case, n) in [("server ends the connection", 2_u32), ("process killed", 3)] {
        let from = day(n);
        let to = day(n + 1);
        api.set_day(n, &[(n as i64 * 10 + 1, "v8"), (n as i64 * 10 + 5, "v8")]);
        let before = db.rows();
        if !db.lock_day(n) {
            eprintln!("{label}: no row lock on this destination; {case} is not run");
            break;
        }
        let mut child = spawn_repair(&ws, &from, &to);
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut blocked = false;
        while Instant::now() < deadline && !blocked {
            blocked = db.window_blocked();
            if !blocked {
                if child.try_wait().expect("poll repair").is_some() {
                    break;
                }
                thread::sleep(Duration::from_millis(200));
            }
        }
        assert!(blocked, "{label} ({case}): the window waits on the lock");
        if n == 2 {
            assert!(db.kill_blocked(), "{label}: the server ended the session");
        } else {
            child.kill().expect("kill the repair");
        }
        let out = finish(child, "the interrupted repair", CHILD_TIMEOUT);
        if n == 2 {
            assert_ne!(
                out.status.code(),
                Some(0),
                "{label} ({case}): the repair must fail: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        db.release_lock();
        // A statement still waiting on the dropped lock must not commit anything.
        thread::sleep(Duration::from_secs(2));
        assert_eq!(
            db.rows(),
            before,
            "{label} ({case}): the table is as before the window"
        );
        assert_eq!(
            pointer_of(db)["cursor_states"],
            cursor_before,
            "{label} ({case})"
        );
        let rerun = rerun_after_kill(&ws, label, &from, &to);
        assert_eq!(
            rerun["repair_status"], "complete",
            "{label} ({case}): {rerun}"
        );
        let after = db.rows();
        assert_eq!(
            by_day(&after, n),
            pairs(&[(n as i64 * 10 + 1, "v8"), (n as i64 * 10 + 5, "v8")]),
            "{label} ({case}): the re-run replaced the day"
        );
        for other in (1..=6_u32).filter(|other| *other != n) {
            assert_eq!(
                by_day(&after, other),
                by_day(&before, other),
                "{label} ({case}): day {other} was not touched"
            );
        }
        let (code, _, err) = ws.exec(&Workspace::repair_args("run", &from, &to, "replace"));
        assert_eq!(code, Some(0), "{label} ({case}): converging re-run: {err}");
        assert_eq!(db.rows(), after, "{label} ({case}): the re-run converged");
        assert_eq!(
            pointer_of(db)["cursor_states"],
            cursor_before,
            "{label} ({case})"
        );
    }
}

#[cfg(feature = "duckdb")]
struct DuckDb {
    path: PathBuf,
    _dir: PathBuf,
}

#[cfg(feature = "duckdb")]
impl DuckDb {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-table-repair-db-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        Self {
            path: dir.join("warehouse.duckdb"),
            _dir: dir,
        }
    }
}

#[cfg(feature = "duckdb")]
impl Drop for DuckDb {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self._dir);
    }
}

#[cfg(feature = "duckdb")]
impl Db for DuckDb {
    fn shared_between_processes(&self) -> bool {
        false
    }

    fn destination(&self) -> String {
        format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            self.path.display()
        )
    }

    fn env(&self) -> Vec<(&'static str, String)> {
        Vec::new()
    }

    fn rows(&mut self) -> Vec<Row> {
        let pipeline = runnel_duckdb::open(&self.path).expect("open the database file");
        let mut statement = pipeline
            .prepare("SELECT id, CAST(occurred_at AS VARCHAR), val FROM runnel_events ORDER BY id")
            .expect("prepare");
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect()
    }

    fn control_texts(&mut self) -> Vec<String> {
        let pipeline = runnel_duckdb::open(&self.path).expect("open the database file");
        let mut statement = pipeline
            .prepare("SELECT decode(bytes) FROM runnel_control_objects")
            .expect("prepare");
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect()
    }

    fn label(&self) -> &'static str {
        "duckdb"
    }
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_replaces_a_day_converges_and_is_fenced() {
    run_scenario(&mut DuckDb::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_abandon_and_a_killed_repair_leave_a_state_a_rerun_converges() {
    run_recovery_scenario(&mut DuckDb::new());
}

#[cfg(feature = "postgres-destination")]
mod postgres_server {
    use super::*;

    fn password() -> String {
        std::env::var("RUNNEL_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "runnel-test".to_owned())
    }

    fn port() -> u16 {
        assert_eq!(
            std::env::var("RUNNEL_TEST_POSTGRES_DISPOSABLE").as_deref(),
            Ok("1"),
            "set RUNNEL_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
        );
        std::env::var("RUNNEL_TEST_POSTGRES_PORT")
            .ok()
            .and_then(|port| port.parse::<u16>().ok())
            .filter(|port| *port != 0)
            .expect("RUNNEL_TEST_POSTGRES_PORT must be an explicit nonzero port")
    }

    fn connect(port: u16) -> postgres::Client {
        postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user("runnel_test")
            .password(password())
            .dbname("runnel_test")
            .connect(postgres::NoTls)
            .expect("connect to the disposable PostgreSQL")
    }

    pub struct Postgres {
        port: u16,
        schema: String,
        held: Option<postgres::Client>,
    }

    impl Postgres {
        pub fn new() -> Self {
            Self {
                port: port(),
                schema: format!("repair_{}", uuid::Uuid::new_v4().simple()),
                held: None,
            }
        }
    }

    impl Postgres {
        /// The backends of this schema's statements that wait on a lock.
        fn waiting_pids(&self) -> Vec<i32> {
            connect(self.port)
                .query(
                    "SELECT pid FROM pg_stat_activity WHERE datname = 'runnel_test' AND wait_event_type = 'Lock' AND pid <> pg_backend_pid() AND query LIKE '%' || $1 || '%'",
                    &[&self.schema],
                )
                .expect("activity")
                .iter()
                .map(|row| row.get(0))
                .collect()
        }
    }

    impl Drop for Postgres {
        fn drop(&mut self) {
            self.release_lock();
            let _ = connect(self.port).batch_execute(&format!(
                "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
                self.schema
            ));
        }
    }

    impl Db for Postgres {
        fn destination(&self) -> String {
            format!(
                "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {}\n    database: runnel_test\n    username: runnel_test\n    ssl_mode: disable\n    target_schema: {}\n  secrets:\n    password_secret: env:RUNNEL_TEST_PG_PASSWORD\n",
                self.port, self.schema
            )
        }

        fn env(&self) -> Vec<(&'static str, String)> {
            vec![("RUNNEL_TEST_PG_PASSWORD", password())]
        }

        fn rows(&mut self) -> Vec<Row> {
            connect(self.port)
                .query(
                    format!(
                        "SELECT id::bigint, occurred_at::text, val FROM \"{}\".runnel_events ORDER BY id",
                        self.schema
                    )
                    .as_str(),
                    &[],
                )
                .expect("rows")
                .iter()
                .map(|row| (row.get(0), row.get(1), row.get(2)))
                .collect()
        }

        fn control_texts(&mut self) -> Vec<String> {
            connect(self.port)
                .query(
                    format!(
                        "SELECT convert_from(bytes, 'UTF8') FROM \"{}\".runnel_control_objects",
                        self.schema
                    )
                    .as_str(),
                    &[],
                )
                .expect("control rows")
                .iter()
                .map(|row| row.get(0))
                .collect()
        }

        fn label(&self) -> &'static str {
            "postgres"
        }

        fn lock_day(&mut self, n: u32) -> bool {
            let mut client = connect(self.port);
            client.batch_execute("BEGIN").expect("begin");
            client
                .query(
                    format!(
                        "SELECT id FROM \"{}\".runnel_events WHERE occurred_at::text = '{}' FOR UPDATE",
                        self.schema,
                        day(n)
                    )
                    .as_str(),
                    &[],
                )
                .expect("lock the day's rows");
            self.held = Some(client);
            true
        }

        fn release_lock(&mut self) {
            if let Some(mut client) = self.held.take() {
                let _ = client.batch_execute("ROLLBACK");
            }
        }

        fn window_blocked(&mut self) -> bool {
            self.waiting_pids().iter().any(|_| true)
        }

        fn kill_blocked(&mut self) -> bool {
            let pids = self.waiting_pids();
            let mut client = connect(self.port);
            for pid in &pids {
                client
                    .query("SELECT pg_terminate_backend($1)", &[pid])
                    .expect("terminate");
            }
            !pids.is_empty()
        }
    }
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn postgres_repair_replaces_a_day_converges_and_is_fenced() {
    run_scenario(&mut postgres_server::Postgres::new());
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn postgres_repair_abandon_and_a_lost_connection_leave_a_state_a_rerun_converges() {
    run_recovery_scenario(&mut postgres_server::Postgres::new());
}

#[cfg(feature = "mysql")]
mod mysql_server {
    use super::*;
    use mysql_async::{Conn, Opts, OptsBuilder, prelude::Queryable};

    fn password() -> String {
        std::env::var("RUNNEL_TEST_MYSQL_PASSWORD").expect("RUNNEL_TEST_MYSQL_PASSWORD")
    }

    fn port() -> u16 {
        assert_eq!(
            std::env::var("RUNNEL_TEST_MYSQL_DISPOSABLE").as_deref(),
            Ok("1"),
            "set RUNNEL_TEST_MYSQL_DISPOSABLE=1 for an owned disposable fixture"
        );
        std::env::var("RUNNEL_TEST_MYSQL_PORT")
            .ok()
            .and_then(|port| port.parse::<u16>().ok())
            .filter(|port| *port != 0)
            .expect("RUNNEL_TEST_MYSQL_PORT must be an explicit nonzero port")
    }

    struct Admin {
        runtime: tokio::runtime::Runtime,
        conn: Conn,
    }

    fn admin(port: u16, database: Option<&str>) -> Admin {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let options: Opts = OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .pass(Some(password()))
            .db_name(database)
            .prefer_socket(false)
            .ssl_opts(None::<mysql_async::SslOpts>)
            .into();
        let conn = runtime.block_on(Conn::new(options)).unwrap();
        Admin { runtime, conn }
    }

    impl Admin {
        fn run(&mut self, sql: &str) {
            self.runtime
                .block_on(self.conn.query_drop(sql))
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }

        fn texts(&mut self, sql: &str) -> Vec<Vec<String>> {
            let rows: Vec<mysql_async::Row> = self
                .runtime
                .block_on(self.conn.query(sql))
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            rows.into_iter()
                .map(|row| {
                    (0..row.len())
                        .map(|index| row.get::<String, _>(index).unwrap_or_default())
                        .collect()
                })
                .collect()
        }
    }

    pub struct Mysql {
        port: u16,
        database: String,
        held: Option<Admin>,
    }

    impl Mysql {
        pub fn new() -> Self {
            let port = port();
            let database = format!("repair_{}", uuid::Uuid::new_v4().simple());
            admin(port, None).run(&format!("CREATE DATABASE `{database}`"));
            Self {
                port,
                database,
                held: None,
            }
        }
    }

    impl Mysql {
        /// The pipelines of this database that run a `DELETE`: with the day locked, the repair
        /// window's one waits for it.
        fn waiting_ids(&self) -> Vec<String> {
            admin(self.port, None)
                .texts(&format!(
                    "SELECT CAST(id AS CHAR) FROM information_schema.processlist WHERE db = '{}' AND info LIKE 'DELETE%'",
                    self.database
                ))
                .into_iter()
                .map(|row| row[0].clone())
                .collect()
        }
    }

    impl Drop for Mysql {
        fn drop(&mut self) {
            self.release_lock();
            admin(self.port, None).run(&format!("DROP DATABASE IF EXISTS `{}`", self.database));
        }
    }

    impl Db for Mysql {
        fn destination(&self) -> String {
            format!(
                "destination:\n  manifest: mysql\n  config:\n    host: 127.0.0.1\n    port: {}\n    database: {}\n    user: root\n    allow_plain_loopback: true\n  secrets:\n    password_secret: env:RUNNEL_TEST_MYSQL_PASSWORD\n",
                self.port, self.database
            )
        }

        fn env(&self) -> Vec<(&'static str, String)> {
            vec![("RUNNEL_TEST_MYSQL_PASSWORD", password())]
        }

        fn rows(&mut self) -> Vec<Row> {
            admin(self.port, Some(&self.database))
                .texts("SELECT id, CAST(occurred_at AS CHAR), val FROM runnel_events ORDER BY id")
                .into_iter()
                .map(|row| (row[0].parse().unwrap(), row[1].clone(), row[2].clone()))
                .collect()
        }

        fn control_texts(&mut self) -> Vec<String> {
            admin(self.port, Some(&self.database))
                .texts(
                    "SELECT CAST(bytes AS CHAR CHARACTER SET utf8mb4) FROM runnel_control_objects",
                )
                .into_iter()
                .map(|row| row[0].clone())
                .collect()
        }

        fn label(&self) -> &'static str {
            "mysql"
        }

        fn lock_day(&mut self, n: u32) -> bool {
            let mut session = admin(self.port, Some(&self.database));
            session.run("START TRANSACTION");
            session.texts(&format!(
                "SELECT id FROM runnel_events WHERE CAST(occurred_at AS CHAR) = '{}' FOR UPDATE",
                day(n)
            ));
            self.held = Some(session);
            true
        }

        fn release_lock(&mut self) {
            if let Some(mut session) = self.held.take() {
                session.run("ROLLBACK");
            }
        }

        fn window_blocked(&mut self) -> bool {
            !self.waiting_ids().is_empty()
        }

        fn kill_blocked(&mut self) -> bool {
            let ids = self.waiting_ids();
            let mut session = admin(self.port, None);
            for id in &ids {
                session.run(&format!("KILL CONNECTION {id}"));
            }
            !ids.is_empty()
        }
    }
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn mysql_repair_replaces_a_day_converges_and_is_fenced() {
    run_scenario(&mut mysql_server::Mysql::new());
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn mysql_repair_abandon_and_a_lost_connection_leave_a_state_a_rerun_converges() {
    run_recovery_scenario(&mut mysql_server::Mysql::new());
}

#[cfg(feature = "mssql")]
mod mssql_server {
    use super::*;
    use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
    use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

    fn password() -> String {
        std::env::var("RUNNEL_TEST_MSSQL_PASSWORD").expect("RUNNEL_TEST_MSSQL_PASSWORD")
    }

    fn port() -> u16 {
        assert_eq!(
            std::env::var("RUNNEL_TEST_MSSQL_DISPOSABLE").as_deref(),
            Ok("1"),
            "set RUNNEL_TEST_MSSQL_DISPOSABLE=1 for an owned disposable fixture"
        );
        std::env::var("RUNNEL_TEST_MSSQL_PORT")
            .ok()
            .and_then(|port| port.parse::<u16>().ok())
            .filter(|port| *port != 0)
            .expect("RUNNEL_TEST_MSSQL_PORT must be an explicit nonzero port")
    }

    struct Admin {
        runtime: tokio::runtime::Runtime,
        client: Client<Compat<tokio::net::TcpStream>>,
    }

    fn admin(port: u16, database: Option<&str>) -> Admin {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut config = Config::new();
        config.host("127.0.0.1");
        config.port(port);
        if let Some(database) = database {
            config.database(database);
        }
        config.encryption(EncryptionLevel::NotSupported);
        config.authentication(AuthMethod::sql_server("sa", password()));
        let client = runtime
            .block_on(async {
                let socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
                Client::connect(config, socket.compat_write())
                    .await
                    .map_err(std::io::Error::other)
            })
            .unwrap();
        Admin { runtime, client }
    }

    impl Admin {
        fn run(&mut self, sql: &str) {
            self.runtime
                .block_on(async { self.client.simple_query(sql).await?.into_results().await })
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }

        fn texts(&mut self, sql: &str) -> Vec<Vec<String>> {
            let rows = self
                .runtime
                .block_on(async {
                    self.client
                        .simple_query(sql)
                        .await?
                        .into_first_result()
                        .await
                })
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            rows.iter()
                .map(|row| {
                    (0..row.len())
                        .map(|index| {
                            row.get::<&str, _>(index)
                                .map(str::to_owned)
                                .unwrap_or_default()
                        })
                        .collect()
                })
                .collect()
        }
    }

    pub struct Mssql {
        port: u16,
        database: String,
        held: Option<Admin>,
    }

    impl Mssql {
        pub fn new() -> Self {
            let port = port();
            let database = format!("repair_{}", uuid::Uuid::new_v4().simple());
            admin(port, None).run(&format!("CREATE DATABASE [{database}]"));
            Self {
                port,
                database,
                held: None,
            }
        }

        /// The sessions of this database whose request waits on a lock another session holds: with
        /// the day locked, the repair window's `DELETE` is the one.
        fn waiting_sessions(&self) -> Vec<String> {
            admin(self.port, None)
                .texts(&format!(
                    "SELECT CAST(r.session_id AS varchar(10)) FROM sys.dm_exec_requests AS r WHERE r.blocking_session_id <> 0 AND r.database_id = DB_ID(N'{}')",
                    self.database
                ))
                .into_iter()
                .map(|row| row[0].clone())
                .collect()
        }
    }

    impl Drop for Mssql {
        fn drop(&mut self) {
            self.release_lock();
            admin(self.port, None).run(&format!(
                "ALTER DATABASE [{0}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE IF EXISTS [{0}]",
                self.database
            ));
        }
    }

    impl Db for Mssql {
        fn destination(&self) -> String {
            format!(
                "destination:\n  manifest: mssql\n  config:\n    host: 127.0.0.1\n    port: {}\n    database: {}\n    username: sa\n    ssl_mode: disable\n  secrets:\n    password_secret: env:RUNNEL_TEST_MSSQL_PASSWORD\n",
                self.port, self.database
            )
        }

        fn env(&self) -> Vec<(&'static str, String)> {
            vec![("RUNNEL_TEST_MSSQL_PASSWORD", password())]
        }

        fn rows(&mut self) -> Vec<Row> {
            admin(self.port, Some(&self.database))
                .texts("SELECT CAST(id AS varchar(30)), CONVERT(varchar(10), occurred_at, 23), val FROM dbo.runnel_events ORDER BY id")
                .into_iter()
                .map(|row| (row[0].parse().unwrap(), row[1].clone(), row[2].clone()))
                .collect()
        }

        fn control_texts(&mut self) -> Vec<String> {
            admin(self.port, Some(&self.database))
                .texts("SELECT CONVERT(varchar(max), bytes) FROM dbo.runnel_control_objects")
                .into_iter()
                .map(|row| row[0].clone())
                .collect()
        }

        fn label(&self) -> &'static str {
            "mssql"
        }

        fn lock_day(&mut self, n: u32) -> bool {
            let mut session = admin(self.port, Some(&self.database));
            session.run("BEGIN TRANSACTION");
            // An update lock on the day's rows, held until the transaction ends: the window's
            // DELETE needs the same rows and waits.
            session.texts(&format!(
                "SELECT CAST(id AS varchar(30)) FROM dbo.runnel_events WITH (UPDLOCK, ROWLOCK) WHERE CONVERT(varchar(10), occurred_at, 23) = '{}'",
                day(n)
            ));
            self.held = Some(session);
            true
        }

        fn release_lock(&mut self) {
            if let Some(mut session) = self.held.take() {
                session.run("ROLLBACK");
            }
        }

        fn window_blocked(&mut self) -> bool {
            !self.waiting_sessions().is_empty()
        }

        fn kill_blocked(&mut self) -> bool {
            let ids = self.waiting_sessions();
            let mut session = admin(self.port, None);
            for id in &ids {
                session.run(&format!("KILL {id}"));
            }
            !ids.is_empty()
        }
    }
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn mssql_repair_replaces_a_day_converges_and_is_fenced() {
    run_scenario(&mut mssql_server::Mssql::new());
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn mssql_repair_abandon_and_a_lost_connection_leave_a_state_a_rerun_converges() {
    run_recovery_scenario(&mut mssql_server::Mssql::new());
}

// ---- Bounds a column cannot hold, quality checks and key-only plans (every table destination) ----

/// The text a refused command printed, whichever stream it used.
fn printed(result: &(Option<i32>, Value, String)) -> String {
    format!("{} {}", result.1, result.2)
}

fn edit_pipeline(ws: &Workspace, from: &str, to: &str) {
    let path = ws.dir.join("pipelines/table-repair/pipeline.yaml");
    let text = fs::read_to_string(&path).expect("read pipeline");
    assert!(text.contains(from), "the pipeline has no {from:?}");
    fs::write(path, text.replacen(from, to, 1)).expect("write pipeline");
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_refuses_bounds_a_date_column_cannot_hold_and_deletes_nothing() {
    run_bounds_scenario(&mut DuckDb::new());
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn postgres_repair_refuses_bounds_a_date_column_cannot_hold_and_deletes_nothing() {
    run_bounds_scenario(&mut postgres_server::Postgres::new());
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn mysql_repair_refuses_bounds_a_date_column_cannot_hold_and_deletes_nothing() {
    run_bounds_scenario(&mut mysql_server::Mysql::new());
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn mssql_repair_refuses_bounds_a_date_column_cannot_hold_and_deletes_nothing() {
    run_bounds_scenario(&mut mssql_server::Mssql::new());
}

/// A DATE cursor column and bounds at noon: plan and run refuse before a claim, a request or a
/// statement, and the row before the range is still there; midnight bounds and a key-only repair
/// are accepted.
fn run_bounds_scenario(db: &mut dyn Db) {
    let api = MockApi::start(initial_rows());
    let ws = Workspace::with_variant(db, &api, Variant::SECONDS_OVER_DATES);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "live run: {live} {err}");
    let seeded = db.rows();
    assert!(
        !by_day(&seeded, 3).is_empty() && !by_day(&seeded, 4).is_empty(),
        "the live run wrote days 3 and 4: {seeded:?}"
    );
    let cursor_before = pointer_of(db)["cursor_states"].clone();
    // The source returns a changed row for February 4 only.
    api.set_day(4, &[(41, "v2"), (42, "v1")]);
    let requests = api.requests();

    // Noon to noon: a DATE column floors both bounds, so the repair would delete the whole of
    // February 3, which the range excludes after noon, and keep the old February 4 rows.
    let (from, to) = ("2026-02-03T12:00:00Z", "2026-02-04T12:00:00Z");
    for verb in ["plan", "run"] {
        let result = ws.exec(&Workspace::repair_args(verb, from, to, "replace"));
        assert_eq!(result.0, Some(2), "{verb} refuses: {}", printed(&result));
        let text = printed(&result);
        assert!(
            text.contains("RNL-REPAIR-BOUND-UNREPRESENTABLE")
                && text.to_ascii_lowercase().contains("date")
                && text.contains("2026-02-03T12:00:00Z"),
            "{verb} names the code, the column type and the bound: {text}"
        );
    }
    assert_eq!(db.rows(), seeded, "the row before the range is still there");
    assert_eq!(api.requests(), requests, "no request before the refusal");
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before);
    assert!(
        pointer_of(db)["repairs"].is_null()
            || pointer_of(db)["repairs"]["entries"]
                .as_object()
                .is_none_or(|entries| entries.is_empty()),
        "nothing was claimed"
    );

    // Whole days are bounds a DATE column holds: the same repair at midnight replaces the day.
    let (code, done, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04T00:00:00Z",
        "2026-02-05T00:00:00Z",
        "replace",
    ));
    assert_eq!(code, Some(0), "midnight bounds: {done} {err}");
    let rows = db.rows();
    assert_eq!(by_day(&rows, 4), pairs(&[(41, "v2"), (42, "v1")]));
    for n in [2, 3, 5, 6] {
        assert_eq!(by_day(&rows, n), by_day(&seeded, n), "day {n}");
    }

    // A repair that compares keys writes no bound to the table: noon is accepted.
    let (code, keyed, err) = ws.exec(&Workspace::repair_args("run", from, to, "skip_existing"));
    assert_eq!(code, Some(0), "skip_existing at noon: {keyed} {err}");
}

/// A window that fails the stream's quality check commits nothing and leaves the repair where it
/// was; with the check relaxed the same repair resumes and completes.
fn run_quality_scenario(db: &mut dyn Db) {
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "live run: {live} {err}");
    let seeded = db.rows();
    edit_pipeline(
        &ws,
        "    sync_mode: incremental\n",
        "    sync_mode: incremental\n    quality:\n      min_records:\n        count: 2\n",
    );

    // A window with two rows meets the check: it commits.
    api.set_day(3, &[(31, "v2"), (33, "v1")]);
    let ok = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-03",
        "2026-02-04",
        "replace",
    ));
    assert_eq!(ok.0, Some(0), "an acceptable window: {}", printed(&ok));
    assert_eq!(ok.1["repair_status"], "complete", "{}", printed(&ok));
    assert_eq!(by_day(&db.rows(), 3), pairs(&[(31, "v2"), (33, "v1")]));

    // A window with one row fails the check: data and progress stay as they were.
    api.set_day(4, &[(41, "v3")]);
    let before = db.rows();
    let failed = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04",
        "2026-02-05",
        "replace",
    ));
    assert_ne!(failed.0, Some(0), "the check fails: {}", printed(&failed));
    assert!(
        printed(&failed).contains("RNL-QUALITY-CHECK-FAILED"),
        "{}",
        printed(&failed)
    );
    assert_eq!(db.rows(), before, "a failed window changes no row");
    let after = pointer_of(db)["repairs"].clone();
    let progress_of = |repairs: &Value, from: &str| -> Vec<String> {
        repairs["entries"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, entry)| entry["from"].as_str().is_some_and(|f| f.starts_with(from)))
            .map(|(_, entry)| entry["done_through"].to_string())
            .collect()
    };
    assert!(
        progress_of(&after, "2026-02-04")
            .iter()
            .all(|through| through.contains("2026-02-04")),
        "the repair of day 4 did not advance: {after}"
    );

    // With the check relaxed the same repair resumes from where it was and completes.
    edit_pipeline(&ws, "        count: 2\n", "        count: 1\n");
    let resumed = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04",
        "2026-02-05",
        "replace",
    ));
    assert_eq!(resumed.0, Some(0), "{}", printed(&resumed));
    assert_eq!(by_day(&db.rows(), 4), pairs(&[(41, "v3")]));
    for n in [1, 2, 5, 6] {
        assert_eq!(by_day(&db.rows(), n), by_day(&seeded, n), "day {n}");
    }
}

/// A plan that compares keys counts a table whose cursor column cannot be grouped by day: the
/// total, no days, and a warning; `replace` still needs a date or a timestamp.
fn run_key_only_plan_scenario(db: &mut dyn Db) {
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    // The cursor is stored as plain text: it cannot be counted by day or used to replace rows.
    edit_pipeline(
        &ws,
        "occurred_at: { type: string, format: date }",
        "occurred_at: { type: string }",
    );
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "live run: {live} {err}");
    assert_eq!(db.rows().len(), 12);
    let requests = api.requests();

    for dedup in ["skip_existing", "when_changed"] {
        let (code, plan, err) = ws.exec(&Workspace::repair_args(
            "plan",
            "2026-02-01",
            "2026-02-06",
            dedup,
        ));
        assert_eq!(code, Some(0), "{dedup} plan: {plan} {err}");
        assert_eq!(
            plan["totals"]["rows"], 12,
            "{dedup}: the table's total: {plan}"
        );
        assert!(
            plan["days"].as_array().is_some_and(
                |days| !days.is_empty() && days.iter().all(|day| day["rows"].is_null())
            ),
            "{dedup}: the daily counts are unavailable: {plan}"
        );
        assert!(
            plan["warnings"].as_array().is_some_and(|warnings| warnings
                .iter()
                .any(|warning| warning["code"] == "table_daily_counts_unavailable")),
            "{dedup}: a specific warning: {plan}"
        );
    }
    // Replacing rows by the cursor still needs a date or a timestamp.
    let (code, refused, err) = ws.exec(&Workspace::repair_args(
        "plan",
        "2026-02-01",
        "2026-02-06",
        "replace",
    ));
    assert_eq!(code, Some(2), "{refused} {err}");
    assert!(err.contains("RNL-REPAIR-CURSOR-COLUMN-TYPE"), "{err}");
    assert_eq!(api.requests(), requests, "a plan sends no request");
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_runs_the_quality_checks_before_the_window_transaction() {
    run_quality_scenario(&mut DuckDb::new());
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn postgres_repair_runs_the_quality_checks_before_the_window_transaction() {
    run_quality_scenario(&mut postgres_server::Postgres::new());
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn mysql_repair_runs_the_quality_checks_before_the_window_transaction() {
    run_quality_scenario(&mut mysql_server::Mysql::new());
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn mssql_repair_runs_the_quality_checks_before_the_window_transaction() {
    run_quality_scenario(&mut mssql_server::Mssql::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_key_only_plan_counts_a_table_whose_cursor_is_not_countable() {
    run_key_only_plan_scenario(&mut DuckDb::new());
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn postgres_key_only_plan_counts_a_table_whose_cursor_is_not_countable() {
    run_key_only_plan_scenario(&mut postgres_server::Postgres::new());
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn mysql_key_only_plan_counts_a_table_whose_cursor_is_not_countable() {
    run_key_only_plan_scenario(&mut mysql_server::Mysql::new());
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn mssql_key_only_plan_counts_a_table_whose_cursor_is_not_countable() {
    run_key_only_plan_scenario(&mut mssql_server::Mssql::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_of_an_append_deduped_stream_merges_each_window_by_the_streams_own_rule() {
    let mut db = DuckDb::new();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(&db, &api);
    edit_pipeline(
        &ws,
        "  write_mode: append\n",
        "  write_mode: append_deduped\n",
    );
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "live run: {live} {err}");
    let seeded = db.rows();
    assert_eq!(seeded, initial_rows(), "the live run's rows");
    let cursor_before = pointer_of(&mut db)["cursor_states"].clone();

    // The plan takes no row filter for this write mode, and says where its default comes from.
    let (code, plan, err) = ws.exec(&[
        "repair",
        "plan",
        "--pipeline",
        "pipelines/table-repair/pipeline.yaml",
        "--stream",
        "events",
        "--from",
        "2026-02-01",
        "--to",
        "2026-02-06",
        "--count",
        "metadata",
        "--json",
    ]);
    assert_eq!(code, Some(0), "plan: {plan} {err}");
    assert_eq!(plan["dedup"]["value"], "merge", "{plan}");
    assert_eq!(
        plan["dedup"]["basis"], "write_mode_append_deduped",
        "{plan}"
    );

    // A row filter does not apply to this write mode: it is refused and nothing changes.
    for dedup in ["skip_existing", "when_changed"] {
        let refused = ws.exec(&Workspace::repair_args(
            "run",
            "2026-02-03",
            "2026-02-04",
            dedup,
        ));
        assert_eq!(refused.0, Some(2), "{dedup}: {}", printed(&refused));
        assert!(
            printed(&refused).contains("RNL-REPAIR-DEDUP-NOT-APPLICABLE"),
            "{dedup}: {}",
            printed(&refused)
        );
        assert_eq!(db.rows(), seeded, "{dedup}: a refusal changes no row");
    }

    // Day 3 as the source has it now: key 31 changed, key 32 gone, key 33 new. The repair replaces
    // the changed key (the same cursor, extracted later), adds the new one, and leaves the key the
    // window does not hold; the other days stay as they were.
    api.set_day(3, &[(31, "v2"), (33, "v1")]);
    let repaired = ws.exec(&Workspace::merge_args("run", "2026-02-03", "2026-02-04"));
    assert_eq!(repaired.0, Some(0), "{}", printed(&repaired));
    assert_eq!(
        repaired.1["repair_status"],
        "complete",
        "{}",
        printed(&repaired)
    );
    let rows = db.rows();
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(31, "v2"), (32, "v1"), (33, "v1")]),
        "day 3"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(by_day(&rows, n), by_day(&seeded, n), "day {n}");
    }
    assert_eq!(
        pointer_of(&mut db)["cursor_states"],
        cursor_before,
        "a repair never moves the live cursor"
    );

    // The same repair again changes nothing.
    let again = ws.exec(&Workspace::merge_args("run", "2026-02-03", "2026-02-04"));
    assert_eq!(again.0, Some(0), "{}", printed(&again));
    assert_eq!(db.rows(), rows, "a repeated repair converges");
}

// ---- The proof matrix: one test for each destination and cell ------------------------------------

/// Edits the pipeline's write mode.
fn set_write_mode(ws: &Workspace, mode: &str) {
    let path = ws.dir.join("pipelines/table-repair/pipeline.yaml");
    let text = fs::read_to_string(&path).expect("read pipeline");
    assert!(text.contains("  write_mode: append\n"));
    fs::write(
        path,
        text.replacen(
            "  write_mode: append\n",
            &format!("  write_mode: {mode}\n"),
            1,
        ),
    )
    .expect("write pipeline");
}

/// A repair run again until the lease a killed process left behind has run out: a run is refused
/// as `pipeline_active` (exit 75) until then, which is the fence working as designed.
fn run_after_a_kill(ws: &Workspace, label: &str, args: &[&str]) -> Value {
    let started = Instant::now();
    loop {
        let (code, out, err) = ws.exec(args);
        if code == Some(0) {
            return out;
        }
        assert!(
            code == Some(75)
                && (out["error_code"] == "pipeline_active" || err.contains("pipeline_active")),
            "{label}: the run after the kill failed for another reason: {code:?} {out} {err}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(240),
            "{label}: the killed repair's lease did not run out: {out} {err}"
        );
        thread::sleep(Duration::from_secs(5));
    }
}

/// Cell 1. A day with a repeated row and a row the source no longer returns ends with exactly
/// the rows the source returns for the day; the other days are untouched.
fn proof_replace(db: &mut dyn Db) {
    let label = db.label();
    // The source serves key 31 twice on day 3: the live run writes both copies.
    let mut served = initial_rows();
    served.extend(day_rows(3, &[(31, "v1")]));
    let api = MockApi::start(served);
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = db.rows();
    assert_eq!(
        by_day(&seeded, 3),
        pairs(&[(31, "v1"), (31, "v1"), (32, "v1")]),
        "{label}: the table holds the repeated row"
    );
    let cursor_before = pointer_of(db)["cursor_states"].clone();

    // The source now returns key 31 changed and once, no longer returns key 32, and has key 33.
    api.set_day(3, &[(31, "v2"), (33, "v1")]);
    let (code, repair, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-03",
        "2026-02-04",
        "replace",
    ));
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(repair["repair_status"], "complete", "{label}: {repair}");
    let rows = db.rows();
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(31, "v2"), (33, "v1")]),
        "{label}: the day holds the source's rows, once each"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        pointer_of(db)["cursor_states"],
        cursor_before,
        "{label}: a repair never moves the live cursor"
    );

    // The same repair again changes nothing.
    let (code, again, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-03",
        "2026-02-04",
        "replace",
    ));
    assert_eq!(code, Some(0), "{label}: repeated repair: {again} {err}");
    assert_eq!(db.rows(), rows, "{label}: a repeated repair converges");
}

/// Cell 2. `skip_existing` writes the row the table lacks and skips the others; `when_changed`
/// writes the row whose content changed and skips the rest.
fn proof_deduplicate(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let cursor_before = pointer_of(db)["cursor_states"].clone();

    // Day 2 as the source has it now: key 22 changed, key 23 new.
    api.set_day(2, &[(21, "v1"), (22, "v9"), (23, "v1")]);
    let (code, skipped, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-02",
        "2026-02-03",
        "skip_existing",
    ));
    assert_eq!(code, Some(0), "{label}: skip_existing: {skipped} {err}");
    assert_eq!(skipped["rows"]["written"], 1, "{label}: {skipped}");
    assert_eq!(skipped["rows"]["skipped_existing"], 2, "{label}: {skipped}");
    assert_eq!(
        by_day(&db.rows(), 2),
        pairs(&[(21, "v1"), (22, "v1"), (23, "v1")]),
        "{label}: skip_existing kept 22 and added 23"
    );

    let (code, changed, err) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-02",
        "2026-02-03",
        "when_changed",
    ));
    assert_eq!(code, Some(0), "{label}: when_changed: {changed} {err}");
    assert_eq!(changed["rows"]["written"], 1, "{label}: {changed}");
    assert_eq!(
        changed["rows"]["skipped_unchanged"], 2,
        "{label}: {changed}"
    );
    assert_eq!(
        by_day(&db.rows(), 2),
        pairs(&[(21, "v1"), (22, "v9"), (23, "v1")]),
        "{label}: when_changed replaced 22"
    );
    assert_eq!(
        pointer_of(db)["cursor_states"],
        cursor_before,
        "{label}: a repair never moves the live cursor"
    );
}

/// Cell 3. An `append_deduped` stream keeps one row per key: the newest cursor wins, and a tie
/// goes to the later extraction. The repair takes no `--dedup`.
fn proof_append_deduped(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    set_write_mode(&ws, "append_deduped");
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = db.rows();
    assert_eq!(seeded, initial_rows(), "{label}: the live run's rows");
    let cursor_before = pointer_of(db)["cursor_states"].clone();

    // The plan takes no row filter and says where its default comes from.
    let (code, plan, err) = ws.exec(&Workspace::merge_args("plan", "2026-02-03", "2026-02-05"));
    assert_eq!(code, Some(0), "{label}: plan: {plan} {err}");
    assert_eq!(
        plan["dedup"]["basis"], "write_mode_append_deduped",
        "{label}: {plan}"
    );

    // A row filter does not apply to this write mode: it is refused and nothing changes.
    let refused = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-03",
        "2026-02-05",
        "replace",
    ));
    assert_eq!(refused.0, Some(2), "{label}: {}", printed_result(&refused));
    assert!(
        printed_result(&refused).contains("RNL-REPAIR-DEDUP-NOT-APPLICABLE"),
        "{label}: {}",
        printed_result(&refused)
    );
    assert_eq!(db.rows(), seeded, "{label}: a refusal changes no row");

    // Key 31 returns on day 3 with a new value (the same cursor: the later extraction wins). Key 32
    // returns on day 4, a newer cursor than its stored day 3 (it wins). Key 41 returns on day 3,
    // an older cursor than its stored day 4 (the stored row wins).
    api.set_day(3, &[(31, "v2"), (41, "v1")]);
    api.set_day(4, &[(32, "v1"), (42, "v1")]);
    let (code, repaired, err) = ws.exec(&Workspace::merge_args("run", "2026-02-03", "2026-02-05"));
    assert_eq!(code, Some(0), "{label}: repair: {repaired} {err}");
    assert_eq!(repaired["repair_status"], "complete", "{label}: {repaired}");
    let rows = db.rows();
    let expected: Vec<Row> = seeded
        .iter()
        .map(|(id, date, val)| match id {
            31 => (*id, date.clone(), "v2".to_owned()),
            32 => (*id, day(4), val.clone()),
            _ => (*id, date.clone(), val.clone()),
        })
        .collect();
    assert_eq!(rows, expected, "{label}: one row per key, the newest wins");
    assert_eq!(
        pointer_of(db)["cursor_states"],
        cursor_before,
        "{label}: a repair never moves the live cursor"
    );
}

/// The text a refused command printed, whichever stream it used.
fn printed_result(result: &(Option<i32>, Value, String)) -> String {
    format!("{} {}", result.1, result.2)
}

/// Cell 4. A repair killed after its committed windows is run again: it goes on at the next window
/// and never reads a committed window again.
fn proof_resume(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = db.rows();
    let cursor_before = pointer_of(db)["cursor_states"].clone();
    for n in [2, 3, 4] {
        let base = i64::from(n) * 10;
        api.set_day(n, &[(base + 1, "v5"), (base + 2, "v5")]);
    }

    // Three windows, days 2 to 4: the third waits at the source and the process is killed.
    let args = Workspace::repair_args("run", "2026-02-02", "2026-02-05", "replace");
    let gate = Gate::new();
    *api.state.pause_on_start.lock().unwrap() = Some((day(4), Arc::clone(&gate)));
    let mut child = ws
        .command()
        .args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn repair");
    let reached = gate.wait_entered(|| child.try_wait().expect("poll repair").is_some());
    assert!(reached, "{label}: the repair reached the third window");
    child.kill().expect("kill the repair");
    let _ = child.wait();
    gate.release();
    let killed = db.rows();
    assert_eq!(
        by_day(&killed, 2),
        pairs(&[(21, "v5"), (22, "v5")]),
        "{label}: the first window is committed"
    );
    assert_eq!(
        by_day(&killed, 3),
        pairs(&[(31, "v5"), (32, "v5")]),
        "{label}: the second window is committed"
    );
    assert_eq!(
        by_day(&killed, 4),
        by_day(&seeded, 4),
        "{label}: the killed window changed nothing"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");

    // The next run continues at the third window: one window this run, three in all.
    let resumed = run_after_a_kill(&ws, label, &args);
    assert_eq!(resumed["repair_id"], "r1", "{label}: {resumed}");
    assert_eq!(resumed["repair_status"], "complete", "{label}: {resumed}");
    assert_eq!(
        resumed["windows"]["committed_this_run"], 1,
        "{label}: {resumed}"
    );
    assert_eq!(
        resumed["windows"]["committed_total"], 3,
        "{label}: {resumed}"
    );
    assert_eq!(
        api.requests_starting(&day(2)),
        1,
        "{label}: day 2 read once"
    );
    assert_eq!(
        api.requests_starting(&day(3)),
        1,
        "{label}: day 3 read once"
    );
    assert_eq!(
        api.requests_starting(&day(4)),
        2,
        "{label}: the killed window was read again, the committed ones were not"
    );
    assert_eq!(
        by_day(&db.rows(), 4),
        pairs(&[(41, "v5"), (42, "v5")]),
        "{label}: the third window was repaired"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");
}

/// Cell 5. A source that fails at a window leaves the table as it was: the period is not emptied
/// and the committed window stays; and while a window waits at the source nothing of its day has
/// been removed yet.
fn proof_source_failure(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = db.rows();
    let cursor_before = pointer_of(db)["cursor_states"].clone();

    // Day 4 changes, and the request of day 5 fails: day 4 is repaired, day 5 is not emptied.
    api.set_day(4, &[(41, "v3"), (42, "v3")]);
    api.set_day(5, &[(51, "v3"), (52, "v3")]);
    *api.state.fail_from.lock().unwrap() = Some(day(5));
    let args = Workspace::repair_args("run", "2026-02-04", "2026-02-06", "replace");
    let (code, failed, _) = ws.exec(&args);
    assert_ne!(code, Some(0), "{label}: the second window fails: {failed}");
    let partial = db.rows();
    assert_eq!(partial.len(), seeded.len(), "{label}: no row was lost");
    assert!(
        !by_day(&partial, 5).is_empty(),
        "{label}: day 5 is not empty"
    );
    assert_eq!(
        by_day(&partial, 5),
        by_day(&seeded, 5),
        "{label}: the failed window changed nothing"
    );
    assert_eq!(
        by_day(&partial, 4),
        pairs(&[(41, "v3"), (42, "v3")]),
        "{label}: the first window stayed"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");

    // The source is back: the run goes on at day 5 and does not read day 4 again.
    *api.state.fail_from.lock().unwrap() = None;
    let (code, resumed, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: resumed repair: {resumed} {err}");
    assert_eq!(resumed["repair_status"], "complete", "{label}: {resumed}");
    assert_eq!(
        resumed["windows"]["committed_this_run"], 1,
        "{label}: {resumed}"
    );
    assert_eq!(
        api.requests_starting(&day(4)),
        1,
        "{label}: day 4 read once"
    );
    assert_eq!(
        by_day(&db.rows(), 5),
        pairs(&[(51, "v3"), (52, "v3")]),
        "{label}: day 5 was repaired"
    );

    // While the second window waits at the source, the first is committed and the second's rows
    // are all still in the table: the rows are staged and written before the old ones go. A file
    // database cannot be read while the repair holds it.
    if db.shared_between_processes() {
        api.set_day(1, &[(11, "v8"), (12, "v8")]);
        api.set_day(2, &[(21, "v8"), (22, "v8")]);
        let gate = Gate::new();
        *api.state.pause_on_start.lock().unwrap() = Some((day(2), Arc::clone(&gate)));
        let before = db.rows();
        let mut child = ws
            .command()
            .args(Workspace::repair_args(
                "run",
                "2026-02-01",
                "2026-02-03",
                "replace",
            ))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn repair");
        let reached = gate.wait_entered(|| child.try_wait().expect("poll repair").is_some());
        assert!(reached, "{label}: the repair reached the second window");
        let held = db.rows();
        assert_eq!(held.len(), before.len(), "{label}: no row is missing");
        assert_eq!(
            by_day(&held, 1),
            pairs(&[(11, "v8"), (12, "v8")]),
            "{label}: the first window is committed"
        );
        assert_eq!(
            by_day(&held, 2),
            by_day(&before, 2),
            "{label}: the second window's rows are still there"
        );
        gate.release();
        let out = finish(child, "the held repair", CHILD_TIMEOUT);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{label}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            by_day(&db.rows(), 2),
            pairs(&[(21, "v8"), (22, "v8")]),
            "{label}: the second window replaced its day"
        );
    }
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");
}

/// Cell 6. `plan` counts without a request, `list` shows the open repair, `abandon` ends it and
/// removes no committed row, and the live cursor never moves.
fn proof_plan_list_abandon(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = db.rows();
    let cursor_before = pointer_of(db)["cursor_states"].clone();

    let requests = api.requests();
    let mut plan_args = Workspace::repair_args("plan", "2026-02-01", "2026-02-06", "replace");
    plan_args.insert(plan_args.len() - 1, "--count");
    plan_args.insert(plan_args.len() - 1, "metadata");
    let (code, plan, err) = ws.exec(&plan_args);
    assert_eq!(code, Some(0), "{label}: plan: {plan} {err}");
    assert_eq!(plan["count"]["basis"], "metadata", "{label}: {plan}");
    assert_eq!(plan["dedup"]["value"], "replace", "{label}: {plan}");
    assert_eq!(plan["windows"], 5, "{label}: {plan}");
    assert_eq!(api.requests(), requests, "{label}: a plan sends no request");
    assert_eq!(db.rows(), seeded, "{label}: a plan changes no row");

    // A repair that stops after its first window stays open.
    api.set_day(4, &[(41, "v3"), (42, "v3")]);
    api.set_day(5, &[(51, "v3"), (52, "v3")]);
    *api.state.fail_from.lock().unwrap() = Some(day(5));
    let (code, failed, _) = ws.exec(&Workspace::repair_args(
        "run",
        "2026-02-04",
        "2026-02-06",
        "replace",
    ));
    assert_ne!(code, Some(0), "{label}: the second window fails: {failed}");
    let open = listed(&ws);
    let entries = open["repairs"].as_array().expect("repairs");
    assert_eq!(entries.len(), 1, "{label}: one open repair: {open}");
    assert_eq!(entries[0]["status"], "open", "{label}: {open}");
    let id = entries[0]["id"].as_str().expect("repair id").to_owned();

    let (code, abandoned, err) = ws.exec(&[
        "repair",
        "abandon",
        "--pipeline",
        "pipelines/table-repair/pipeline.yaml",
        &id,
        "--json",
    ]);
    assert_eq!(code, Some(0), "{label}: abandon: {abandoned} {err}");
    assert_eq!(abandoned["previous_status"], "open", "{label}: {abandoned}");
    let after = listed(&ws);
    assert!(
        after["active_repair_id"].is_null()
            && after["repairs"]
                .as_array()
                .is_none_or(|items| items.iter().all(|item| item["status"] != "open")),
        "{label}: nothing stays open: {after}"
    );
    let rows = db.rows();
    assert_eq!(
        by_day(&rows, 4),
        pairs(&[(41, "v3"), (42, "v3")]),
        "{label}: abandon removed no committed row"
    );
    assert_eq!(
        by_day(&rows, 5),
        by_day(&seeded, 5),
        "{label}: the window that never ran is untouched"
    );
    assert_eq!(pointer_of(db)["cursor_states"], cursor_before, "{label}");
}

/// Cell 7. A repair exports its spans and counters: the window span and the counters of windows
/// and rows.
#[cfg(feature = "otel-otlp")]
fn proof_telemetry(db: &mut dyn Db) {
    let label = db.label();
    let api = MockApi::start(initial_rows());
    let ws = Workspace::new(db, &api);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    api.set_day(3, &[(31, "v2"), (33, "v1")]);
    let receiver = otlp::Receiver::start();
    let mut command = ws.command();
    command
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint())
        .args(Workspace::repair_args(
            "run",
            "2026-02-03",
            "2026-02-04",
            "replace",
        ));
    let output = otlp::run(&mut command, b"");
    assert!(
        output.status.success(),
        "{label}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spans = receiver.span_names("runnel");
    assert!(
        spans.iter().any(|seen| seen == "runnel.repair.window"),
        "{label}: runnel.repair.window in {spans:?}"
    );
    let metrics = receiver.metric_names("runnel");
    for name in ["runnel.repair.windows", "runnel.repair.rows"] {
        assert!(
            metrics.iter().any(|seen| seen == name),
            "{label}: {name} in {metrics:?}"
        );
        assert!(
            receiver.metric_total("runnel", name, None) >= 1,
            "{label}: {name} counted nothing"
        );
    }
    // The replace counters and events (`rows_removed`, `objects_deleted`, `replace.*`) belong to the
    // object stores, which delete objects after a commit; a table replaces inside one transaction.
    for name in [
        "runnel.repair.rows_removed",
        "runnel.repair.objects_deleted",
        "runnel.repair.replace.kept",
        "runnel.repair.replace.failures",
    ] {
        assert!(
            !metrics.iter().any(|seen| seen == name),
            "{label}: {name} is an object-store counter: {metrics:?}"
        );
    }
}

/// The seven cells of one destination as tests.
/// Cell 8. A stream with two partitions is replaced as one period: when the source fails for one
/// partition the window commits nothing and the rows of both stay as they were; when it answers,
/// the rows of both partitions replace the day's together, in one transaction, and no partition's
/// cursor moves.
fn proof_partitioned_replace(db: &mut dyn Db) {
    let label = db.label();
    // Key 31 (partition `b`) is served twice on day 3: the live run writes both copies.
    let mut served = initial_rows();
    served.extend(day_rows(3, &[(31, "v1")]));
    let api = MockApi::start(served);
    api.state.partitioned.store(true, Ordering::Relaxed);
    let ws = Workspace::new(db, &api);
    ws.use_partitions();
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = db.rows();
    assert_eq!(
        by_day(&seeded, 3),
        pairs(&[(31, "v1"), (31, "v1"), (32, "v1")]),
        "{label}: the table holds the repeated row"
    );
    let cursor_before = pointer_of(db)["cursor_states"].clone();

    // The source now returns key 31 changed and once, no longer returns key 32 (partition `a`) and
    // has key 34 (partition `a`). Partition `b` is down: nothing changes in either partition.
    api.set_day(3, &[(31, "v2"), (34, "v1")]);
    *api.state.fail_region.lock().unwrap() = Some("b".to_owned());
    let args = Workspace::repair_args("run", "2026-02-03", "2026-02-04", "replace");
    let (code, failed, err) = ws.exec(&args);
    assert_ne!(code, Some(0), "{label}: a partition failed: {failed} {err}");
    assert_eq!(
        db.rows(),
        seeded,
        "{label}: a window with one partition down changes no row of either"
    );
    assert_eq!(
        pointer_of(db)["cursor_states"],
        cursor_before,
        "{label}: the live cursors are unchanged"
    );

    // Partition `b` is back: the day holds the rows of both partitions, once each.
    *api.state.fail_region.lock().unwrap() = None;
    let (code, repair, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(repair["repair_status"], "complete", "{label}: {repair}");
    let rows = db.rows();
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(31, "v2"), (34, "v1")]),
        "{label}: the day holds the rows of both partitions, once each"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        pointer_of(db)["cursor_states"],
        cursor_before,
        "{label}: a repair never moves a live cursor"
    );
}

macro_rules! table_proof_cells {
    ($(#[$meta:meta])* server: $new:expr) => {
        $(#[$meta])*
        #[test]
        fn cell_1_replace_leaves_exactly_the_sources_rows_of_the_day() {
            proof_replace(&mut $new);
        }

        $(#[$meta])*
        #[test]
        fn cell_2_skip_existing_and_when_changed_count_written_and_skipped_rows() {
            proof_deduplicate(&mut $new);
        }

        $(#[$meta])*
        #[test]
        fn cell_3_append_deduped_keeps_one_row_per_key_and_takes_no_dedup() {
            proof_append_deduped(&mut $new);
        }

        $(#[$meta])*
        #[test]
        fn cell_4_a_run_after_a_kill_goes_on_at_the_next_window() {
            proof_resume(&mut $new);
        }

        $(#[$meta])*
        #[test]
        fn cell_5_a_source_failure_leaves_the_destination_as_it_was() {
            proof_source_failure(&mut $new);
        }

        $(#[$meta])*
        #[test]
        fn cell_6_plan_list_abandon_and_the_live_cursor() {
            proof_plan_list_abandon(&mut $new);
        }

        $(#[$meta])*
        #[test]
        fn cell_8_a_partitioned_stream_is_replaced_as_one_period() {
            proof_partitioned_replace(&mut $new);
        }

        $(#[$meta])*
        #[cfg(feature = "otel-otlp")]
        #[test]
        fn cell_7_the_repair_exports_its_spans_and_counters() {
            proof_telemetry(&mut $new);
        }
    };
}

#[cfg(feature = "duckdb")]
mod duckdb_repair_proof {
    use super::*;

    table_proof_cells!(server: DuckDb::new());
}

#[cfg(feature = "postgres-destination")]
mod postgres_repair_proof {
    use super::*;

    table_proof_cells!(
        #[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
        server: postgres_server::Postgres::new()
    );
}

#[cfg(feature = "mysql")]
mod mysql_repair_proof {
    use super::*;

    table_proof_cells!(
        #[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
        server: mysql_server::Mysql::new()
    );
}

#[cfg(feature = "mssql")]
mod mssql_repair_proof {
    use super::*;

    table_proof_cells!(
        #[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
        server: mssql_server::Mssql::new()
    );
}
