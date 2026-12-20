//! Run-level proofs for the MySQL destination against a disposable loopback server.
//!
//! Every test is ignored by default and needs `RUNNEL_TEST_MYSQL_DISPOSABLE=1`,
//! `RUNNEL_TEST_MYSQL_PORT` and `RUNNEL_TEST_MYSQL_PASSWORD` (the account is `root` of a throwaway
//! server). A fake HTTP transport stands in for the source, so nothing reaches beyond the loopback
//! server. Each test owns one MySQL database and drops it at its end.
//!
//! A small TCP relay sits between the destination and the server for the tests that kill a
//! connection: it forwards bytes untouched until it sees the `COMMIT` of the publication
//! transaction, then cuts the connection before the server hears it, or right after the server has
//! it and before the client can read the answer. One variant holds the `COMMIT` back until the run
//! has begun to end itself as failed, so the commit lands in the middle of the recovery without any
//! wait on the server's speed.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use mysql_async::{Conn, Opts, OptsBuilder, prelude::Queryable};
use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus, run_outcome_state};
use runnel_core::destinations::{DestinationRuntime, RunInvocation};
use runnel_core::execution::{
    CancellationPort, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort,
    SecretValue, SystemClock,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::Duration;

const PASSWORD_REFERENCE: &str = "env:RUNNEL_TEST_MYSQL_PASSWORD";

type RunResult = Result<(RunManifest, bool), RunFailure>;

fn password() -> String {
    std::env::var("RUNNEL_TEST_MYSQL_PASSWORD").expect("RUNNEL_TEST_MYSQL_PASSWORD")
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn server_port() -> u16 {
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

fn admin_options() -> Opts {
    OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(server_port())
        .user(Some("root"))
        .pass(Some(password()))
        .prefer_socket(false)
        .ssl_opts(None::<mysql_async::SslOpts>)
        .into()
}

/// A blocking administrator on a connection of its own.
struct Admin {
    runtime: tokio::runtime::Runtime,
    conn: Conn,
}

fn admin() -> Admin {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let conn = runtime.block_on(Conn::new(admin_options())).unwrap();
    Admin { runtime, conn }
}

impl Admin {
    fn run(&mut self, sql: &str) {
        self.runtime
            .block_on(self.conn.query_drop(sql))
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// Every cell as text (`NULL` is `None`); the caller casts what it wants compared.
    fn rows(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
        let rows: Vec<mysql_async::Row> = self
            .runtime
            .block_on(self.conn.query(sql))
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        rows.into_iter()
            .map(|row| {
                (0..row.len())
                    .map(|index| row.get::<Option<String>, _>(index).unwrap())
                    .collect()
            })
            .collect()
    }
}

// ---- the source side -------------------------------------------------------------------------

/// Answers the first request of a run with the current records and every later one with none, so
/// a source that reads several windows still delivers each record once.
struct FakeHttp {
    records: Arc<Mutex<Vec<Value>>>,
    requests: Arc<AtomicUsize>,
    /// Held during the first request, as a slow source would.
    delay: Duration,
}

impl HttpPort for FakeHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let first = self.requests.fetch_add(1, Ordering::SeqCst) == 0;
        if first {
            std::thread::sleep(self.delay);
        }
        let records = if first {
            self.records.lock().unwrap().clone()
        } else {
            Vec::new()
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({ "results": records })).unwrap(),
        })
    }
}

struct Password;

impl SecretPort for Password {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: format!("{resource}@1"),
            value: password(),
        })
    }
}

struct NotCancelled;

impl CancellationPort for NotCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(Self))
    }
}

fn limits() -> Limits {
    Limits {
        requests: 100,
        pages: 100,
        records: 100_000,
        response_bytes: 8 * 1024 * 1024,
        total_bytes: 64 * 1024 * 1024,
        partitions: 1_000,
        retries: 0,
        retry_delay: Duration::from_secs(1),
        elapsed: Duration::from_secs(60),
    }
}

/// A declarative source with one stream, `items`, keyed by `id`. With `incremental` the stream
/// reads daily windows from the cursor `updated_at`.
fn source_yaml(properties: &Value, required: &[&str], incremental: bool, stream: &str) -> String {
    let cursor = if incremental {
        r#"    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      granularity: P1D
      step: P1D
      start: "2024-01-01"
      end: "2024-01-04"
      start_param: start
      end_param: end
"#
    } else {
        ""
    };
    source_yaml_declaring(properties, required, cursor, stream)
}

/// As [`source_yaml`], for a stream whose `incremental` block is `cursor`: the lines of the block,
/// each ending in a newline, or an empty text for a stream that declares no cursor.
fn source_yaml_declaring(
    properties: &Value,
    required: &[&str],
    cursor: &str,
    stream: &str,
) -> String {
    format!(
        r#"api_version: runnel/v1
kind: manifest
id: fixture-source
version: 0.1.0
base_url: https://fake.example/api/
config_schema:
  type: object
  additionalProperties: false
  properties: {{}}
check:
  stream_names: [{stream_json}]
streams:
  - name: {stream_json}
    path: items
    primary_key: [id]
    records_path: [results]
{cursor}    schema:
      type: object
      properties: {properties}
      required: {required}
"#,
        stream_json = json!(stream),
        properties = properties,
        required = json!(required),
    )
}

// ---- one test's world ------------------------------------------------------------------------

/// One MySQL database, one directory of documents, dropped at the end.
struct World {
    database: String,
    dir: PathBuf,
    /// The port the destination is told to use: the server's, or a relay's.
    port: u16,
    /// Further lines of the destination document, each ending in a newline.
    extra: String,
    /// Further lines of the pipeline document before its streams, each ending in a newline.
    pipeline_extra: String,
    stream: String,
}

impl World {
    fn new(label: &str) -> Self {
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("runnel-mysqldest-{label}-{nonce}-{serial}"));
        std::fs::create_dir_all(&dir).unwrap();
        runnel_mysql::register().unwrap();
        runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
        let database: String = format!("t_{label}_{nonce}_{serial}")
            .chars()
            .take(60)
            .collect();
        admin().run(&format!("CREATE DATABASE `{database}`"));
        Self {
            database,
            dir,
            port: server_port(),
            extra: String::new(),
            pipeline_extra: String::new(),
            stream: "items".into(),
        }
    }

    fn table(&self, name: &str) -> String {
        format!("`{}`.`{}`", self.database, name.replace('`', "``"))
    }

    /// Load a pipeline for the stream under `dir`, which a concurrent test shares only by
    /// database.
    fn load_in(
        &self,
        dir: &Path,
        mode: &str,
        properties: &Value,
        required: &[&str],
        incremental: bool,
        pipeline_id: &str,
    ) -> runnel_core::ValidatedConfiguration {
        std::fs::create_dir_all(dir).unwrap();
        let source = dir.join("source.yaml");
        let pipeline = dir.join("pipeline.yaml");
        let destination = dir.join("destination.yaml");
        std::fs::write(
            &source,
            source_yaml(properties, required, incremental, &self.stream),
        )
        .unwrap();
        let sync_mode = if incremental {
            "incremental"
        } else {
            "full_refresh"
        };
        std::fs::write(
            &pipeline,
            format!(
                "id: {pipeline_id}\n{}streams:\n  - name: {}\n    sync_mode: {sync_mode}\nconfig: {{}}\n",
                self.pipeline_extra,
                json!(self.stream)
            ),
        )
        .unwrap();
        let schema = json!({"type": "object", "properties": properties, "required": required});
        std::fs::write(
            &destination,
            format!(
                "type: mysql\nhost: 127.0.0.1\nport: {}\ndatabase: {}\nuser: root\npassword_secret: {PASSWORD_REFERENCE}\nallow_plain_loopback: true\ntable_prefix: runnel\nwrite_mode: {mode}\n{}schema: {schema}\n",
                self.port, self.database, self.extra
            ),
        )
        .unwrap();
        fixture_pipeline::load(&source, &pipeline, &destination)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
    }

    fn load(
        &self,
        mode: &str,
        properties: &Value,
        required: &[&str],
        incremental: bool,
    ) -> runnel_core::ValidatedConfiguration {
        self.load_in(
            &self.dir.clone(),
            mode,
            properties,
            required,
            incremental,
            "items-pipeline",
        )
    }

    fn rows(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        admin().rows(sql)
    }

    fn table_exists(&self, name: &str) -> bool {
        let rows = self.rows(&format!(
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'",
            self.database,
            name.replace('\'', "''")
        ));
        rows[0][0].as_deref() == Some("1")
    }

    fn receipts(&self) -> Vec<String> {
        self.rows(&format!(
            "SELECT CAST(path AS CHAR) FROM {} WHERE path LIKE 'mysql-commits/%'",
            self.table("runnel_control_objects")
        ))
        .into_iter()
        .map(|row| row[0].clone().unwrap())
        .collect()
    }

    fn generation(&self) -> u64 {
        self.rows(&format!(
            "SELECT CAST(generation AS CHAR) FROM {} WHERE path = 'pipelines/items-pipeline/commit-pointer.json'",
            self.table("runnel_control_objects")
        ))
        .first()
        .and_then(|row| row[0].as_deref().and_then(|text| text.parse().ok()))
        .unwrap_or(0)
    }
}

impl Drop for World {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            let database = self.database.clone();
            runtime.block_on(async move {
                if let Ok(mut conn) = Conn::new(admin_options()).await {
                    let _ = conn
                        .query_drop(format!("DROP DATABASE IF EXISTS `{database}`"))
                        .await;
                }
            });
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn plain_properties() -> Value {
    json!({"id": {"type": "integer"}, "name": {"type": "string"}})
}

fn cursor_properties() -> Value {
    json!({
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "updated_at": {"type": "string", "format": "date"}
    })
}

fn record(id: i64, name: &str) -> Value {
    json!({"id": id, "name": name})
}

fn dated(id: i64, name: &str, updated_at: &str) -> Value {
    json!({"id": id, "name": name, "updated_at": updated_at})
}

type Records = Arc<Mutex<Vec<Value>>>;

fn records(values: Vec<Value>) -> Records {
    Arc::new(Mutex::new(values))
}

fn run_with(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    attempt: &str,
    source: &Records,
    requests: &Arc<AtomicUsize>,
    delay: Duration,
) -> RunResult {
    requests.store(0, Ordering::SeqCst);
    let mut http = FakeHttp {
        records: source.clone(),
        requests: requests.clone(),
        delay,
    };
    runnel_mysql::MysqlRuntime.run(
        RunInvocation {
            loaded,
            run_id,
            attempt_id: attempt,
            owner: "owner",
            limits: &limits(),
            deadline_seconds: 60,
            instance: None,
            control_bucket: "",
            control_database: None,
            http: &mut http,
            secrets: &mut Password,
            clock: &mut SystemClock::default(),
            cancellation: &NotCancelled,
        },
        None,
    )
}

fn run(loaded: &runnel_core::ValidatedConfiguration, run_id: &str, source: &Records) -> RunResult {
    run_with(
        loaded,
        run_id,
        &format!("attempt-{run_id}"),
        source,
        &Arc::new(AtomicUsize::new(0)),
        Duration::ZERO,
    )
}

/// How a run that did not succeed ended: the stable outcome code, and the failure the destination
/// noted for the command line to print (`step`, registered diagnostic code), when it noted one.
struct Refusal {
    code: String,
    noted: Option<(String, String)>,
}

/// Read a failed run, whether the core reports it as an error or as a failed manifest. Panics for
/// a run that succeeded. The noted failure is the thread's, so the run must have been made by the
/// calling thread.
fn refusal(result: RunResult) -> Refusal {
    let (state, code) = run_outcome_state(&result);
    assert_eq!(state, "failed", "the run was expected to fail");
    let code = code.expect("a failed run carries a code").to_owned();
    let noted = runnel_core::sources::failure::take_failure()
        .map(|failure| (failure.step.to_owned(), failure.code));
    Refusal { code, noted }
}

impl Refusal {
    fn diagnostic(&self) -> (&str, &str) {
        let (step, code) = self.noted.as_ref().expect("the refusal noted its cause");
        (step.as_str(), code.as_str())
    }
}

fn id_name(world: &World, order: &str) -> Vec<(String, String)> {
    world
        .rows(&format!(
            "SELECT CAST(id AS CHAR), name FROM {} ORDER BY {order}",
            world.table("runnel_items")
        ))
        .into_iter()
        .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
        .collect()
}

fn pairs(values: &[(i64, &str)]) -> Vec<(String, String)> {
    values
        .iter()
        .map(|(id, name)| (id.to_string(), (*name).to_owned()))
        .collect()
}

// ---- one writer ------------------------------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn thirty_concurrent_runs_produce_a_single_commit() {
    let world = Arc::new(World::new("thirty"));
    let source = records(vec![record(1, "one"), record(2, "two"), record(3, "three")]);
    let barrier = Arc::new(Barrier::new(30));
    let committed = Arc::new(AtomicUsize::new(0));
    let refused = Arc::new(AtomicUsize::new(0));
    let other = Arc::new(Mutex::new(Vec::<String>::new()));
    let handles: Vec<_> = (0..30)
        .map(|n| {
            let world = world.clone();
            let source = source.clone();
            let barrier = barrier.clone();
            let committed = committed.clone();
            let refused = refused.clone();
            let other = other.clone();
            std::thread::spawn(move || {
                let dir = world.dir.join(format!("t{n}"));
                let loaded = world.load_in(
                    &dir,
                    "append",
                    &plain_properties(),
                    &["id", "name"],
                    false,
                    "items-pipeline",
                );
                barrier.wait();
                // The source holds the lease long enough for every other run to meet it.
                let result = run_with(
                    &loaded,
                    &format!("run-{n}"),
                    &format!("attempt-{n}"),
                    &source,
                    &Arc::new(AtomicUsize::new(0)),
                    Duration::from_secs(3),
                );
                match result {
                    Ok((manifest, _)) => {
                        assert_eq!(manifest.status, TerminalStatus::Succeeded);
                        committed.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(failure) if failure.safe_code() == "pipeline_active" => {
                        refused.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(failure) => other.lock().unwrap().push(failure.safe_code().to_owned()),
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    assert!(
        other.lock().unwrap().is_empty(),
        "{:?}",
        other.lock().unwrap()
    );
    assert_eq!(committed.load(Ordering::SeqCst), 1);
    assert_eq!(refused.load(Ordering::SeqCst), 29);
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "one"), (2, "two"), (3, "three")])
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn two_racing_runs_have_exactly_one_committer_in_each_of_thirty_rounds() {
    for round in 0..30 {
        let world = Arc::new(World::new(&format!("race{round}")));
        let source = records(vec![record(1, "one"), record(2, "two"), record(3, "three")]);
        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = (0..2)
            .map(|n| {
                let world = world.clone();
                let source = source.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let dir = world.dir.join(format!("t{n}"));
                    let loaded = world.load_in(
                        &dir,
                        "append",
                        &plain_properties(),
                        &["id", "name"],
                        false,
                        "items-pipeline",
                    );
                    barrier.wait();
                    let result = run_with(
                        &loaded,
                        &format!("run-{n}"),
                        &format!("attempt-{n}"),
                        &source,
                        &Arc::new(AtomicUsize::new(0)),
                        Duration::from_millis(400),
                    );
                    match result {
                        Ok((manifest, false)) if manifest.status == TerminalStatus::Succeeded => {
                            "committed".to_owned()
                        }
                        other => run_outcome_state(&other).1.unwrap_or("none").to_owned(),
                    }
                })
            })
            .collect();
        let mut outcomes: Vec<String> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        outcomes.sort();
        assert_eq!(outcomes, ["committed", "pipeline_active"], "round {round}");
        assert_eq!(
            id_name(&world, "id"),
            pairs(&[(1, "one"), (2, "two"), (3, "three")]),
            "round {round}"
        );
    }
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn two_pipelines_of_one_database_do_not_block_each_other() {
    // The inherited design held a database-wide named lock for a whole run, so a second Runnel
    // pipeline to the same database was refused as "pipeline active" while the first ran.
    let world = Arc::new(World::new("twoconn"));
    let source = records(vec![record(1, "one")]);
    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = ["first", "second"]
        .into_iter()
        .map(|id| {
            let world = world.clone();
            let source = source.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let dir = world.dir.join(id);
                // Each pipeline owns a differently prefixed table through its own stream name.
                let loaded = world.load_in(
                    &dir,
                    "append",
                    &plain_properties(),
                    &["id", "name"],
                    false,
                    id,
                );
                barrier.wait();
                run_with(
                    &loaded,
                    "run-1",
                    "attempt-1",
                    &source,
                    &Arc::new(AtomicUsize::new(0)),
                    Duration::from_millis(500),
                )
            })
        })
        .collect();
    let results: Vec<RunResult> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    // One of them meets the other's table (same stream, other owner): refused as not owned.
    // The point is that neither is refused as an active pipeline.
    for result in &results {
        if let Err(failure) = result {
            assert_ne!(failure.safe_code(), "pipeline_active");
        }
    }
    assert!(results.iter().any(Result::is_ok));
}

// ---- atomicity with killed connections -------------------------------------------------------

/// What the relay does at the publication's `COMMIT`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cut {
    /// Close both sides before the server hears the `COMMIT`.
    BeforeCommit,
    /// Hand the `COMMIT` to the server, then close the client side before any answer is read.
    AfterCommitSent,
    /// Close the client side at the `COMMIT` and keep the `COMMIT` from the server until the gate
    /// opens, which happens when another connection prepares the update of the pointer. The server
    /// then finishes the commit while that connection waits for the pointer's row.
    AfterCommitHeld,
}

/// A latch the held `COMMIT` waits on. It opens once; a wait that nobody opens ends after a minute,
/// so a broken run fails the test instead of hanging it.
#[derive(Clone, Default)]
struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    fn open(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }

    fn wait(&self) {
        let open = self.0.0.lock().unwrap();
        let _ = self
            .0
            .1
            .wait_timeout_while(open, Duration::from_secs(60), |open| !*open)
            .unwrap();
    }
}

struct Relay {
    port: u16,
    fired: Arc<AtomicBool>,
    /// While false and after the cut, the relay accepts a connection and drops it at once, so the
    /// run cannot ask the server what became of its `COMMIT`.
    reachable: Arc<AtomicBool>,
}

impl Relay {
    fn start(cut: Cut) -> Self {
        Self::start_with(cut, true)
    }

    fn start_unreachable_after_cut(cut: Cut) -> Self {
        Self::start_with(cut, false)
    }

    fn start_with(cut: Cut, reachable_after_cut: bool) -> Self {
        let gate = Gate::default();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let armed = Arc::new(AtomicBool::new(true));
        let fired = Arc::new(AtomicBool::new(false));
        let reachable = Arc::new(AtomicBool::new(reachable_after_cut));
        let (armed_flag, fired_flag, reachable_flag) =
            (armed.clone(), fired.clone(), reachable.clone());
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { return };
                if fired_flag.load(Ordering::SeqCst) && !reachable_flag.load(Ordering::SeqCst) {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                }
                let server = TcpStream::connect(("127.0.0.1", server_port())).unwrap();
                relay_connection(
                    client,
                    server,
                    cut,
                    armed_flag.clone(),
                    fired_flag.clone(),
                    gate.clone(),
                );
            }
        });
        Self {
            port,
            fired,
            reachable,
        }
    }
}

/// The start of the statement that moves the pointer, as it travels in a prepare packet.
const UPDATE_POINTER: &[u8] = b"UPDATE runnel_control_objects SET bytes";

/// One MySQL packet: the four byte header and its payload.
fn packet(stream: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header)?;
    let len =
        usize::from(header[0]) + (usize::from(header[1]) << 8) + (usize::from(header[2]) << 16);
    let mut packet = vec![0_u8; len + 4];
    packet[..4].copy_from_slice(&header);
    stream.read_exact(&mut packet[4..])?;
    Ok(packet)
}

fn relay_connection(
    client: TcpStream,
    server: TcpStream,
    cut: Cut,
    armed: Arc<AtomicBool>,
    fired: Arc<AtomicBool>,
    gate: Gate,
) {
    // Server to client: forwarded until the relay decides the client must not hear any more.
    let silenced = Arc::new(AtomicBool::new(false));
    {
        let (mut from, mut to) = (server.try_clone().unwrap(), client.try_clone().unwrap());
        let silenced = silenced.clone();
        std::thread::spawn(move || {
            let mut buffer = [0_u8; 16 * 1024];
            while let Ok(read) = from.read(&mut buffer) {
                if read == 0 || silenced.load(Ordering::SeqCst) {
                    break;
                }
                if to.write_all(&buffer[..read]).is_err() {
                    break;
                }
            }
            let _ = to.shutdown(Shutdown::Both);
        });
    }
    // Client to server, one command packet at a time. After the handshake the client's packets are
    // commands; the publication transaction is the only one that sends `COMMIT`.
    let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    std::thread::spawn(move || {
        let mut handshake_done = false;
        while let Ok(bytes) = packet(&mut from) {
            // Sequence number 0 starts a command; the handshake response has number 1.
            handshake_done |= bytes[3] == 0;
            // After the cut, the first update of the pointer by another connection is the run
            // ending itself as failed: the held `COMMIT` goes to the server then.
            if fired.load(Ordering::SeqCst)
                && bytes
                    .windows(UPDATE_POINTER.len())
                    .any(|window| window == UPDATE_POINTER)
            {
                gate.open();
            }
            if handshake_done
                && bytes.get(4..) == Some(b"\x03COMMIT")
                && armed.swap(false, Ordering::SeqCst)
            {
                fired.store(true, Ordering::SeqCst);
                match cut {
                    Cut::BeforeCommit => {
                        let _ = client.shutdown(Shutdown::Both);
                        let _ = server.shutdown(Shutdown::Both);
                    }
                    Cut::AfterCommitSent => {
                        // Silenced first: the answer must not race the cut.
                        silenced.store(true, Ordering::SeqCst);
                        let _ = to.write_all(&bytes);
                        let _ = to.flush();
                        let _ = client.shutdown(Shutdown::Both);
                        // The server finishes the transaction it was handed; give it the time.
                        std::thread::sleep(Duration::from_secs(2));
                        let _ = server.shutdown(Shutdown::Both);
                    }
                    Cut::AfterCommitHeld => {
                        silenced.store(true, Ordering::SeqCst);
                        let _ = client.shutdown(Shutdown::Both);
                        gate.wait();
                        // The server's side stays open: the thread that reads its answer closes it.
                        let _ = to.write_all(&bytes);
                        let _ = to.flush();
                    }
                }
                return;
            }
            if to.write_all(&bytes).is_err() {
                break;
            }
        }
        let _ = to.shutdown(Shutdown::Both);
    });
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_connection_killed_before_commit_leaves_no_rows_and_no_cursor() {
    let mut world = World::new("cutbefore");
    let relay = Relay::start(Cut::BeforeCommit);
    world.port = relay.port;
    let source = records(vec![record(1, "one"), record(2, "two")]);
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);

    let refused = refusal(run(&loaded, "run-1", &source));
    assert!(
        relay.fired.load(Ordering::SeqCst),
        "the relay never saw the COMMIT"
    );
    assert_ne!(refused.code, "commit_outcome_unknown");
    assert_eq!(
        refused.diagnostic(),
        (
            "database_commit_failed",
            "RNL-MYSQL-DESTINATION-DATABASE-FAILED"
        )
    );
    // The rows were inserted in the transaction that never committed. The table was created before
    // it (MySQL commits DDL at once), so it exists and is empty.
    assert!(world.table_exists("runnel_items"));
    assert!(id_name(&world, "id").is_empty());
    assert!(world.receipts().is_empty(), "no receipt of a commit");

    // The relay is spent: the next run goes through, and the rows arrive once.
    let (manifest, reused) = run(&loaded, "run-2", &source).unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key() {
    let mut world = World::new("cutafter");
    // The commit is still unfinished when the run looks for it, whatever the server's speed.
    let relay = Relay::start(Cut::AfterCommitHeld);
    world.port = relay.port;
    let source = records(vec![record(1, "one"), record(2, "two")]);
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let requests = Arc::new(AtomicUsize::new(0));

    // The server committed and the client never heard: the run still reports what happened.
    let (manifest, reused) = run_with(
        &loaded,
        "run-1",
        "attempt-1",
        &source,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    assert!(
        relay.fired.load(Ordering::SeqCst),
        "the relay never saw the COMMIT"
    );
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));

    // The same run key again finds its record and publishes nothing a second time.
    let (again, reused) = run_with(
        &loaded,
        "run-1",
        "attempt-2",
        &source,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    assert!(reused);
    assert_eq!(again.run_id, manifest.run_id);
    assert_eq!(
        requests.load(Ordering::SeqCst),
        0,
        "a finished run key reads no source"
    );
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows() {
    let mut world = World::new("unknown");
    let relay = Relay::start_unreachable_after_cut(Cut::AfterCommitSent);
    world.port = relay.port;
    let source = records(vec![record(1, "one"), record(2, "two")]);
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let requests = Arc::new(AtomicUsize::new(0));

    // The COMMIT reached the server, the answer was lost, and the server cannot be asked again:
    // the run says it does not know.
    let first = run_with(
        &loaded,
        "run-1",
        "attempt-1",
        &source,
        &requests,
        Duration::ZERO,
    );
    assert!(
        relay.fired.load(Ordering::SeqCst),
        "the relay never saw the COMMIT"
    );
    assert_eq!(
        run_outcome_state(&first),
        ("unknown", Some("commit_outcome_unknown"))
    );

    // The server finishes the transaction it was handed whatever the client does.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));

    // The next attempt of the same run finds the record of the commit: nothing is written again.
    relay.reachable.store(true, Ordering::SeqCst);
    let (manifest, _) = run_with(
        &loaded,
        "run-1",
        "attempt-2",
        &source,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
    assert_eq!(world.receipts().len(), 1, "{:?}", world.receipts());

    // A new run key is a new run: its rows are appended once more, after the first run's.
    let (second, _) = run_with(
        &loaded,
        "run-2",
        "attempt-3",
        &source,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    assert_eq!(second.status, TerminalStatus::Succeeded);
    assert_eq!(
        id_name(&world, "id, name"),
        pairs(&[(1, "one"), (1, "one"), (2, "two"), (2, "two")])
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn an_overwrite_killed_before_commit_keeps_the_previous_rows_and_cursor() {
    // The overwrite deletes and inserts inside the publication transaction. A kill before COMMIT
    // rolls both back: the earlier rows stay, and the pointer is the earlier run's.
    let mut world = World::new("owcutbefore");
    let first_source = records(vec![record(1, "old-one"), record(2, "old-two")]);
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &first_source).unwrap();
    let generation = world.generation();
    let receipts = world.receipts();

    let relay = Relay::start(Cut::BeforeCommit);
    world.port = relay.port;
    let through_relay = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    let second_source = records(vec![record(7, "new")]);
    let refused = refusal(run(&through_relay, "run-2", &second_source));
    assert!(relay.fired.load(Ordering::SeqCst));
    assert_eq!(
        refused.diagnostic().1,
        "RNL-MYSQL-DESTINATION-DATABASE-FAILED"
    );
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "old-one"), (2, "old-two")])
    );
    assert_eq!(world.receipts(), receipts);
    // The failed run was recorded by the pointer's next generation, not as a commit.
    assert!(world.generation() >= generation);

    run(&through_relay, "run-3", &second_source).unwrap();
    assert_eq!(id_name(&world, "id"), pairs(&[(7, "new")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn an_overwrite_killed_after_commit_was_sent_is_recovered_by_the_run_key() {
    let mut world = World::new("owcutafter");
    let first_source = records(vec![record(1, "old-one"), record(2, "old-two")]);
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &first_source).unwrap();

    let relay = Relay::start(Cut::AfterCommitSent);
    world.port = relay.port;
    let through_relay = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    let second_source = records(vec![record(7, "new")]);
    let requests = Arc::new(AtomicUsize::new(0));
    let (manifest, reused) = run_with(
        &through_relay,
        "run-2",
        "attempt-2",
        &second_source,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    assert!(relay.fired.load(Ordering::SeqCst));
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(id_name(&world, "id"), pairs(&[(7, "new")]));
    let (_, reused) = run(&through_relay, "run-2", &second_source).unwrap();
    assert!(reused);
    assert_eq!(id_name(&world, "id"), pairs(&[(7, "new")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_reader_of_an_overwrite_sees_the_old_state_or_the_new_state_never_a_mixture() {
    // A reader that takes a consistent snapshot of the rows and the pointer together, over and over
    // while an overwrite runs, only ever sees (old rows, old pointer) or (new rows, new pointer).
    let world = Arc::new(World::new("reader"));
    let big = |tag: &str| -> Vec<Value> { (0..4000).map(|id| record(id, tag)).collect() };
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(big("old"))).unwrap();
    let before = world.generation();

    let stop = Arc::new(AtomicBool::new(false));
    let observed = Arc::new(Mutex::new(std::collections::BTreeSet::<(
        String,
        String,
        u64,
    )>::new()));
    let reader = {
        let (world, stop, observed) = (world.clone(), stop.clone(), observed.clone());
        std::thread::spawn(move || {
            let mut conn = admin();
            while !stop.load(Ordering::SeqCst) {
                conn.run("START TRANSACTION WITH CONSISTENT SNAPSHOT");
                let rows = conn.rows(&format!(
                    "SELECT CAST(COUNT(*) AS CHAR), IFNULL(MIN(name), 'none') FROM {}",
                    world.table("runnel_items")
                ));
                let generation = conn.rows(&format!(
                    "SELECT CAST(generation AS CHAR) FROM {} WHERE path = 'pipelines/items-pipeline/commit-pointer.json'",
                    world.table("runnel_control_objects")
                ));
                conn.run("COMMIT");
                observed.lock().unwrap().insert((
                    rows[0][0].clone().unwrap(),
                    rows[0][1].clone().unwrap(),
                    generation[0][0].as_deref().unwrap().parse().unwrap(),
                ));
            }
        })
    };
    let (manifest, _) = run(&loaded, "run-2", &records(big("new"))).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    std::thread::sleep(Duration::from_millis(300));
    stop.store(true, Ordering::SeqCst);
    reader.join().unwrap();
    let after = world.generation();
    assert!(after > before);
    for (count, tag, generation) in observed.lock().unwrap().iter() {
        // The pointer moves once when the run claims its lease (the old rows are still the
        // truth) and once more in the commit that also swaps the rows.
        let old = count == "4000" && tag == "old" && *generation < after && *generation >= before;
        let new = count == "4000" && tag == "new" && *generation == after;
        assert!(
            old || new,
            "mixed state: {count} {tag} generation {generation}"
        );
    }
    assert!(
        observed
            .lock()
            .unwrap()
            .iter()
            .any(|(_, tag, _)| tag == "old"),
        "the reader saw the old state"
    );
}

// ---- write modes, with exact contents --------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn overwrite_replaces_the_table_with_exactly_the_last_run() {
    let world = World::new("overwrite");
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    let source = records(vec![record(1, "one"), record(1, "uno"), record(2, "two")]);
    run(&loaded, "run-1", &source).unwrap();
    assert_eq!(
        id_name(&world, "id, name"),
        pairs(&[(1, "one"), (1, "uno"), (2, "two")])
    );
    *source.lock().unwrap() = vec![record(3, "three")];
    run(&loaded, "run-2", &source).unwrap();
    assert_eq!(id_name(&world, "id"), pairs(&[(3, "three")]));
    // The same run key again changes nothing.
    let (_, reused) = run(&loaded, "run-2", &source).unwrap();
    assert!(reused);
    assert_eq!(id_name(&world, "id"), pairs(&[(3, "three")]));
    // No shadow, backup or journal table is left behind, and the control table has its one name.
    let tables = world.rows(&format!(
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = '{}' ORDER BY TABLE_NAME",
        world.database
    ));
    assert_eq!(
        tables,
        vec![
            vec![Some("runnel_control_objects".to_owned())],
            vec![Some("runnel_items".to_owned())]
        ]
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn append_keeps_every_row_of_every_run() {
    let world = World::new("append");
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let source = records(vec![record(1, "one"), record(2, "two")]);
    run(&loaded, "run-1", &source).unwrap();
    *source.lock().unwrap() = vec![record(1, "one"), record(3, "three")];
    run(&loaded, "run-2", &source).unwrap();
    assert_eq!(
        id_name(&world, "id, name"),
        pairs(&[(1, "one"), (1, "one"), (2, "two"), (3, "three")])
    );
    let (_, reused) = run(&loaded, "run-2", &source).unwrap();
    assert!(reused);
    assert_eq!(id_name(&world, "id, name").len(), 4);
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn overwrite_deduped_keeps_the_latest_row_of_each_key_in_the_run() {
    let world = World::new("owdedup");
    let loaded = world.load(
        "overwrite_deduped",
        &plain_properties(),
        &["id", "name"],
        false,
    );
    let source = records(vec![
        record(1, "first"),
        record(1, "winner"),
        record(2, "two"),
    ]);
    run(&loaded, "run-1", &source).unwrap();
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "winner"), (2, "two")]));
    *source.lock().unwrap() = vec![record(2, "later"), record(3, "three")];
    run(&loaded, "run-2", &source).unwrap();
    assert_eq!(id_name(&world, "id"), pairs(&[(2, "later"), (3, "three")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn append_deduped_updates_by_key_and_lets_a_newer_cursor_win() {
    let world = World::new("apdedup");
    let loaded = world.load(
        "append_deduped",
        &cursor_properties(),
        &["id", "name", "updated_at"],
        true,
    );
    let source = records(vec![
        dated(1, "one", "2024-01-02"),
        dated(2, "two", "2024-01-02"),
    ]);
    run(&loaded, "run-1", &source).unwrap();
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
    // A newer cursor replaces the row; an older one does not; a new key is added.
    *source.lock().unwrap() = vec![
        dated(1, "one-newer", "2024-01-03"),
        dated(2, "two-older", "2024-01-01"),
        dated(3, "three", "2024-01-03"),
    ];
    run(&loaded, "run-2", &source).unwrap();
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "one-newer"), (2, "two"), (3, "three")])
    );
    // Two rows with one key in one run: the higher cursor wins whatever the order.
    *source.lock().unwrap() = vec![
        dated(4, "late", "2024-01-03"),
        dated(4, "early", "2024-01-02"),
    ];
    run(&loaded, "run-3", &source).unwrap();
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "one-newer"), (2, "two"), (3, "three"), (4, "late")])
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn deduplicating_modes_refuse_a_record_with_a_null_or_missing_key() {
    for mode in ["overwrite_deduped", "append_deduped"] {
        let world = World::new("nullkey");
        let incremental = mode == "append_deduped";
        let properties = if incremental {
            cursor_properties()
        } else {
            plain_properties()
        };
        let required: &[&str] = if incremental {
            &["name", "updated_at"]
        } else {
            &["name"]
        };
        let loaded = world.load(mode, &properties, required, incremental);
        let good = if incremental {
            dated(1, "kept", "2024-01-02")
        } else {
            record(1, "kept")
        };
        run(&loaded, "run-1", &records(vec![good.clone()])).unwrap();
        for bad in [
            json!({"id": null, "name": "null key", "updated_at": "2024-01-02"}),
            json!({"name": "missing key", "updated_at": "2024-01-02"}),
        ] {
            let refused = refusal(run(
                &loaded,
                &format!("bad-{}", bad["name"].as_str().unwrap().len()),
                &records(vec![good.clone(), bad]),
            ));
            let (step, code) = refused.diagnostic();
            assert_eq!(step, "primary_key_missing", "{mode}");
            assert!(code.starts_with("RNL-"), "{mode}: {code}");
            assert_ne!(code, "RNL-EXECUTION-SINK", "{mode}");
        }
        assert_eq!(id_name(&world, "id"), pairs(&[(1, "kept")]), "{mode}");
    }
}

// ---- the winner rule shared with the other destinations ----------------------------------------

/// The fixture every deduplicating destination keeps: rows already committed, rows of the run, and
/// the rows that must remain, for each write mode with and without a cursor.
const WINNER_PARITY: &str =
    include_str!("../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

/// A column the records of the fixture never carry. MySQL deduplicates `append_deduped` only for an
/// incremental stream, and an incremental stream declares a cursor field; a stream "without a
/// cursor" declares this one, so that every row ranks as null, exactly as a stream with no cursor.
const UNUSED_CURSOR: &str = "position_marker";

/// The lines of the source stream's `incremental` block that declare `field` as its cursor, read
/// as a value of `kind` (the fixture's kind: `date-time`, `date` or `integer`). One window runs
/// from the start to the clock, so a run reads its records once whatever their dates.
fn parity_incremental(kind: &str, field: &str) -> String {
    match kind {
        "date-time" => format!(
            "    incremental:\n      cursor_field: {field}\n      format: \"%Y-%m-%dT%H:%M:%SZ\"\n      read_formats: [\"%Y-%m-%dT%H:%M:%SZ\", \"%Y-%m-%dT%H:%M:%S%z\", \"%Y-%m-%dT%H:%M:%S.%fZ\"]\n      start: \"2024-01-01T00:00:00Z\"\n      beyond: allow\n"
        ),
        "date" => format!(
            "    incremental:\n      cursor_field: {field}\n      format: \"%Y-%m-%d\"\n      start: \"2024-01-01\"\n      beyond: allow\n"
        ),
        "integer" => format!(
            "    incremental:\n      type: incrementing_count\n      cursor_field: {field}\n"
        ),
        other => panic!("the fixture declares a cursor kind this test does not know: {other}"),
    }
}

impl World {
    /// As [`World::load`], for a source stream whose `incremental` block is `cursor` (empty when
    /// the stream declares none) and a pipeline that reads it in `sync_mode`.
    fn load_declaring(
        &self,
        mode: &str,
        properties: &Value,
        required: &[&str],
        cursor: &str,
        sync_mode: &str,
    ) -> runnel_core::ValidatedConfiguration {
        let source = self.dir.join("source.yaml");
        let pipeline = self.dir.join("pipeline.yaml");
        let destination = self.dir.join("destination.yaml");
        std::fs::write(
            &source,
            source_yaml_declaring(properties, required, cursor, &self.stream),
        )
        .unwrap();
        std::fs::write(
            &pipeline,
            format!(
                "id: items-pipeline\n{}streams:\n  - name: {}\n    sync_mode: {sync_mode}\nconfig: {{}}\n",
                self.pipeline_extra,
                json!(self.stream)
            ),
        )
        .unwrap();
        let schema = json!({"type": "object", "properties": properties, "required": required});
        std::fs::write(
            &destination,
            format!(
                "type: mysql\nhost: 127.0.0.1\nport: {}\ndatabase: {}\nuser: root\npassword_secret: {PASSWORD_REFERENCE}\nallow_plain_loopback: true\ntable_prefix: runnel\nwrite_mode: {mode}\n{}schema: {schema}\n",
                self.port, self.database, self.extra
            ),
        )
        .unwrap();
        fixture_pipeline::load(&source, &pipeline, &destination)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
    }
}

/// The `name` of every row that stays in a fresh table after the fixture's committed rows ran
/// (run 1) and then its current-run rows (run 2) in `mode`, sorted. With `with_cursor` the stream
/// declares the fixture's cursor field, a typed column of the fixture's schema; without it the
/// stream ranks nothing: a full refresh declares no cursor, and an incremental stream, which
/// always declares one, declares [`UNUSED_CURSOR`].
fn parity_remaining(case: &Value, mode: &str, with_cursor: bool) -> Vec<String> {
    let case_name = case["name"].as_str().expect("a case has a name");
    let field = case["cursor"]["field"]
        .as_str()
        .expect("a cursor has a field");
    let kind = case["cursor"]["kind"]
        .as_str()
        .expect("a cursor has a kind");
    let label = if with_cursor {
        "with_cursor"
    } else {
        "without_cursor"
    };
    let mut properties = plain_properties();
    properties[field] = case["cursor"]["gcs_schema"].clone();
    properties[UNUSED_CURSOR] = json!({"type": ["null", "integer"]});
    let (sync_mode, block) = match (mode, with_cursor) {
        ("append_deduped", true) => ("incremental", parity_incremental(kind, field)),
        ("append_deduped", false) => ("incremental", parity_incremental("integer", UNUSED_CURSOR)),
        ("overwrite_deduped", true) => ("full_refresh", parity_incremental(kind, field)),
        ("overwrite_deduped", false) => ("full_refresh", String::new()),
        other => panic!("the fixture has no winners for {other:?}"),
    };
    let world = World::new("parity");
    let loaded = world.load_declaring(mode, &properties, &["id", "name"], &block, sync_mode);
    let rows = |key: &str| -> Vec<Value> {
        case[key]
            .as_array()
            .unwrap_or_else(|| panic!("case {case_name}: {key} is a list"))
            .clone()
    };
    let source = records(rows("committed"));
    for (run_id, key) in [("run-1", "committed"), ("run-2", "current_run")] {
        *source.lock().unwrap() = rows(key);
        run(&loaded, run_id, &source).unwrap_or_else(|failure| {
            panic!("case {case_name}, mode {mode}, {label}: {run_id} ({key}) failed: {failure:?}")
        });
    }
    let mut names: Vec<String> = world
        .rows(&format!("SELECT name FROM {}", world.table("runnel_items")))
        .into_iter()
        .map(|row| row[0].clone().expect("a stored row has a name"))
        .collect();
    names.sort();
    names
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn the_winner_of_each_key_follows_the_shared_parity_fixture() {
    let fixture: Value = serde_json::from_str(WINNER_PARITY).expect("the fixture is JSON");
    assert_eq!(fixture["primary_key"].as_str(), Some("id"));
    let cases = fixture["cases"].as_array().expect("the fixture has cases");
    assert!(!cases.is_empty(), "the fixture has cases");
    let mut mismatches = Vec::new();
    for case in cases {
        for mode in ["append_deduped", "overwrite_deduped"] {
            for (label, with_cursor) in [("with_cursor", true), ("without_cursor", false)] {
                let mut expected: Vec<String> = case["winners"][mode][label]
                    .as_array()
                    .unwrap_or_else(|| panic!("the fixture has winners for {mode} {label}"))
                    .iter()
                    .map(|name| name.as_str().expect("a winner is a name").to_owned())
                    .collect();
                expected.sort();
                let actual = parity_remaining(case, mode, with_cursor);
                if actual != expected {
                    mismatches.push(format!(
                        "case {}, mode {mode}, {label}:\n  actual   {actual:?}\n  expected {expected:?}",
                        case["name"].as_str().unwrap_or("?")
                    ));
                }
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "rows that remain differ from the fixture's winners:\n{}",
        mismatches.join("\n")
    );
}

// ---- window commits --------------------------------------------------------------------------

/// One record per day: the record of `2024-01-0N` has id N. It answers the window a request
/// names by its `start`, as a source that applies both bounds, and fails the day `fail_on`.
struct DailyHttp {
    days: Arc<Mutex<Vec<String>>>,
    fail_on: Option<String>,
}

impl HttpPort for DailyHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let day = request
            .url
            .split("start=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .unwrap()
            .to_owned();
        self.days.lock().unwrap().push(day.clone());
        if self.fail_on.as_deref() == Some(day.as_str()) {
            return Err(ExecutionError::Http);
        }
        let id: i64 = day[8..].parse().unwrap();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(
                &json!({ "results": [dated(id, &format!("day-{id}"), &day)] }),
            )
            .unwrap(),
        })
    }
}

/// A run that holds at most `partitions` windows.
fn run_daily(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    http: &mut DailyHttp,
    partitions: usize,
) -> RunResult {
    runnel_mysql::MysqlRuntime.run(
        RunInvocation {
            loaded,
            run_id,
            attempt_id: &format!("attempt-{run_id}"),
            owner: "owner",
            limits: &Limits {
                partitions,
                ..limits()
            },
            deadline_seconds: 60,
            instance: None,
            control_bucket: "",
            control_database: None,
            http,
            secrets: &mut Password,
            clock: &mut SystemClock::default(),
            cancellation: &NotCancelled,
        },
        None,
    )
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_backfill_with_more_windows_than_the_partition_limit_finishes_over_chained_runs() {
    // Four daily windows, two per run: each run reads what it can hold and commits it with its
    // cursor, ends with `windows_remaining`, and the next run starts at that cursor.
    let mut world = World::new("windows");
    world.pipeline_extra = "commit_granularity: window\n".to_owned();
    let loaded = world.load(
        "append_deduped",
        &cursor_properties(),
        &["id", "name", "updated_at"],
        true,
    );
    let days = Arc::new(Mutex::new(Vec::new()));
    for run in 1..=3 {
        let mut http = DailyHttp {
            days: days.clone(),
            fail_on: None,
        };
        let (manifest, reused) = run_daily(&loaded, &format!("run-{run}"), &mut http, 2)
            .unwrap_or_else(|failure| panic!("run {run} failed: {failure:?}"));
        assert!(!reused, "run {run}");
        assert_eq!(manifest.status, TerminalStatus::Succeeded, "run {run}");
        assert_eq!(manifest.windows_remaining, run < 3, "run {run}");
    }
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "day-1"), (2, "day-2"), (3, "day-3"), (4, "day-4")]),
        "nothing lost or repeated"
    );
    assert_eq!(
        days.lock().unwrap().clone(),
        [
            "2024-01-01",
            "2024-01-02",
            "2024-01-02",
            "2024-01-03",
            "2024-01-03",
            "2024-01-04"
        ]
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_failure_in_a_later_chained_run_keeps_the_windows_of_the_runs_before_it() {
    let mut world = World::new("windowfail");
    world.pipeline_extra = "commit_granularity: window\n".to_owned();
    let loaded = world.load(
        "append_deduped",
        &cursor_properties(),
        &["id", "name", "updated_at"],
        true,
    );
    let days = Arc::new(Mutex::new(Vec::new()));
    let mut first = DailyHttp {
        days: days.clone(),
        fail_on: None,
    };
    let (manifest, _) = run_daily(&loaded, "run-1", &mut first, 2).unwrap();
    assert!(manifest.windows_remaining);
    // The second run fails reading the third day: it commits nothing, and the first run's
    // windows and cursor stay.
    let mut failing = DailyHttp {
        days: days.clone(),
        fail_on: Some("2024-01-03".to_owned()),
    };
    let failed = run_daily(&loaded, "run-2", &mut failing, 2);
    assert!(
        !matches!(&failed, Ok((manifest, _)) if manifest.status == TerminalStatus::Succeeded),
        "the run reading the failing day must not succeed"
    );
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "day-1"), (2, "day-2")]));
    // A new key starts again from the last committed window end.
    days.lock().unwrap().clear();
    let mut healthy = DailyHttp {
        days: days.clone(),
        fail_on: None,
    };
    let (manifest, _) = run_daily(&loaded, "run-3", &mut healthy, 2).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(
        days.lock().unwrap().first().map(String::as_str),
        Some("2024-01-02")
    );
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "day-1"), (2, "day-2"), (3, "day-3")])
    );
}

// ---- types -----------------------------------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn every_type_round_trips_with_nulls_and_undeclared_fields() {
    let world = World::new("types");
    let properties = json!({
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "price": {"type": ["number", "null"]},
        "exact": {"type": ["number", "null"], "format": "decimal", "x-runnel-precision": 20, "x-runnel-scale": 4},
        "active": {"type": ["boolean", "null"]},
        "born": {"type": ["string", "null"], "format": "date"},
        "seen_at": {"type": ["string", "null"], "format": "date-time"},
        "local_at": {"type": ["string", "null"], "format": "date-time-local"},
        "tags": {"type": ["array", "null"], "items": {"type": "string"}},
        "meta": {"type": ["object", "null"]},
        "note": {"type": ["string", "null"]}
    });
    let loaded = world.load("overwrite", &properties, &["id", "name"], false);
    let full = json!({
        "id": 9_007_199_254_740_991_i64,
        "name": "tab\there \\ back\nline \u{1F600} 'quote'",
        "price": 0.1,
        "exact": 12345.6789,
        "active": false,
        "born": "2024-02-29",
        "seen_at": "2024-05-06T07:08:09.123456+02:00",
        "local_at": "2024-05-06T07:08:09.5",
        "tags": ["a", "b"],
        "meta": {"k": [1, {"z": null}]},
        "note": null,
        "undeclared": {"deep": [true, null, 3]},
        "other_undeclared": "text"
    });
    let sparse = json!({"id": 2, "name": "sparse"});
    run(&loaded, "run-1", &records(vec![full, sparse])).unwrap();
    let rows = world.rows(&format!(
        "SELECT CAST(id AS CHAR), name, CAST(price AS CHAR), CAST(exact AS CHAR), CAST(active AS CHAR), CAST(born AS CHAR), CAST(seen_at AS CHAR), CAST(local_at AS CHAR), CAST(tags AS CHAR), CAST(meta AS CHAR), note, CAST(_runnel_record_json AS CHAR) FROM {} ORDER BY id",
        world.table("runnel_items")
    ));
    // The sparse row comes first: id 2 sorts before the large id.
    let expected_sparse: Vec<Option<String>> = vec![
        Some("2".into()),
        Some("sparse".into()),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        Some("{\"id\":2,\"name\":\"sparse\"}".into()),
    ];
    assert_eq!(rows[0], expected_sparse);
    let full_row = &rows[1];
    assert_eq!(full_row[0].as_deref(), Some("9007199254740991"));
    assert_eq!(
        full_row[1].as_deref(),
        Some("tab\there \\ back\nline \u{1F600} 'quote'")
    );
    assert_eq!(
        full_row[2].as_deref(),
        Some("0.100000000000000000000000000000")
    );
    assert_eq!(full_row[3].as_deref(), Some("12345.6789"));
    assert_eq!(full_row[4].as_deref(), Some("0"));
    assert_eq!(full_row[5].as_deref(), Some("2024-02-29"));
    // A zoned timestamp is stored in UTC, to the microsecond.
    assert_eq!(full_row[6].as_deref(), Some("2024-05-06 05:08:09.123456"));
    // A local timestamp keeps its wall clock.
    assert_eq!(full_row[7].as_deref(), Some("2024-05-06 07:08:09.500000"));
    let tags: Value = serde_json::from_str(full_row[8].as_deref().unwrap()).unwrap();
    assert_eq!(tags, json!(["a", "b"]));
    let meta: Value = serde_json::from_str(full_row[9].as_deref().unwrap()).unwrap();
    assert_eq!(meta, json!({"k": [1, {"z": null}]}));
    assert_eq!(full_row[10], None);
    let payload: Value = serde_json::from_str(full_row[11].as_deref().unwrap()).unwrap();
    // The payload is the whole record: the declared fields and the undeclared ones.
    assert_eq!(payload["undeclared"], json!({"deep": [true, null, 3]}));
    assert_eq!(payload["other_undeclared"], "text");
    assert_eq!(payload["id"], 9_007_199_254_740_991_i64);
    // The column types are the ones the schema asked for.
    let types: BTreeMap<String, String> = world
        .rows(&format!(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = 'runnel_items'",
            world.database
        ))
        .into_iter()
        .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
        .collect();
    assert_eq!(types["id"], "bigint");
    assert_eq!(types["price"], "decimal(65,30)");
    assert_eq!(types["exact"], "decimal(20,4)");
    assert_eq!(types["active"], "tinyint(1)");
    assert_eq!(types["born"], "date");
    assert_eq!(types["seen_at"], "datetime(6)");
    assert_eq!(types["local_at"], "datetime(6)");
    assert_eq!(types["meta"], "json");
    // The payload is the record's JSON text: MySQL's `json` would keep a number as a double.
    assert_eq!(types["_runnel_record_json"], "longtext");
    assert_eq!(types["_runnel_raw_id"], "longtext");
    assert_eq!(types["_runnel_extracted_at"], "datetime(6)");
    assert_eq!(types["_runnel_loaded_at"], "datetime(6)");
    assert_eq!(types["_runnel_generation_id"], "bigint");
    assert_eq!(types["_runnel_metadata_json"], "json");
    assert_eq!(types["note"], "longtext");
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_decimal_that_would_lose_digits_is_refused_and_publishes_nothing() {
    let world = World::new("decimal");
    let properties = json!({
        "id": {"type": "integer"},
        "exact": {"type": "number", "format": "decimal", "x-runnel-precision": 10, "x-runnel-scale": 2}
    });
    let loaded = world.load("overwrite", &properties, &["id", "exact"], false);
    let refused = refusal(run(
        &loaded,
        "run-1",
        &records(vec![
            json!({"id": 1, "exact": 1.5}),
            json!({"id": 2, "exact": 1.234}),
        ]),
    ));
    assert_eq!(
        refused.diagnostic().1,
        "RNL-MYSQL-DESTINATION-VALUE-REFUSED"
    );
    assert!(!world.table_exists("runnel_items"));
}

// ---- identifiers -----------------------------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn hostile_column_names_are_quoted_and_never_executed() {
    let world = World::new("hostile");
    let hostile = [
        "select",
        "a`b",
        "x`; DROP TABLE runnel_control_objects; --",
        "with space",
        "Ünï",
        "UPPER",
        "quote'd\"name",
    ];
    let mut properties = serde_json::Map::new();
    properties.insert("id".into(), json!({"type": "integer"}));
    for name in hostile {
        properties.insert(name.into(), json!({"type": ["string", "null"]}));
    }
    let loaded = world.load("overwrite", &Value::Object(properties), &["id"], false);
    let mut row = serde_json::Map::new();
    row.insert("id".into(), json!(1));
    for name in hostile {
        row.insert(name.into(), json!(format!("value of {name}")));
    }
    run(&loaded, "run-1", &records(vec![Value::Object(row)])).unwrap();
    // The control table survived, and every column holds its own value.
    assert!(world.table_exists("runnel_control_objects"));
    for name in hostile {
        let value = world.rows(&format!(
            "SELECT `{}` FROM {}",
            name.replace('`', "``"),
            world.table("runnel_items")
        ));
        assert_eq!(
            value[0][0].as_deref(),
            Some(format!("value of {name}").as_str())
        );
    }
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_hostile_stream_name_makes_a_quoted_table_and_nothing_else() {
    let mut world = World::new("hoststream");
    world.stream = "sample`; DROP TABLE runnel_control_objects; --".into();
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "one")])).unwrap();
    assert!(world.table_exists("runnel_control_objects"));
    let table = format!("runnel_{}", world.stream);
    assert!(world.table_exists(&table));
    let rows = world.rows(&format!("SELECT name FROM {}", world.table(&table)));
    assert_eq!(rows, vec![vec![Some("one".to_owned())]]);
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_stream_that_would_take_the_control_table_name_or_overflow_a_name_is_refused() {
    let mut world = World::new("names");
    world.stream = "control_objects".into();
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let refused = refusal(run(&loaded, "run-1", &records(vec![record(1, "a")])));
    assert_eq!(
        refused.diagnostic().1,
        "RNL-MYSQL-DESTINATION-TABLE-NAME-CONFLICT"
    );
    world.stream = "s".repeat(70);
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let refused = refusal(run(&loaded, "run-2", &records(vec![record(1, "a")])));
    assert_eq!(
        refused.diagnostic().1,
        "RNL-MYSQL-DESTINATION-TABLE-NAME-INVALID"
    );
}

// ---- schema evolution and foreign tables -----------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn schema_evolution_accepts_additive_changes_and_refuses_the_rest() {
    let world = World::new("evolve");
    let first = world.load("append", &plain_properties(), &["id", "name"], false);
    run(&first, "run-1", &records(vec![record(1, "a")])).unwrap();

    // An optional column is added; old rows read null.
    let wider = json!({
        "id": {"type": "integer"}, "name": {"type": "string"},
        "extra": {"type": ["string", "null"]}
    });
    let second = world.load("append", &wider, &["id", "name"], false);
    run(
        &second,
        "run-2",
        &records(vec![json!({"id": 2, "name": "b", "extra": "x"})]),
    )
    .unwrap();
    let rows = world.rows(&format!(
        "SELECT CAST(id AS CHAR), extra FROM {} ORDER BY id",
        world.table("runnel_items")
    ));
    assert_eq!(rows[0], vec![Some("1".into()), None]);
    assert_eq!(rows[1], vec![Some("2".into()), Some("x".into())]);

    // An appended run whose column changes type is refused before anything is written: the
    // stream's published schema does not continue into it. The table and its rows are untouched.
    let retyped = json!({
        "id": {"type": "integer"}, "name": {"type": "integer"},
        "extra": {"type": ["string", "null"]}
    });
    let third = world.load("append", &retyped, &["id", "name"], false);
    let refused = refusal(run(
        &third,
        "run-3",
        &records(vec![json!({"id": 3, "name": 3})]),
    ));
    assert_eq!(refused.diagnostic().1, "RNL-SCHEMA-DRIFT-BREAKING");
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a"), (2, "b")]));
}

// ---- schema drift: the policy of each class -------------------------------------------------

fn scored() -> Value {
    json!({
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "score": {"type": "integer"}
    })
}

fn scored_row(id: i64, name: &str, score: Value) -> Value {
    json!({"id": id, "name": name, "score": score})
}

/// What the last runs of this thread noted: `(code, field, outcome)`.
fn noted_drift() -> Vec<(String, String, String)> {
    let mut all = runnel_core::schema_drift::take_applied();
    all.extend(runnel_core::schema_drift::take_refused());
    all.into_iter()
        .map(|d| (d.code.to_owned(), d.field, d.outcome.to_owned()))
        .collect()
}

fn drift(code: &str, field: &str, outcome: &str) -> (String, String, String) {
    (code.to_owned(), field.to_owned(), outcome.to_owned())
}

fn has_column(world: &World, name: &str) -> bool {
    !world
        .rows(&format!(
            "SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = 'runnel_items' AND COLUMN_NAME = '{name}'",
            world.database
        ))
        .is_empty()
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn an_additive_change_is_applied_by_default_and_refused_when_the_policy_says() {
    let mut world = World::new("drift-add");
    let first = world.load("append", &scored(), &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(1))]),
    )
    .unwrap();
    let mut wider = scored();
    wider["region"] = json!({"type": ["string", "null"]});

    world.extra = "schema_drift: {additive: refuse}\n".to_owned();
    let refused = world.load("append", &wider, &["id", "name"], false);
    let _ = noted_drift();
    let result = refusal(run(
        &refused,
        "run-2",
        &records(vec![json!({"id": 2, "name": "b"})]),
    ));
    assert_eq!(result.diagnostic().1, "RNL-SCHEMA-DRIFT-ADDITIVE");
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-ADDITIVE", "region", "refused")]
    );
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a")]));
    assert!(
        !has_column(&world, "region"),
        "a refused run added the column"
    );

    world.extra = String::new();
    let applied = world.load("append", &wider, &["id", "name"], false);
    run(
        &applied,
        "run-3",
        &records(vec![json!({"id": 3, "name": "c", "region": "eu"})]),
    )
    .unwrap();
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-ADDITIVE", "region", "applied")]
    );
    assert!(has_column(&world, "region"));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_removed_field_keeps_its_column_with_nulls_or_is_refused_by_policy() {
    let mut world = World::new("drift-remove");
    let first = world.load("append", &scored(), &["id", "name", "score"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    let without = json!({"id": {"type": "integer"}, "name": {"type": "string"}});

    world.extra = "schema_drift: {removal: refuse}\n".to_owned();
    let refused = world.load("append", &without, &["id", "name"], false);
    let _ = noted_drift();
    let result = refusal(run(&refused, "run-2", &records(vec![record(2, "b")])));
    assert_eq!(result.diagnostic().1, "RNL-SCHEMA-DRIFT-REMOVAL");
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-REMOVAL", "score", "refused")]
    );
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a")]));

    world.extra = String::new();
    let kept = world.load("append", &without, &["id", "name"], false);
    run(&kept, "run-3", &records(vec![record(3, "c")])).unwrap();
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-REMOVAL", "score", "applied")]
    );
    let rows = world.rows(&format!(
        "SELECT CAST(id AS CHAR), CAST(score AS CHAR) FROM {} ORDER BY id",
        world.table("runnel_items")
    ));
    assert_eq!(rows[0], vec![Some("1".into()), Some("7".into())]);
    assert_eq!(rows[1], vec![Some("3".into()), None]);
}

/// The type of a column of the items table, as the server spells it.
fn column_type(world: &World, name: &str) -> String {
    world
        .rows(&format!(
            "SELECT CAST(COLUMN_TYPE AS CHAR) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = 'runnel_items' AND COLUMN_NAME = '{name}'",
            world.database
        ))
        .first()
        .and_then(|row| row[0].clone())
        .unwrap_or_default()
}

/// The `id` and the `score` of every row, the score without the zeros a decimal pads.
fn id_scores(world: &World) -> Vec<(String, Option<String>)> {
    world
        .rows(&format!(
            "SELECT CAST(id AS CHAR), CAST(score AS CHAR) FROM {} ORDER BY id",
            world.table("runnel_items")
        ))
        .into_iter()
        .map(|row| {
            let score = row[1].as_ref().map(|text| {
                if text.contains('.') {
                    text.trim_end_matches('0').trim_end_matches('.').to_owned()
                } else {
                    text.clone()
                }
            });
            (row[0].clone().unwrap(), score)
        })
        .collect()
}

fn scores(values: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
    values
        .iter()
        .map(|(id, score)| ((*id).to_owned(), score.map(str::to_owned)))
        .collect()
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_widening_is_refused_by_default_and_retypes_the_column_when_allowed() {
    let mut world = World::new("drift-widen");
    let first = world.load("append", &scored(), &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    assert_eq!(column_type(&world, "score"), "bigint");
    let mut wider = scored();
    wider["score"] = json!({"type": "number"});

    let refused = world.load("append", &wider, &["id", "name"], false);
    let _ = noted_drift();
    let result = refusal(run(
        &refused,
        "run-2",
        &records(vec![scored_row(2, "b", json!(2.5))]),
    ));
    assert_eq!(result.diagnostic().1, "RNL-SCHEMA-DRIFT-WIDENING");
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "score", "refused")]
    );
    assert_eq!(column_type(&world, "score"), "bigint");
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a")]));

    world.extra = "schema_drift: {widening: apply}\n".to_owned();
    let allowed = world.load("append", &wider, &["id", "name"], false);
    run(
        &allowed,
        "run-3",
        &records(vec![scored_row(2, "b", json!(2.5))]),
    )
    .unwrap();
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "score", "applied")]
    );
    // `number` is decimal(65,30): every stored integer is kept, and the new row has its fraction.
    assert_eq!(column_type(&world, "score"), "decimal(65,30)");
    assert_eq!(
        id_scores(&world),
        scores(&[("1", Some("7")), ("2", Some("2.5"))])
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn an_integer_that_becomes_text_keeps_its_digits_and_the_rows_stay() {
    let mut world = World::new("drift-widen-text");
    let first = world.load("append", &scored(), &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    let mut text = scored();
    text["score"] = json!({"type": "string"});
    world.extra = "schema_drift: {widening: apply}\n".to_owned();
    let allowed = world.load("append", &text, &["id", "name"], false);
    run(
        &allowed,
        "run-2",
        &records(vec![scored_row(2, "b", json!("high"))]),
    )
    .unwrap();
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "score", "applied")]
    );
    assert_eq!(column_type(&world, "score"), "longtext");
    assert_eq!(
        id_scores(&world),
        scores(&[("1", Some("7")), ("2", Some("high"))])
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn an_overwrite_takes_an_approved_widening_and_holds_only_the_last_run() {
    let mut world = World::new("drift-widen-overwrite");
    let first = world.load("overwrite", &scored(), &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    let mut wider = scored();
    wider["score"] = json!({"type": "number"});
    world.extra = "schema_drift: {widening: apply}\n".to_owned();
    let allowed = world.load("overwrite", &wider, &["id", "name"], false);
    run(
        &allowed,
        "run-2",
        &records(vec![scored_row(2, "b", json!(2.5))]),
    )
    .unwrap();
    assert_eq!(column_type(&world, "score"), "decimal(65,30)");
    assert_eq!(id_scores(&world), scores(&[("2", Some("2.5"))]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_widening_that_would_change_how_values_read_is_a_type_conflict_and_changes_nothing() {
    let mut world = World::new("drift-widen-conflict");
    let decimal = json!({
        "type": "number", "format": "decimal",
        "x-runnel-precision": 10, "x-runnel-scale": 2
    });
    let mut first_properties = scored();
    first_properties["score"] = decimal;
    let first = world.load("append", &first_properties, &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7.5))]),
    )
    .unwrap();
    assert_eq!(column_type(&world, "score"), "decimal(10,2)");

    // The drift check approves a decimal that becomes text, and the destination does not apply
    // it: the stored values would read `7.50`, not `7.5`.
    let mut text = scored();
    text["score"] = json!({"type": "string"});
    world.extra = "schema_drift: {widening: apply}\n".to_owned();
    let loaded = world.load("append", &text, &["id", "name"], false);
    let _ = noted_drift();
    let result = refusal(run(
        &loaded,
        "run-2",
        &records(vec![scored_row(2, "b", json!("high"))]),
    ));
    assert_eq!(result.diagnostic().1, "RNL-MYSQL-DESTINATION-TYPE-CONFLICT");
    assert_eq!(column_type(&world, "score"), "decimal(10,2)");
    assert_eq!(id_scores(&world), scores(&[("1", Some("7.5"))]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_breaking_change_is_refused_under_every_policy_and_names_the_types() {
    let mut world = World::new("drift-break");
    let first = world.load("append", &scored(), &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    world.extra = "schema_drift: {additive: apply, removal: keep, widening: refuse}\n".to_owned();
    let mut retyped = scored();
    retyped["score"] = json!({"type": "boolean"});
    let breaking = world.load("append", &retyped, &["id", "name"], false);
    let _ = noted_drift();
    let result = refusal(run(
        &breaking,
        "run-2",
        &records(vec![scored_row(2, "b", json!(true))]),
    ));
    assert_eq!(result.diagnostic().1, "RNL-SCHEMA-DRIFT-BREAKING");
    let refused = runnel_core::schema_drift::take_refused();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].field, "score");
    assert_eq!(refused[0].old_type.as_deref(), Some("integer"));
    assert_eq!(refused[0].new_type.as_deref(), Some("boolean"));
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn an_overwrite_never_retypes_a_column_and_says_so() {
    let world = World::new("retype");
    let first = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&first, "run-1", &records(vec![record(1, "a")])).unwrap();
    let retyped = json!({"id": {"type": "integer"}, "name": {"type": "integer"}});
    let second = world.load("overwrite", &retyped, &["id", "name"], false);
    let refused = refusal(run(
        &second,
        "run-2",
        &records(vec![json!({"id": 2, "name": 2})]),
    ));
    assert_eq!(
        refused.diagnostic(),
        ("preflight", "RNL-SCHEMA-DRIFT-BREAKING")
    );
    // A retyped column is a breaking change. The schema drift check compares the stream with its
    // last committed run before any write (docs/reference/schema-drift.md), so it refuses first;
    // the destination's own type conflict check is the second line for a table the drift record
    // does not describe. The overwrite did not start: the first run's rows and the column type are
    // still there.
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_table_built_for_another_key_policy_is_refused_and_says_so() {
    let world = World::new("keypolicy");
    let appending = world.load("append", &plain_properties(), &["id", "name"], false);
    run(
        &appending,
        "run-1",
        &records(vec![record(1, "a"), record(1, "a again")]),
    )
    .unwrap();
    let deduplicating = world.load(
        "overwrite_deduped",
        &plain_properties(),
        &["id", "name"],
        false,
    );
    let refused = refusal(run(&deduplicating, "run-2", &records(vec![record(2, "b")])));
    assert_eq!(
        refused.diagnostic(),
        ("key_policy_conflict", "RNL-MYSQL-DESTINATION-KEY-CONFLICT")
    );
    assert_eq!(
        id_name(&world, "id, name"),
        pairs(&[(1, "a"), (1, "a again")])
    );
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_value_a_column_cannot_take_is_refused_with_its_reason_and_publishes_nothing() {
    let world = World::new("value");
    let properties = json!({"id": {"type": "integer"}, "name": {"type": "string"}, "born": {"type": ["string", "null"], "format": "date"}});
    let loaded = world.load("overwrite", &properties, &["id", "name"], false);
    let refused = refusal(run(
        &loaded,
        "run-1",
        &records(vec![
            json!({"id": 1, "name": "fine"}),
            json!({"id": 2, "name": "bad", "born": "2024-13-45"}),
        ]),
    ));
    assert_eq!(
        refused.diagnostic(),
        ("value_refused", "RNL-MYSQL-DESTINATION-VALUE-REFUSED")
    );
    assert!(!world.table_exists("runnel_items"));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn reject_empty_overwrite_keeps_the_table_when_a_run_reads_nothing() {
    // Explicit opt-out lets an empty answer replace the table.
    let mut plain = World::new("emptyplain");
    plain.extra = "reject_empty_overwrite: false\n".to_owned();
    let loaded = plain.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "a")])).unwrap();
    run(&loaded, "run-2", &records(vec![])).unwrap();
    assert!(id_name(&plain, "id").is_empty());

    // The default refuses empty replacement and preserves the table.
    for mode in ["overwrite", "overwrite_deduped"] {
        let guarded = World::new(&format!("emptyrejected{}", mode.len()));
        let loaded = guarded.load(mode, &plain_properties(), &["id", "name"], false);
        run(
            &loaded,
            &format!("full-{mode}"),
            &records(vec![record(1, "a")]),
        )
        .unwrap();
        let refused = refusal(run(&loaded, &format!("empty-{mode}"), &records(vec![])));
        assert_eq!(refused.code, "empty_overwrite_rejected", "{mode}");
        assert_eq!(id_name(&guarded, "id"), pairs(&[(1, "a")]), "{mode}");
        // A run that reads something still goes through.
        run(
            &loaded,
            &format!("again-{mode}"),
            &records(vec![record(2, "b")]),
        )
        .unwrap();
        assert_eq!(id_name(&guarded, "id"), pairs(&[(2, "b")]), "{mode}");
    }

    // Append modes are unchanged: nothing to append is not a refusal.
    let mut appending = World::new("emptyappend");
    appending.extra = "reject_empty_overwrite: true\n".to_owned();
    let loaded = appending.load("append", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "a")])).unwrap();
    run(&loaded, "run-2", &records(vec![])).unwrap();
    assert_eq!(id_name(&appending, "id"), pairs(&[(1, "a")]));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_table_the_destination_did_not_create_is_never_written_or_dropped() {
    let world = World::new("foreign");
    let mut client = admin();
    client.run(&format!(
        "CREATE TABLE {table} (id BIGINT, name TEXT) ENGINE=InnoDB",
        table = world.table("runnel_items"),
    ));
    client.run(&format!(
        "INSERT INTO {} VALUES (7, 'mine')",
        world.table("runnel_items")
    ));
    for mode in ["overwrite", "append"] {
        let loaded = world.load(mode, &plain_properties(), &["id", "name"], false);
        let refused = refusal(run(
            &loaded,
            &format!("run-{mode}"),
            &records(vec![record(1, "a")]),
        ));
        assert_eq!(
            refused.diagnostic(),
            ("table_not_owned", "RNL-MYSQL-DESTINATION-TABLE-NOT-OWNED"),
            "{mode}"
        );
        assert_eq!(id_name(&world, "id"), pairs(&[(7, "mine")]), "{mode}");
    }
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_run_reports_its_table_and_record_count_in_the_manifest() {
    // The manifest of a run names the table and the number of records it wrote.
    let world = World::new("manifest");
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let (manifest, _) = run(
        &loaded,
        "run-1",
        &records(vec![record(1, "a"), record(2, "b")]),
    )
    .unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.external_outputs.len(), 1);
    assert_eq!(manifest.external_outputs[0].target.table, "runnel_items");
    assert_eq!(manifest.external_outputs[0].records, 2);
}

// ---- the output contract ---------------------------------------------------------------------

fn now_micros() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

/// The rows of a table as the conformance test reads them: every visible column by name, a
/// timestamp as microseconds since the epoch, a JSON column as the parsed value.
fn contract_rows(
    world: &World,
    table: &str,
) -> Vec<runnel_core::output_contract::conformance::NormalizedRow> {
    let visible = world
        .rows(&format!(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{table}' AND EXTRA NOT LIKE '%INVISIBLE%'",
            world.database
        ))
        .into_iter()
        .map(|row| row[0].clone().unwrap())
        .collect::<Vec<_>>();
    let rows = world.rows(&format!(
        "SELECT CAST(id AS CHAR), name, CAST(_runnel_record_json AS CHAR), _runnel_raw_id, CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', _runnel_extracted_at) AS CHAR), CAST(_runnel_generation_id AS CHAR), CAST(_runnel_metadata_json AS CHAR), CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', _runnel_loaded_at) AS CHAR) FROM {}",
        world.table(table)
    ));
    let text = |cell: &Option<String>| cell.clone().map_or(Value::Null, Value::String);
    let number = |cell: &Option<String>| {
        cell.as_deref()
            .map_or(Value::Null, |text| serde_json::from_str(text).unwrap())
    };
    let parsed = |cell: &Option<String>| {
        cell.as_deref()
            .map_or(Value::Null, |text| serde_json::from_str(text).unwrap())
    };
    rows.into_iter()
        .map(|row| {
            let mut columns = BTreeMap::new();
            columns.insert("id".to_owned(), number(&row[0]));
            columns.insert("name".to_owned(), text(&row[1]));
            columns.insert("_runnel_record_json".to_owned(), parsed(&row[2]));
            columns.insert("_runnel_raw_id".to_owned(), text(&row[3]));
            columns.insert("_runnel_extracted_at".to_owned(), number(&row[4]));
            columns.insert("_runnel_generation_id".to_owned(), number(&row[5]));
            columns.insert("_runnel_metadata_json".to_owned(), parsed(&row[6]));
            columns.insert("_runnel_loaded_at".to_owned(), number(&row[7]));
            // A visible column the contract does not name shows up and fails the check.
            for name in &visible {
                columns.entry(name.clone()).or_insert(Value::Null);
            }
            runnel_core::output_contract::conformance::normalized(columns)
        })
        .collect()
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn conforms_to_output_contract() {
    use runnel_core::output_contract::conformance;
    let world = World::new("contract");
    let loaded = world.load("append", &plain_properties(), &["id"], false);
    let input = conformance::records();
    let before = now_micros();
    run(&loaded, "contract-run", &records(input.clone())).unwrap();
    let after = now_micros();
    let facts = conformance::RunFacts {
        pipeline_id: "items-pipeline".to_owned(),
        run_id: "contract-run".to_owned(),
        stream_key: loaded.plan.selected_stream_descriptors()[0]
            .stream_key
            .clone(),
        records: input,
        record_offset: 0,
        not_before_micros: before,
        not_after_micros: after,
    };
    let rows = contract_rows(&world, "runnel_items");
    conformance::verify(&facts, &rows).unwrap_or_else(|violation| panic!("{violation}"));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn a_table_without_the_contract_columns_is_refused() {
    let world = World::new("earlier");
    let loaded = world.load("append", &plain_properties(), &["id"], false);
    // The first run builds the table with its marker; a table that lacks the contract columns is
    // made by dropping them.
    run(&loaded, "earlier-run-1", &records(vec![record(1, "old")])).unwrap();
    let table = world.table("runnel_items");
    let mut admin = admin();
    for column in [
        "_runnel_raw_id",
        "_runnel_extracted_at",
        "_runnel_loaded_at",
        "_runnel_generation_id",
        "_runnel_metadata_json",
    ] {
        admin.run(&format!("ALTER TABLE {table} DROP COLUMN `{column}`"));
    }
    assert!(run(&loaded, "earlier-run-2", &records(vec![record(2, "new")])).is_err());
}

// ---- the migration to the current output contract version -------------------------------------

/// The migration of a table a run of the destination made in `mode`, faked back to the table
/// version 2 left (the payload column under its old name; nothing else of the table differs). A
/// deduplicating mode brings the invisible primary key and cursor columns and the key policy in the
/// table comment, which a table made by hand does not have. Afterwards a second migration changes
/// nothing, and a run in the same mode takes the table.
fn migrate_a_table_made_by_a_run(label: &str, mode: &str, deduplicating: bool) {
    use runnel_core::destinations::ContractRenameRequest;
    use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
    let renames: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];
    let world = World::new(label);
    let properties = if deduplicating {
        cursor_properties()
    } else {
        plain_properties()
    };
    let required: Vec<&str> = if deduplicating {
        vec!["id", "name", "updated_at"]
    } else {
        vec!["id", "name"]
    };
    let loaded = world.load(mode, &properties, &required, deduplicating);
    let row = |id: i64, name: &str, day: &str| {
        if deduplicating {
            dated(id, name, day)
        } else {
            record(id, name)
        }
    };
    let source = records(vec![
        row(1, "one", "2024-01-01"),
        row(2, "two", "2024-01-01"),
    ]);
    run(&loaded, "run-1", &source).unwrap();
    // The table a run of the earlier contract version left.
    let table = world.table("runnel_items");
    admin().run(&format!(
        "ALTER TABLE {table} RENAME COLUMN `{PAYLOAD_COLUMN}` TO `{RETIRED_PAYLOAD_COLUMN}`"
    ));
    let tables = vec![
        (
            "items".to_owned(),
            runnel_core::commit::ExternalTableRef {
                project: String::new(),
                dataset: String::new(),
                table: "runnel_items".to_owned(),
            },
        ),
        (
            "absent".to_owned(),
            runnel_core::commit::ExternalTableRef {
                project: String::new(),
                dataset: String::new(),
                table: "runnel_absent".to_owned(),
            },
        ),
    ];
    let migrate = |dry_run: bool| {
        runnel_mysql::MysqlRuntime
            .rename_contract_columns(ContractRenameRequest {
                loaded: &loaded,
                secrets: &mut Password,
                control_database: None,
                tables: &tables,
                renames,
                dry_run,
            })
            .unwrap()
    };
    let columns = || {
        world
            .rows(&format!(
                "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = 'runnel_items' ORDER BY ORDINAL_POSITION",
                world.database
            ))
            .into_iter()
            .map(|row| row[0].clone().unwrap())
            .collect::<Vec<_>>()
    };
    let marker = || {
        world.rows(&format!(
            "SELECT CAST(TABLE_COMMENT AS CHAR) FROM information_schema.TABLES WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = 'runnel_items'",
            world.database
        ))[0][0]
            .clone()
    };
    let before = columns();
    let marker_before = marker();
    assert!(
        marker_before
            .as_deref()
            .is_some_and(|text| !text.is_empty()),
        "a table a run made carries its marker"
    );
    assert!(before.iter().any(|name| name == RETIRED_PAYLOAD_COLUMN));
    if deduplicating {
        assert!(
            before.iter().any(|name| name == "_runnel_key"),
            "{before:?}"
        );
    }

    let planned = migrate(true);
    assert_eq!(planned[0].renamed.len(), 1);
    assert!(planned[1].missing);
    assert_eq!(columns(), before);

    let applied = migrate(false);
    assert_eq!(applied[0].renamed.len(), 1);
    // The column is in the same place under its new name; the rows and the marker are as they were.
    let after = columns();
    let place = before
        .iter()
        .position(|name| name == RETIRED_PAYLOAD_COLUMN)
        .unwrap();
    assert_eq!(after[place], PAYLOAD_COLUMN);
    assert_eq!(after.len(), before.len());
    assert_eq!(marker(), marker_before);
    let kept = world.rows(&format!(
        "SELECT COUNT(*), COUNT(`{PAYLOAD_COLUMN}`) FROM {table}"
    ));
    assert_eq!(kept[0][0].as_deref(), Some("2"));
    assert_eq!(kept[0][1].as_deref(), Some("2"));

    assert!(migrate(false)[0].renamed.is_empty());
    assert_eq!(columns(), after);

    // The next run in the same mode takes the migrated table.
    *source.lock().unwrap() = vec![
        row(1, "one-newer", "2024-01-02"),
        row(3, "three", "2024-01-02"),
    ];
    run(&loaded, "run-2", &source).unwrap();
    let mut expected = if deduplicating {
        pairs(&[(1, "one-newer"), (2, "two"), (3, "three")])
    } else {
        pairs(&[(1, "one"), (1, "one-newer"), (2, "two"), (3, "three")])
    };
    expected.sort();
    let mut found = id_name(&world, "id, name");
    found.sort();
    assert_eq!(found, expected);
    let missing = world.rows(&format!(
        "SELECT COUNT(*) FROM {table} WHERE `{PAYLOAD_COLUMN}` IS NULL"
    ));
    assert_eq!(missing[0][0].as_deref(), Some("0"));
}

#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD"]
fn the_migration_renames_the_payload_column_and_is_idempotent() {
    migrate_a_table_made_by_a_run("migrate_append", "append", false);
    migrate_a_table_made_by_a_run("migrate_dedup", "append_deduped", true);
}
