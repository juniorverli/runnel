//! Run-level proofs for the SQL Server destination against a disposable loopback server.
//!
//! Every test is ignored by default and needs `RUNNEL_TEST_MSSQL_DISPOSABLE=1`,
//! `RUNNEL_TEST_MSSQL_PORT` and `RUNNEL_TEST_MSSQL_PASSWORD` (the account is `sa` of a throwaway
//! server). A fake HTTP transport stands in for the source, so nothing reaches beyond the loopback
//! server. Each test owns one database and drops it at its end.
//!
//! A small TCP relay sits between the destination and the server for the tests that kill a
//! connection: it forwards bytes untouched until it sees the batch that holds the `COMMIT` of the
//! publication transaction, then cuts the connection before the server hears it, or right after the
//! server has it and before the client can read the answer.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use runnel_core::commit::{RunFailure, RunManifest, TerminalStatus, run_outcome_state};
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
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

const PASSWORD_REFERENCE: &str = "env:RUNNEL_TEST_MSSQL_PASSWORD";

type RunResult = Result<(RunManifest, bool), RunFailure>;

fn password() -> String {
    std::env::var("RUNNEL_TEST_MSSQL_PASSWORD").expect("RUNNEL_TEST_MSSQL_PASSWORD")
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn server_port() -> u16 {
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

/// A blocking administrator on a connection of its own.
struct Admin {
    runtime: tokio::runtime::Runtime,
    client: Client<Compat<tokio::net::TcpStream>>,
}

fn admin() -> Admin {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut config = Config::new();
    config.host("127.0.0.1");
    config.port(server_port());
    config.encryption(EncryptionLevel::NotSupported);
    config.authentication(AuthMethod::sql_server("sa", password()));
    let client = runtime
        .block_on(async {
            let socket = tokio::net::TcpStream::connect(("127.0.0.1", server_port())).await?;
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

    /// Every cell as text (`NULL` is `None`); the query casts what it wants compared.
    fn rows(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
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
                    .map(|index| row.get::<&str, _>(index).map(str::to_owned))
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
fn source_yaml(
    properties: &Value,
    required: &[&str],
    incremental: bool,
    stream: &str,
    key: &str,
) -> String {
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
    primary_key: [{key_json}]
    records_path: [results]
{cursor}    schema:
      type: object
      properties: {properties}
      required: {required}
"#,
        stream_json = json!(stream),
        key_json = json!(key),
        properties = properties,
        required = json!(required),
    )
}

// ---- one test's world ------------------------------------------------------------------------

/// One database, one directory of documents, dropped at the end.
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
    /// The field the stream's rows are keyed on.
    key: String,
}

impl World {
    fn new(label: &str) -> Self {
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("runnel-mssqldest-{label}-{nonce}-{serial}"));
        std::fs::create_dir_all(&dir).unwrap();
        runnel_mssql::register().unwrap();
        runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
        let database: String = format!("t_{label}_{nonce}_{serial}")
            .chars()
            .take(100)
            .collect();
        admin().run(&format!("CREATE DATABASE [{database}]"));
        Self {
            database,
            dir,
            port: server_port(),
            extra: String::new(),
            pipeline_extra: String::new(),
            stream: "items".into(),
            key: "id".into(),
        }
    }

    fn table(&self, name: &str) -> String {
        format!("[{}].[dbo].[{}]", self.database, name.replace(']', "]]"))
    }

    /// Load a pipeline for the stream under `dir`, which a concurrent test shares only by
    /// database.
    fn try_load_in(
        &self,
        dir: &Path,
        mode: &str,
        properties: &Value,
        required: &[&str],
        incremental: bool,
        pipeline_id: &str,
    ) -> Result<runnel_core::ValidatedConfiguration, String> {
        std::fs::create_dir_all(dir).unwrap();
        let source = dir.join("source.yaml");
        let pipeline = dir.join("pipeline.yaml");
        let destination = dir.join("destination.yaml");
        std::fs::write(
            &source,
            source_yaml(properties, required, incremental, &self.stream, &self.key),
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
                "type: mssql\nhost: 127.0.0.1\nport: {}\ndatabase: {}\nusername: sa\npassword_secret: {PASSWORD_REFERENCE}\nssl_mode: disable\ntable_prefix: runnel\nwrite_mode: {mode}\n{}schema: {schema}\n",
                self.port, self.database, self.extra
            ),
        )
        .unwrap();
        fixture_pipeline::load(&source, &pipeline, &destination)
            .map_err(|failure| format!("{failure:?}"))
    }

    fn load_in(
        &self,
        dir: &Path,
        mode: &str,
        properties: &Value,
        required: &[&str],
        incremental: bool,
        pipeline_id: &str,
    ) -> runnel_core::ValidatedConfiguration {
        self.try_load_in(dir, mode, properties, required, incremental, pipeline_id)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure}"))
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
            "SELECT CAST(COUNT(*) AS varchar(10)) FROM [{}].sys.tables WHERE name = N'{}'",
            self.database,
            name.replace('\'', "''")
        ));
        rows[0][0].as_deref() == Some("1")
    }

    /// The rows of the control table whose object holds a run record.
    fn receipts(&self) -> usize {
        self.rows(&format!(
            "SELECT CAST(COUNT(*) AS varchar(10)) FROM {} WHERE CAST([bytes] AS varchar(max)) LIKE '%\"attempt_id\"%' AND CAST([bytes] AS varchar(max)) LIKE '%\"total_records\"%'",
            self.table("runnel_control_objects")
        ))[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap()
    }

    fn generation(&self) -> u64 {
        self.rows(&format!(
            "SELECT CAST([generation] AS varchar(20)) FROM {} WHERE [path] = HASHBYTES('SHA2_256', 'pipelines/items-pipeline/commit-pointer.json')",
            self.table("runnel_control_objects")
        ))
        .first()
        .and_then(|row| row[0].as_deref().and_then(|text| text.parse().ok()))
        .unwrap_or(0)
    }
}

impl Drop for World {
    fn drop(&mut self) {
        if let Ok(mut admin) = std::panic::catch_unwind(admin) {
            let database = self.database.clone();
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                admin.run(&format!(
                    "ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE IF EXISTS [{database}]"
                ));
            }));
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
    runnel_mssql::run(
        loaded,
        run_id,
        attempt,
        "owner",
        &limits(),
        60,
        &mut http,
        &mut Password,
        &mut SystemClock::default(),
        &NotCancelled,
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
            "SELECT CAST([id] AS varchar(40)), CAST([name] AS nvarchar(max)) FROM {} ORDER BY {order}",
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let armed = Arc::new(AtomicBool::new(true));
        let fired = Arc::new(AtomicBool::new(false));
        let reachable = Arc::new(AtomicBool::new(reachable_after_cut));
        let (armed_flag, fired_flag, reachable_flag) =
            (armed.clone(), fired.clone(), reachable.clone());
        // Every connection the relay carries. A server that cannot be reached after the cut is
        // unreachable for the connections already open as well as for new ones.
        let open: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { return };
                if let Ok(copy) = client.try_clone() {
                    open.lock().unwrap().push(copy);
                }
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
                    (open.clone(), reachable_flag.clone()),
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

/// One TDS packet: the eight byte header (type, status, length including the header, ...) and
/// its payload.
fn packet(stream: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut header = [0_u8; 8];
    stream.read_exact(&mut header)?;
    let len = (usize::from(header[2]) << 8) + usize::from(header[3]);
    if len < 8 {
        return Err(std::io::Error::other("short TDS packet"));
    }
    let mut packet = vec![0_u8; len];
    packet[..8].copy_from_slice(&header);
    stream.read_exact(&mut packet[8..])?;
    Ok(packet)
}

/// True for the SQL batch that commits the publication transaction. A batch is packet type 1 with
/// its text in UTF-16LE; no other batch of the destination holds a `COMMIT`.
fn is_commit_batch(bytes: &[u8]) -> bool {
    let needle: Vec<u8> = "COMMIT TRANSACTION"
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .collect();
    bytes[0] == 1 && bytes.windows(needle.len()).any(|window| window == needle)
}

fn relay_connection(
    client: TcpStream,
    server: TcpStream,
    cut: Cut,
    armed: Arc<AtomicBool>,
    fired: Arc<AtomicBool>,
    carried: (Arc<Mutex<Vec<TcpStream>>>, Arc<AtomicBool>),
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
    // Client to server, one TDS packet at a time; the publication transaction is the only batch that
    // sends `COMMIT TRANSACTION`.
    let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    std::thread::spawn(move || {
        while let Ok(bytes) = packet(&mut from) {
            if is_commit_batch(&bytes) && armed.swap(false, Ordering::SeqCst) {
                fired.store(true, Ordering::SeqCst);
                // Before the server hears the COMMIT, no connection of the run can reach it any more.
                if !carried.1.load(Ordering::SeqCst) {
                    for open in carried.0.lock().unwrap().iter() {
                        let _ = open.shutdown(Shutdown::Both);
                    }
                }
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
        ("database_failed", "RNL-MSSQL-DESTINATION-DATABASE-FAILED")
    );
    // SQL Server runs the table's creation inside the publication transaction, so the cut leaves
    // neither the table nor its rows.
    assert!(!world.table_exists("runnel_items"));
    assert_eq!(world.receipts(), 0, "no receipt of a commit");

    // The relay is spent: the next run goes through, and the rows arrive once.
    let (manifest, reused) = run(&loaded, "run-2", &source).unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key() {
    let mut world = World::new("cutafter");
    let relay = Relay::start(Cut::AfterCommitSent);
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
    assert_eq!(world.receipts(), 1);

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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
        "RNL-MSSQL-DESTINATION-DATABASE-FAILED"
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_reader_of_an_overwrite_sees_the_old_state_or_the_new_state_never_a_mixture() {
    // A reader under snapshot isolation that takes the rows and the pointer together, over and over
    // while an overwrite runs, only ever sees (old rows, old pointer) or (new rows, new pointer).
    let world = Arc::new(World::new("reader"));
    admin().run(&format!(
        "ALTER DATABASE [{}] SET ALLOW_SNAPSHOT_ISOLATION ON",
        world.database
    ));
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
                conn.run("SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION");
                let rows = conn.rows(&format!(
                    "SELECT CAST(COUNT(*) AS varchar(20)), ISNULL(CAST(MIN([name]) AS nvarchar(100)), N'none') FROM {}",
                    world.table("runnel_items")
                ));
                let generation = conn.rows(&format!(
                    "SELECT CAST([generation] AS varchar(20)) FROM {} WHERE [path] = HASHBYTES('SHA2_256', 'pipelines/items-pipeline/commit-pointer.json')",
                    world.table("runnel_control_objects")
                ));
                conn.run("COMMIT TRANSACTION");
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
    // No shadow, backup or journal table is left behind; the control table and the owner table have their one name each.
    let tables = world.rows(&format!(
        "SELECT name FROM [{}].sys.tables ORDER BY name",
        world.database
    ));
    assert_eq!(
        tables,
        vec![
            vec![Some("runnel_control_objects".to_owned())],
            vec![Some("runnel_items".to_owned())],
            vec![Some("runnel_table_owners".to_owned())]
        ]
    );
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn append_keeps_every_row_of_every_run_in_order() {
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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

// ---- the shared winner-rule fixture ----------------------------------------------------------

/// The fixture every deduplicating destination keeps: rows already in the table from an earlier
/// run, the rows of this run, and the `name` of each row that must remain per write mode.
const WINNER_PARITY_FIXTURE: &str =
    include_str!("../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

/// The `incremental` block of the source stream that declares the cursor of a fixture case. The
/// cursor reaches the destination as the stream's cursor field, and the destination ranks rows by
/// the typed column of that name (a `datetimeoffset(6)`, a `date` or a `bigint`).
fn parity_cursor_block(case: &Value) -> Value {
    let field = case["cursor"]["field"]
        .as_str()
        .expect("the case names its cursor field");
    match case["cursor"]["kind"].as_str() {
        Some("date-time") => json!({
            "cursor_field": field,
            "format": "%Y-%m-%dT%H:%M:%S.%fZ",
            "read_formats": ["%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S.%f%z"],
            "start": {"datetime": "2024-01-01T00:00:00Z", "format": "%Y-%m-%dT%H:%M:%S%z"}
        }),
        Some("date") => json!({
            "cursor_field": field,
            "format": "%Y-%m-%d",
            "start": "2024-01-01"
        }),
        Some("integer") => json!({
            "type": "incrementing_count",
            "cursor_field": field,
            "start": 0
        }),
        other => panic!("the fixture has a cursor kind this test does not know: {other:?}"),
    }
}

/// A source with one stream, `items`, keyed by `id`; `incremental` is the stream's cursor block, or
/// none for a stream without one.
fn parity_source_yaml(properties: &Value, incremental: Option<&Value>) -> String {
    let incremental =
        incremental.map_or_else(String::new, |block| format!("    incremental: {block}\n"));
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
  stream_names: ["items"]
streams:
  - name: "items"
    path: items
    primary_key: ["id"]
    records_path: [results]
{incremental}    schema:
      type: object
      properties: {properties}
      required: ["id", "name"]
"#
    )
}

/// Load the pipeline of one parity combination: the stream `items` into a table of the world's
/// database in `mode`, read as `incremental` for `append_deduped` and as `full_refresh` for
/// `overwrite_deduped`, which are the only source modes each of them accepts.
fn parity_load(
    world: &World,
    mode: &str,
    properties: &Value,
    incremental: Option<&Value>,
) -> Result<runnel_core::ValidatedConfiguration, String> {
    let sync_mode = if mode == "append_deduped" {
        "incremental"
    } else {
        "full_refresh"
    };
    let source = world.dir.join("source.yaml");
    let pipeline = world.dir.join("pipeline.yaml");
    let destination = world.dir.join("destination.yaml");
    std::fs::write(&source, parity_source_yaml(properties, incremental)).unwrap();
    std::fs::write(
        &pipeline,
        format!(
            "id: items-pipeline\nstreams:\n  - name: \"items\"\n    sync_mode: {sync_mode}\nconfig: {{}}\n"
        ),
    )
    .unwrap();
    let schema = json!({"type": "object", "properties": properties, "required": ["id", "name"]});
    std::fs::write(
        &destination,
        format!(
            "type: mssql\nhost: 127.0.0.1\nport: {}\ndatabase: {}\nusername: sa\npassword_secret: {PASSWORD_REFERENCE}\nssl_mode: disable\ntable_prefix: runnel\nwrite_mode: {mode}\nschema: {schema}\n",
            world.port, world.database
        ),
    )
    .unwrap();
    fixture_pipeline::load(&source, &pipeline, &destination)
        .map_err(|failure| format!("configuration invalid: {failure:?}"))
}

/// The `name` of every row left in a fresh table after the `committed` rows of a fixture case were
/// loaded as one run and its `current_run` rows as the next, in `mode`, sorted. With `with_cursor`
/// the stream declares the case's cursor field (typed in the table in both variants); without it
/// the stream declares none, and an `append_deduped` stream, which must be read as `incremental`,
/// keeps a token cursor that has no field to rank by.
fn parity_winners(case: &Value, mode: &str, with_cursor: bool) -> Result<Vec<String>, String> {
    let world = World::new("parity");
    let field = case["cursor"]["field"]
        .as_str()
        .expect("the case names its cursor field");
    let mut properties = plain_properties();
    properties[field] = case["cursor"]["gcs_schema"].clone();
    let incremental = if with_cursor {
        Some(parity_cursor_block(case))
    } else if mode == "append_deduped" {
        Some(json!({
            "type": "sync_token",
            "token_path": ["next_token"],
            "token_param": "token"
        }))
    } else {
        None
    };
    let loaded = parity_load(&world, mode, &properties, incremental.as_ref())?;
    let rows = |key: &str| {
        records(
            case[key]
                .as_array()
                .expect("the case lists its rows")
                .clone(),
        )
    };
    run(&loaded, "run-1", &rows("committed"))
        .map_err(|failure| format!("the run of the committed rows failed: {failure:?}"))?;
    run(&loaded, "run-2", &rows("current_run"))
        .map_err(|failure| format!("the run of the current rows failed: {failure:?}"))?;
    let mut names: Vec<String> = world
        .rows(&format!(
            "SELECT CAST([name] AS nvarchar(max)) FROM {}",
            world.table("runnel_items")
        ))
        .into_iter()
        .map(|row| row[0].clone().expect("a row has a name"))
        .collect();
    names.sort();
    Ok(names)
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn the_winner_of_each_key_follows_the_shared_parity_fixture() {
    let fixture: Value =
        serde_json::from_str(WINNER_PARITY_FIXTURE).expect("the parity fixture is JSON");
    let cases = fixture["cases"]
        .as_array()
        .expect("the fixture lists cases");
    assert!(!cases.is_empty(), "the parity fixture has no case");
    let mut checked = 0;
    let mut problems = Vec::new();
    for case in cases {
        let name = case["name"].as_str().expect("a case has a name");
        for mode in ["append_deduped", "overwrite_deduped"] {
            for (variant, with_cursor) in [("with_cursor", true), ("without_cursor", false)] {
                let mut expected: Vec<String> = case["winners"][mode][variant]
                    .as_array()
                    .expect("the case lists the winners of each mode and variant")
                    .iter()
                    .map(|winner| winner.as_str().expect("a winner is a name").to_owned())
                    .collect();
                expected.sort();
                checked += 1;
                match parity_winners(case, mode, with_cursor) {
                    Ok(actual) if actual == expected => {}
                    Ok(actual) => problems.push(format!(
                        "case {name}, {mode}, {variant}: the table holds {actual:?}, the fixture expects {expected:?}"
                    )),
                    Err(reason) => problems.push(format!(
                        "case {name}, {mode}, {variant}: {reason} (the fixture expects {expected:?})"
                    )),
                }
            }
        }
    }
    assert_eq!(
        checked,
        4 * cases.len(),
        "every case is checked in both modes, with and without a cursor"
    );
    assert!(
        problems.is_empty(),
        "{} of {checked} combinations differ from the fixture:\n{}",
        problems.len(),
        problems.join("\n")
    );
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn no_mode_leaves_a_column_of_its_own_in_the_final_table() {
    for mode in ["append", "overwrite", "overwrite_deduped", "append_deduped"] {
        let world = World::new("nocolumn");
        let incremental = mode == "append_deduped";
        let properties = if incremental {
            cursor_properties()
        } else {
            plain_properties()
        };
        let loaded = world.load(mode, &properties, &["id"], incremental);
        let good = if incremental {
            dated(1, "kept", "2024-01-02")
        } else {
            record(1, "kept")
        };
        run(&loaded, "run-1", &records(vec![good])).unwrap();
        let columns: std::collections::BTreeSet<String> = world
            .rows(&format!(
                "SELECT [name] FROM [{}].sys.columns WHERE [object_id] = OBJECT_ID('{}')",
                world.database,
                world.table("runnel_items").replace('\'', "''")
            ))
            .into_iter()
            .map(|row| row[0].clone().unwrap())
            .collect();
        let mut expected: std::collections::BTreeSet<String> =
            ["id", "name"].into_iter().map(str::to_owned).collect();
        if incremental {
            expected.insert("updated_at".to_owned());
        }
        expected.insert(runnel_core::output_contract::PAYLOAD_COLUMN.to_owned());
        expected.extend(
            runnel_core::output_contract::CONTROL_COLUMNS
                .iter()
                .map(|column| column.name.to_owned()),
        );
        assert_eq!(columns, expected, "{mode}");
    }
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_text_key_matches_exactly_by_case_and_trailing_space() {
    let mut world = World::new("textkey");
    world.key = "code".into();
    let properties = json!({
        "code": {"type": "string"},
        "name": {"type": "string"},
        "updated_at": {"type": "string", "format": "date"}
    });
    let loaded = world.load("append_deduped", &properties, &["code"], true);
    let row =
        |code: &str, name: &str| json!({"code": code, "name": name, "updated_at": "2024-01-02"});
    let source = records(vec![
        row("A", "upper"),
        row("a", "lower"),
        row("a ", "space"),
    ]);
    run(&loaded, "run-1", &source).unwrap();
    let names = |world: &World| -> Vec<(String, String)> {
        world
            .rows(&format!(
                "SELECT CAST([code] AS nvarchar(max)), CAST([name] AS nvarchar(max)) FROM {} ORDER BY [name]",
                world.table("runnel_items")
            ))
            .into_iter()
            .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
            .collect()
    };
    let pair = |code: &str, name: &str| (code.to_owned(), name.to_owned());
    assert_eq!(
        names(&world),
        [pair("a", "lower"), pair("a ", "space"), pair("A", "upper")]
    );
    // A later run changes the row of the key it carries and no other.
    *source.lock().unwrap() =
        vec![json!({"code": "a", "name": "lower-later", "updated_at": "2024-01-03"})];
    run(&loaded, "run-2", &source).unwrap();
    assert_eq!(
        names(&world),
        [
            pair("a", "lower-later"),
            pair("a ", "space"),
            pair("A", "upper")
        ]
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
    runnel_mssql::run(
        loaded,
        run_id,
        &format!("attempt-{run_id}"),
        "owner",
        &Limits {
            partitions,
            ..limits()
        },
        60,
        http,
        &mut Password,
        &mut SystemClock::default(),
        &NotCancelled,
    )
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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
        "raw": {"type": ["string", "null"], "contentEncoding": "base64"},
        "note": {"type": ["string", "null"]}
    });
    let loaded = world.load("overwrite", &properties, &["id", "name"], false);
    let full = json!({
        "id": 9_007_199_254_740_991_i64,
        "name": "tab\there \\ back\nline \u{1F600} 'quote' nul\u{0}here ]; --",
        "price": 0.1,
        "exact": 12345.6789,
        "active": false,
        "born": "2024-02-29",
        "seen_at": "2024-05-06T07:08:09.123456+02:00",
        "local_at": "2024-05-06T07:08:09.5",
        "tags": ["a", "b"],
        "meta": {"k": [1, {"z": null}]},
        "raw": "AAEC/w==",
        "note": null,
        "undeclared": {"deep": [true, null, 3]},
        "other_undeclared": "text"
    });
    let sparse = json!({"id": 2, "name": "sparse"});
    run(&loaded, "run-1", &records(vec![full, sparse])).unwrap();
    let rows = world.rows(&format!(
        "SELECT CAST([id] AS varchar(40)), CAST([name] AS nvarchar(max)), CONVERT(varchar(60), [price]), \
         CONVERT(varchar(60), [exact]), CAST([active] AS varchar(5)), CONVERT(varchar(10), [born], 23), \
         CONVERT(varchar(40), SWITCHOFFSET([seen_at], '+00:00'), 126), CONVERT(varchar(40), [local_at], 126), \
         CAST([tags] AS nvarchar(max)), CAST([meta] AS nvarchar(max)), CONVERT(varchar(100), [raw], 2), \
         CAST([note] AS nvarchar(max)), CAST(JSON_VALUE([_runnel_record_json], '$.other_undeclared') AS nvarchar(100)), \
         CAST(JSON_QUERY([_runnel_record_json], '$.undeclared') AS nvarchar(max)) \
         FROM {} ORDER BY [id]",
        world.table("runnel_items")
    ));
    let sparse_row: Vec<Option<String>> = rows[0].clone();
    let mut expected_sparse: Vec<Option<String>> = vec![None; 14];
    expected_sparse[0] = Some("2".into());
    expected_sparse[1] = Some("sparse".into());
    assert_eq!(sparse_row, expected_sparse);
    let full_row = &rows[1];
    assert_eq!(full_row[0].as_deref(), Some("9007199254740991"));
    assert_eq!(
        full_row[1].as_deref(),
        Some("tab\there \\ back\nline \u{1F600} 'quote' nul\u{0}here ]; --")
    );
    assert_eq!(full_row[2].as_deref(), Some("0.100000000"));
    assert_eq!(full_row[3].as_deref(), Some("12345.6789"));
    assert_eq!(full_row[4].as_deref(), Some("0"));
    assert_eq!(full_row[5].as_deref(), Some("2024-02-29"));
    // A zoned timestamp keeps its instant, to the microsecond.
    assert_eq!(
        full_row[6].as_deref(),
        Some("2024-05-06T05:08:09.123456+00:00")
    );
    // A local timestamp keeps its wall clock.
    assert_eq!(full_row[7].as_deref(), Some("2024-05-06T07:08:09.500000"));
    assert_eq!(full_row[8].as_deref(), Some("[\"a\",\"b\"]"));
    assert_eq!(full_row[9].as_deref(), Some("{\"k\":[1,{\"z\":null}]}"));
    assert_eq!(full_row[10].as_deref(), Some("000102FF"));
    assert_eq!(full_row[11], None);
    // Fields the schema does not declare stay in the record kept beside the columns.
    assert_eq!(full_row[12].as_deref(), Some("text"));
    assert_eq!(full_row[13].as_deref(), Some("{\"deep\":[true,null,3]}"));
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_decimal_that_does_not_fit_is_refused_and_nothing_is_written() {
    let world = World::new("decimal");
    let properties = json!({
        "id": {"type": "integer"},
        "exact": {"type": "number", "format": "decimal", "x-runnel-precision": 6, "x-runnel-scale": 2}
    });
    let loaded = world.load("overwrite", &properties, &["id", "exact"], false);
    run(
        &loaded,
        "run-1",
        &records(vec![json!({"id": 1, "exact": 1234.56})]),
    )
    .unwrap();
    let refused = refusal(run(
        &loaded,
        "run-2",
        &records(vec![json!({"id": 2, "exact": 1234.567})]),
    ));
    assert_ne!(refused.code, "commit_outcome_unknown");
    assert_eq!(
        world.rows(&format!(
            "SELECT CAST([id] AS varchar(10)), CONVERT(varchar(20), [exact]) FROM {}",
            world.table("runnel_items")
        )),
        vec![vec![Some("1".to_owned()), Some("1234.56".to_owned())]]
    );
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn hostile_column_and_stream_names_are_data_not_syntax() {
    let mut world = World::new("hostile");
    world.stream = "weird ] name; DROP TABLE x; --".into();
    let properties = json!({
        "id": {"type": "integer"},
        "q]; --": {"type": "string"},
        "space name": {"type": "string"},
        "[bracket]": {"type": "string"},
        "k\u{fc}\u{f1}i": {"type": "string"}
    });
    let loaded = world.load("overwrite", &properties, &["id"], false);
    let row =
        json!({"id": 1, "q]; --": "a", "space name": "b", "[bracket]": "c", "k\u{fc}\u{f1}i": "d"});
    run(&loaded, "run-1", &records(vec![row])).unwrap();
    let table = format!("runnel_{}", world.stream);
    assert!(world.table_exists(&table));
    let rows = world.rows(&format!(
        "SELECT CAST([id] AS varchar(10)), CAST([q]]; --] AS nvarchar(10)), CAST([space name] AS nvarchar(10)), CAST([[bracket]]] AS nvarchar(10)), CAST([k\u{fc}\u{f1}i] AS nvarchar(10)) FROM {}",
        world.table(&table)
    ));
    assert_eq!(
        rows,
        vec![vec![
            Some("1".to_owned()),
            Some("a".to_owned()),
            Some("b".to_owned()),
            Some("c".to_owned()),
            Some("d".to_owned())
        ]]
    );
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_column_named_like_a_control_column_is_refused_before_any_run() {
    let world = World::new("reserved");
    let properties = json!({"id": {"type": "integer"}, "_runnel_record_json": {"type": "string"}});
    let result = world.try_load_in(
        &world.dir.clone(),
        "overwrite",
        &properties,
        &["id"],
        false,
        "items-pipeline",
    );
    assert!(result.is_err(), "a reserved column name must not load");
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn an_overlong_table_name_is_refused_without_touching_the_database() {
    let mut world = World::new("overlong");
    world.stream = "s".repeat(200);
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    let refused = refusal(run(&loaded, "run-1", &records(vec![record(1, "one")])));
    assert_eq!(
        refused.diagnostic(),
        (
            "table_name_invalid",
            "RNL-MSSQL-DESTINATION-TABLE-NAME-INVALID"
        )
    );
    assert!(!world.table_exists(&format!("runnel_{}", world.stream)));
}

// ---- schema, ownership and refusals ----------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn an_added_column_is_added_to_the_table_and_old_rows_hold_null() {
    let world = World::new("evolve");
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "one")])).unwrap();
    let wider = json!({"id": {"type": "integer"}, "name": {"type": "string"}, "extra": {"type": ["string", "null"]}});
    let loaded = world.load("append", &wider, &["id", "name"], false);
    run(
        &loaded,
        "run-2",
        &records(vec![json!({"id": 2, "name": "two", "extra": "x"})]),
    )
    .unwrap();
    assert_eq!(
        world.rows(&format!(
            "SELECT CAST([id] AS varchar(10)), CAST([extra] AS nvarchar(10)) FROM {} ORDER BY [id]",
            world.table("runnel_items")
        )),
        vec![
            vec![Some("1".to_owned()), None],
            vec![Some("2".to_owned()), Some("x".to_owned())]
        ]
    );
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_column_whose_type_changes_is_refused_and_the_table_stays_as_it_was() {
    let world = World::new("retype");
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "one")])).unwrap();
    let retyped = json!({"id": {"type": "integer"}, "name": {"type": "integer"}});
    let loaded = world.load("append", &retyped, &["id", "name"], false);
    let refused = refusal(run(
        &loaded,
        "run-2",
        &records(vec![json!({"id": 2, "name": 5})]),
    ));
    assert_ne!(refused.code, "commit_outcome_unknown");
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one")]));
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_table_of_another_owner_is_refused_and_left_alone() {
    let world = World::new("foreign");
    let mut admin = admin();
    admin.run(&format!(
        "CREATE TABLE {} ([id] bigint NULL, [name] nvarchar(max) NULL); INSERT INTO {} VALUES (99, N'theirs')",
        world.table("runnel_items"),
        world.table("runnel_items")
    ));
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    let refused = refusal(run(&loaded, "run-1", &records(vec![record(1, "one")])));
    assert_eq!(
        refused.diagnostic(),
        ("table_not_owned", "RNL-MSSQL-DESTINATION-TABLE-NOT-OWNED")
    );
    assert_eq!(id_name(&world, "id"), pairs(&[(99, "theirs")]));
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn reject_empty_overwrite_keeps_the_previous_rows() {
    let mut world = World::new("emptyow");
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "one")])).unwrap();
    let refused = refusal(run(&loaded, "run-2", &records(vec![])));
    assert_eq!(refused.code, "empty_overwrite_rejected");
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one")]));

    world.extra = "reject_empty_overwrite: false\n".into();
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-3", &records(vec![])).unwrap();
    assert!(id_name(&world, "id").is_empty());
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn a_run_reports_its_table_and_record_count_in_the_manifest() {
    let world = World::new("manifest");
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let (manifest, _) = run(
        &loaded,
        "run-1",
        &records(vec![record(1, "one"), record(2, "two")]),
    )
    .unwrap();
    let output = &manifest.external_outputs[0];
    assert_eq!(output.target.dataset, "dbo");
    assert_eq!(output.target.table, "runnel_items");
    assert_eq!(output.records, 2);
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

/// The rows of a table as the conformance test reads them: every column by name, a timestamp as
/// microseconds since the epoch, a JSON column as the parsed value.
fn contract_rows(
    world: &World,
    table: &str,
) -> Vec<runnel_core::output_contract::conformance::NormalizedRow> {
    let visible = world
        .rows(&format!(
            "SELECT [name] FROM [{}].sys.columns WHERE [object_id] = OBJECT_ID('{}')",
            world.database,
            world.table(table).replace('\'', "''")
        ))
        .into_iter()
        .map(|row| row[0].clone().unwrap())
        .collect::<Vec<_>>();
    let rows = world.rows(&format!(
        "SELECT CAST([id] AS varchar(40)), CAST([name] AS nvarchar(max)), CAST([_runnel_record_json] AS nvarchar(max)), \
         CAST([_runnel_raw_id] AS varchar(64)), \
         CAST(DATEDIFF_BIG(MICROSECOND, '1970-01-01T00:00:00+00:00', [_runnel_extracted_at]) AS varchar(40)), \
         CAST([_runnel_generation_id] AS varchar(40)), CAST([_runnel_metadata_json] AS nvarchar(max)), \
         CAST(DATEDIFF_BIG(MICROSECOND, '1970-01-01T00:00:00+00:00', [_runnel_loaded_at]) AS varchar(40)) FROM {}",
        world.table(table)
    ));
    let text = |cell: &Option<String>| cell.clone().map_or(Value::Null, Value::String);
    let parsed = |cell: &Option<String>| {
        cell.as_deref()
            .map_or(Value::Null, |text| serde_json::from_str(text).unwrap())
    };
    rows.into_iter()
        .map(|row| {
            let mut columns = BTreeMap::new();
            columns.insert("id".to_owned(), parsed(&row[0]));
            columns.insert("name".to_owned(), text(&row[1]));
            columns.insert("_runnel_record_json".to_owned(), parsed(&row[2]));
            columns.insert("_runnel_raw_id".to_owned(), text(&row[3]));
            columns.insert("_runnel_extracted_at".to_owned(), parsed(&row[4]));
            columns.insert("_runnel_generation_id".to_owned(), parsed(&row[5]));
            columns.insert("_runnel_metadata_json".to_owned(), parsed(&row[6]));
            columns.insert("_runnel_loaded_at".to_owned(), parsed(&row[7]));
            // A column the contract does not name shows up and fails the check.
            for name in &visible {
                columns.entry(name.clone()).or_insert(Value::Null);
            }
            runnel_core::output_contract::conformance::normalized(columns)
        })
        .collect()
}

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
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

// ---- the migration to the current output contract version -------------------------------------

#[test]
#[ignore = "needs a disposable loopback SQL Server: RUNNEL_TEST_MSSQL_DISPOSABLE=1, RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD"]
fn the_migration_renames_the_payload_column_and_is_idempotent() {
    use runnel_core::destinations::{ContractRenameRequest, DestinationRuntime};
    use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
    let renames: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];
    let world = World::new("migrate");
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "one")])).unwrap();
    // The table a run of the earlier contract version left. Its payload column has the old name
    // and, as every JSON column of a table Runnel made, an unnamed column-level check
    // `CHECK (ISJSON(N'[' + [col] + N']') = 1)`; SQL Server refuses to rename a column under that
    // check (error 15336), so the old column is made the way version 2 made it, with
    // `ALTER TABLE ... ADD` and the check inline (the definition `Column::definition` writes), the
    // values are copied and the new column is dropped with its check. The owners table registers
    // the layout of the table with the column names in it, so the registration is put back as well.
    let in_database = |sql: &str| {
        admin().run(&format!(
            "EXEC [{}].dbo.sp_executesql N'{}'",
            world.database,
            sql.replace('\'', "''")
        ));
    };
    let checks_of = |column: &str| {
        world.rows(&format!(
            "SELECT cc.name, cc.definition, CAST(cc.is_disabled AS varchar(1)), CAST(cc.is_not_trusted AS varchar(1)) \
             FROM [{db}].sys.check_constraints cc JOIN [{db}].sys.columns c \
               ON c.object_id = cc.parent_object_id AND c.column_id = cc.parent_column_id \
             WHERE cc.parent_object_id = OBJECT_ID(N'[{db}].[dbo].[runnel_items]') AND c.name = N'{column}'",
            db = world.database
        ))
    };
    let new_checks = checks_of(PAYLOAD_COLUMN);
    assert_eq!(
        new_checks.len(),
        1,
        "a fresh table has one check on the payload column"
    );
    in_database(&format!(
        "ALTER TABLE [dbo].[runnel_items] ADD [{RETIRED_PAYLOAD_COLUMN}] nvarchar(max) NULL CHECK (ISJSON(N'[' + [{RETIRED_PAYLOAD_COLUMN}] + N']') = 1)"
    ));
    in_database(&format!(
        "UPDATE [dbo].[runnel_items] SET [{RETIRED_PAYLOAD_COLUMN}] = [{PAYLOAD_COLUMN}]"
    ));
    in_database(&format!(
        "ALTER TABLE [dbo].[runnel_items] DROP CONSTRAINT [{}]",
        new_checks[0][0].clone().unwrap().replace(']', "]]")
    ));
    in_database(&format!(
        "ALTER TABLE [dbo].[runnel_items] DROP COLUMN [{PAYLOAD_COLUMN}]"
    ));
    in_database(&format!(
        "UPDATE [dbo].[runnel_table_owners] SET [layout] = REPLACE([layout], N'\"{PAYLOAD_COLUMN}\"', N'\"{RETIRED_PAYLOAD_COLUMN}\"')"
    ));
    let registered = || {
        world.rows(&format!(
            "SELECT CAST(CHARINDEX(N'\"{RETIRED_PAYLOAD_COLUMN}\"', [layout]) AS varchar(10)), \
                    CAST(CHARINDEX(N'\"{PAYLOAD_COLUMN}\"', [layout]) AS varchar(10)) \
             FROM [{}].[dbo].[runnel_table_owners]",
            world.database
        ))
    };
    let old_checks = checks_of(RETIRED_PAYLOAD_COLUMN);
    assert_eq!(
        old_checks.len(),
        1,
        "the version 2 table has its check on the old column"
    );
    assert_ne!(registered()[0][0].as_deref(), Some("0"));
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
    let try_migrate = |dry_run: bool| {
        runnel_mssql::MssqlRuntime.rename_contract_columns(ContractRenameRequest {
            loaded: &loaded,
            secrets: &mut Password,
            control_database: None,
            tables: &tables,
            renames,
            dry_run,
        })
    };
    let migrate = |dry_run: bool| try_migrate(dry_run).unwrap();
    let columns = || {
        world
            .rows(&format!(
                "SELECT c.name FROM [{}].sys.columns c JOIN [{}].sys.tables t ON t.object_id = c.object_id WHERE t.name = N'runnel_items'",
                world.database, world.database
            ))
            .into_iter()
            .map(|row| row[0].clone().unwrap())
            .collect::<Vec<_>>()
    };

    // A dependency Runnel does not know how to make again stops the migration before anything
    // changes, a dry run included, and nothing is dropped.
    in_database(&format!(
        "ALTER TABLE [dbo].[runnel_items] ADD CONSTRAINT [ck_other] CHECK (LEN([{RETIRED_PAYLOAD_COLUMN}]) >= 0)"
    ));
    for dry_run in [true, false] {
        assert_eq!(
            try_migrate(dry_run).unwrap_err(),
            "migrate_column_dependency"
        );
    }
    assert!(columns().iter().any(|name| name == RETIRED_PAYLOAD_COLUMN));
    let naming_old = world.rows(&format!(
        "SELECT CAST(COUNT(*) AS varchar(10)) FROM [{db}].sys.check_constraints \
         WHERE parent_object_id = OBJECT_ID(N'[{db}].[dbo].[runnel_items]') \
           AND CHARINDEX(N'[{RETIRED_PAYLOAD_COLUMN}]', definition) > 0",
        db = world.database
    ));
    assert_eq!(naming_old[0][0].as_deref(), Some("2"));
    in_database("ALTER TABLE [dbo].[runnel_items] DROP CONSTRAINT [ck_other]");

    let planned = migrate(true);
    assert_eq!(planned[0].renamed.len(), 1);
    assert!(planned[1].missing);
    assert!(columns().iter().any(|name| name == RETIRED_PAYLOAD_COLUMN));

    let applied = migrate(false);
    assert_eq!(applied[0].renamed.len(), 1);
    let names = columns();
    assert!(names.iter().any(|name| name == PAYLOAD_COLUMN));
    assert!(!names.iter().any(|name| name == RETIRED_PAYLOAD_COLUMN));
    let kept = world.rows(&format!(
        "SELECT CAST(COUNT(*) AS varchar(10)) FROM {}",
        world.table("runnel_items")
    ));
    assert_eq!(kept[0][0].as_deref(), Some("1"));

    // The table ends as one a fresh run makes: one check on the new column, enforced and
    // validated against the rows, none on the old name, under the name it had.
    assert!(checks_of(RETIRED_PAYLOAD_COLUMN).is_empty());
    let checks = checks_of(PAYLOAD_COLUMN);
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0][0], old_checks[0][0]);
    assert!(
        checks[0][1]
            .as_deref()
            .is_some_and(|definition| definition.contains(&format!("[{PAYLOAD_COLUMN}]"))),
        "{checks:?}"
    );
    assert_eq!(checks[0][2].as_deref(), Some("0"), "the check is enabled");
    assert_eq!(checks[0][3].as_deref(), Some("0"), "the check is trusted");
    // The registration of the table names the column as a run of this version does.
    let registration = registered();
    assert_eq!(registration[0][0].as_deref(), Some("0"));
    assert_ne!(registration[0][1].as_deref(), Some("0"));

    assert!(migrate(false)[0].renamed.is_empty());
    assert_eq!(checks_of(PAYLOAD_COLUMN).len(), 1);

    // The next run takes the migrated table: its layout is the registered one.
    run(&loaded, "run-2", &records(vec![record(2, "two")])).unwrap();
    let rows = world.rows(&format!(
        "SELECT CAST(COUNT(*) AS varchar(10)) FROM {}",
        world.table("runnel_items")
    ));
    assert_eq!(rows[0][0].as_deref(), Some("2"));
}
