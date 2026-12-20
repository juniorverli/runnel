//! Run-level proofs for the PostgreSQL destination against a disposable loopback server.
//!
//! Every test is ignored by default and needs `RUNNEL_TEST_POSTGRES_DISPOSABLE=1` and
//! `RUNNEL_TEST_POSTGRES_PORT`, the same fixture the source tests use. A fake HTTP transport
//! stands in for the source, so no test reaches the network beyond the loopback server. Each test
//! owns one PostgreSQL schema and drops it at its end.
//!
//! A small TCP relay sits between the destination and the server for the tests that kill a
//! connection: it forwards bytes untouched until it sees the `COMMIT` of the publication
//! transaction, then cuts the connection before the server hears it, or right after the server has
//! it and before the client can read the answer.
#![cfg(feature = "destination")]

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use runnel_core::commit::{
    CommitControlPort, RunFailure, RunManifest, TerminalStatus, run_outcome_state,
};
use runnel_core::execution::{
    CancellationPort, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort,
    SecretValue, SystemClock,
};
use runnel_postgres::destination::{
    DestinationConfig, PgControlStore, postgres_run_lease_policy, register_destination,
    run_postgres_with_ports,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

const PASSWORD_REFERENCE: &str = "env:RUNNEL_TEST_PG_PASSWORD";

/// The fixture password: `RUNNEL_TEST_POSTGRES_PASSWORD` when the fixture sets one (the local
/// script generates it for each run), the hosted fixture's fixed value otherwise.
fn password() -> String {
    std::env::var("RUNNEL_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "runnel-test".to_owned())
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn server_port() -> u16 {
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
        .expect("connect to the disposable server")
}

fn admin() -> postgres::Client {
    connect(server_port())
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
fn source_yaml(properties: &Value, required: &[&str], incremental: bool) -> String {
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
    source_yaml_with(properties, required, cursor)
}

/// The same source with the stream's `incremental` block given as written (indented four spaces,
/// each line ending in a newline), or none.
fn source_yaml_with(properties: &Value, required: &[&str], cursor: &str) -> String {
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
  stream_names: [items]
streams:
  - name: items
    path: items
    primary_key: [id]
    records_path: [results]
{cursor}    schema:
      type: object
      properties: {properties}
      required: {required}
"#,
        properties = properties,
        required = json!(required),
    )
}

// ---- one test's world ------------------------------------------------------------------------

/// One PostgreSQL schema, one directory of documents, dropped at the end.
struct World {
    schema: String,
    dir: PathBuf,
    /// The port the destination is told to use: the server's, or a relay's.
    port: u16,
    /// Further lines of the destination document, each ending in a newline.
    extra: String,
    /// Further lines of the pipeline document before its streams, each ending in a newline.
    pipeline_extra: String,
}

impl World {
    fn new(label: &str) -> Self {
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("runnel-pgdest-{label}-{nonce}-{serial}"));
        std::fs::create_dir_all(&dir).unwrap();
        register_destination().unwrap();
        runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
        Self {
            schema: format!("t_{label}_{nonce}_{serial}")
                .chars()
                .take(60)
                .collect(),
            dir,
            port: server_port(),
            extra: String::new(),
            pipeline_extra: String::new(),
        }
    }

    fn table(&self, name: &str) -> String {
        format!("\"{}\".\"{}\"", self.schema, name)
    }

    fn destination_config(&self, mode: &str, schema: &Value) -> DestinationConfig {
        DestinationConfig::parse(&json!({
            "type": "postgres",
            "host": "127.0.0.1",
            "port": self.port,
            "database": "runnel_test",
            "username": "runnel_test",
            "password_secret": PASSWORD_REFERENCE,
            "ssl_mode": "disable",
            "target_schema": self.schema,
            "table_prefix": "runnel",
            "write_mode": mode,
            "schema": schema,
        }))
        .expect("destination document")
    }

    /// Load a pipeline for the `items` stream under `dir`, which a concurrent test shares only
    /// by schema.
    fn load_in(
        &self,
        dir: &Path,
        mode: &str,
        properties: &Value,
        required: &[&str],
        incremental: bool,
    ) -> runnel_core::ValidatedConfiguration {
        let sync_mode = if incremental {
            "incremental"
        } else {
            "full_refresh"
        };
        self.load_source_in(
            dir,
            mode,
            properties,
            required,
            &source_yaml(properties, required, incremental),
            sync_mode,
        )
    }

    /// Load a pipeline for the `items` stream under `dir` over the given source document, read in
    /// `sync_mode`.
    fn load_source_in(
        &self,
        dir: &Path,
        mode: &str,
        properties: &Value,
        required: &[&str],
        source_document: &str,
        sync_mode: &str,
    ) -> runnel_core::ValidatedConfiguration {
        std::fs::create_dir_all(dir).unwrap();
        let source = dir.join("source.yaml");
        let pipeline = dir.join("pipeline.yaml");
        let destination = dir.join("destination.yaml");
        std::fs::write(&source, source_document).unwrap();
        std::fs::write(
            &pipeline,
            format!(
                "id: items-pipeline\n{}streams:\n  - name: items\n    sync_mode: {sync_mode}\nconfig: {{}}\n",
                self.pipeline_extra
            ),
        )
        .unwrap();
        let schema = json!({"type": "object", "properties": properties, "required": required});
        std::fs::write(
            &destination,
            format!(
                "type: postgres\nhost: 127.0.0.1\nport: {}\ndatabase: runnel_test\nusername: runnel_test\npassword_secret: {PASSWORD_REFERENCE}\nssl_mode: disable\ntarget_schema: {}\ntable_prefix: runnel\nwrite_mode: {mode}\n{}schema: {schema}\n",
                self.port, self.schema, self.extra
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
        self.load_in(&self.dir.clone(), mode, properties, required, incremental)
    }

    fn rows(&self, sql_tail: &str) -> Vec<Vec<Option<String>>> {
        let mut client = admin();
        client
            .query(sql_tail, &[])
            .unwrap_or_else(|error| panic!("{sql_tail}: {error}"))
            .iter()
            .map(|row| {
                (0..row.len())
                    .map(|index| row.get::<_, Option<String>>(index))
                    .collect()
            })
            .collect()
    }

    fn table_exists(&self, name: &str) -> bool {
        let mut client = admin();
        client
            .query_one(
                "SELECT to_regclass($1::text) IS NOT NULL",
                &[&self.table(name)],
            )
            .unwrap()
            .get(0)
    }
}

impl Drop for World {
    fn drop(&mut self) {
        if let Ok(mut client) = postgres::Config::new()
            .host("127.0.0.1")
            .port(server_port())
            .user("runnel_test")
            .password(password())
            .dbname("runnel_test")
            .connect(postgres::NoTls)
        {
            let _ = client.batch_execute(&format!(
                "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
                self.schema
            ));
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
) -> Result<(RunManifest, bool), RunFailure> {
    requests.store(0, Ordering::SeqCst);
    let mut http = FakeHttp {
        records: source.clone(),
        requests: requests.clone(),
        delay,
    };
    run_postgres_with_ports(
        loaded,
        run_id,
        attempt,
        "owner",
        &limits(),
        &mut http,
        &mut Password,
        &mut SystemClock::default(),
        &NotCancelled,
        postgres_run_lease_policy(60).unwrap(),
    )
}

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
) -> Result<(RunManifest, bool), RunFailure> {
    run_postgres_with_ports(
        loaded,
        run_id,
        &format!("attempt-{run_id}"),
        "owner",
        &Limits {
            partitions,
            ..limits()
        },
        http,
        &mut Password,
        &mut SystemClock::default(),
        &NotCancelled,
        postgres_run_lease_policy(60).unwrap(),
    )
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    source: &Records,
) -> Result<(RunManifest, bool), RunFailure> {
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
fn refusal(result: Result<(RunManifest, bool), RunFailure>) -> Refusal {
    let (state, code) = run_outcome_state(&result);
    assert_eq!(state, "failed", "the run was expected to fail");
    let code = code.expect("a failed run carries a code").to_owned();
    let noted = runnel_core::sources::failure::take_failure()
        .map(|failure| (failure.step.to_owned(), failure.code));
    Refusal { code, noted }
}

impl Refusal {
    /// The registered diagnostic the run ended with, and the step it names.
    fn diagnostic(&self) -> (&str, &str) {
        let (step, code) = self.noted.as_ref().expect("the refusal noted its cause");
        (step.as_str(), code.as_str())
    }
}

fn id_name(world: &World, order: &str) -> Vec<(String, String)> {
    world
        .rows(&format!(
            "SELECT id::text, name FROM {} ORDER BY {order}",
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

// ---- the control table meets the store contract ----------------------------------------------

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn the_control_table_meets_the_store_contract() {
    let world = World::new("contract");
    let config = world.destination_config("append", &json!({"type": "object"}));
    let mut one = PgControlStore::connect(&config, &password()).unwrap();
    let mut two = PgControlStore::connect(&config, &password()).unwrap();
    let timeout = Duration::from_secs(10);

    // Create-only: the first write wins, the same bytes again are idempotent, other bytes fail.
    assert_eq!(
        one.create_immutable("a/b", b"1".to_vec(), timeout).unwrap(),
        1
    );
    assert_eq!(
        two.create_immutable("a/b", b"1".to_vec(), timeout).unwrap(),
        1
    );
    assert!(two.create_immutable("a/b", b"2".to_vec(), timeout).is_err());
    assert_eq!(one.read("a/b", timeout).unwrap().unwrap().bytes, b"1");

    // Compare-and-swap: of two writers that read the same generation exactly one wins.
    use runnel_core::commit::CasResult;
    assert_eq!(
        one.compare_and_swap("p", None, b"v1".to_vec(), timeout)
            .unwrap(),
        CasResult::Written { generation: 1 }
    );
    assert_eq!(
        two.compare_and_swap("p", None, b"x".to_vec(), timeout)
            .unwrap(),
        CasResult::Conflict
    );
    assert_eq!(
        one.compare_and_swap("p", Some(1), b"v2".to_vec(), timeout)
            .unwrap(),
        CasResult::Written { generation: 2 }
    );
    assert_eq!(
        two.compare_and_swap("p", Some(1), b"stale".to_vec(), timeout)
            .unwrap(),
        CasResult::Conflict
    );
    // A write is visible whole to the other handle, and a conflict changed nothing.
    let seen = two.read("p", timeout).unwrap().unwrap();
    assert_eq!((seen.generation, seen.bytes), (2, b"v2".to_vec()));
    // An absent object reads as absent.
    assert!(one.read("missing", timeout).unwrap().is_none());
    // A generation that was never written does not match.
    assert_eq!(
        one.compare_and_swap("p", Some(7), b"x".to_vec(), timeout)
            .unwrap(),
        CasResult::Conflict
    );
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn racing_compare_and_swaps_have_exactly_one_winner() {
    let world = World::new("racecas");
    let config = world.destination_config("append", &json!({"type": "object"}));
    let mut seed = PgControlStore::connect(&config, &password()).unwrap();
    let timeout = Duration::from_secs(10);
    seed.compare_and_swap("pointer", None, b"0".to_vec(), timeout)
        .unwrap();
    let barrier = Arc::new(Barrier::new(30));
    let winners = Arc::new(AtomicUsize::new(0));
    let handles: Vec<_> = (0..30)
        .map(|n| {
            let config = config.clone();
            let barrier = barrier.clone();
            let winners = winners.clone();
            std::thread::spawn(move || {
                let mut store = PgControlStore::connect(&config, &password()).unwrap();
                barrier.wait();
                let result = store
                    .compare_and_swap("pointer", Some(1), format!("w{n}").into_bytes(), timeout)
                    .unwrap();
                if matches!(result, runnel_core::commit::CasResult::Written { .. }) {
                    winners.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(winners.load(Ordering::SeqCst), 1);
    assert_eq!(
        seed.read("pointer", timeout).unwrap().unwrap().generation,
        2
    );
}

// ---- one writer ------------------------------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
                let loaded =
                    world.load_in(&dir, "append", &plain_properties(), &["id", "name"], false);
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
    // Exactly one run's rows, appended once.
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "one"), (2, "two"), (3, "three")])
    );
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
                    let loaded =
                        world.load_in(&dir, "append", &plain_properties(), &["id", "name"], false);
                    barrier.wait();
                    // The source holds the lease while both runs are in flight.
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
        // The one committer's rows, once.
        assert_eq!(
            id_name(&world, "id"),
            pairs(&[(1, "one"), (2, "two"), (3, "three")]),
            "round {round}"
        );
    }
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
    /// Whether the relay still cuts at the next publication `COMMIT`.
    armed: Arc<AtomicBool>,
    fired: Arc<AtomicBool>,
    /// While false and after the cut, the relay accepts a connection and drops it at once, so the
    /// run cannot ask the server what became of its `COMMIT`.
    reachable: Arc<AtomicBool>,
}

impl Relay {
    fn start(cut: Cut) -> Self {
        Self::start_with(cut, true)
    }

    /// A relay that forwards every run untouched until `arm` is called, so that a first run goes
    /// through and the cut falls on a later one.
    fn start_disarmed(cut: Cut) -> Self {
        let relay = Self::start_with(cut, true);
        relay.armed.store(false, Ordering::SeqCst);
        relay
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    /// A relay that stays unreachable after the cut until `reachable` is set.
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
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { return };
                if fired_flag.load(Ordering::SeqCst) && !reachable_flag.load(Ordering::SeqCst) {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                }
                let server = TcpStream::connect(("127.0.0.1", server_port())).unwrap();
                relay_connection(client, server, cut, armed_flag.clone(), fired_flag.clone());
            }
        });
        Self {
            port,
            armed,
            fired,
            reachable,
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn relay_connection(
    client: TcpStream,
    server: TcpStream,
    cut: Cut,
    armed: Arc<AtomicBool>,
    fired: Arc<AtomicBool>,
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
    // Client to server: the publication transaction announces itself with its first statement.
    let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    std::thread::spawn(move || {
        let mut buffer = [0_u8; 16 * 1024];
        let mut in_publication = false;
        while let Ok(read) = from.read(&mut buffer) {
            if read == 0 {
                break;
            }
            let chunk = &buffer[..read];
            in_publication |= find(chunk, b"SET LOCAL statement_timeout").is_some();
            if in_publication
                && let Some(at) = find(chunk, b"COMMIT\0")
                && armed.swap(false, Ordering::SeqCst)
            {
                fired.store(true, Ordering::SeqCst);
                // The simple-query frame is the tag `Q` and a four byte length before the text.
                let frame = at.saturating_sub(5);
                match cut {
                    Cut::BeforeCommit => {
                        let _ = to.write_all(&chunk[..frame]);
                        let _ = client.shutdown(Shutdown::Both);
                        let _ = server.shutdown(Shutdown::Both);
                    }
                    Cut::AfterCommitSent => {
                        // Silenced first: the answer must not race the cut.
                        silenced.store(true, Ordering::SeqCst);
                        let _ = to.write_all(&chunk[..at + 7]);
                        let _ = to.flush();
                        let _ = client.shutdown(Shutdown::Both);
                        // The server finishes the transaction it was handed; give it the time, then
                        // let the backend go.
                        std::thread::sleep(Duration::from_secs(2));
                        let _ = server.shutdown(Shutdown::Both);
                    }
                }
                return;
            }
            if to.write_all(chunk).is_err() {
                break;
            }
        }
        let _ = to.shutdown(Shutdown::Both);
    });
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_connection_killed_before_commit_leaves_no_rows_no_table_and_no_cursor() {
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
    // The server answered that the connection was gone before the COMMIT: the destination says
    // the database failed, and which step.
    assert_eq!(
        refused.diagnostic(),
        (
            "database_commit_failed",
            "RNL-POSTGRES-DESTINATION-DATABASE-FAILED"
        )
    );
    // The table was created in the transaction that never committed.
    assert!(!world.table_exists("runnel_items"));
    let pointer = world.rows(&format!(
        "SELECT path FROM {} WHERE path LIKE 'postgres-commits/%'",
        world.table("runnel_control_objects")
    ));
    assert!(
        pointer.is_empty(),
        "no terminal record of a commit: {pointer:?}"
    );

    // The relay is spent: the next run goes through, and the rows arrive once.
    let (manifest, reused) = run(&loaded, "run-2", &source).unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows() {
    let mut world = World::new("unknown");
    let relay = Relay::start_unreachable_after_cut(Cut::AfterCommitSent);
    world.port = relay.port;
    let source = records(vec![record(1, "one"), record(2, "two")]);
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let requests = Arc::new(AtomicUsize::new(0));

    // The COMMIT reached the server, the answer was lost, and the server cannot be asked again:
    // the run says it does not know, and records nothing that would say otherwise.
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
    let records_of_the_run = world.rows(&format!(
        "SELECT path FROM {} WHERE path LIKE 'postgres-commits/%'",
        world.table("runnel_control_objects")
    ));
    assert_eq!(records_of_the_run.len(), 1, "{records_of_the_run:?}");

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

// ---- the second run -------------------------------------------------------------------------
//
// A first run has committed. Each test then fails the second one in one way: the writer is killed
// before its COMMIT, the answer to its COMMIT is lost, or its schema changed. What the first run
// published stays whole, and the second run's rows arrive once or not at all.

fn commit_records(world: &World) -> usize {
    world
        .rows(&format!(
            "SELECT path FROM {} WHERE path LIKE 'postgres-commits/%'",
            world.table("runnel_control_objects")
        ))
        .len()
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_second_run_whose_writer_is_killed_leaves_the_first_run_whole_and_its_retry_adds_it_once() {
    let mut world = World::new("second_kill");
    let relay = Relay::start_disarmed(Cut::BeforeCommit);
    world.port = relay.port;
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    run(
        &loaded,
        "run-1",
        &records(vec![record(1, "one"), record(2, "two")]),
    )
    .unwrap();
    assert_eq!(commit_records(&world), 1);

    // The writer of the second run dies before the server hears its COMMIT.
    relay.arm();
    let second = records(vec![record(3, "three")]);
    let refused = refusal(run(&loaded, "run-2", &second));
    assert!(
        relay.fired.load(Ordering::SeqCst),
        "the relay never saw the COMMIT"
    );
    assert_ne!(refused.code, "commit_outcome_unknown");
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
    assert_eq!(
        commit_records(&world),
        1,
        "the killed run recorded no commit"
    );

    // A terminal failure is final for its key: the same key again returns the stored failure and
    // writes nothing (docs/operations/orchestrators.md, "Keys and retries").
    let (stored, reused) = run(&loaded, "run-2", &second).unwrap();
    assert!(reused);
    assert_eq!(stored.status, TerminalStatus::Failed);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
    assert_eq!(commit_records(&world), 1);

    // The retry takes a new key, with the relay spent: its rows arrive once, after the first run's.
    let (manifest, reused) = run(&loaded, "run-3", &second).unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "one"), (2, "two"), (3, "three")])
    );
    assert_eq!(commit_records(&world), 2);
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_second_run_whose_commit_answer_is_lost_is_settled_by_its_key_without_duplicates() {
    let mut world = World::new("second_lost");
    let relay = Relay::start_disarmed(Cut::AfterCommitSent);
    world.port = relay.port;
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    let requests = Arc::new(AtomicUsize::new(0));
    let first = records(vec![record(1, "one"), record(2, "two")]);
    run_with(
        &loaded,
        "run-1",
        "attempt-1",
        &first,
        &requests,
        Duration::ZERO,
    )
    .unwrap();

    // The server commits the second run and the client never hears: the run still ends well.
    relay.arm();
    let second = records(vec![record(3, "three")]);
    let (manifest, reused) = run_with(
        &loaded,
        "run-2",
        "attempt-2",
        &second,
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
    let all = pairs(&[(1, "one"), (2, "two"), (3, "three")]);
    assert_eq!(id_name(&world, "id"), all);

    // The same key again finds its record: it reads no source and writes nothing.
    let (again, reused) = run_with(
        &loaded,
        "run-2",
        "attempt-3",
        &second,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    assert!(reused);
    assert_eq!(again.run_id, manifest.run_id);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    assert_eq!(id_name(&world, "id"), all);
    assert_eq!(commit_records(&world), 2);
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_second_run_with_a_changed_schema_is_judged_against_the_first_before_anything_is_written() {
    let world = World::new("second_schema");
    let first = world.load("append", &plain_properties(), &["id", "name"], false);
    run(&first, "run-1", &records(vec![record(1, "one")])).unwrap();

    // The column `name` becomes an integer: refused, with the first run's table and record untouched.
    let retyped = json!({"id": {"type": "integer"}, "name": {"type": "integer"}});
    let changed = world.load("append", &retyped, &["id", "name"], false);
    let refused = refusal(run(
        &changed,
        "run-2",
        &records(vec![json!({"id": 2, "name": 2})]),
    ));
    assert_eq!(refused.diagnostic().1, "RNL-SCHEMA-DRIFT-BREAKING");
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one")]));
    assert_eq!(
        commit_records(&world),
        1,
        "the refused run recorded no commit"
    );

    // A terminal failure is final for its key: the same key returns the stored refusal and
    // writes nothing (docs/operations/orchestrators.md, "Keys and retries").
    let (stored, reused) = run(&first, "run-2", &records(vec![record(2, "two")])).unwrap();
    assert!(reused);
    assert_eq!(stored.status, TerminalStatus::Failed);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one")]));
    assert_eq!(commit_records(&world), 1);

    // A new key with the schema as it was: the run goes through and appends its row once.
    let (manifest, reused) = run(&first, "run-3", &records(vec![record(2, "two")])).unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "one"), (2, "two")]));
    assert_eq!(commit_records(&world), 2);
}

// ---- write modes, with exact contents --------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn overwrite_replaces_the_table_with_exactly_the_last_run() {
    let mut world = World::new("overwrite");
    world.extra = "reject_empty_overwrite: false\n".to_owned();
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(
        &loaded,
        "run-1",
        &records(vec![record(1, "a"), record(2, "b"), record(2, "b2")]),
    )
    .unwrap();
    assert_eq!(
        id_name(&world, "id, name"),
        pairs(&[(1, "a"), (2, "b"), (2, "b2")]),
        "overwrite without deduplication keeps every record of the run"
    );
    run(&loaded, "run-2", &records(vec![record(9, "z")])).unwrap();
    assert_eq!(id_name(&world, "id"), pairs(&[(9, "z")]));
    // An empty run empties the table: that is what overwrite means.
    run(&loaded, "run-3", &records(Vec::new())).unwrap();
    assert!(id_name(&world, "id").is_empty());
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn append_keeps_every_row_of_every_run() {
    let world = World::new("append");
    let loaded = world.load("append", &plain_properties(), &["id", "name"], false);
    run(
        &loaded,
        "run-1",
        &records(vec![record(1, "a"), record(2, "b")]),
    )
    .unwrap();
    run(
        &loaded,
        "run-2",
        &records(vec![record(2, "b-again"), record(3, "c")]),
    )
    .unwrap();
    // A final table has no row position: the rows are compared as a set.
    let mut rows = world
        .rows(&format!(
            "SELECT id::text, name FROM {}",
            world.table("runnel_items")
        ))
        .into_iter()
        .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
        .collect::<Vec<_>>();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            ("1".to_owned(), "a".to_owned()),
            ("2".to_owned(), "b".to_owned()),
            ("2".to_owned(), "b-again".to_owned()),
            ("3".to_owned(), "c".to_owned()),
        ]
    );
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn overwrite_deduped_keeps_the_latest_row_of_each_key_in_the_run() {
    let world = World::new("overdedup");
    let loaded = world.load(
        "overwrite_deduped",
        &plain_properties(),
        &["id", "name"],
        false,
    );
    run(
        &loaded,
        "run-1",
        &records(vec![
            record(1, "first"),
            record(2, "b"),
            record(1, "second"),
            record(3, "c"),
            record(1, "third"),
        ]),
    )
    .unwrap();
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "third"), (2, "b"), (3, "c")]),
        "the last record of a key wins when the schema has no cursor"
    );
    run(&loaded, "run-2", &records(vec![record(2, "only")])).unwrap();
    assert_eq!(id_name(&world, "id"), pairs(&[(2, "only")]));
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn append_deduped_updates_by_key_and_lets_a_newer_cursor_win() {
    let world = World::new("appdedup");
    let loaded = world.load(
        "append_deduped",
        &cursor_properties(),
        &["id", "name", "updated_at"],
        true,
    );
    // Overlapping keys inside one run: the later cursor wins whatever the order.
    run(
        &loaded,
        "run-1",
        &records(vec![
            dated(1, "one-new", "2024-01-02"),
            dated(1, "one-old", "2024-01-01"),
            dated(2, "two", "2024-01-02"),
        ]),
    )
    .unwrap();
    assert_eq!(
        world
            .rows(&format!(
                "SELECT id::text, name FROM {} ORDER BY id",
                world.table("runnel_items")
            ))
            .into_iter()
            .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
            .collect::<Vec<_>>(),
        pairs(&[(1, "one-new"), (2, "two")])
    );
    // A second run: key 1 arrives older than the committed row and loses, key 2 arrives newer and
    // wins, key 3 is new.
    run(
        &loaded,
        "run-2",
        &records(vec![
            dated(1, "one-stale", "2024-01-01"),
            dated(2, "two-newer", "2024-01-03"),
            dated(3, "three", "2024-01-03"),
        ]),
    )
    .unwrap();
    assert_eq!(
        id_name(&world, "id"),
        pairs(&[(1, "one-new"), (2, "two-newer"), (3, "three")])
    );
}

// ---- the shared winner-rule fixture ----------------------------------------------------------

/// The rows each key must keep, which every deduplicating destination agrees on.
const WINNER_PARITY_FIXTURE: &str =
    include_str!("../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

/// A stream that keeps a sync token declares no cursor a deduplicating write can rank by.
const SYNC_TOKEN_BLOCK: &str = r#"    incremental:
      type: sync_token
      token_path: [sync]
      initial_token: "*"
      token_param: x-sync
      inject_into: header
"#;

/// Answers the first request of a run with its records and a sync token, and every later one with
/// none. A stream that keeps no sync token ignores the token.
struct TokenHttp {
    records: Vec<Value>,
    answered: bool,
}

impl HttpPort for TokenHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let records = if self.answered {
            Vec::new()
        } else {
            self.records.clone()
        };
        self.answered = true;
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({ "results": records, "sync": "token" })).unwrap(),
        })
    }
}

/// The `incremental` block of a stream whose cursor is `field`, of the kind the fixture names.
/// The window runs from a fixed start to the clock, in one request.
fn parity_cursor_block(kind: &str, field: &str) -> String {
    match kind {
        "date-time" => format!(
            "    incremental:\n      cursor_field: {field}\n      format: \"%Y-%m-%dT%H:%M:%SZ\"\n      start: \"2020-01-01T00:00:00Z\"\n"
        ),
        "date" => format!(
            "    incremental:\n      cursor_field: {field}\n      format: \"%Y-%m-%d\"\n      start: \"2020-01-01\"\n"
        ),
        "integer" => format!(
            "    incremental:\n      type: incrementing_count\n      cursor_field: {field}\n      start: 0\n"
        ),
        other => panic!("the fixture has a cursor kind this test cannot declare: {other}"),
    }
}

/// Run one pipeline over `rows` and require that it succeeded; `context` names the combination.
fn parity_run(
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    rows: &[Value],
    context: &str,
) {
    let mut http = TokenHttp {
        records: rows.to_vec(),
        answered: false,
    };
    let result = run_postgres_with_ports(
        loaded,
        run_id,
        &format!("attempt-{run_id}"),
        "owner",
        &limits(),
        &mut http,
        &mut Password,
        &mut SystemClock::default(),
        &NotCancelled,
        postgres_run_lease_policy(60).unwrap(),
    );
    let (state, code) = run_outcome_state(&result);
    assert_eq!(
        state, "succeeded",
        "{context}: {run_id} ended {state} with code {code:?}"
    );
}

/// A sorted list of the names a fixture lists.
fn parity_names(value: &Value) -> Vec<String> {
    let mut names: Vec<String> = value
        .as_array()
        .expect("the fixture lists names")
        .iter()
        .map(|name| name.as_str().expect("a name is text").to_owned())
        .collect();
    names.sort();
    names
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn the_winner_of_each_key_follows_the_shared_parity_fixture() {
    let fixture: Value =
        serde_json::from_str(WINNER_PARITY_FIXTURE).expect("the parity fixture is JSON");
    let cases = fixture["cases"].as_array().expect("the fixture has cases");
    assert!(!cases.is_empty(), "the parity fixture has no case");
    for case in cases {
        let case_name = case["name"].as_str().expect("a case has a name");
        let field = case["cursor"]["field"]
            .as_str()
            .expect("a case names its cursor field");
        let kind = case["cursor"]["kind"]
            .as_str()
            .expect("a case names its cursor kind");
        let committed = case["committed"]
            .as_array()
            .expect("a case lists its committed rows");
        let current_run = case["current_run"]
            .as_array()
            .expect("a case lists the rows of its run");
        // The cursor column is always a typed, nullable column of the table; whether the stream
        // declares it as its cursor is what the two readings differ in.
        let mut properties = json!({"id": {"type": "integer"}, "name": {"type": "string"}});
        properties[field] = case["cursor"]["gcs_schema"].clone();
        for (mode, sync_mode) in [
            ("append_deduped", "incremental"),
            ("overwrite_deduped", "full_refresh"),
        ] {
            for (reading, declares_cursor) in [("with_cursor", true), ("without_cursor", false)] {
                let context = format!("case {case_name}, mode {mode}, {reading}");
                let incremental_block = match (mode, declares_cursor) {
                    (_, true) => parity_cursor_block(kind, field),
                    ("append_deduped", false) => SYNC_TOKEN_BLOCK.to_owned(),
                    (_, false) => String::new(),
                };
                let world = World::new("parity");
                let source = source_yaml_with(&properties, &["id", "name"], &incremental_block);
                let loaded = world.load_source_in(
                    &world.dir,
                    mode,
                    &properties,
                    &["id", "name"],
                    &source,
                    sync_mode,
                );
                // The committed rows are an earlier run of the same mode, so an overwrite is shown
                // to keep none of them.
                parity_run(&loaded, "run-1", committed, &context);
                parity_run(&loaded, "run-2", current_run, &context);
                let mut actual: Vec<String> = world
                    .rows(&format!("SELECT name FROM {}", world.table("runnel_items")))
                    .into_iter()
                    .map(|row| row[0].clone().expect("a stored name"))
                    .collect();
                actual.sort();
                let expected = parity_names(&case["winners"][mode][reading]);
                assert_eq!(
                    actual, expected,
                    "{context}: the table holds {actual:?}, the fixture expects {expected:?}"
                );
            }
        }
    }
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn deduplicating_modes_refuse_a_record_with_a_null_or_missing_key() {
    for (label, bad) in [
        ("nullkey", json!({"id": null, "name": "x"})),
        ("nokey", json!({"name": "x"})),
    ] {
        let world = World::new(label);
        let loaded = world.load("overwrite_deduped", &plain_properties(), &["name"], false);
        let refused = refusal(run(
            &loaded,
            "run-1",
            &records(vec![record(1, "fine"), bad.clone()]),
        ));
        assert_ne!(refused.code, "commit_outcome_unknown", "{label}");
        // The record is named by its position and the key, in a diagnostic of its own.
        let (step, code) = refused.diagnostic();
        assert_eq!(step, "primary_key_missing", "{label}");
        assert!(code.starts_with("RNL-"), "{label}: {code}");
        assert_ne!(code, "RNL-EXECUTION-SINK", "{label}");
        // Nothing of the run is visible, not even the record before the bad one.
        assert!(!world.table_exists("runnel_items"), "{label}");
    }
}

// ---- window commits --------------------------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
        "name": "tab\there \\ back\nline",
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
        "SELECT id::text, name, price::text, exact::text, active::text, born::text, (seen_at AT TIME ZONE 'UTC')::text AS seen_utc, local_at::text, tags::text, meta::text, note, _runnel_record_json::text FROM {} ORDER BY id",
        world.table("runnel_items")
    ));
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
        Some("{\"id\": 2, \"name\": \"sparse\"}".into()),
    ];
    // The sparse row comes first: id 2 sorts before the large id.
    assert_eq!(rows[0], expected_sparse);
    let full_row = &rows[1];
    assert_eq!(full_row[0].as_deref(), Some("9007199254740991"));
    assert_eq!(full_row[1].as_deref(), Some("tab\there \\ back\nline"));
    assert_eq!(full_row[2].as_deref(), Some("0.1"));
    assert_eq!(full_row[3].as_deref(), Some("12345.6789"));
    assert_eq!(full_row[4].as_deref(), Some("false"));
    assert_eq!(full_row[5].as_deref(), Some("2024-02-29"));
    assert!(
        full_row[6]
            .as_deref()
            .is_some_and(|text| text.contains("2024-05-06 05:08:09.123456"))
    );
    assert_eq!(full_row[7].as_deref(), Some("2024-05-06 07:08:09.5"));
    assert_eq!(full_row[8].as_deref(), Some("[\"a\", \"b\"]"));
    assert_eq!(full_row[9].as_deref(), Some("{\"k\": [1, {\"z\": null}]}"));
    assert_eq!(full_row[10], None);
    let payload: Value = serde_json::from_str(full_row[11].as_deref().unwrap()).unwrap();
    // The payload is the whole record: the declared fields and the undeclared ones.
    assert_eq!(payload["undeclared"], json!({"deep": [true, null, 3]}));
    assert_eq!(payload["other_undeclared"], "text");
    assert_eq!(payload["id"], 9_007_199_254_740_991_i64);
    assert_eq!(payload["name"], "tab\there \\ back\nline");
    // The column types are the ones the schema asked for.
    let types = world.rows(&format!(
        "SELECT attname::text, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = '{}'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
        world.table("runnel_items").replace('\'', "''")
    ));
    let types: BTreeMap<String, String> = types
        .into_iter()
        .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
        .collect();
    assert_eq!(types["id"], "bigint");
    assert_eq!(types["price"], "numeric");
    assert_eq!(types["exact"], "numeric(20,4)");
    assert_eq!(types["seen_at"], "timestamp with time zone");
    assert_eq!(types["local_at"], "timestamp without time zone");
    assert_eq!(types["meta"], "jsonb");
    assert_eq!(types["_runnel_record_json"], "jsonb");
}

// ---- identifiers -----------------------------------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn hostile_column_names_are_quoted_and_never_executed() {
    let world = World::new("hostile");
    let hostile = [
        "select",
        "a\"b",
        "x\"; DROP TABLE runnel_control_objects; --",
        "with space",
        "Ünï",
        "UPPER",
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
    let columns: Vec<String> = world
        .rows(&format!(
            "SELECT attname::text FROM pg_attribute WHERE attrelid = '{}'::regclass AND attnum > 0 AND NOT attisdropped",
            world.table("runnel_items").replace('\'', "''")
        ))
        .into_iter()
        .map(|row| row[0].clone().unwrap())
        .collect();
    for name in hostile {
        assert!(columns.contains(&name.to_owned()), "{name}: {columns:?}");
        let value = world.rows(&format!(
            "SELECT \"{}\" FROM {}",
            name.replace('"', "\"\""),
            world.table("runnel_items")
        ));
        assert_eq!(
            value[0][0].as_deref(),
            Some(format!("value of {name}").as_str())
        );
    }
}

// ---- schema evolution and foreign tables -----------------------------------------------------

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
        "SELECT id::text, extra FROM {} ORDER BY id",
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

// ---- schema drift: the policy, applied by real statements ------------------------------------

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

/// The type and the nullability of a column of the stream's table.
fn column(world: &World, name: &str) -> (String, String) {
    let rows = world.rows(&format!(
        "SELECT data_type, is_nullable FROM information_schema.columns \
         WHERE table_schema = '{}' AND table_name = 'runnel_items' AND column_name = '{name}'",
        world.schema
    ));
    let row = rows.first().unwrap_or_else(|| panic!("no column {name}"));
    (row[0].clone().unwrap(), row[1].clone().unwrap())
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

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn an_additive_change_is_applied_by_default_and_refused_when_the_policy_says() {
    let mut world = World::new("drift_add");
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
    let missing = world.rows(&format!(
        "SELECT 1 FROM information_schema.columns WHERE table_schema = '{}' AND column_name = 'region'",
        world.schema
    ));
    assert!(missing.is_empty(), "a refused run added the column");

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
    assert_eq!(column(&world, "region").1, "YES");
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_removed_field_keeps_its_column_with_nulls_or_is_refused_by_policy() {
    let mut world = World::new("drift_remove");
    let first = world.load("append", &scored(), &["id", "name", "score"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    assert_eq!(column(&world, "score").1, "NO");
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
    assert_eq!(column(&world, "score").1, "NO");

    world.extra = String::new();
    let kept = world.load("append", &without, &["id", "name"], false);
    run(&kept, "run-3", &records(vec![record(3, "c")])).unwrap();
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-REMOVAL", "score", "applied")]
    );
    // The column stays, its NOT NULL is gone so the new row could be written, and it reads null.
    assert_eq!(column(&world, "score").1, "YES");
    let rows = world.rows(&format!(
        "SELECT id::text, score::text FROM {} ORDER BY id",
        world.table("runnel_items")
    ));
    assert_eq!(rows[0], vec![Some("1".into()), Some("7".into())]);
    assert_eq!(rows[1], vec![Some("3".into()), None]);
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_widening_is_refused_by_default_and_retypes_the_column_when_allowed() {
    let mut world = World::new("drift_widen");
    let first = world.load("append", &scored(), &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    assert_eq!(column(&world, "score").0, "bigint");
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
    assert_eq!(column(&world, "score").0, "bigint");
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
    assert_eq!(column(&world, "score").0, "numeric");
    let rows = world.rows(&format!(
        "SELECT id::text, score::text FROM {} ORDER BY id",
        world.table("runnel_items")
    ));
    assert_eq!(rows[0], vec![Some("1".into()), Some("7".into())]);
    assert_eq!(rows[1], vec![Some("2".into()), Some("2.5".into())]);
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_breaking_change_is_refused_under_every_policy_and_names_the_types() {
    let mut world = World::new("drift_break");
    let first = world.load("append", &scored(), &["id", "name"], false);
    run(
        &first,
        "run-1",
        &records(vec![scored_row(1, "a", json!(7))]),
    )
    .unwrap();
    world.extra = "schema_drift: {additive: apply, removal: keep, widening: apply}\n".to_owned();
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
    assert_eq!(column(&world, "score").0, "bigint");
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a")]));
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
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
    assert_eq!(column(&world, "name").0, "text");
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_required_column_the_schema_lacks_is_refused_and_says_so() {
    let world = World::new("unfillable");
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "a")])).unwrap();
    admin()
        .batch_execute(&format!(
            "ALTER TABLE {} ADD COLUMN stamped text NOT NULL DEFAULT 'x'",
            world.table("runnel_items")
        ))
        .unwrap();
    let refused = refusal(run(&loaded, "run-2", &records(vec![record(2, "b")])));
    assert_eq!(
        refused.diagnostic(),
        (
            "schema_column_unfillable",
            "RNL-POSTGRES-DESTINATION-COLUMN-UNFILLABLE"
        )
    );
    assert_eq!(id_name(&world, "id"), pairs(&[(1, "a")]));
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn duplicate_keys_already_in_the_table_refuse_a_deduplicating_mode_and_say_so() {
    let world = World::new("keyconflict");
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
        (
            "deduplication_key_conflict",
            "RNL-POSTGRES-DESTINATION-KEY-CONFLICT"
        )
    );
    assert_eq!(
        id_name(&world, "id, name"),
        pairs(&[(1, "a"), (1, "a again")])
    );
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_value_a_column_cannot_take_is_refused_with_its_reason_and_publishes_nothing() {
    let world = World::new("value");
    let loaded = world.load("overwrite", &plain_properties(), &["id", "name"], false);
    let refused = refusal(run(
        &loaded,
        "run-1",
        &records(vec![record(1, "fine"), record(2, "bad\u{0}value")]),
    ));
    assert_eq!(
        refused.diagnostic(),
        ("nul_in_text", "RNL-POSTGRES-DESTINATION-VALUE-REFUSED")
    );
    assert!(!world.table_exists("runnel_items"));
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn reject_empty_overwrite_keeps_the_table_when_a_run_reads_nothing() {
    // Explicit opt-out lets an empty answer replace the table.
    let mut plain = World::new("emptyplain");
    plain.extra = "reject_empty_overwrite: false\n".to_owned();
    let loaded = plain.load("overwrite", &plain_properties(), &["id", "name"], false);
    run(&loaded, "run-1", &records(vec![record(1, "a")])).unwrap();
    run(&loaded, "run-2", &records(vec![])).unwrap();
    assert!(id_name(&plain, "id").is_empty());

    // The default refuses empty replacement and preserves the table.
    let guarded = World::new("emptyrejected");
    for mode in ["overwrite", "overwrite_deduped"] {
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
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_table_the_destination_did_not_create_is_never_written_or_dropped() {
    let world = World::new("foreign");
    let mut client = admin();
    client
        .batch_execute(&format!(
            "CREATE SCHEMA \"{schema}\"; CREATE TABLE {table} (id bigint, name text); INSERT INTO {table} VALUES (7, 'mine')",
            schema = world.schema,
            table = world.table("runnel_items"),
        ))
        .unwrap();
    for mode in ["overwrite", "append"] {
        let loaded = world.load(mode, &plain_properties(), &["id", "name"], false);
        let refused = refusal(run(
            &loaded,
            &format!("run-{mode}"),
            &records(vec![record(1, "a")]),
        ));
        assert_eq!(
            refused.diagnostic(),
            (
                "table_not_owned",
                "RNL-POSTGRES-DESTINATION-TABLE-NOT-OWNED"
            ),
            "{mode}"
        );
        assert_eq!(id_name(&world, "id"), pairs(&[(7, "mine")]), "{mode}");
        assert!(world.table_exists("runnel_items"));
    }
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn the_control_table_is_created_once_and_a_foreign_one_is_kept() {
    let world = World::new("control");
    let config = world.destination_config("append", &json!({"type": "object"}));
    let first = PgControlStore::connect(&config, &password()).unwrap();
    drop(first);
    // A second connect finds the table and changes nothing.
    let mut second = PgControlStore::connect(&config, &password()).unwrap();
    second
        .create_immutable("kept", b"1".to_vec(), Duration::from_secs(10))
        .unwrap();
    let mut third = PgControlStore::connect(&config, &password()).unwrap();
    assert_eq!(
        third
            .read("kept", Duration::from_secs(10))
            .unwrap()
            .unwrap()
            .bytes,
        b"1"
    );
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
    world
        .rows(&format!(
            "SELECT (row_to_json(t)::jsonb - '_runnel_extracted_at' - '_runnel_loaded_at' || jsonb_build_object('_runnel_extracted_at', (extract(epoch FROM t._runnel_extracted_at) * 1000000)::bigint, '_runnel_loaded_at', (extract(epoch FROM t._runnel_loaded_at) * 1000000)::bigint))::text FROM {} t",
            world.table(table)
        ))
        .into_iter()
        .map(|row| {
            let value: Value = serde_json::from_str(row[0].as_deref().unwrap()).unwrap();
            runnel_core::output_contract::conformance::normalized(
                value.as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.clone())),
            )
        })
        .collect()
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn conforms_to_output_contract() {
    use runnel_core::output_contract::conformance;
    let world = World::new("contract");
    let loaded = world.load("append", &plain_properties(), &["id"], false);
    let input = conformance::records();
    let before = now_micros();
    run(&loaded, "contract-run", &records(input.clone())).unwrap();
    let after = now_micros();
    let stream_key = loaded.plan.selected_stream_descriptors()[0]
        .stream_key
        .clone();
    let facts = conformance::RunFacts {
        pipeline_id: "items-pipeline".to_owned(),
        run_id: "contract-run".to_owned(),
        stream_key,
        records: input,
        record_offset: 0,
        not_before_micros: before,
        not_after_micros: after,
    };
    let rows = contract_rows(&world, "runnel_items");
    conformance::verify(&facts, &rows).unwrap_or_else(|violation| panic!("{violation}"));
    // The final table has no row position.
    assert!(rows.iter().all(|row| {
        !row.columns
            .contains_key(runnel_core::output_contract::RETIRED_ORDINAL_COLUMN)
    }));
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_table_without_the_contract_columns_is_refused() {
    let world = World::new("earlier");
    let loaded = world.load("append", &plain_properties(), &["id"], false);
    // A table that lacks the contract columns: declared columns and a payload only.
    let marker = "runnel:v1:items-pipeline";
    let mut client = admin();
    client
        .batch_execute(&format!("CREATE SCHEMA \"{}\"; ", world.schema))
        .unwrap();
    client
        .batch_execute(&format!(
            "CREATE TABLE {t} (id bigint, name text, _runnel_record_json jsonb); COMMENT ON TABLE {t} IS '{marker}'; INSERT INTO {t} VALUES (1, 'old', NULL)",
            t = world.table("runnel_items")
        ))
        .unwrap();
    assert!(run(&loaded, "earlier-run", &records(vec![record(2, "new")])).is_err());
}

fn raw_ids(world: &World) -> Vec<String> {
    let mut ids = world
        .rows(&format!(
            "SELECT _runnel_raw_id FROM {}",
            world.table("runnel_items")
        ))
        .into_iter()
        .map(|row| row[0].clone().unwrap())
        .collect::<Vec<_>>();
    ids.sort();
    ids
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_run_recovered_after_a_lost_commit_answer_has_the_raw_ids_of_a_clean_run() {
    use runnel_core::output_contract::conformance;
    let source = records(conformance::records());
    let properties = plain_properties();

    let clean = World::new("idsclean");
    let loaded = clean.load("append", &properties, &["id"], false);
    run(&loaded, "run-r", &source).unwrap();
    let expected = raw_ids(&clean);
    assert_eq!(expected.len(), 3);

    // The server commits and the client never hears: the same run key is tried again and finds
    // its record. The rows of the recovered run are those of a run that was never cut.
    let mut cut = World::new("idscut");
    let relay = Relay::start(Cut::AfterCommitSent);
    cut.port = relay.port;
    let loaded = cut.load("append", &properties, &["id"], false);
    let requests = Arc::new(AtomicUsize::new(0));
    let before = now_micros();
    run_with(
        &loaded,
        "run-r",
        "attempt-1",
        &source,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    let (_, reused) = run_with(
        &loaded,
        "run-r",
        "attempt-2",
        &source,
        &requests,
        Duration::ZERO,
    )
    .unwrap();
    let after = now_micros();
    assert!(relay.fired.load(Ordering::SeqCst) && reused);
    assert_eq!(
        raw_ids(&cut),
        expected,
        "a recovered run must keep its raw ids"
    );
    let facts = conformance::RunFacts {
        pipeline_id: "items-pipeline".to_owned(),
        run_id: "run-r".to_owned(),
        stream_key: loaded.plan.selected_stream_descriptors()[0]
            .stream_key
            .clone(),
        records: conformance::records(),
        record_offset: 0,
        not_before_micros: before,
        not_after_micros: after,
    };
    conformance::verify(&facts, &contract_rows(&cut, "runnel_items"))
        .unwrap_or_else(|violation| panic!("{violation}"));
}

// ---- the migration to the current output contract version -------------------------------------

/// The migration of a table a run of the destination made in `mode`, faked back to the table
/// version 2 left (the payload column under its old name; nothing else of the table differs). A
/// deduplicating mode brings the unique key index and the ownership marker the table carries, which
/// a table made by hand does not have. Afterwards a second migration changes nothing, and a run in
/// the same mode takes the table.
fn migrate_a_table_made_by_a_run(label: &str, mode: &str, deduplicating: bool) {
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
    run(
        &loaded,
        "run-1",
        &records(vec![
            row(1, "one", "2024-01-01"),
            row(2, "two", "2024-01-01"),
        ]),
    )
    .unwrap();
    let table = world.table("runnel_items");
    // The table a run of the earlier contract version left.
    world_admin_batch(&format!(
        "ALTER TABLE {table} RENAME COLUMN \"{PAYLOAD_COLUMN}\" TO \"{RETIRED_PAYLOAD_COLUMN}\""
    ));
    let indexes = || {
        world.rows(&format!(
            "SELECT COUNT(*)::text FROM pg_indexes WHERE schemaname = '{}' AND tablename = 'runnel_items' AND indexdef LIKE 'CREATE UNIQUE INDEX runnel_key_%'",
            world.schema
        ))[0][0]
            .clone()
    };
    let marker = || {
        world.rows(&format!(
            "SELECT obj_description(to_regclass('{}'), 'pg_class')",
            table.replace('\'', "''")
        ))[0][0]
            .clone()
    };
    let marker_before = marker();
    assert!(
        marker_before.is_some(),
        "a table a run made carries its owner marker"
    );
    let indexes_before = indexes();
    if deduplicating {
        assert_eq!(
            indexes_before.as_deref(),
            Some("1"),
            "the key index of the mode"
        );
    }

    let config = world.destination_config(mode, &json!({"type": "object"}));
    let store = PgControlStore::connect(&config, &password()).unwrap();
    let streams = vec!["items".to_owned(), "absent".to_owned()];
    let columns = || {
        world
            .rows(&format!(
                "SELECT column_name::text FROM information_schema.columns WHERE table_schema = '{}' AND table_name = 'runnel_items' ORDER BY ordinal_position",
                world.schema
            ))
            .into_iter()
            .map(|row| row[0].clone().unwrap())
            .collect::<Vec<_>>()
    };
    let before = columns();

    // A dry run says what would change and changes nothing.
    let planned = store
        .rename_contract_columns(&config, &streams, renames, true)
        .unwrap();
    assert_eq!(planned[0].renamed.len(), 1);
    assert!(planned[1].missing);
    assert_eq!(columns(), before);

    let applied = store
        .rename_contract_columns(&config, &streams, renames, false)
        .unwrap();
    assert_eq!(applied[0].renamed.len(), 1);
    // The column is in the same place under its new name, and the rows, the key index and the
    // marker are as they were.
    let after = columns();
    let place = before
        .iter()
        .position(|name| name == RETIRED_PAYLOAD_COLUMN)
        .unwrap();
    assert_eq!(after[place], PAYLOAD_COLUMN);
    assert_eq!(after.len(), before.len());
    assert_eq!(indexes(), indexes_before);
    assert_eq!(marker(), marker_before);
    let kept = world.rows(&format!(
        "SELECT COUNT(*)::text, COUNT(\"{PAYLOAD_COLUMN}\")::text FROM {table}"
    ));
    assert_eq!(kept[0][0].as_deref(), Some("2"));
    assert_eq!(kept[0][1].as_deref(), Some("2"));

    // The same call again finds the new names and changes nothing.
    let again = store
        .rename_contract_columns(&config, &streams, renames, false)
        .unwrap();
    assert!(again[0].renamed.is_empty());
    assert_eq!(columns(), after);

    // The next run in the same mode takes the migrated table.
    run(
        &loaded,
        "run-2",
        &records(vec![
            row(1, "one-newer", "2024-01-02"),
            row(3, "three", "2024-01-02"),
        ]),
    )
    .unwrap();
    let expected = if deduplicating {
        pairs(&[(1, "one-newer"), (2, "two"), (3, "three")])
    } else {
        pairs(&[(1, "one"), (1, "one-newer"), (2, "two"), (3, "three")])
    };
    let mut found = id_name(&world, "id, name");
    found.sort();
    let mut expected = expected;
    expected.sort();
    assert_eq!(found, expected);
    let payloads = world.rows(&format!(
        "SELECT COUNT(*)::text FROM {table} WHERE \"{PAYLOAD_COLUMN}\" IS NULL"
    ));
    assert_eq!(payloads[0][0].as_deref(), Some("0"));
}

fn world_admin_batch(sql: &str) {
    admin()
        .batch_execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn the_migration_renames_the_payload_column_in_one_transaction_and_is_idempotent() {
    migrate_a_table_made_by_a_run("migrate_append", "append", false);
    migrate_a_table_made_by_a_run("migrate_dedup", "append_deduped", true);
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_table_with_both_column_names_is_refused_and_no_table_changes() {
    use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
    let renames: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];
    let world = World::new("migrate_both");
    let config = world.destination_config("append", &json!({"type": "object"}));
    let store = PgControlStore::connect(&config, &password()).unwrap();
    let mut admin = admin();
    admin
        .batch_execute(&format!(
            "CREATE TABLE {} (id bigint, \"{RETIRED_PAYLOAD_COLUMN}\" jsonb);
             CREATE TABLE {} (id bigint, \"{RETIRED_PAYLOAD_COLUMN}\" jsonb, \"{PAYLOAD_COLUMN}\" jsonb);",
            world.table("runnel_first"),
            world.table("runnel_second"),
        ))
        .unwrap();
    let refused = store.rename_contract_columns(
        &config,
        &["first".to_owned(), "second".to_owned()],
        renames,
        false,
    );
    assert_eq!(refused.unwrap_err(), "migrate_columns_conflict");
    let columns = world.rows(&format!(
        "SELECT column_name::text FROM information_schema.columns WHERE table_schema = '{}' AND table_name = 'runnel_first' ORDER BY ordinal_position",
        world.schema
    ));
    assert_eq!(columns[1][0].as_deref(), Some(RETIRED_PAYLOAD_COLUMN));
}
