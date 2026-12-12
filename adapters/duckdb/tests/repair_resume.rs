//! A repair of a DuckDB table loses the answer to a window's commit, or the commit itself: the
//! next invocation starts from what the pointer holds, and no window is repeated or skipped.
//!
//! A side fault on the destination fails the commit of one window after the earlier ones went
//! through: either the transaction commits and its answer is lost, or it is rolled back.

#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use runnel_core::commit::{CommitControlPort, CommitPointer, RepairDedup, TerminalStatus};
use runnel_core::execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits,
    RepairRequest, SecretPort, SecretValue,
};
use runnel_duckdb::RepairCommitFault;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

const CONNECTION: &str = "events-connection";

const SOURCE: &str = r#"type: DeclarativeSource
version: 0.1.0
spec:
  type: Spec
  connection_specification:
    type: object
    additionalProperties: false
    properties: {}
check:
  type: CheckStream
  stream_names: [events]
streams:
  - type: DeclarativeStream
    name: events
    primary_key: [id]
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: https://fake.example/api/
        path: events
        http_method: GET
        authenticator:
          type: NoAuth
      record_selector:
        type: RecordSelector
        extractor:
          type: DpathExtractor
          field_path: [results]
    incremental_sync:
      type: DatetimeBasedCursor
      cursor_field: updated_at
      datetime_format: "%Y-%m-%d"
      cursor_granularity: P1D
      step: P1D
      start_datetime:
        type: MinMaxDatetime
        datetime: "2024-01-01"
        datetime_format: "%Y-%m-%d"
      end_datetime:
        type: MinMaxDatetime
        datetime: "2024-01-06"
        datetime_format: "%Y-%m-%d"
      start_time_option:
        type: RequestOption
        inject_into: request_parameter
        field_name: start
      end_time_option:
        type: RequestOption
        inject_into: request_parameter
        field_name: end
    schema_loader:
      type: InlineSchemaLoader
      schema:
        type: object
        properties:
          id: {type: integer}
          updated_at: {type: string, format: date}
        required: [id, updated_at]
"#;

/// The source: one record a day for the live run (the day's number), and two for a repair (the
/// day's number times ten, plus one and plus two), so that the rows a repair writes are not the
/// rows it replaces.
struct Days {
    repair: bool,
    requests: Arc<Mutex<Vec<String>>>,
}

impl HttpPort for Days {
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
        self.requests.lock().unwrap().push(day.clone());
        let number: u32 = day[8..].parse().unwrap();
        let ids = if self.repair {
            vec![number * 10 + 1, number * 10 + 2]
        } else {
            vec![number]
        };
        let rows = ids
            .iter()
            .map(|id| format!(r#"{{"id":{id},"updated_at":"{day}"}}"#))
            .collect::<Vec<_>>()
            .join(",");
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: format!(r#"{{"results":[{rows}]}}"#).into_bytes(),
        })
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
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

/// The system clock, set ahead: the lease a failed run left behind has expired by then, as it
/// would when the next invocation comes later.
struct Later {
    ahead: chrono::Duration,
    inner: runnel_core::execution::SystemClock,
}

impl Clock for Later {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.inner.now() + self.ahead
    }

    fn elapsed(&self) -> Duration {
        self.inner.elapsed()
    }

    fn sleep(&mut self, duration: Duration) {
        self.inner.sleep(duration);
    }
}

struct Workspace {
    dir: PathBuf,
}

impl Workspace {
    fn new(name: &str) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("runnel-{name}-{nonce}"));
        std::fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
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

fn load(workspace: &Workspace, database: &std::path::Path) -> runnel_core::ValidatedConfiguration {
    runnel_duckdb::register().unwrap();
    let source = workspace.dir.join("source.yaml");
    let connection = workspace.dir.join("connection.yaml");
    let destination = workspace.dir.join("destination.yaml");
    std::fs::write(&source, SOURCE).unwrap();
    std::fs::write(
        &connection,
        format!(
            "id: {CONNECTION}\ncommit_granularity: window\nstreams:\n  - name: events\n    sync_mode: incremental\nconfig: {{}}\n"
        ),
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: duckdb\npath: {:?}\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {{type: integer}}\n    updated_at: {{type: string, format: date}}\n  required: [id, updated_at]\n",
            database.to_string_lossy()
        ),
    )
    .unwrap();
    fixture_connection::load(&source, &connection, &destination)
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
}

type Outcome = Result<(runnel_core::commit::RunManifest, bool), runnel_core::commit::RunFailure>;

fn live_run(
    loaded: &runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
) -> Outcome {
    runnel_duckdb::run_duckdb_with_ports(
        loaded,
        "live-1",
        "attempt-live-1",
        "owner",
        &limits(),
        control,
        &mut Days {
            repair: false,
            requests: Arc::default(),
        },
        &mut NoSecrets,
        &mut runnel_core::execution::SystemClock::default(),
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    )
}

/// One invocation of the repair of `[2024-01-02, 2024-01-05)` without deduplication: what the
/// pointer says decides where it starts. Returns the days the source was asked for, the day the
/// invocation started from, and the outcome.
fn repair_invocation(
    loaded: &mut runnel_core::ValidatedConfiguration,
    control: &mut runnel_duckdb::DuckDbControlStore,
    ahead: chrono::Duration,
) -> (Vec<String>, Outcome) {
    let pointer =
        runnel_core::commit::read_pointer_snapshot(control, CONNECTION, Duration::from_secs(10))
            .unwrap();
    let request = RepairRequest {
        connection_id: CONNECTION,
        stream: "events",
        from: "2024-01-02",
        to: "2024-01-05",
        step: "P1D",
        dedup: RepairDedup::None,
        allow_before_start_date: false,
        destination_supported: true,
        now: chrono::Utc::now(),
    };
    let resolution = loaded
        .plan
        .resolve_repair(&request, pointer.as_ref())
        .expect("the range is one the stream can repair");
    let run_id = resolution.run_id.clone().expect("an open repair has a run");
    loaded.plan.set_repair(resolution);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let outcome = runnel_duckdb::run_duckdb_with_ports(
        loaded,
        &run_id,
        &format!("attempt-{run_id}"),
        "owner",
        &limits(),
        control,
        &mut Days {
            repair: true,
            requests: requests.clone(),
        },
        &mut NoSecrets,
        &mut Later {
            ahead,
            inner: runnel_core::execution::SystemClock::default(),
        },
        &NotCancelled,
        runnel_duckdb::duckdb_run_lease_policy(60).unwrap(),
    );
    let asked = requests.lock().unwrap().clone();
    (asked, outcome)
}

fn pointer(control: &mut runnel_duckdb::DuckDbControlStore) -> CommitPointer {
    let object = control
        .read(
            &format!("connections/{CONNECTION}/commit-pointer.json"),
            Duration::from_secs(1),
        )
        .unwrap()
        .unwrap();
    serde_json::from_slice(&object.bytes).unwrap()
}

/// The ids the table holds, in order.
fn ids(control: &runnel_duckdb::DuckDbControlStore) -> Vec<i64> {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut statement = connection
        .prepare("SELECT CAST(json_extract_string(_runnel_data_json, '$.id') AS BIGINT) FROM runnel_events ORDER BY 1")
        .unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn live_cursor(control: &mut runnel_duckdb::DuckDbControlStore) -> Option<String> {
    pointer(control)
        .cursor_states
        .values()
        .next()
        .and_then(|state| state.value.as_str().map(str::to_owned))
}

fn stopped(outcome: &Outcome) -> bool {
    match outcome {
        Err(_) => true,
        Ok((manifest, _)) => manifest.status != TerminalStatus::Succeeded,
    }
}

/// What the repair's entry says it has done: the instant it is done through, and whether it is
/// complete.
fn progress(control: &mut runnel_duckdb::DuckDbControlStore) -> (String, bool) {
    let pointer = pointer(control);
    let entry = pointer
        .repairs
        .as_ref()
        .and_then(|repairs| repairs.entries.values().next())
        .expect("the repair has an entry");
    (
        entry
            .done_through
            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
        entry.completed_at.is_some(),
    )
}

/// The table before a repair: one row a day, for the days 1 to 6.
const LIVE: [i64; 6] = [1, 2, 3, 4, 5, 6];

fn set_up(
    name: &str,
) -> (
    Workspace,
    runnel_core::ValidatedConfiguration,
    runnel_duckdb::DuckDbControlStore,
) {
    let workspace = Workspace::new(name);
    let database = workspace.dir.join("out.duckdb");
    let loaded = load(&workspace, &database);
    let mut control = runnel_duckdb::DuckDbControlStore::open(&database).unwrap();
    let (manifest, _) = live_run(&loaded, &mut control).expect("the live run");
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(ids(&control), LIVE);
    assert_eq!(live_cursor(&mut control).as_deref(), Some("2024-01-06"));
    (workspace, loaded, control)
}

#[test]
fn table_repair_resumes_after_lost_window_commit_acknowledgement() {
    let (_workspace, mut loaded, mut control) = set_up("repair-lost-reply");

    // The first window commits. The second one commits too, and its answer is lost: the run
    // fails, with the second window's rows and its progress durable.
    control.inject_repair_commit_fault(1, RepairCommitFault::LoseReply);
    let (asked, outcome) = repair_invocation(&mut loaded, &mut control, chrono::Duration::zero());
    assert!(
        stopped(&outcome),
        "the run reports the lost answer as a failure"
    );
    assert_eq!(asked, ["2024-01-02", "2024-01-03"]);
    assert_eq!(
        ids(&control),
        [1, 4, 5, 6, 21, 22, 31, 32],
        "both windows are in the table, the neighbours are intact, the day after is not yet read"
    );
    assert_eq!(
        progress(&mut control),
        ("2024-01-04T00:00:00Z".to_owned(), false),
        "the repair's progress is the durable one, past the window whose answer was lost"
    );
    assert_eq!(live_cursor(&mut control).as_deref(), Some("2024-01-06"));

    // The next invocation, once the failed run's lease has expired, starts at the first window
    // that is not recorded and asks for no day again.
    let (asked, outcome) = repair_invocation(&mut loaded, &mut control, chrono::Duration::hours(1));
    let (manifest, _) = outcome.expect("the resumed run");
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(
        asked,
        ["2024-01-04"],
        "only the window after the durable ones is read"
    );
    assert_eq!(
        ids(&control),
        [1, 5, 6, 21, 22, 31, 32, 41, 42],
        "each window holds the intended rows once; the days around the range keep theirs"
    );
    assert_eq!(
        progress(&mut control),
        ("2024-01-05T00:00:00Z".to_owned(), true)
    );
    assert_eq!(live_cursor(&mut control).as_deref(), Some("2024-01-06"));
}

#[test]
fn table_repair_resumes_after_a_window_commit_that_rolled_back() {
    let (_workspace, mut loaded, mut control) = set_up("repair-rolled-back");

    // The first window commits. The second one is rolled back with its progress: the run fails,
    // and the table holds the first window and the days as they were.
    control.inject_repair_commit_fault(1, RepairCommitFault::Rollback);
    let (asked, outcome) = repair_invocation(&mut loaded, &mut control, chrono::Duration::zero());
    assert!(stopped(&outcome));
    assert_eq!(asked, ["2024-01-02", "2024-01-03"]);
    assert_eq!(
        ids(&control),
        [1, 3, 4, 5, 6, 21, 22],
        "the first window replaced day 2; day 3 is as it was"
    );
    assert_eq!(
        progress(&mut control),
        ("2024-01-03T00:00:00Z".to_owned(), false),
        "the repair's progress is the first window's"
    );
    assert_eq!(live_cursor(&mut control).as_deref(), Some("2024-01-06"));

    // The next invocation reads the window that did not commit, and the one after it.
    let (asked, outcome) = repair_invocation(&mut loaded, &mut control, chrono::Duration::hours(1));
    let (manifest, _) = outcome.expect("the resumed run");
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(asked, ["2024-01-03", "2024-01-04"]);
    assert_eq!(ids(&control), [1, 5, 6, 21, 22, 31, 32, 41, 42]);
    assert_eq!(
        progress(&mut control),
        ("2024-01-05T00:00:00Z".to_owned(), true)
    );
    assert_eq!(live_cursor(&mut control).as_deref(), Some("2024-01-06"));
}
