//! The cross-destination write-mode conformance suite: the harness trait a destination implements,
//! the scenario list that states the one contract as code, and the model of what a reader sees.
//!
//! A destination test (`runnel/cli/tests/write_modes/<destination>.rs`) implements [`Harness`] and
//! hands it to [`run_scenario`]. The scenarios drive the pipeline through the real `runnel`
//! binary, against a loopback source ([`Source`]) whose rows the scenario changes between runs, and
//! compare what a reader of the destination sees ([`Harness::view`]) with what the contract says
//! ([`expected_view`]). The contract is the one of `docs/reference/delivery-guarantees.md`
//! ("Write modes: one contract"): this file is that text as code, and `expected_view` is the only
//! place the suite writes the rule down.
//!
//! # The pairs
//!
//! A write mode pairs with the sync mode of the stream. The five standard pairs are
//! [`PAIRS`]; every other pair is refused by `runnel validate` before a source is read and is
//! covered by `runnel/cli/tests/destination_contracts.rs`, not here.
//!
//! # The scenarios
//!
//! | Scenario | Modes | What it states |
//! | --- | --- | --- |
//! | `first_run` | all | The view holds the rows of the first run (one row per key for a deduplicating mode); an incremental stream commits a cursor. |
//! | `rerun_with_the_same_run_key` | all | A run with the run key of a committed run adds no row and moves nothing. |
//! | `rerun_with_the_same_data` | all | A new run over unchanged data: `append` on full refresh repeats the rows, every other pair leaves the view as it was. |
//! | `rerun_with_changed_data` | all | A changed row and a new row: each mode leaves what its promise says. |
//! | `crash_before_commit` | all | A run that stops before its commit leaves the previous view and the previous cursor; the run key then completes it once. |
//! | `dedup_key_and_winner` | `append_deduped`, `overwrite_deduped` | One row per key; the highest cursor wins over a later position; a newer cursor replaces the committed row. |
//! | `schema_drift_addition` | all | A new nullable column is applied by default: the old rows read back with no value for it. |
//! | `empty_run` | all | An empty source answer: refused by `overwrite` and `overwrite_deduped` with the previous data kept, nothing added by the others. |
//!
//! # The guarantee class
//!
//! A destination declares one [`GuaranteeClass`]. The class says which scenarios apply to it
//! and which of their assertions are weakened, so a destination that does less than the contract
//! runs a declared, weaker set instead of being left out. `local` and `duckdb` are
//! [`GuaranteeClass::Atomic`]. The pattern for the others is in
//! `docs/reference/delivery-guarantees.md` ("Cross-destination conformance suite").
//!
//! # Adding a destination
//!
//! 1. Write `runnel/cli/tests/write_modes/<destination>.rs` and implement [`Harness`]: the
//!    destination document for a [`Pair`], the committed view, the committed cursor, and a way to
//!    stop a run before its commit.
//! 2. List the scenario names in `scenario_tests!` there; a guard test fails when the list and
//!    [`SCENARIOS`] differ.
//! 3. Declare the [`GuaranteeClass`] honestly. A scenario a class does not apply to is skipped
//!    by the runner, never by the destination.
//! 4. Register the module in `runnel/cli/tests/write_modes/main.rs`. A server-backed destination
//!    ignores its tests with the reason its neighbours give and is run by its server script.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

/// The id of the pipeline every scenario runs. A destination keeps its data under this name.
pub const PIPELINE_ID: &str = "write-modes";
/// The stream every scenario writes.
pub const STREAM: &str = "items";

/// A sync mode and a write mode: the unit the contract is stated for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pair {
    pub sync_mode: &'static str,
    pub write_mode: &'static str,
}

impl Pair {
    /// A name for test output, such as `incremental_append_deduped`.
    pub fn name(&self) -> String {
        format!("{}_{}", self.sync_mode, self.write_mode)
    }

    pub fn incremental(&self) -> bool {
        self.sync_mode == "incremental"
    }

    /// Whether the mode keeps one row per primary key.
    pub fn deduplicates(&self) -> bool {
        self.write_mode.ends_with("_deduped")
    }

    /// Whether a run replaces the rows of the earlier runs.
    pub fn replaces(&self) -> bool {
        self.write_mode.starts_with("overwrite")
    }
}

/// The five pairs every destination can accept. The refused pairs are not here.
pub const PAIRS: [Pair; 5] = [
    Pair {
        sync_mode: "full_refresh",
        write_mode: "append",
    },
    Pair {
        sync_mode: "full_refresh",
        write_mode: "overwrite",
    },
    Pair {
        sync_mode: "full_refresh",
        write_mode: "overwrite_deduped",
    },
    Pair {
        sync_mode: "incremental",
        write_mode: "append",
    },
    Pair {
        sync_mode: "incremental",
        write_mode: "append_deduped",
    },
];

/// What a destination promises about a run that stops, or is repeated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuaranteeClass {
    /// One commit makes the rows and the state visible together (a pointer compare-and-set or one
    /// transaction), and a run key settles a repeated run. Every scenario applies as written.
    Atomic,
    /// The commit is more than one unit: rows and state in separate steps, a table swap for each
    /// stream, a job followed by the control state. A stopped run leaves the previous view only
    /// where the destination page says so, so `crash_before_commit` is not asserted.
    Stepped,
    /// A repeated run may deliver its rows again (a topic, an append to a sheet). No row is lost;
    /// repeats are told apart by `_runnel_raw_id`. `rerun_with_the_same_run_key` and
    /// `crash_before_commit` are not asserted.
    AtLeastOnce,
    /// Nothing is stored. No scenario applies.
    Discarding,
}

impl GuaranteeClass {
    /// Whether the scenario `name` is asserted for a destination of this class.
    pub fn applies(self, scenario: &str) -> bool {
        match self {
            Self::Atomic => true,
            Self::Stepped => scenario != "crash_before_commit",
            Self::AtLeastOnce => !matches!(
                scenario,
                "rerun_with_the_same_run_key" | "crash_before_commit"
            ),
            Self::Discarding => false,
        }
    }
}

/// One row of the source, and of the committed view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub id: i64,
    pub name: String,
    pub updated_at: String,
    pub region: Option<String>,
}

impl Row {
    pub fn new(id: i64, name: &str, updated_at: &str) -> Self {
        Self {
            id,
            name: name.to_owned(),
            updated_at: updated_at.to_owned(),
            region: None,
        }
    }

    pub fn in_region(mut self, region: &str) -> Self {
        self.region = Some(region.to_owned());
        self
    }

    /// The record the source serves.
    pub fn json(&self) -> Value {
        let mut record = json!({"id": self.id, "name": self.name, "updated_at": self.updated_at});
        if let Some(region) = &self.region {
            record["region"] = json!(region);
        }
        record
    }
}

/// What a reader sees of a row: the key, the name and the optional column of the drift scenario.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Seen {
    pub id: i64,
    pub name: String,
    pub region: Option<String>,
}

impl From<&Row> for Seen {
    fn from(row: &Row) -> Self {
        Self {
            id: row.id,
            name: row.name.clone(),
            region: row.region.clone(),
        }
    }
}

/// The instant of day `n` of January 2026, in the cursor format of the source.
pub fn day(n: u32) -> String {
    format!("2026-01-{n:02}T00:00:00Z")
}

/// The rows of the first run.
pub fn first_rows() -> Vec<Row> {
    vec![Row::new(1, "alpha", &day(1)), Row::new(2, "beta", &day(2))]
}

/// The rows the source holds after a change: row 1 has a new name and a later cursor, row 2 is as it
/// was, row 3 is new.
pub fn changed_rows() -> Vec<Row> {
    vec![
        Row::new(1, "alpha-v2", &day(3)),
        Row::new(2, "beta", &day(2)),
        Row::new(3, "gamma", &day(4)),
    ]
}

/// A source whose newest-first answer puts an older version after a newer one, in two states.
pub fn winner_rows_first() -> Vec<Row> {
    vec![
        Row::new(1, "one-new", &day(3)),
        Row::new(1, "one-old", &day(1)),
        Row::new(2, "two", &day(2)),
    ]
}

/// The second state of the winner scenario: key 2 has a newer version, key 3 arrives newest first.
pub fn winner_rows_second() -> Vec<Row> {
    vec![
        Row::new(1, "one-new", &day(3)),
        Row::new(2, "two-newer", &day(5)),
        Row::new(3, "three-new", &day(7)),
        Row::new(3, "three-old", &day(6)),
    ]
}

/// What a reader must see after the runs that read `states` (the rows the source held at each run),
/// in the order of (id, name, region). This is the contract of
/// `docs/reference/delivery-guarantees.md` for the five pairs.
///
/// An incremental run reads the rows whose cursor is after the last one committed and leaves the
/// row at the cursor, which the source answers again, out. A deduplicating mode keeps, for each
/// key, the row with the highest cursor, a later position winning a tie, and a row of the current
/// run winning over a committed one.
pub fn expected_view(pair: Pair, states: &[Vec<Row>]) -> Vec<Seen> {
    let mut view: Vec<Row> = Vec::new();
    let mut cursor: Option<String> = None;
    for state in states {
        let read: Vec<Row> = state
            .iter()
            .filter(|row| match (&cursor, pair.incremental()) {
                (Some(cursor), true) => row.updated_at.as_str() > cursor.as_str(),
                _ => true,
            })
            .cloned()
            .collect();
        let newest = read.iter().map(|row| row.updated_at.clone()).max();
        if let Some(newest) = newest.filter(|_| pair.incremental()) {
            cursor = Some(newest);
        }
        view = match pair.write_mode {
            "append" => view.into_iter().chain(read).collect(),
            "overwrite" => read,
            "overwrite_deduped" => deduplicated(read),
            _ => deduplicated(view.into_iter().chain(read).collect()),
        };
    }
    let mut seen: Vec<Seen> = view.iter().map(Seen::from).collect();
    seen.sort();
    seen
}

/// One row per key: the highest cursor, then the later position.
fn deduplicated(rows: Vec<Row>) -> Vec<Row> {
    let mut winners: Vec<Row> = Vec::new();
    for row in rows {
        match winners.iter().position(|winner| winner.id == row.id) {
            Some(at) => {
                if row.updated_at >= winners[at].updated_at {
                    winners[at] = row;
                }
            }
            None => winners.push(row),
        }
    }
    winners
}

/// A plain HTTP server over rows it can be told to change. `GET /items?since=T` answers the rows whose
/// `updated_at` is at or after T, in the order they were set. It counts the requests it answers and
/// can be told to answer every request with a server error.
pub struct Source {
    port: u16,
    rows: Arc<Mutex<Vec<Value>>>,
    requests: Arc<AtomicUsize>,
    failing: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Source {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the loopback source");
        listener.set_nonblocking(true).expect("non-blocking source");
        let port = listener.local_addr().expect("source address").port();
        let rows: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(AtomicUsize::new(0));
        let failing = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (rows, requests, failing, stop) = (
                Arc::clone(&rows),
                Arc::clone(&requests),
                Arc::clone(&failing),
                Arc::clone(&stop),
            );
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok((mut socket, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    socket.set_nonblocking(false).expect("blocking socket");
                    socket
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .expect("read timeout");
                    let mut head = Vec::new();
                    let mut byte = [0_u8];
                    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                        if socket.read_exact(&mut byte).is_err() {
                            break;
                        }
                        head.push(byte[0]);
                    }
                    requests.fetch_add(1, Ordering::SeqCst);
                    if failing.load(Ordering::SeqCst) {
                        let body = b"unavailable";
                        let _ = socket.write_all(
                            format!(
                                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            )
                            .as_bytes(),
                        );
                        let _ = socket.write_all(body);
                        let _ = socket.flush();
                        continue;
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let target = head
                        .lines()
                        .next()
                        .and_then(|line| line.split(' ').nth(1))
                        .unwrap_or("")
                        .to_owned();
                    let since = target
                        .split_once("since=")
                        .map(|(_, rest)| rest.split('&').next().unwrap_or(""))
                        .map(|value| value.replace("%3A", ":").replace("%3a", ":"))
                        .unwrap_or_default();
                    let body: Vec<Value> = rows
                        .lock()
                        .expect("source rows")
                        .iter()
                        .filter(|row| row["updated_at"].as_str().unwrap_or("") >= since.as_str())
                        .cloned()
                        .collect();
                    let body = serde_json::to_vec(&body).expect("source body");
                    let _ = socket.write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    );
                    let _ = socket.write_all(&body);
                    let _ = socket.flush();
                }
            })
        };
        Self {
            port,
            rows,
            requests,
            failing,
            stop,
            handle: Some(handle),
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// The rows the source serves from now on, in this order.
    pub fn set(&self, rows: &[Row]) {
        *self.rows.lock().expect("source rows") = rows.iter().map(Row::json).collect();
    }

    /// The number of requests answered so far.
    pub fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    /// Whether every request is answered with a server error.
    pub fn fail(&self, failing: bool) {
        self.failing.store(failing, Ordering::SeqCst);
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// The schema a run declares for the stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Schema {
    /// `id`, `name` and `updated_at`, the cursor typed as a date-time.
    Base,
    /// The base schema and an optional `region`.
    WithRegion,
}

/// One run of the pipeline.
#[derive(Clone, Debug)]
pub struct RunRequest {
    pub key: String,
    pub schema: Schema,
}

impl RunRequest {
    pub fn new(key: &str) -> Self {
        Self {
            key: key.to_owned(),
            schema: Schema::Base,
        }
    }

    pub fn with_schema(mut self, schema: Schema) -> Self {
        self.schema = schema;
        self
    }
}

/// What a run printed.
#[derive(Clone, Debug)]
pub struct RunReport {
    pub exit: Option<i32>,
    /// The JSON result on stdout, `null` when the run printed none.
    pub json: Value,
    /// Everything the run printed on stdout and stderr.
    pub text: String,
}

impl RunReport {
    pub fn succeeded(&self) -> bool {
        self.exit == Some(0) && self.json["status"] == "succeeded"
    }

    pub fn reused(&self) -> bool {
        self.json["reused"] == true
    }

    pub fn idle(&self) -> bool {
        self.json["idle"] == true
    }

    /// The records the run wrote, summed over its outputs: the objects of an object destination
    /// (`outputs`) and the tables of a table destination (`duckdb_outputs`, `bigquery_outputs`, and
    /// so on: every list the result names `*_outputs`).
    pub fn records(&self) -> u64 {
        self.json
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(key, _)| key.as_str() == "outputs" || key.ends_with("_outputs"))
            .filter_map(|(_, outputs)| outputs.as_array())
            .flatten()
            .map(|output| output["records"].as_u64().unwrap_or(0))
            .sum()
    }

    /// Whether the run's output names `code`.
    pub fn mentions(&self, code: &str) -> bool {
        self.text.contains(code)
    }
}

/// What a destination implements to take part in the suite.
pub trait Harness {
    /// The destination type, as `runnel destination describe` names it.
    fn destination(&self) -> &'static str;

    /// What a failure message names: the destination and its variant, such as `local/parquet`.
    fn label(&self) -> String;

    fn class(&self) -> GuaranteeClass;

    /// Start from nothing: a fresh destination and a fresh pipeline for `pair`, reading `source`.
    fn begin(&mut self, pair: Pair, source: &Source);

    /// Run the pipeline once.
    fn run(&mut self, request: &RunRequest) -> RunReport;

    /// Run the pipeline so that it stops before its commit, and report how it ended. The strongest
    /// stop the destination offers: a process that dies after it staged its data, or, where the binary
    /// has no such point, a run that fails at its source.
    fn stop_before_commit(&mut self, request: &RunRequest, source: &Source) -> RunReport;

    /// The rows a reader sees in the committed view of the stream.
    fn view(&mut self) -> Vec<Seen>;

    /// The committed cursors of the pipeline (`cursor_states` of the commit pointer), `null` when
    /// the destination holds none yet.
    fn committed_cursors(&mut self) -> Value;

    /// How long after a stop a run must wait before it can resume (the lease of a run that died).
    fn resume_wait(&self) -> Duration {
        Duration::ZERO
    }

    /// The run key that completes the run `stop_before_commit` stopped (`run-2`). A run that ended
    /// in a recorded failure (a source that answered 500) returns that failure for its own key, so a
    /// destination whose stop is such a failure names a new key here; a process that died leaves no
    /// record, and its own key runs again once its lease has expired.
    fn resume_key(&self) -> &'static str {
        "run-2"
    }

    /// Whether the JSON result of a repeated run says `reused`. A destination whose result has not
    /// been read for that flag says `false` and the scenario asserts the view only.
    fn reports_reuse(&self) -> bool {
        true
    }

    /// Whether the records a run of a deduplicating mode reports are the rows of the merged view it
    /// published, so a run that read nothing new reports the rows already there: an object
    /// destination that merges its whole view on every run (`incremental_merge: false`, the
    /// default) publishes the view again, and DuckDB reports the row count of the table the merge
    /// left (`adapters/duckdb/src/sink.rs`, the figure its deduplication limits are checked on).
    /// The view does not change either way.
    fn republishes_deduplicated_view(&self) -> bool {
        false
    }

    /// Whether an empty overwrite that the destination refuses is reported under its own code
    /// (`empty_overwrite_rejected`, `RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED`). A destination that
    /// refuses it under the generic `execution_failed` says `false`, and the scenario asserts that
    /// code instead: the refusal itself, a failed run and a view that did not change, is the same.
    fn names_empty_overwrite_refusal(&self) -> bool {
        true
    }
}

/// A scenario of the suite.
pub struct Scenario {
    pub name: &'static str,
    /// The write modes the scenario is stated for.
    pub modes: &'static [&'static str],
    pub run: fn(&mut dyn Harness, Pair),
}

const ALL_MODES: &[&str] = &["append", "overwrite", "append_deduped", "overwrite_deduped"];
const DEDUPLICATING: &[&str] = &["append_deduped", "overwrite_deduped"];

/// The scenarios, in the order of the table of the module documentation.
pub const SCENARIOS: [Scenario; 8] = [
    Scenario {
        name: "first_run",
        modes: ALL_MODES,
        run: first_run,
    },
    Scenario {
        name: "rerun_with_the_same_run_key",
        modes: ALL_MODES,
        run: rerun_with_the_same_run_key,
    },
    Scenario {
        name: "rerun_with_the_same_data",
        modes: ALL_MODES,
        run: rerun_with_the_same_data,
    },
    Scenario {
        name: "rerun_with_changed_data",
        modes: ALL_MODES,
        run: rerun_with_changed_data,
    },
    Scenario {
        name: "crash_before_commit",
        modes: ALL_MODES,
        run: crash_before_commit,
    },
    Scenario {
        name: "dedup_key_and_winner",
        modes: DEDUPLICATING,
        run: dedup_key_and_winner,
    },
    Scenario {
        name: "schema_drift_addition",
        modes: ALL_MODES,
        run: schema_drift_addition,
    },
    Scenario {
        name: "empty_run",
        modes: ALL_MODES,
        run: empty_run,
    },
];

/// The names of the scenarios.
pub fn scenario_names() -> Vec<&'static str> {
    SCENARIOS.iter().map(|scenario| scenario.name).collect()
}

/// Run the scenario `name` for every pair in its scope that the class of the harness asserts.
///
/// # Panics
///
/// Panics when no scenario has the name, or when an assertion of the scenario fails; the message
/// names the destination, the scenario and the pair.
pub fn run_scenario(harness: &mut dyn Harness, name: &str) {
    let scenario = SCENARIOS
        .iter()
        .find(|scenario| scenario.name == name)
        .unwrap_or_else(|| panic!("the suite has no scenario `{name}`"));
    if !harness.class().applies(scenario.name) {
        return;
    }
    for pair in PAIRS {
        if scenario.modes.contains(&pair.write_mode) {
            (scenario.run)(harness, pair);
        }
    }
}

fn context(harness: &dyn Harness, scenario: &str, pair: Pair) -> String {
    format!("{} / {scenario} / {}", harness.label(), pair.name())
}

fn sorted(mut view: Vec<Seen>) -> Vec<Seen> {
    view.sort();
    view
}

fn names(view: &[Seen]) -> Vec<(i64, &str)> {
    view.iter()
        .map(|seen| (seen.id, seen.name.as_str()))
        .collect()
}

#[track_caller]
fn assert_view(harness: &mut dyn Harness, context: &str, pair: Pair, states: &[Vec<Row>]) {
    let expected = expected_view(pair, states);
    let actual = sorted(harness.view());
    assert_eq!(
        names(&actual),
        names(&expected),
        "{context}: the view a reader sees (id, name)\nactual:   {actual:?}\nexpected: {expected:?}"
    );
    assert_eq!(actual, expected, "{context}: the view a reader sees");
}

#[track_caller]
fn assert_succeeded(report: &RunReport, context: &str) {
    assert!(report.succeeded(), "{context}: {report:?}");
}

fn first_run(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "first_run", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    let report = harness.run(&RunRequest::new("run-1"));
    assert_succeeded(&report, &context);
    assert!(!report.reused(), "{context}: {report:?}");
    assert_eq!(report.records(), 2, "{context}: {report:?}");
    assert_view(harness, &context, pair, &[first_rows()]);
    let cursors = harness.committed_cursors();
    assert!(!cursors.is_null(), "{context}: the commit holds no pointer");
    if pair.incremental() {
        assert!(
            cursors.as_object().is_some_and(|map| !map.is_empty()),
            "{context}: an incremental stream commits its cursor: {cursors}"
        );
    }
}

fn rerun_with_the_same_run_key(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "rerun_with_the_same_run_key", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    let cursors = harness.committed_cursors();
    let requests = source.requests();
    // The source changes, so a run that read it again would show.
    source.set(&changed_rows());
    let again = harness.run(&RunRequest::new("run-1"));
    assert_succeeded(&again, &context);
    if harness.reports_reuse() {
        assert!(again.reused(), "{context}: {again:?}");
        assert_eq!(
            source.requests(),
            requests,
            "{context}: a reused run reads nothing"
        );
    }
    assert_view(harness, &context, pair, &[first_rows()]);
    assert_eq!(
        harness.committed_cursors(),
        cursors,
        "{context}: a reused run moves nothing"
    );
}

fn rerun_with_the_same_data(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "rerun_with_the_same_data", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    assert_succeeded(&harness.run(&RunRequest::new("run-2")), &context);
    assert_view(harness, &context, pair, &[first_rows(), first_rows()]);
}

fn rerun_with_changed_data(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "rerun_with_changed_data", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    source.set(&changed_rows());
    assert_succeeded(&harness.run(&RunRequest::new("run-2")), &context);
    assert_view(harness, &context, pair, &[first_rows(), changed_rows()]);
}

fn crash_before_commit(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "crash_before_commit", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    let cursors = harness.committed_cursors();
    source.set(&changed_rows());
    let stopped = harness.stop_before_commit(&RunRequest::new("run-2"), &source);
    assert!(
        !stopped.succeeded(),
        "{context}: the stopped run must not commit: {stopped:?}"
    );
    source.fail(false);
    assert_view(harness, &context, pair, &[first_rows()]);
    assert_eq!(
        harness.committed_cursors(),
        cursors,
        "{context}: a run that stopped before its commit moves no cursor"
    );
    // The resume is the part that waits for the lease of a run that died, so a destination with a
    // wait runs it in its own `full_` test through `resume_after_crash`.
    if harness.resume_wait().is_zero() {
        resume_after_stop(harness, pair, &context);
    }
}

/// The rest of `crash_before_commit`: the run key of the stopped run completes it, once.
fn resume_after_stop(harness: &mut dyn Harness, pair: Pair, context: &str) {
    let key = harness.resume_key();
    assert_succeeded(&harness.run(&RunRequest::new(key)), context);
    assert_view(harness, context, pair, &[first_rows(), changed_rows()]);
    let cursors = harness.committed_cursors();
    let again = harness.run(&RunRequest::new(key));
    assert_succeeded(&again, context);
    assert_view(harness, context, pair, &[first_rows(), changed_rows()]);
    assert_eq!(
        harness.committed_cursors(),
        cursors,
        "{context}: a repeated run moves nothing"
    );
}

/// `crash_before_commit` with the wait of the lease: stop, wait, resume. Run by the destinations
/// whose [`Harness::resume_wait`] is not zero, in an ignored test of the full profile.
pub fn resume_after_crash(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "resume_after_crash", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    source.set(&changed_rows());
    let stopped = harness.stop_before_commit(&RunRequest::new("run-2"), &source);
    assert!(!stopped.succeeded(), "{context}: {stopped:?}");
    source.fail(false);
    thread::sleep(harness.resume_wait());
    resume_after_stop(harness, pair, &context);
}

fn dedup_key_and_winner(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "dedup_key_and_winner", pair);
    let source = Source::start();
    source.set(&winner_rows_first());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    assert_view(harness, &context, pair, &[winner_rows_first()]);
    source.set(&winner_rows_second());
    assert_succeeded(&harness.run(&RunRequest::new("run-2")), &context);
    let states = [winner_rows_first(), winner_rows_second()];
    assert_view(harness, &context, pair, &states);
    // One row per key, and the highest cursor of key 3 won over its later position.
    let view = harness.view();
    let mut keys: Vec<i64> = view.iter().map(|seen| seen.id).collect();
    keys.sort_unstable();
    keys.dedup();
    assert_eq!(
        keys.len(),
        view.len(),
        "{context}: one row per key: {view:?}"
    );
    assert!(
        view.iter()
            .any(|seen| seen.id == 3 && seen.name == "three-new"),
        "{context}: the highest cursor wins over the later position: {view:?}"
    );
}

fn schema_drift_addition(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "schema_drift_addition", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    let grown = vec![
        Row::new(1, "alpha", &day(1)),
        Row::new(2, "beta", &day(2)),
        Row::new(4, "delta", &day(5)).in_region("north"),
    ];
    source.set(&grown);
    let report = harness.run(&RunRequest::new("run-2").with_schema(Schema::WithRegion));
    assert_succeeded(&report, &context);
    assert_view(harness, &context, pair, &[first_rows(), grown]);
    let view = harness.view();
    assert!(
        view.iter()
            .any(|seen| seen.id == 4 && seen.region.as_deref() == Some("north")),
        "{context}: the new column carries the new value: {view:?}"
    );
    assert!(
        view.iter()
            .filter(|seen| seen.id != 4)
            .all(|seen| seen.region.is_none()),
        "{context}: the older rows have no value for the new column: {view:?}"
    );
}

fn empty_run(harness: &mut dyn Harness, pair: Pair) {
    let context = context(harness, "empty_run", pair);
    let source = Source::start();
    source.set(&first_rows());
    harness.begin(pair, &source);
    assert_succeeded(&harness.run(&RunRequest::new("run-1")), &context);
    let cursors = harness.committed_cursors();
    source.set(&[]);
    let report = harness.run(&RunRequest::new("run-2"));
    if pair.replaces() {
        assert_eq!(report.exit, Some(3), "{context}: {report:?}");
        if harness.names_empty_overwrite_refusal() {
            assert!(
                report.mentions("empty_overwrite_rejected")
                    || report.mentions("RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED"),
                "{context}: an empty overwrite names its refusal: {report:?}"
            );
        } else {
            assert_eq!(
                report.json["code"], "execution_failed",
                "{context}: the generic code this destination refuses under: {report:?}"
            );
        }
        assert_view(harness, &context, pair, &[first_rows()]);
    } else {
        assert_succeeded(&report, &context);
        let published = if pair.deduplicates() && harness.republishes_deduplicated_view() {
            first_rows().len() as u64
        } else {
            0
        };
        assert_eq!(
            report.records(),
            published,
            "{context}: an empty run adds no row (the merged view it publishes again is counted): {report:?}"
        );
        assert_view(harness, &context, pair, &[first_rows(), Vec::new()]);
    }
    assert_eq!(
        harness.committed_cursors(),
        cursors,
        "{context}: an empty run moves no cursor"
    );
}
