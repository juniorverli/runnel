//! Whole incremental runs of the ClickHouse destination against a stand-in server that keeps the
//! tables a run touches: the control table with the publication markers, the lease log, the
//! staging table and the target table.
//!
//! The committed cursor of an incremental stream lives in the `published` marker of the control
//! table, next to the rows it covers. These runs prove what that gives: a second run reads from the
//! cursor the first committed, a visibility statement whose answer was lost is reconciled by the
//! retry instead of being repeated, two runs of one pipeline cannot both load, and a `published`
//! marker that fails to write leaves the cursor where it was while the retry confirms the rows
//! that landed.

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;
#[path = "../../../dev/test-fixtures/src/incremental_run.rs"]
mod incremental_run;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use incremental_run::{
    Documents, SourceHttp, failure_code, properties, record, run_attempt, succeeded,
};
use runnel_clickhouse::run::ClickHouseRuntime;
use runnel_core::commit::{RunFailure, RunManifest};
use runnel_core::execution::HttpRequest;
use runnel_core::output_contract::META_COLUMN;
use serde_json::{Value, json};

type RunResult = Result<(RunManifest, bool), RunFailure>;

const DESTINATION: &str = "type: clickhouse\nurl: https://clickhouse.example:8443\ndatabase: db\ntable_prefix: runnel\nuser_secret: env:RUNNEL_TEST_CLICKHOUSE_USER\npassword_secret: env:RUNNEL_TEST_CLICKHOUSE_PASSWORD\nwrite_mode: append\n";

fn destination(write_mode: &str) -> String {
    destination_with(write_mode, &properties(), "")
}

/// A destination document that declares `properties` as its schema, with `extra` (whole YAML
/// lines) before it.
fn destination_with(write_mode: &str, properties: &Value, extra: &str) -> String {
    let schema = json!({"type": "object", "properties": properties});
    format!(
        "{}{extra}schema: {schema}\n",
        DESTINATION.replace("write_mode: append", &format!("write_mode: {write_mode}"))
    )
}

/// One row of the control table.
#[derive(Clone)]
struct ControlRow {
    run_id: String,
    status: String,
    payload: String,
}

/// One claim row of the lease log.
#[derive(Clone)]
struct Claim {
    run: String,
    attempt: String,
    owner: String,
    expires_at_ms: u64,
    released: bool,
}

/// A statement that fails: the server answers `status`, and it applied the statement first when
/// `applied` is set (an answer that was lost on the way back).
struct Fault {
    needle: &'static str,
    status: u16,
    applied: bool,
}

#[derive(Default)]
struct Server {
    control: Vec<ControlRow>,
    claims: Vec<Claim>,
    now_ms: u64,
    staged: Vec<Value>,
    target: Vec<Value>,
    faults: Vec<Fault>,
    /// Every statement received (the query, not the body), in order.
    statements: Vec<String>,
    /// The columns of the target table as the `CREATE TABLE` that made it declared them. The
    /// stand-in reads the statement text: it does not run `ALTER TABLE`, and it does not check
    /// that an `INSERT ... SELECT` names columns the table has.
    layout: Option<Vec<(String, String)>>,
}

/// The `(name, type)` of each column in the column list of a `CREATE TABLE` statement.
fn declared_layout(statement: &str) -> Vec<(String, String)> {
    let start = statement.find(" (`").expect("a column list") + 2;
    let end = statement.rfind(") ENGINE").expect("an engine clause");
    statement[start..end]
        .split(", `")
        .map(|column| {
            let (name, ty) = column
                .trim_start_matches('`')
                .split_once("` ")
                .expect("a name and a type");
            (name.to_owned(), ty.to_owned())
        })
        .collect()
}

fn statement_of(request: &HttpRequest) -> (String, String, BTreeMap<String, String>) {
    let url = url::Url::parse(&request.url).unwrap();
    let body = String::from_utf8(request.body.clone().unwrap_or_default()).unwrap();
    let statement = url
        .query_pairs()
        .find(|(key, _)| key == "query")
        .map_or_else(|| body.clone(), |(_, value)| value.into_owned());
    let params = url
        .query_pairs()
        .filter_map(|(key, value)| {
            key.strip_prefix("param_")
                .map(|name| (name.to_owned(), value.into_owned()))
        })
        .collect();
    (statement, body, params)
}

/// The run a row of the target belongs to, from its metadata column.
fn row_run(row: &Value) -> Option<String> {
    let meta = &row[META_COLUMN];
    let meta: Value = match meta {
        Value::String(text) => serde_json::from_str(text).ok()?,
        other => other.clone(),
    };
    meta["run_id"].as_str().map(str::to_owned)
}

impl Server {
    fn apply(&mut self, statement: &str, body: &str, params: &BTreeMap<String, String>) -> String {
        let param = |name: &str| params.get(name).cloned().unwrap_or_default();
        self.statements.push(statement.to_owned());
        if statement.starts_with("CREATE TABLE IF NOT EXISTS `db`.`runnel_[") {
            // `IF NOT EXISTS`: a table that exists keeps the layout it has.
            if self.layout.is_none() {
                self.layout = Some(declared_layout(statement));
            }
            String::new()
        } else if statement.contains("FROM system.columns") {
            self.layout
                .iter()
                .flatten()
                .map(|(name, ty)| format!("{}\n", json!({"name": name, "type": ty})))
                .collect()
        } else if statement.starts_with("INSERT INTO `db`.`runnel_lease_log`") {
            let released = statement.contains("toUInt64(1)");
            let ttl: u64 = param("ttl").parse().unwrap_or(0);
            self.claims.push(Claim {
                run: param("run"),
                attempt: param("att"),
                owner: param("owner"),
                expires_at_ms: if released { 0 } else { self.now_ms + ttl },
                released,
            });
            String::new()
        } else if statement.starts_with("SELECT count() FROM (SELECT run_id") {
            let mut holders: BTreeMap<(String, String, String), (bool, u64)> = BTreeMap::new();
            for claim in &self.claims {
                let entry = holders
                    .entry((
                        claim.run.clone(),
                        claim.attempt.clone(),
                        claim.owner.clone(),
                    ))
                    .or_default();
                entry.0 |= claim.released;
                entry.1 = entry.1.max(claim.expires_at_ms);
            }
            let me = (param("run"), param("att"), param("owner"));
            let rivals = holders
                .iter()
                .filter(|(key, (released, expires))| {
                    **key != me && !released && *expires > self.now_ms
                })
                .count();
            format!("{rivals}\n")
        } else if statement.starts_with("INSERT INTO `db`.`runnel_control`") {
            let row: Value = serde_json::from_str(body.trim()).unwrap();
            self.control.push(ControlRow {
                run_id: row["run_id"].as_str().unwrap().to_owned(),
                status: row["status"].as_str().unwrap().to_owned(),
                payload: row["payload"].as_str().unwrap().to_owned(),
            });
            String::new()
        } else if statement.contains("`db`.`runnel_stg_")
            && (statement.starts_with("DROP TABLE") || statement.starts_with("CREATE TABLE"))
        {
            // One staging table at a time: dropping or creating it leaves it empty.
            self.staged.clear();
            String::new()
        } else if statement.starts_with("INSERT INTO `db`.`runnel_stg_") {
            self.staged
                .extend(body.lines().map(|line| serde_json::from_str(line).unwrap()));
            String::new()
        } else if statement.contains(") SELECT `") && statement.contains("FROM `db`.`runnel_stg_") {
            // The visibility statement of an append: the staged rows join the target.
            self.target.append(&mut self.staged.clone());
            String::new()
        } else if statement.starts_with("SELECT count() FROM `db`.`runnel_stg_") {
            format!("{}\n", self.staged.len())
        } else if statement.contains("JSONExtractString(toString(") {
            let landed = self
                .target
                .iter()
                .filter(|row| row_run(row).as_deref() == Some(param("run").as_str()))
                .count();
            format!("{landed}\n")
        } else if statement.contains("JSONHas(payload, 'cursor')") {
            self.committed_cursor(&param("run"), &param("stream"))
        } else if statement.contains("uniqExact(run_id)") {
            let runs: std::collections::BTreeSet<&str> = self
                .control
                .iter()
                .filter(|row| row.status == "published" && row.run_id != param("run"))
                .filter(|row| stream_of(&row.payload) == param("stream"))
                .map(|row| row.run_id.as_str())
                .collect();
            format!("{}\n", runs.len())
        } else if statement.starts_with("SELECT status, payload FROM `db`.`runnel_control`") {
            self.control
                .iter()
                .filter(|row| row.run_id == param("run"))
                .filter(|row| row.status == "publishing" || row.status == "published")
                .map(|row| {
                    format!(
                        "{}\n",
                        json!({"status": row.status, "payload": row.payload})
                    )
                })
                .collect()
        } else if statement.contains("status = 'succeeded'") {
            let count = self
                .control
                .iter()
                .filter(|row| row.run_id == param("run") && row.status == "succeeded")
                .count();
            format!("{count}\n")
        } else if statement.contains("FROM system.processes") {
            "0\n".to_owned()
        } else {
            String::new()
        }
    }

    /// The payload of the `published` marker with the highest generation among the other runs.
    fn committed_cursor(&self, run: &str, stream: &str) -> String {
        self.control
            .iter()
            .filter(|row| row.status == "published" && row.run_id != run)
            .filter(|row| stream_of(&row.payload) == stream)
            .filter_map(|row| {
                let payload: Value = serde_json::from_str(&row.payload).ok()?;
                let generation = payload["cursor"]["generation"].as_i64()?;
                Some((generation, row.payload.clone()))
            })
            .max_by_key(|(generation, _)| *generation)
            .map(|(_, payload)| format!("{}\n", json!({ "payload": payload })))
            .unwrap_or_default()
    }

    /// Whether any marker of the control table carries a cursor.
    fn cursors(&self) -> Vec<Value> {
        self.control
            .iter()
            .filter(|row| row.status == "published")
            .filter_map(|row| serde_json::from_str::<Value>(&row.payload).ok())
            .filter_map(|payload| payload.get("cursor").cloned())
            .collect()
    }
}

fn stream_of(payload: &str) -> String {
    serde_json::from_str::<Value>(payload)
        .ok()
        .and_then(|payload| payload["stream_key"].as_str().map(str::to_owned))
        .unwrap_or_default()
}

fn answer(state: &Arc<Mutex<Server>>, request: &HttpRequest) -> (u16, Vec<u8>) {
    let (statement, body, params) = statement_of(request);
    let mut server = state.lock().unwrap();
    let seen = format!("{statement}\n{body}");
    let fault = server
        .faults
        .iter()
        .position(|fault| seen.contains(fault.needle));
    let fault = fault.map(|index| server.faults.remove(index));
    match fault {
        Some(Fault {
            status,
            applied: false,
            ..
        }) => (
            status,
            b"Code: 999. DB::Exception: stand-in failure".to_vec(),
        ),
        Some(Fault {
            status,
            applied: true,
            ..
        }) => {
            server.apply(&statement, &body, &params);
            (
                status,
                b"Code: 999. DB::Exception: stand-in failure".to_vec(),
            )
        }
        None => (200, server.apply(&statement, &body, &params).into_bytes()),
    }
}

fn answering(state: &Arc<Mutex<Server>>) -> buffered_run::Answer {
    let state = state.clone();
    Box::new(move |request| answer(&state, request))
}

fn setup(label: &str) -> (Documents, runnel_core::ValidatedConfiguration) {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_clickhouse::register();
    let documents = Documents::new(label);
    let loaded = documents.load(&destination("append"), true);
    (documents, loaded)
}

struct Run {
    result: RunResult,
    http: SourceHttp,
}

fn go(
    loaded: &runnel_core::ValidatedConfiguration,
    state: &Arc<Mutex<Server>>,
    run_id: &str,
    attempt: &str,
    start: i64,
    records: Vec<Value>,
) -> Run {
    let mut http = SourceHttp::new(records, answering(state));
    let result = run_attempt(
        &ClickHouseRuntime,
        loaded,
        run_id,
        attempt,
        start,
        &mut http,
    );
    Run { result, http }
}

const FIRST: i64 = 1_780_000_000;
const LATER: i64 = 1_780_100_000;

/// The first run reads from the start the source declares and commits the cursor of its rows in
/// the marker of its stream; the next one reads from that cursor and appends its own rows.
#[test]
fn a_resumed_run_reads_from_the_cursor_the_first_run_committed() {
    let (_documents, loaded) = setup("clickhouse-resume");
    let state = Arc::new(Mutex::new(Server::default()));

    let first = go(
        &loaded,
        &state,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(first.http.first_start(), "2024-01-01");
    succeeded(first.result);
    assert_eq!(state.lock().unwrap().cursors().len(), 1);
    assert_eq!(state.lock().unwrap().target.len(), 1);

    let second = go(
        &loaded,
        &state,
        "run-2",
        "attempt-2",
        LATER,
        vec![record(2, "2024-01-03")],
    );
    assert_ne!(
        second.http.first_start(),
        "2024-01-01",
        "the committed cursor is read back"
    );
    succeeded(second.result);
    let server = state.lock().unwrap();
    assert_eq!(server.target.len(), 2, "an incremental run appends");
    let cursors = server.cursors();
    assert_eq!(cursors.len(), 2);
    assert!(
        cursors[1]["generation"].as_i64() > cursors[0]["generation"].as_i64(),
        "a later run commits a higher generation"
    );
}

/// A run notes whether it moved anything, as the core's commit path does for every other
/// destination: a run that published rows made progress, and a later run that read nothing and
/// moved no cursor did not.
#[test]
fn a_run_notes_whether_it_moved_anything() {
    let (_documents, loaded) = setup("clickhouse-progress");
    let state = Arc::new(Mutex::new(Server::default()));
    let _ = runnel_core::run_progress::take();

    let first = go(
        &loaded,
        &state,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    succeeded(first.result);
    let progress = runnel_core::run_progress::take().expect("the first run noted its progress");
    assert!(progress.progress, "a run that published rows moved");
    assert!(progress.streams.is_empty());

    let second = go(&loaded, &state, "run-2", "attempt-2", LATER, Vec::new());
    succeeded(second.result);
    let progress = runnel_core::run_progress::take().expect("the second run noted its progress");
    assert!(!progress.progress, "a run that read nothing moved nothing");
    assert_eq!(progress.streams.len(), 1);
    assert!(!progress.streams[0].cursor_advanced);
}

/// The append reached the table and its answer was lost. The retry finds the rows of the run in the
/// target and confirms them instead of appending again, and the cursor moves with that
/// confirmation.
#[test]
fn a_retry_after_a_lost_acknowledgement_confirms_the_rows_that_landed() {
    let (_documents, loaded) = setup("clickhouse-lost-ack");
    let state = Arc::new(Mutex::new(Server::default()));
    state.lock().unwrap().faults.push(Fault {
        needle: ") SELECT `",
        status: 500,
        applied: true,
    });

    let failed = go(
        &loaded,
        &state,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    assert_ne!(failure_code(&failed.result), "");
    assert_eq!(state.lock().unwrap().target.len(), 1, "the append landed");
    assert!(
        state.lock().unwrap().cursors().is_empty(),
        "no cursor moved without a confirmed publication"
    );

    // The first attempt's lease is long past when the retry starts.
    state.lock().unwrap().now_ms += 3_600_000;
    let retried = go(
        &loaded,
        &state,
        "run-1",
        "attempt-2",
        LATER,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(
        retried.http.first_start(),
        "2024-01-01",
        "the retry reads the range of its first attempt"
    );
    succeeded(retried.result);
    let server = state.lock().unwrap();
    assert_eq!(server.target.len(), 1, "the retry did not append again");
    assert_eq!(
        server.cursors().len(),
        1,
        "the confirmed rows moved the cursor"
    );
}

/// While one run loads, a second run of the same pipeline is refused: the claim in the lease log
/// is live, so only one run at a time changes the target.
#[test]
fn two_competing_runs_do_not_both_load() {
    let (_documents, loaded) = setup("clickhouse-compete");
    let state = Arc::new(Mutex::new(Server::default()));
    let rival: Arc<Mutex<Option<Run>>> = Arc::new(Mutex::new(None));

    let slot = rival.clone();
    let shared = state.clone();
    let rival_document = destination("append");
    let observing: buffered_run::Answer = Box::new(move |request| {
        let (statement, _, _) = statement_of(request);
        // The first run is loading its staging table: its claim is live.
        if statement.starts_with("INSERT INTO `db`.`runnel_stg_") && slot.lock().unwrap().is_none()
        {
            let rival_documents = Documents::new("clickhouse-rival");
            let rival_loaded = rival_documents.load(&rival_document, true);
            let attempt = go(
                &rival_loaded,
                &shared,
                "run-2",
                "attempt-2",
                FIRST + 1,
                vec![record(9, "2024-01-02")],
            );
            *slot.lock().unwrap() = Some(attempt);
        }
        answer(&shared, request)
    });
    let mut http = SourceHttp::new(vec![record(1, "2024-01-02")], observing);
    let first = run_attempt(
        &ClickHouseRuntime,
        &loaded,
        "run-1",
        "attempt-1",
        FIRST,
        &mut http,
    );
    succeeded(first);

    let rival = rival
        .lock()
        .unwrap()
        .take()
        .expect("the rival run happened");
    assert_eq!(failure_code(&rival.result), "lease_held");
    let server = state.lock().unwrap();
    assert_eq!(server.target.len(), 1, "only the first run loaded");
    assert_eq!(server.cursors().len(), 1);
}

/// The rows landed and the `published` marker failed to write. The cursor stays where it was, and
/// the retry finds the rows of the run in the target and writes the marker with the cursor of
/// those rows, without appending them again.
#[test]
fn a_retry_after_the_rows_landed_and_the_marker_failed_confirms_them_once() {
    let (_documents, loaded) = setup("clickhouse-marker-fails");
    let state = Arc::new(Mutex::new(Server::default()));
    state.lock().unwrap().faults.push(Fault {
        needle: "\"status\":\"published\"",
        status: 500,
        applied: false,
    });

    let failed = go(
        &loaded,
        &state,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    assert_ne!(failure_code(&failed.result), "");
    assert_eq!(state.lock().unwrap().target.len(), 1, "the rows landed");
    assert!(state.lock().unwrap().cursors().is_empty());

    state.lock().unwrap().now_ms += 3_600_000;
    let retried = go(
        &loaded,
        &state,
        "run-1",
        "attempt-2",
        LATER,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(
        retried.http.first_start(),
        "2024-01-01",
        "the cursor did not move, so the range is read again"
    );
    succeeded(retried.result);
    let server = state.lock().unwrap();
    assert_eq!(
        server.target.len(),
        1,
        "the rows were confirmed, not appended again"
    );
    assert_eq!(server.cursors().len(), 1);
}

/// The same failure, retried as a new run: the rows landed and the `published` marker did not, so
/// the new run reads the old cursor and publishes the range again. The guarantee that a cursor
/// cannot stay behind confirmed rows holds for a retry of the same run, not for a new one; the
/// range is in the table twice, which is the duplicate window of an at-least-once destination.
#[test]
fn a_new_run_after_the_rows_landed_and_the_marker_failed_publishes_the_range_again() {
    let (_documents, loaded) = setup("clickhouse-marker-fails-new-run");
    let state = Arc::new(Mutex::new(Server::default()));
    state.lock().unwrap().faults.push(Fault {
        needle: "\"status\":\"published\"",
        status: 500,
        applied: false,
    });

    let failed = go(
        &loaded,
        &state,
        "run-1",
        "attempt-1",
        FIRST,
        vec![record(1, "2024-01-02")],
    );
    assert_ne!(failure_code(&failed.result), "");
    assert_eq!(state.lock().unwrap().target.len(), 1, "the rows landed");
    assert!(state.lock().unwrap().cursors().is_empty());

    state.lock().unwrap().now_ms += 3_600_000;
    let next = go(
        &loaded,
        &state,
        "run-2",
        "attempt-2",
        LATER,
        vec![record(1, "2024-01-02")],
    );
    assert_eq!(
        next.http.first_start(),
        "2024-01-01",
        "no `published` marker carries a cursor, so the new run reads the range again"
    );
    succeeded(next.result);
    let server = state.lock().unwrap();
    assert_eq!(
        server.target.len(),
        2,
        "a new run does not confirm the rows of another run: the range is in the table twice"
    );
    assert_eq!(server.cursors().len(), 1);
}

/// An incremental stream without `write_mode: append` is refused at validation, and the message
/// names the setting.
#[test]
fn an_incremental_selection_without_append_names_the_setting() {
    let _ = runnel_clickhouse::register();
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let documents = Documents::new("clickhouse-overwrite");
    let failure = documents
        .try_load(&destination("overwrite"), true)
        .err()
        .expect("an incremental stream needs append");
    let text = format!("{failure:?}");
    assert!(text.contains("RNL-SYNC-DESTINATION-INCOMPATIBLE"), "{text}");
    assert!(text.contains("write_mode append"), "{text}");

    documents
        .try_load(&destination("overwrite"), false)
        .expect("full refresh with overwrite is unchanged");
}

// ---- schema drift ----------------------------------------------------------------------------
//
// What these runs show about this destination, and the manifest and the reference page say
// otherwise in two places (see the last test):
//
// - The destination does not take part in the core's schema drift check. A run reports no drift
//   note for any class and never ends in a `RNL-SCHEMA-DRIFT-*` diagnostic.
// - Its only guard is the layout check of an append (`append_layout_mismatch`): the columns of
//   the run must equal those of the target table, in name, type and order. It runs when the
//   stream is published, after the source was read and before any row is staged, so a changed
//   schema ends the run with that code and writes nothing to the target.
// - It never sends `ALTER TABLE`. An added field, a removed field and a retyped column are all
//   refused by that one check.
//
// The stand-in reads the text of each statement. It runs no SQL, so "no `ALTER` was sent" is
// proven here and "ClickHouse would have accepted or refused it" is not.

fn noted_drift() -> Vec<(String, String, String)> {
    let mut all = runnel_core::schema_drift::take_applied();
    all.extend(runnel_core::schema_drift::take_refused());
    all.into_iter()
        .map(|d| (d.code.to_owned(), d.field, d.outcome.to_owned()))
        .collect()
}

fn properties_with_region() -> Value {
    let mut wider = properties();
    wider["region"] = json!({"type": ["string", "null"]});
    wider
}

fn properties_without_name() -> Value {
    json!({"id": {"type": "integer"}, "updated_at": {"type": "string", "format": "date"}})
}

fn properties_with_number_id() -> Value {
    let mut wider = properties();
    wider["id"] = json!({"type": "number"});
    wider
}

/// An added field, a removed field and a widened type each end the second run with
/// `append_layout_mismatch`: after the source was read, before a row is staged, with no
/// `ALTER TABLE`, no drift note, the committed cursor where it was and the target as it was. The
/// next run under the first schema then continues.
#[test]
fn a_changed_schema_is_refused_by_the_append_layout_check_and_writes_nothing() {
    let cases: [(&str, Value, &str); 3] = [
        ("additive", properties_with_region(), ""),
        ("removal", properties_without_name(), ""),
        ("widening", properties_with_number_id(), ""),
    ];
    for (label, changed, extra) in cases {
        let (documents, loaded) = setup("clickhouse-drift-layout");
        let state = Arc::new(Mutex::new(Server::default()));
        succeeded(
            go(
                &loaded,
                &state,
                "run-1",
                "attempt-1",
                FIRST,
                vec![record(1, "2024-01-02")],
            )
            .result,
        );
        let _ = noted_drift();
        let layout = state.lock().unwrap().layout.clone();
        assert!(layout.is_some(), "the first run created the target");
        let before = state.lock().unwrap().statements.len();

        let changed = documents.load(&destination_with("append", &changed, extra), true);
        let second = go(
            &changed,
            &state,
            "run-2",
            "attempt-2",
            LATER,
            vec![record(2, "2024-01-03")],
        );
        assert_eq!(
            failure_code(&second.result),
            "append_layout_mismatch",
            "{label}"
        );
        assert_eq!(noted_drift(), vec![], "{label}: no drift note");
        assert!(
            !second.http.source_urls.lock().unwrap().is_empty(),
            "{label}: the layout is checked when the stream is published, after the source was read"
        );
        {
            let server = state.lock().unwrap();
            let sent = &server.statements[before..];
            assert!(
                sent.iter().all(|statement| !statement.contains("ALTER")
                    && !statement.starts_with("INSERT INTO `db`.`runnel_stg_")
                    && !statement.starts_with("CREATE TABLE `db`.`runnel_stg_")
                    && !statement.contains(") SELECT `")),
                "{label}: a refused run altered or staged something: {sent:?}"
            );
            assert_eq!(server.target.len(), 1, "{label}");
            assert_eq!(
                server.layout, layout,
                "{label}: the table keeps its columns"
            );
            assert_eq!(
                server.cursors().len(),
                1,
                "{label}: the cursor did not move"
            );
        }

        // The first schema still runs.
        succeeded(
            go(
                &loaded,
                &state,
                "run-3",
                "attempt-3",
                LATER,
                vec![record(2, "2024-01-03")],
            )
            .result,
        );
        assert_eq!(state.lock().unwrap().target.len(), 2, "{label}");
    }
}

/// A destination type that no value of the source schema fits (an `integer` field declared
/// `boolean`) is refused when the pipeline is loaded, under another code than a drift class.
/// A breaking change that comes from the source is not exercised here: the shared fixture has
/// one source schema.
#[test]
fn a_destination_type_the_source_cannot_fill_is_refused_at_validation() {
    let _ = runnel_clickhouse::register();
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let documents = Documents::new("clickhouse-drift-breaking");
    let mut retyped = properties();
    retyped["id"] = json!({"type": "boolean"});
    let failure = documents
        .try_load(&destination_with("append", &retyped, ""), true)
        .err()
        .expect("the schema was accepted");
    let text = format!("{failure:?}");
    assert!(
        text.contains("RNL-DESTINATION-SCHEMA-INCOMPATIBLE"),
        "{text}"
    );
}

/// The manifest lists no value for any class: the adapter adds no column, keeps no removed one and
/// retypes none, and the layout check refuses the table instead. Validation follows it: a policy
/// with any value is refused, and a document with none is valid.
#[test]
fn no_policy_value_passes_validation() {
    let _ = runnel_clickhouse::register();
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let documents = Documents::new("clickhouse-drift-policy");
    documents
        .try_load(&destination_with("append", &properties(), ""), true)
        .unwrap_or_else(|failure| panic!("no policy: {failure:?}"));
    for refused in [
        "schema_drift: {additive: apply}\n",
        "schema_drift: {additive: refuse}\n",
        "schema_drift: {removal: keep}\n",
        "schema_drift: {removal: refuse}\n",
        "schema_drift: {widening: refuse}\n",
        "schema_drift: {widening: apply}\n",
    ] {
        let failure = documents
            .try_load(&destination_with("append", &properties(), refused), true)
            .err()
            .unwrap_or_else(|| panic!("{refused:?} was accepted"));
        let text = format!("{failure:?}");
        assert!(
            text.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED"),
            "{refused:?}: {text}"
        );
    }
}
