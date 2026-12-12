//! A whole run of the ClickHouse destination against a stand-in server, to prove that the rows it
//! stages carry the context of the run: the generation of the stream from the control table, the
//! load instant and the offset of each row in the extraction.

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::collections::BTreeSet;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use buffered_run::{RunHttp, at, properties, raw_id, records, run};
use runnel_clickhouse::run::ClickHouseRuntime;
use runnel_core::output_contract::{
    EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN, RAW_ID_COLUMN,
};
use serde_json::{Value, json};

/// What the server holds between runs: the runs whose publication it confirmed, and the rows the
/// last run staged.
#[derive(Default)]
struct Server {
    published_runs: BTreeSet<String>,
    staged: Vec<Value>,
}

fn run_once(
    loaded: &runnel_core::ValidatedConfiguration,
    server: &Arc<Mutex<Server>>,
    run_id: &'static str,
    attempt_id: &str,
    start: i64,
    ids: &[i64],
) -> Vec<Value> {
    server.lock().unwrap().staged.clear();
    let state = server.clone();
    let mut http = RunHttp {
        records: records(ids),
        requests: AtomicUsize::new(0),
        sent: Arc::new(Mutex::new(Vec::new())),
        destination: Box::new(move |request| {
            let url = url::Url::parse(&request.url).unwrap();
            let body = String::from_utf8(request.body.clone().unwrap_or_default()).unwrap();
            let statement = url
                .query_pairs()
                .find(|(key, _)| key == "query")
                .map_or_else(|| body.clone(), |(_, value)| value.into_owned());
            let mut server = state.lock().unwrap();
            let answer = if statement.starts_with("INSERT INTO `db`.`runnel_stg_") {
                server
                    .staged
                    .extend(body.lines().map(|line| serde_json::from_str(line).unwrap()));
                String::new()
            } else if statement.starts_with("INSERT INTO `db`.`runnel_control`") {
                let marker: Value = serde_json::from_str(body.trim()).unwrap();
                let payload: Value =
                    serde_json::from_str(marker["payload"].as_str().unwrap()).unwrap();
                if marker["status"] == "published" && payload["stream_key"] == "[null,\"items\"]" {
                    server
                        .published_runs
                        .insert(marker["run_id"].as_str().unwrap().to_owned());
                }
                String::new()
            } else if statement.contains("uniqExact(run_id)") {
                let others = server
                    .published_runs
                    .iter()
                    .filter(|published| published.as_str() != run_id)
                    .count();
                format!("{others}\n")
            } else if statement.starts_with("SELECT count() FROM `db`.`runnel_stg_") {
                format!("{}\n", server.staged.len())
            } else if statement.starts_with("SELECT count() FROM `db`.`runnel_control`")
                || statement.starts_with("SELECT count() FROM (SELECT run_id")
            {
                "0\n".to_owned()
            } else {
                String::new()
            };
            (200, answer.into_bytes())
        }),
    };
    run(
        &ClickHouseRuntime,
        loaded,
        run_id,
        attempt_id,
        start,
        &mut http,
    );
    server.lock().unwrap().staged.clone()
}

/// The generation of a stream is read from the control table: one more than the number of other
/// runs that published it. The load instant is the clock's reading when the load began, and the
/// offset of a row in the extraction is part of its id.
#[test]
fn the_rows_of_two_runs_carry_the_context_of_their_run() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_clickhouse::register();
    let documents = buffered_run::Documents::new("clickhouse");
    let loaded = documents.load(&format!(
        "type: clickhouse\nurl: https://clickhouse.example:8443\ndatabase: db\ntable_prefix: runnel\nuser_secret: env:RUNNEL_TEST_CLICKHOUSE_USER\npassword_secret: env:RUNNEL_TEST_CLICKHOUSE_PASSWORD\nwrite_mode: overwrite\nschema: {}\n",
        json!({"type": "object", "properties": properties()})
    ));
    let server = Arc::new(Mutex::new(Server::default()));
    const FIRST: i64 = 1_780_000_000;
    const SECOND: i64 = 1_780_000_600;
    let first = run_once(&loaded, &server, "run-1", "attempt-1", FIRST, &[1, 2, 3]);
    let second = run_once(&loaded, &server, "run-2", "attempt-2", SECOND, &[4]);
    assert_eq!((first.len(), second.len()), (3, 1));

    for (rows, run_id, start, generation) in
        [(&first, "run-1", FIRST, 1), (&second, "run-2", SECOND, 2)]
    {
        for (offset, row) in rows.iter().enumerate() {
            assert_eq!(
                row[RAW_ID_COLUMN],
                json!(raw_id(run_id, offset)),
                "{run_id} {offset}"
            );
            assert_eq!(
                row[EXTRACTED_AT_COLUMN],
                json!(at(start).to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
            );
            assert_eq!(
                row[LOADED_AT_COLUMN],
                json!(at(start + 1).to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                "the load instant is the clock's reading when the load began"
            );
            assert_eq!(
                row[GENERATION_ID_COLUMN],
                json!(generation),
                "one more than the runs that published the stream before"
            );
        }
    }
    assert_ne!(first[0][RAW_ID_COLUMN], first[1][RAW_ID_COLUMN]);
}

/// A retry of a run that recorded its success reads nothing again, and its manifest carries what
/// the run published, read back from the control table: the rows, the table and the output.
#[test]
fn a_replay_of_a_finished_run_reports_what_the_run_published() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_clickhouse::register();
    let documents = buffered_run::Documents::new("clickhouse-replay");
    let loaded = documents.load(&format!(
        "type: clickhouse\nurl: https://clickhouse.example:8443\ndatabase: db\ntable_prefix: runnel\nuser_secret: env:RUNNEL_TEST_CLICKHOUSE_USER\npassword_secret: env:RUNNEL_TEST_CLICKHOUSE_PASSWORD\nwrite_mode: overwrite\nschema: {}\n",
        json!({"type": "object", "properties": properties()})
    ));
    // The control table as the server holds it: status, run and payload of every row.
    let control: Arc<Mutex<Vec<(String, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let attempt = |attempt_id: &str, ids: &[i64]| {
        let rows = control.clone();
        let staged = Arc::new(Mutex::new(0usize));
        let reads = Arc::new(AtomicUsize::new(0));
        let counted = reads.clone();
        let mut http = RunHttp {
            records: records(ids),
            requests: AtomicUsize::new(0),
            sent: Arc::new(Mutex::new(Vec::new())),
            destination: Box::new(move |request| {
                let url = url::Url::parse(&request.url).unwrap();
                let body = String::from_utf8(request.body.clone().unwrap_or_default()).unwrap();
                let statement = url
                    .query_pairs()
                    .find(|(key, _)| key == "query")
                    .map_or_else(|| body.clone(), |(_, value)| value.into_owned());
                let mut rows = rows.lock().unwrap();
                let answer = if statement.starts_with("INSERT INTO `db`.`runnel_stg_") {
                    *staged.lock().unwrap() += body.lines().count();
                    counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    String::new()
                } else if statement.starts_with("INSERT INTO `db`.`runnel_control`") {
                    let row: Value = serde_json::from_str(body.trim()).unwrap();
                    rows.push((
                        row["status"].as_str().unwrap().to_owned(),
                        row["run_id"].as_str().unwrap().to_owned(),
                        row["payload"].as_str().unwrap().to_owned(),
                    ));
                    String::new()
                } else if statement.contains("status = 'succeeded'") {
                    format!(
                        "{}\n",
                        rows.iter()
                            .filter(|(status, _, _)| status == "succeeded")
                            .count()
                    )
                } else if statement.starts_with("SELECT status, payload FROM `db`.`runnel_control`")
                {
                    rows.iter()
                        .filter(|(status, _, _)| status == "publishing" || status == "published")
                        .map(|(status, _, payload)| {
                            format!("{}\n", json!({"status": status, "payload": payload}))
                        })
                        .collect()
                } else if statement.starts_with("SELECT count() FROM `db`.`runnel_stg_") {
                    format!("{}\n", staged.lock().unwrap())
                } else if statement.contains("uniqExact(run_id)")
                    || statement.starts_with("SELECT count() FROM (SELECT run_id")
                {
                    "0\n".to_owned()
                } else {
                    String::new()
                };
                (200, answer.into_bytes())
            }),
        };
        let manifest = run(
            &ClickHouseRuntime,
            &loaded,
            "run-1",
            attempt_id,
            1_780_000_000,
            &mut http,
        );
        (manifest, reads.load(std::sync::atomic::Ordering::SeqCst))
    };

    let (first, loads) = attempt("attempt-1", &[1, 2, 3]);
    assert_eq!(first.counts.records, 3);
    assert_eq!(loads, 1);

    // The retry extracts another number of rows, and loads nothing.
    let (replay, loads) = attempt("attempt-2", &[1, 2]);
    assert_eq!(loads, 0, "a finished run is not loaded again");
    assert_eq!(replay.counts.records, 3);
    assert_eq!(replay.counts.output_tables, 1);
    assert_eq!(replay.external_outputs.len(), 1);
    assert_eq!(replay.external_outputs[0].records, 3);
    assert_eq!(
        replay.external_outputs[0].target.table,
        first.external_outputs[0].target.table
    );
}
