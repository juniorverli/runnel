//! A Runnel Transform stage on a destination that keeps its rows in tables: the stage reads an origin in a
//! local directory and its output is written by a run of the destination's runtime, in a table of
//! its own. One test per destination kind, each behind the feature that compiles the kind in.
#![cfg(any(
    feature = "duckdb",
    feature = "postgres-destination",
    feature = "mysql"
))]

#[path = "support/local_origin.rs"]
mod local_origin;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use serde_json::{Value, json};

fn world(name: &str) -> PathBuf {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-tables-{name}"));
    let _ = std::fs::remove_dir_all(&bundle);
    // The `connections` folder of a bundle, so that a connection finds its manifests beside it.
    let dir = bundle.join("connections");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    dir
}

fn transform_run(dir: &Path, connection: &Path, key: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .args(["run", "--json", "--idempotency-key", key, "--connection"])
        .arg(connection)
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_TRANSFORM_LOG_LEVEL")
        .env(
            "RUNNEL_TEST_PG_PASSWORD",
            std::env::var("RUNNEL_TEST_POSTGRES_PASSWORD")
                .unwrap_or_else(|_| "runnel-test".to_owned()),
        )
        .current_dir(dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel-transform")
}

fn result(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or(Value::Null)
}

/// A result that names no table: the list is empty, or the key is left out of an idle result.
fn no_table(tables: &Value) -> bool {
    tables.is_null() || tables == &json!([])
}

/// The stream key the adapters print, namespace first, as they do for any run of the destination.
const STREAM_KEY: &str = "[null,\"reading_totals\"]";

/// Runs the stage over an origin that grows, on the destination block `destination` returns. `tables`
/// builds the list the result prints under `key` from a row count, and `second_count` is the count
/// the adapter reports for the second run: the rows the table then holds, or the rows that run wrote.
fn the_stage_writes_its_own_table(
    name: &str,
    destination: &dyn Fn(&Path) -> String,
    key: &str,
    tables: &dyn Fn(u64) -> Value,
    second_count: u64,
) {
    let dir = world(name);
    let origin = dir.join("origin");
    local_origin::publish(
        &dir.join("origin-documents"),
        &origin,
        "origin-1",
        vec![
            json!({"reading_id": "a", "value": 1}),
            json!({"reading_id": "b", "value": 2}),
        ],
    );
    let connection = local_origin::write_stage(&dir, &origin, "reading-stage", &destination(&dir));

    let output = transform_run(&dir, &connection, "tables-1");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let first = result(&output);
    assert_eq!(output.status.code(), Some(0), "{first} {stderr}");
    // The stage's one table, named for the output; the input stream has no table.
    assert_eq!(first[key], tables(2), "{first} {stderr}");

    // The same key again is the same run: nothing is written.
    let output = transform_run(&dir, &connection, "tables-1");
    let replay = result(&output);
    assert_eq!(output.status.code(), Some(0), "{replay}");
    assert_eq!(replay["reused"], true, "{replay}");
    assert!(no_table(&replay[key]), "{replay}");

    // A new key over an origin with nothing new derives nothing.
    let output = transform_run(&dir, &connection, "tables-2");
    let idle = result(&output);
    assert_eq!(output.status.code(), Some(0), "{idle}");
    assert!(no_table(&idle[key]), "{idle}");

    // One reading changes and one is new. The adapter counts the rows the table holds after the
    // merge by key: three, so the changed reading replaced its row and no row is doubled.
    local_origin::publish(
        &dir.join("origin-documents"),
        &origin,
        "origin-2",
        vec![
            json!({"reading_id": "b", "value": 5}),
            json!({"reading_id": "c", "value": 3}),
        ],
    );
    let output = transform_run(&dir, &connection, "tables-3");
    let second = result(&output);
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(output.status.code(), Some(0), "{second} {stderr}");
    assert_eq!(second[key], tables(second_count), "{second} {stderr}");
}

#[cfg(feature = "duckdb")]
#[test]
fn a_stage_writes_its_own_duckdb_table_and_a_replay_adds_no_row() {
    the_stage_writes_its_own_table(
        "duckdb",
        &|dir| {
            format!(
                "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
                dir.join("warehouse.duckdb").display()
            )
        },
        "duckdb_outputs",
        &|records| json!([{"stream": STREAM_KEY, "table": "runnel_reading_totals", "records": records}]),
        3,
    );
}

/// Against a disposable loopback PostgreSQL, the fixture the adapter's own tests use: the stage
/// writes into a schema of this test, which the disposable server takes with it.
#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1 and RUNNEL_TEST_POSTGRES_PORT"]
fn a_stage_writes_its_own_postgres_table_and_a_replay_adds_no_row() {
    assert_eq!(
        std::env::var("RUNNEL_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set RUNNEL_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    let port: u16 = std::env::var("RUNNEL_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .expect("RUNNEL_TEST_POSTGRES_PORT must be an explicit port");
    let schema = format!("transform_stage_{}", std::process::id());
    the_stage_writes_its_own_table(
        "postgres",
        &|_| {
            format!(
                "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: runnel_test\n    username: runnel_test\n    ssl_mode: disable\n    target_schema: {schema}\n  secrets:\n    password_secret: env:RUNNEL_TEST_PG_PASSWORD\n"
            )
        },
        "postgres_outputs",
        &|records| json!([{"stream": STREAM_KEY, "schema": schema, "table": "runnel_reading_totals", "records": records}]),
        3,
    );
}

/// Against a disposable loopback MySQL, the fixture the adapter's own tests use, and an empty
/// database of this test that `RUNNEL_TEST_MYSQL_DATABASE` names.
#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT, RUNNEL_TEST_MYSQL_PASSWORD and an empty RUNNEL_TEST_MYSQL_DATABASE"]
fn a_stage_writes_its_own_mysql_table_and_a_replay_adds_no_row() {
    assert_eq!(
        std::env::var("RUNNEL_TEST_MYSQL_DISPOSABLE").as_deref(),
        Ok("1"),
        "set RUNNEL_TEST_MYSQL_DISPOSABLE=1 for an owned disposable fixture"
    );
    let port: u16 = std::env::var("RUNNEL_TEST_MYSQL_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .expect("RUNNEL_TEST_MYSQL_PORT must be an explicit port");
    let database = std::env::var("RUNNEL_TEST_MYSQL_DATABASE").expect("RUNNEL_TEST_MYSQL_DATABASE");
    the_stage_writes_its_own_table(
        "mysql",
        &|_| {
            format!(
                "destination:\n  manifest: mysql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: {database}\n    user: root\n    allow_plain_loopback: true\n  secrets:\n    password_secret: env:RUNNEL_TEST_MYSQL_PASSWORD\n"
            )
        },
        "mysql_outputs",
        &|records| json!([{"stream": STREAM_KEY, "table": "runnel_reading_totals", "records": records}]),
        2,
    );
}
