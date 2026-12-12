//! A Runnel Enrich stage on a table destination: the enriched rows land in the stage's own table, written
//! through the runtime of the destination type, and the origin's stream gets no table there.

#![cfg(any(
    feature = "duckdb",
    feature = "postgres-destination",
    feature = "mysql"
))]

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use fixture::{Memo, Ops, Settings, World};
use responder::Script;
use serde_json::{Value, json};

/// A result that names no table: the list is empty, or the key is left out of an idle result.
fn no_table(tables: &Value) -> bool {
    tables.is_null() || tables == &json!([])
}

/// The stream key the adapters print, namespace first, as they do for any run of the destination.
const STREAM_KEY: &str = "[null,\"memo_enrichment\"]";

/// Enriches an origin that grows, on the destination block `destination` returns. `tables` builds the list
/// the result prints under `key` from a row count, and `second_count` is the count the adapter
/// reports for the second run: the rows the table then holds, or the rows that run wrote.
fn the_stage_enriches_into_its_own_table(
    name: &str,
    destination: &dyn Fn(&World) -> String,
    key: &str,
    tables: &dyn Fn(u64) -> Value,
    second_count: u64,
) {
    let world = World::new(name);
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, _) = responder::start(Script::default());
    // The summaries declare no copied `_runnel_` column, which a table keeps for the contract.
    let mut settings = Settings::new("surveys-tables", &fake.endpoint);
    settings.ops = Ops::Summaries;
    // The fixture writes a local directory: this test replaces it with the table destination.
    settings.destination = Some(destination(&world));
    let connection = world.write_connection(&settings);

    let (code, result, stderr) = world.run(&connection, "tables-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");
    // The one table of the run is the stage's: the origin's stream has none.
    assert_eq!(result[key], tables(2), "{result} {stderr}");

    // The same key again is the same run, and a new key over the same origin enriches nothing.
    let (code, replay, stderr) = world.run(&connection, "tables-1");
    assert_eq!(code, Some(0), "{replay} {stderr}");
    assert_eq!(replay["reused"], true, "{replay}");
    let (code, idle, stderr) = world.run(&connection, "tables-2");
    assert_eq!(code, Some(0), "{idle} {stderr}");
    assert!(no_table(&idle[key]), "{idle}");

    // One more memo: the table holds three rows, one per memo.
    world.publish_origin("origin-2", &[Memo::stored("r3")]);
    let (code, second, stderr) = world.run(&connection, "tables-3");
    assert_eq!(code, Some(0), "{second} {stderr}");
    assert_eq!(second["items"], 1, "{second}");
    assert_eq!(second[key], tables(second_count), "{second} {stderr}");
}

#[cfg(feature = "duckdb")]
#[test]
fn a_stage_enriches_into_its_own_duckdb_table() {
    the_stage_enriches_into_its_own_table(
        "tables-duckdb",
        &|world| {
            format!(
                "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
                world.dir.join("warehouse.duckdb").display()
            )
        },
        "duckdb_outputs",
        &|records| json!([{"stream": STREAM_KEY, "table": "runnel_memo_enrichment", "records": records}]),
        3,
    );
}

/// Against a disposable loopback PostgreSQL, the fixture the adapter's own tests use. The password
/// reference names `RUNNEL_TEST_PG_PASSWORD`, which the test process must carry.
#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable loopback PostgreSQL: RUNNEL_TEST_POSTGRES_DISPOSABLE=1, RUNNEL_TEST_POSTGRES_PORT and RUNNEL_TEST_PG_PASSWORD"]
fn a_stage_enriches_into_its_own_postgres_table() {
    assert_eq!(
        std::env::var("RUNNEL_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set RUNNEL_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    let port: u16 = std::env::var("RUNNEL_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .expect("RUNNEL_TEST_POSTGRES_PORT must be an explicit port");
    let schema = format!("enrich_stage_{}", std::process::id());
    the_stage_enriches_into_its_own_table(
        "tables-postgres",
        &|_| {
            format!(
                "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: runnel_test\n    username: runnel_test\n    ssl_mode: disable\n    target_schema: {schema}\n  secrets:\n    password_secret: env:RUNNEL_TEST_PG_PASSWORD\n"
            )
        },
        "postgres_outputs",
        &|records| json!([{"stream": STREAM_KEY, "schema": schema, "table": "runnel_memo_enrichment", "records": records}]),
        3,
    );
}

/// Against a disposable loopback MySQL, the fixture the adapter's own tests use, and an empty
/// database of this test that `RUNNEL_TEST_MYSQL_DATABASE` names.
#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable loopback MySQL: RUNNEL_TEST_MYSQL_DISPOSABLE=1, RUNNEL_TEST_MYSQL_PORT, RUNNEL_TEST_MYSQL_PASSWORD and an empty RUNNEL_TEST_MYSQL_DATABASE"]
fn a_stage_enriches_into_its_own_mysql_table() {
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
    the_stage_enriches_into_its_own_table(
        "tables-mysql",
        &|_| {
            format!(
                "destination:\n  manifest: mysql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: {database}\n    user: root\n    allow_plain_loopback: true\n  secrets:\n    password_secret: env:RUNNEL_TEST_MYSQL_PASSWORD\n"
            )
        },
        "mysql_outputs",
        &|records| json!([{"stream": STREAM_KEY, "table": "runnel_memo_enrichment", "records": records}]),
        1,
    );
}
