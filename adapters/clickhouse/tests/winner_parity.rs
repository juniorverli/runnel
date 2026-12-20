//! The winner of each key in a ClickHouse `overwrite_deduped` table, against the shared winner
//! fixture (`runnel/core/tests/fixtures/dedup/winner-parity.json`).
//!
//! No server is needed. The publication path of the runtime runs against a transport fake that
//! captures the `JSONEachRow` body of the staging insert, and a small evaluator applies the rule
//! of the table engine to what reached it: `ReplacingMergeTree(_runnel_version)` keeps, per key,
//! the row with the greatest version, and among equal versions the row inserted last. The
//! evaluator reads the version of each captured row, so a change in the version a row carries
//! changes the winner.

use runnel_clickhouse::client::ClickHouseClient;
use runnel_clickhouse::control::ClickHouseControlStore;
use runnel_clickhouse::publish::{Publisher, StreamRows};
use runnel_clickhouse::sink::VERSION_COLUMN;
use runnel_clickhouse::types::{ClickHouseColumn, ClickHouseType};
use runnel_core::commit::WriteMode;
use runnel_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;
use url::Url;

const WINNER_PARITY_FIXTURE: &str =
    include_str!("../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

/// Captures the body of every staging insert and answers the count of the staged rows.
#[derive(Default)]
struct Wire {
    staged: usize,
    inserted: Vec<String>,
}

impl HttpPort for Wire {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = Url::parse(&request.url).unwrap();
        let body = String::from_utf8(request.body.clone().unwrap_or_default()).unwrap();
        // An insert names its statement in the URL and sends rows; anything else sends the SQL.
        let statement = url
            .query_pairs()
            .find(|(key, _)| key == "query")
            .map_or_else(|| body.clone(), |(_, value)| value.into_owned());
        let answer = if statement.starts_with("INSERT INTO `db`.`runnel_stg_") {
            self.inserted.push(body);
            String::new()
        } else if statement.starts_with("SELECT count() FROM `db`.`runnel_stg_") {
            format!("{}\n", self.staged)
        } else {
            String::new()
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: answer.into_bytes(),
        })
    }
}

/// The rows the staging insert of one run carried, in the order they were sent, after the real
/// publication path ran `rows` of one stream through the sink.
fn staged_rows(rows: &[Value], key: &str, mode: WriteMode) -> Vec<Value> {
    let mut wire = Wire {
        staged: rows.len(),
        ..Wire::default()
    };
    let client = ClickHouseClient::with_credentials("https://ch.invalid", "db", "u", "p").unwrap();
    let control = ClickHouseControlStore::new("db", "runnel");
    let columns = [ClickHouseColumn {
        name: key.to_owned(),
        ty: ClickHouseType::Int64,
    }];
    let primary_key = [key.to_owned()];
    Publisher {
        client: &client,
        control: &control,
        write_mode: mode,
        columns: &columns,
        pipeline_id: "conn",
        run_id: "run-1",
        attempt_id: "a1",
        version: 7,
        lease: None,
    }
    .publish(
        &mut wire,
        &[StreamRows {
            stream_key: "users",
            primary_key: &primary_key,
            rows,
            cursor: None,
        }],
    )
    .expect("the run publishes");
    assert_eq!(wire.inserted.len(), 1, "one staging insert per stream");
    wire.inserted[0]
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSONEachRow line"))
        .collect()
}

/// The names of the rows a `ReplacingMergeTree(_runnel_version)` table keeps from `inserted`:
/// per key the greatest version, and among equal versions the row inserted last.
fn replacing_merge_tree_survivors(inserted: &[Value], key: &str) -> Vec<String> {
    let mut kept: BTreeMap<String, (u64, &Value)> = BTreeMap::new();
    for row in inserted {
        let version = row[VERSION_COLUMN]
            .as_u64()
            .expect("every row of a deduplicated table carries its version");
        let slot = kept.entry(row[key].to_string()).or_insert((version, row));
        if version >= slot.0 {
            *slot = (version, row);
        }
    }
    let mut names: Vec<String> = kept
        .values()
        .map(|(_, row)| row["name"].as_str().expect("a name").to_owned())
        .collect();
    names.sort();
    names
}

fn names_of(names: &Value) -> Vec<String> {
    let mut names: Vec<String> = names
        .as_array()
        .expect("a list of names")
        .iter()
        .map(|name| name.as_str().expect("a name").to_owned())
        .collect();
    names.sort();
    names
}

fn fixture() -> Value {
    serde_json::from_str(WINNER_PARITY_FIXTURE).expect("the fixture parses")
}

/// Without a cursor the contract keeps the later position of a key. `overwrite_deduped` replaces
/// the table, so only the rows of the run compete, and the table engine keeps the row inserted
/// last of equal versions: the same row.
#[test]
fn a_clickhouse_overwrite_deduped_run_without_a_cursor_keeps_the_last_row_of_each_key() {
    let fixture = fixture();
    let key = fixture["primary_key"].as_str().expect("a primary key");
    let mut checked = 0;
    for case in fixture["cases"].as_array().expect("cases") {
        let current = case["current_run"].as_array().expect("current rows");
        let expected = names_of(&case["winners"]["overwrite_deduped"]["without_cursor"]);
        // The fixture's own claim, checked: these winners are the last row of each key.
        let mut last: BTreeMap<String, &str> = BTreeMap::new();
        for row in current {
            last.insert(row[key].to_string(), row["name"].as_str().expect("a name"));
        }
        let mut last_of_each: Vec<String> = last.values().map(|name| (*name).to_owned()).collect();
        last_of_each.sort();
        assert_eq!(last_of_each, expected, "case {}", case["name"]);

        let inserted = staged_rows(current, key, WriteMode::OverwriteDeduped);
        assert_eq!(inserted.len(), current.len(), "case {}", case["name"]);
        assert_eq!(
            replacing_merge_tree_survivors(&inserted, key),
            expected,
            "case {}",
            case["name"]
        );
        checked += 1;
    }
    assert_eq!(checked, 3);
}

/// The contract ranks a stream that declares a cursor by the highest typed cursor first and by
/// position second. The sink stamps every row of a run with the run's one version, so the table
/// engine keeps the last row of a key whatever its cursor.
#[test]
#[ignore = "FINDING: write_batch stamps every row of a run with one _runnel_version, so ReplacingMergeTree keeps the last row of a key and never ranks by the stream's cursor"]
fn open_a_clickhouse_overwrite_deduped_run_keeps_the_row_with_the_highest_cursor() {
    let fixture = fixture();
    let key = fixture["primary_key"].as_str().expect("a primary key");
    for case in fixture["cases"].as_array().expect("cases") {
        let current = case["current_run"].as_array().expect("current rows");
        let inserted = staged_rows(current, key, WriteMode::OverwriteDeduped);
        assert_eq!(
            replacing_merge_tree_survivors(&inserted, key),
            names_of(&case["winners"]["overwrite_deduped"]["with_cursor"]),
            "case {} (cursor {})",
            case["name"],
            case["cursor"]["field"]
        );
    }
}
