//! The columns an output contract version renames, against a stand-in server that keeps the
//! columns of its tables: a run refuses a table with an old name before it writes, and the
//! migration renames in place, reports a dry run without a statement, and is idempotent.

use runnel_clickhouse::client::ClickHouseClient;
use runnel_clickhouse::contract_migration::{rename_contract_columns, require_current_columns};
use runnel_core::commit::{MIGRATION_REQUIRED, RunFailure};
use runnel_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse};
use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use url::Url;

#[derive(Default)]
struct Server {
    /// The columns of each table, by table name.
    tables: BTreeMap<String, Vec<String>>,
    /// Every statement the server received, in order.
    statements: Vec<String>,
}

struct Wire(Arc<Mutex<Server>>);

impl HttpPort for Wire {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = Url::parse(&request.url).unwrap();
        let param = |name: &str| {
            url.query_pairs()
                .find(|(key, _)| key == &format!("param_{name}"))
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default()
        };
        let sql = String::from_utf8(request.body.clone().unwrap()).unwrap();
        let mut server = self.0.lock().unwrap();
        server.statements.push(sql.clone());
        let mut answer = String::new();
        if sql.starts_with("SELECT name FROM system.columns") {
            if let Some(columns) = server.tables.get(&param("tbl")) {
                for column in columns {
                    answer.push_str(&format!("{{\"name\":\"{column}\"}}\n"));
                }
            }
        } else if let Some(rest) = sql.strip_prefix("ALTER TABLE `db`.`") {
            let (table, rest) = rest.split_once("` RENAME COLUMN `").unwrap();
            let (from, rest) = rest.split_once("` TO `").unwrap();
            let to = rest.trim_end_matches('`');
            let columns = server.tables.get_mut(table).unwrap();
            for column in columns.iter_mut().filter(|column| *column == from) {
                *column = to.to_owned();
            }
        }
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: answer.into_bytes(),
        })
    }
}

fn client() -> ClickHouseClient {
    ClickHouseClient::with_credentials("https://ch.invalid", "db", "u", "p").unwrap()
}

fn server_with(columns: &[&str]) -> Arc<Mutex<Server>> {
    let server = Arc::new(Mutex::new(Server::default()));
    server.lock().unwrap().tables.insert(
        "runnel_items".to_owned(),
        columns.iter().map(|name| (*name).to_owned()).collect(),
    );
    server
}

const RENAMES: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];

fn keys() -> Vec<String> {
    vec!["items".to_owned(), "orders".to_owned()]
}

#[test]
fn a_run_refuses_a_table_that_still_has_the_old_column_and_writes_nothing() {
    let server = server_with(&["id", RETIRED_PAYLOAD_COLUMN]);
    let refused = require_current_columns(
        &client(),
        &mut Wire(server.clone()),
        "db",
        "runnel",
        ["items", "orders"],
    );
    assert!(
        matches!(refused, Err(RunFailure::Execution(code)) if code == MIGRATION_REQUIRED),
        "{refused:?}"
    );
    assert!(
        server
            .lock()
            .unwrap()
            .statements
            .iter()
            .all(|sql| sql.starts_with("SELECT")),
        "the check changed something"
    );
}

#[test]
fn a_run_accepts_current_and_missing_tables() {
    let server = server_with(&["id", PAYLOAD_COLUMN]);
    require_current_columns(
        &client(),
        &mut Wire(server),
        "db",
        "runnel",
        ["items", "orders"],
    )
    .unwrap();
}

#[test]
fn the_migration_renames_the_column_then_reports_nothing_to_do() {
    let server = server_with(&["id", RETIRED_PAYLOAD_COLUMN]);
    let first = rename_contract_columns(
        &client(),
        &mut Wire(server.clone()),
        "db",
        "runnel",
        &keys(),
        RENAMES,
        false,
    )
    .unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].table, "runnel_items");
    assert_eq!(
        first[0].renamed,
        vec![(RETIRED_PAYLOAD_COLUMN.to_owned(), PAYLOAD_COLUMN.to_owned())]
    );
    assert!(first[1].missing, "a table that does not exist is reported");
    assert_eq!(
        server.lock().unwrap().tables["runnel_items"],
        vec!["id".to_owned(), PAYLOAD_COLUMN.to_owned()]
    );
    let second = rename_contract_columns(
        &client(),
        &mut Wire(server.clone()),
        "db",
        "runnel",
        &keys(),
        RENAMES,
        false,
    )
    .unwrap();
    assert!(second[0].renamed.is_empty());
    let alters = server
        .lock()
        .unwrap()
        .statements
        .iter()
        .filter(|sql| sql.starts_with("ALTER"))
        .count();
    assert_eq!(alters, 1, "the second run sent a statement");
}

#[test]
fn a_dry_run_sends_no_statement_that_changes_a_table() {
    let server = server_with(&["id", RETIRED_PAYLOAD_COLUMN]);
    let planned = rename_contract_columns(
        &client(),
        &mut Wire(server.clone()),
        "db",
        "runnel",
        &keys(),
        RENAMES,
        true,
    )
    .unwrap();
    assert_eq!(planned[0].renamed.len(), 1);
    let server = server.lock().unwrap();
    assert!(
        server
            .statements
            .iter()
            .all(|sql| sql.starts_with("SELECT"))
    );
    assert_eq!(
        server.tables["runnel_items"],
        vec!["id".to_owned(), RETIRED_PAYLOAD_COLUMN.to_owned()]
    );
}

#[test]
fn a_table_with_both_names_is_refused_and_nothing_is_renamed() {
    let server = server_with(&[RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN]);
    let refused = rename_contract_columns(
        &client(),
        &mut Wire(server.clone()),
        "db",
        "runnel",
        &keys(),
        RENAMES,
        false,
    );
    assert_eq!(refused.unwrap_err(), "migrate_columns_conflict");
    assert!(
        server
            .lock()
            .unwrap()
            .statements
            .iter()
            .all(|sql| sql.starts_with("SELECT"))
    );
}
