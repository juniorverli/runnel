//! Run-level proofs for the Snowflake destination.
//!
//! The offline tests drive the real runtime, with the real commit protocol, against a stand-in
//! for the SQL API that keeps the control table and the stream tables in memory and records every
//! statement it is sent. They prove which statements a run sends, in which order and with which
//! bound values. They do not prove how Snowflake answers them: the one test that does is ignored
//! and needs an account.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use runnel_core::commit::{ExternalTableRef, RunFailure, RunManifest, run_outcome_state};
use runnel_core::destinations::{
    ContractRenameRequest, DestinationRuntime, RunInvocation, TableRename,
};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{
    CancellationPort, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort,
    SecretValue, SystemClock,
};
use runnel_core::output_contract::{
    CONTROL_COLUMNS, EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN, META_COLUMN,
    PAYLOAD_COLUMN, RAW_ID_COLUMN, RETIRED_PAYLOAD_COLUMN, conformance,
};
use runnel_snowflake::{
    CONTROL_OBJECTS_TABLE, SnowflakeHttpPort, SnowflakeRuntime, SqlApiError, SqlApiHttpResponse,
    SqlApiMethod,
};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type RunResult = Result<(RunManifest, bool), RunFailure>;

// ---- the stand-in for the SQL API ------------------------------------------------------------

#[derive(Clone, Default)]
struct Table {
    comment: String,
    /// Name and type, as the definition spelled them.
    columns: Vec<(String, String)>,
    /// One object per row, keyed `c<position>` as the loading statement binds them.
    rows: Vec<Map<String, Value>>,
}

/// One row of the control table. The table has no unique key, as a standard Snowflake table has
/// none: the same path can be in it twice.
#[derive(Clone)]
struct ControlRow {
    path: String,
    generation: u64,
    bytes: String,
}

#[derive(Clone, Default)]
struct Warehouse {
    control: Vec<ControlRow>,
    tables: BTreeMap<String, Table>,
    /// A competing writer. Right after the next `MERGE` that inserts a path holding this text, a
    /// row with these bytes is committed for the same path: both inserts saw the path absent, and
    /// the service has no key that stops the second one.
    rival_after_merge: Option<(String, String)>,
    /// The same, for the next control `INSERT` inside a publication transaction. `INSERT` is not
    /// held back by the locks of `UPDATE`, `DELETE` and `MERGE`, so a competing insert commits
    /// while the transaction is open and shows up before its last look.
    rival_in_transaction: Option<String>,
}

/// What the stand-in does with the next publication request.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    /// Refuse the request: nothing is applied and the answer says so.
    Refused,
    /// Apply the request and lose the answer.
    AppliedAnswerLost,
    /// Lose the answer and keep the request running on the service: its transaction commits only
    /// when the test says so, after the client has looked and moved on.
    InFlight,
}

struct State {
    warehouse: Warehouse,
    /// Every statement text received, in order. A request of several statements is one entry.
    statements: Vec<String>,
    /// The bound values of each statement, in the same order.
    bindings: Vec<Vec<String>>,
    /// The host of every request.
    hosts: Vec<String>,
    fault: Fault,
    /// The statements of a transaction that is still running on the service.
    in_flight: Option<Vec<String>>,
    /// Answer every `DROP TABLE` with a server error whose text names a table, so a test can
    /// prove that a failed clean-up is said by its class and never by that text.
    refuse_drops: bool,
    /// Answer every statement that holds this text with a refusal, and change nothing.
    refuse: Option<String>,
}

#[derive(Clone)]
struct Standin(Arc<Mutex<State>>);

fn literals(sql: &str) -> Vec<String> {
    sql.split('\'')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

/// The last part of the first qualified name after `keyword`.
fn table_after(sql: &str, keyword: &str) -> String {
    let rest = &sql[sql.find(keyword).unwrap() + keyword.len()..];
    let name: Vec<&str> = rest.trim_start().splitn(7, '"').collect();
    assert_eq!(name[2], ".", "a qualified name follows {keyword}: {sql}");
    name[5].to_owned()
}

fn number_after(sql: &str, marker: &str) -> u64 {
    let rest = &sql[sql.rfind(marker).unwrap() + marker.len()..];
    rest.chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .unwrap()
}

fn definitions(sql: &str) -> Vec<(String, String)> {
    let open = sql.find(" (").unwrap() + 2;
    let close = sql
        .rfind(") COMMENT")
        .unwrap_or_else(|| sql.rfind(')').unwrap());
    sql[open..close]
        .split(", \"")
        .map(|definition| {
            let definition = definition.trim_start_matches('"');
            let (name, kind) = definition.split_once("\" ").unwrap();
            (name.to_owned(), kind.to_owned())
        })
        .collect()
}

fn described(kind: &str) -> (String, Option<String>, Option<String>) {
    if let Some(rest) = kind.strip_prefix("NUMBER(") {
        let (precision, scale) = rest.trim_end_matches(')').split_once(", ").unwrap();
        return ("NUMBER".into(), Some(precision.into()), Some(scale.into()));
    }
    let name = if kind == "VARCHAR" { "TEXT" } else { kind };
    (name.to_owned(), None, None)
}

fn digest_of(table: &Table) -> (usize, u128) {
    let position = |name: &str| {
        table
            .columns
            .iter()
            .position(|(column, _)| column == name)
            .unwrap()
    };
    let (payload, raw_id) = (position(PAYLOAD_COLUMN), position(RAW_ID_COLUMN));
    let sum = table
        .rows
        .iter()
        .map(|row| {
            let text = |index: usize| row[&format!("c{index}")].as_str().unwrap().to_owned();
            let hex = sha256_hex(format!("{}{}", text(payload), text(raw_id)));
            u128::from(u64::from_str_radix(&hex[..8], 16).unwrap())
        })
        .sum();
    (table.rows.len(), sum)
}

type Cells = Vec<Vec<Option<String>>>;

fn count(n: usize) -> Cells {
    vec![vec![Some(n.to_string())]]
}

impl Warehouse {
    fn rows_of(&self, path: &str) -> Vec<&ControlRow> {
        self.control.iter().filter(|row| row.path == path).collect()
    }

    /// Whether the guard condition of a publication holds. A condition that names the path alone
    /// first is the exact form: the path holds one row, and that row is the expected one. The old
    /// form only asked for a matching row, and a second row passed it.
    fn holds(&self, sql: &str) -> bool {
        let condition = &sql[sql.rfind("WHERE").unwrap_or(0)..];
        let found = literals(&sql[sql.find("WHERE").unwrap()..]);
        let generation = number_after(condition, "\"generation\" = ");
        let path = &found[0];
        let digest = found.last().unwrap();
        let exact = found.len() == 3;
        let rows = self.rows_of(path);
        let matching = rows
            .iter()
            .filter(|row| {
                row.generation == generation && &sha256_hex(row.bytes.as_bytes()) == digest
            })
            .count();
        if exact {
            rows.len() == 1 && matching == 1
        } else {
            matching >= 1
        }
    }

    /// One statement of a publication request. `Err` is a statement that failed.
    fn transactional(&mut self, sql: &str, blind: bool) -> Result<(), ()> {
        let control = format!("\"{CONTROL_OBJECTS_TABLE}\"");
        if sql == "BEGIN" || sql == "COMMIT" {
        } else if sql.starts_with("UPDATE ") {
            let found = literals(sql);
            let expected = number_after(sql, "\"generation\" = ");
            for row in &mut self.control {
                if row.path == found[1] && row.generation == expected {
                    row.generation = expected + 1;
                    row.bytes = found[0].clone();
                }
            }
        } else if sql.starts_with("SELECT 1 / ") {
            if !self.holds(sql) {
                return Err(());
            }
        } else if sql.starts_with("INSERT INTO ") && sql.contains(&format!("{control} (\"path\"")) {
            let found = literals(sql);
            // `NOT EXISTS` sees what is committed. A transaction that replays after others
            // committed (`blind`) decided on an older look.
            if blind || self.rows_of(&found[0]).is_empty() {
                self.control.push(ControlRow {
                    path: found[0].clone(),
                    generation: 1,
                    bytes: found[1].clone(),
                });
            }
            if let Some(bytes) = self.rival_in_transaction.take() {
                self.control.push(ControlRow {
                    path: found[0].clone(),
                    generation: 1,
                    bytes,
                });
            }
        } else if sql.starts_with("DELETE FROM ") {
            if self.holds(sql) {
                let target = table_after(sql, "DELETE FROM ");
                self.tables.get_mut(&target).unwrap().rows.clear();
            }
        } else if sql.starts_with("INSERT INTO ") {
            if self.holds(sql) {
                let target = table_after(sql, "INSERT INTO ");
                let stage = self.tables[&table_after(sql, " FROM ")].clone();
                let target = self.tables.get_mut(&target).unwrap();
                // The staging table has the run's columns in the run's order; the target may
                // hold them in another order, so rows are stored by column name there.
                for row in stage.rows {
                    let mut named = Map::new();
                    for (index, (name, _)) in stage.columns.iter().enumerate() {
                        if let Some(value) = row.get(&format!("c{index}")) {
                            named.insert(name.clone(), value.clone());
                        }
                    }
                    target.rows.push(named);
                }
            }
        } else {
            panic!("unexpected statement in a publication: {sql}");
        }
        Ok(())
    }

    /// One statement sent on its own, with its bound values.
    fn single(&mut self, sql: &str, bound: &[String]) -> Cells {
        if sql.starts_with("SELECT \"COMMENT\" FROM") {
            self.tables
                .get(&bound[1])
                .map(|table| vec![vec![Some(table.comment.clone())]])
                .unwrap_or_default()
        } else if sql.starts_with("SELECT COLUMN_NAME") {
            self.tables[&bound[1]]
                .columns
                .iter()
                .map(|(name, kind)| {
                    let (data_type, precision, scale) = described(kind);
                    vec![Some(name.clone()), Some(data_type), precision, scale]
                })
                .collect()
        } else if sql.starts_with("CREATE TABLE IF NOT EXISTS ") {
            let name = table_after(sql, "CREATE TABLE IF NOT EXISTS ");
            self.tables.entry(name).or_insert_with(|| Table {
                comment: literals(sql).last().cloned().unwrap_or_default(),
                columns: definitions(sql),
                rows: Vec::new(),
            });
            Vec::new()
        } else if sql.starts_with("CREATE OR REPLACE TRANSIENT TABLE ") {
            let name = table_after(sql, "CREATE OR REPLACE TRANSIENT TABLE ");
            self.tables.insert(
                name,
                Table {
                    comment: String::new(),
                    columns: definitions(sql),
                    rows: Vec::new(),
                },
            );
            Vec::new()
        } else if sql.starts_with("ALTER TABLE ") {
            let name = table_after(sql, "ALTER TABLE ");
            let table = self.tables.get_mut(&name).unwrap();
            if let Some((_, rest)) = sql.split_once(" RENAME COLUMN ") {
                // `"from" TO "to"`, each name quoted.
                let names: Vec<&str> = rest.split('"').collect();
                let (from, to) = (names[1], names[3]);
                assert!(
                    table.columns.iter().all(|(column, _)| column != to),
                    "a column is never renamed onto a name the table holds: {sql}"
                );
                for column in &mut table.columns {
                    if column.0 == from {
                        column.0 = to.to_owned();
                    }
                }
                for row in &mut table.rows {
                    if let Some(value) = row.remove(from) {
                        row.insert(to.to_owned(), value);
                    }
                }
            } else {
                let added = definitions(&format!(
                    " ({})",
                    &sql[sql.find("ADD COLUMN ").unwrap() + 11..]
                ));
                table.columns.extend(added);
            }
            Vec::new()
        } else if sql.starts_with("DROP TABLE IF EXISTS ") {
            self.tables
                .remove(&table_after(sql, "DROP TABLE IF EXISTS "));
            Vec::new()
        } else if sql.starts_with("INSERT INTO ") && sql.contains("FLATTEN(INPUT => PARSE_JSON(?))")
        {
            let rows: Vec<Map<String, Value>> = serde_json::from_str(&bound[0]).unwrap();
            let inserted = rows.len();
            self.tables
                .get_mut(&table_after(sql, "INSERT INTO "))
                .unwrap()
                .rows
                .extend(rows);
            count(inserted)
        } else if sql.starts_with("SELECT COUNT(*), COALESCE(SUM(") {
            let (rows, sum) = digest_of(&self.tables[&table_after(sql, " FROM ")]);
            vec![vec![Some(rows.to_string()), Some(sum.to_string())]]
        } else if sql.starts_with("SELECT \"generation\", \"bytes\" FROM ") {
            self.rows_of(&bound[0])
                .iter()
                .map(|row| vec![Some(row.generation.to_string()), Some(row.bytes.clone())])
                .collect()
        } else if sql.starts_with("SELECT COUNT(*) FROM ") {
            count(self.rows_of(&bound[0]).len())
        } else if sql.starts_with("MERGE INTO ") {
            // The statement sees the committed rows. It does not wait for a competing insert.
            let absent = self.rows_of(&bound[0]).is_empty();
            if absent {
                self.control.push(ControlRow {
                    path: bound[0].clone(),
                    generation: 1,
                    bytes: bound[1].clone(),
                });
                if let Some((needle, bytes)) = self.rival_after_merge.take() {
                    if bound[0].contains(&needle) {
                        self.control.push(ControlRow {
                            path: bound[0].clone(),
                            generation: 1,
                            bytes,
                        });
                    } else {
                        self.rival_after_merge = Some((needle, bytes));
                    }
                }
            }
            count(usize::from(absent))
        } else if sql.starts_with("UPDATE ") {
            let expected: u64 = bound[2].parse().unwrap();
            let mut moved = 0;
            for row in &mut self.control {
                if row.path == bound[1] && row.generation == expected {
                    row.generation = expected + 1;
                    row.bytes = bound[0].clone();
                    moved += 1;
                }
            }
            vec![vec![Some(moved.to_string()), Some("0".into())]]
        } else if sql.starts_with("SELECT \"path\", \"generation\", DATE_PART") {
            let mut rows: Vec<&ControlRow> = self
                .control
                .iter()
                .filter(|row| row.path.starts_with(&bound[0]))
                .collect();
            rows.sort_by(|a, b| a.path.cmp(&b.path));
            rows.into_iter()
                .map(|row| {
                    vec![
                        Some(row.path.clone()),
                        Some(row.generation.to_string()),
                        Some("0".into()),
                        Some((row.bytes.len() / 4 * 3).to_string()),
                    ]
                })
                .collect()
        } else if sql.starts_with("DELETE FROM ") && sql.contains("\"bytes\" = ?") {
            // A writer that found a second row of its path takes out the rows with its bytes.
            let before = self.control.len();
            self.control
                .retain(|row| !(row.path == bound[0] && row.bytes == bound[1]));
            count(before - self.control.len())
        } else if sql.starts_with("DELETE FROM ") {
            let generation: u64 = bound[1].parse().unwrap();
            let before = self.control.len();
            self.control
                .retain(|row| !(row.path == bound[0] && row.generation == generation));
            count(before - self.control.len())
        } else {
            panic!("unexpected statement: {sql}");
        }
    }
}

impl SnowflakeHttpPort for Standin {
    fn send(
        &mut self,
        method: SqlApiMethod,
        url: &str,
        headers: &[(String, String)],
        body: Option<&str>,
    ) -> Result<SqlApiHttpResponse, SqlApiError> {
        assert_eq!(
            method,
            SqlApiMethod::Post,
            "every statement answers at once"
        );
        assert!(
            headers
                .iter()
                .any(|(name, value)| name == "Authorization" && value == "Bearer test-token")
        );
        let mut state = self.0.lock().unwrap();
        state
            .hosts
            .push(url.split('/').nth(2).unwrap_or_default().to_owned());
        let body: Value = serde_json::from_str(body.unwrap()).unwrap();
        let sql = body["statement"].as_str().unwrap().to_owned();
        let bound: Vec<String> = body["bindings"]
            .as_object()
            .map(|bindings| {
                (1..=bindings.len())
                    .map(|index| {
                        bindings[&index.to_string()]["value"]
                            .as_str()
                            .unwrap()
                            .to_owned()
                    })
                    .collect()
            })
            .unwrap_or_default();
        state.statements.push(sql.clone());
        state.bindings.push(bound.clone());
        let ok = |data: Cells| {
            Ok(SqlApiHttpResponse {
                status: 200,
                body: json!({"code": "090001", "message": "ok", "data": data}).to_string(),
            })
        };
        if let Some(text) = &state.refuse
            && sql.contains(text.as_str())
        {
            return Ok(SqlApiHttpResponse {
                status: 422,
                body: json!({"message": "refused"}).to_string(),
            });
        }
        if state.refuse_drops && sql.starts_with("DROP TABLE") {
            return Ok(SqlApiHttpResponse {
                status: 503,
                body: json!({"message": "canary_table is unavailable"}).to_string(),
            });
        }
        if !sql.starts_with("BEGIN;\n") {
            assert_eq!(body["parameters"]["MULTI_STATEMENT_COUNT"], "1");
            return ok(state.warehouse.single(&sql, &bound));
        }
        // A request of several statements carries no bound value and names its count.
        assert!(bound.is_empty(), "a publication binds nothing");
        let parts: Vec<&str> = sql.split(";\n").collect();
        assert_eq!(
            body["parameters"]["MULTI_STATEMENT_COUNT"],
            parts.len().to_string()
        );
        let fault = std::mem::replace(&mut state.fault, Fault::None);
        if fault == Fault::Refused {
            return Ok(SqlApiHttpResponse {
                status: 422,
                body: json!({"message": "refused"}).to_string(),
            });
        }
        if fault == Fault::InFlight {
            // The transaction runs on after the client gave up. Nothing is visible yet.
            state.in_flight = Some(parts.iter().map(|part| (*part).to_owned()).collect());
            return Err(SqlApiError::Transport("connection reset".into()));
        }
        // The statements apply to a copy, which replaces the warehouse only at `COMMIT`.
        let mut next = state.warehouse.clone();
        if parts
            .iter()
            .try_for_each(|part| next.transactional(part, false))
            .is_err()
        {
            state.warehouse.rival_in_transaction = None;
            return Ok(SqlApiHttpResponse {
                status: 422,
                body: json!({"message": "Division by zero"}).to_string(),
            });
        }
        state.warehouse = next;
        if fault == Fault::AppliedAnswerLost {
            return Err(SqlApiError::Transport("connection reset".into()));
        }
        ok(Vec::new())
    }
}

// ---- the source side -------------------------------------------------------------------------

/// One record per day: the record of `2024-01-0N` has id N. It answers the window a request
/// names by its `start`, as a source that applies both bounds.
struct DailyHttp {
    urls: Arc<Mutex<Vec<String>>>,
}

impl HttpPort for DailyHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.urls.lock().unwrap().push(request.url.clone());
        let day = request
            .url
            .split("start=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .unwrap()
            .to_owned();
        let id: i64 = day[8..].parse().unwrap();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(
                &json!({ "results": [record(id, &format!("day-{id}"), &day)] }),
            )
            .unwrap(),
        })
    }
}

/// Answers the first request of a run with the current records and every later one with none.
struct FakeHttp {
    records: Vec<Value>,
    urls: Arc<Mutex<Vec<String>>>,
    requests: AtomicUsize,
}

impl HttpPort for FakeHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.urls.lock().unwrap().push(request.url.clone());
        let first = self.requests.fetch_add(1, Ordering::SeqCst) == 0;
        let records = if first {
            self.records.clone()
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

struct Token;

impl SecretPort for Token {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: format!("{resource}@1"),
            value: "test-token".into(),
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

fn source_yaml(incremental: bool, properties: &Value) -> String {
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
  stream_names: ["items"]
streams:
  - name: "items"
    path: items
    primary_key: [id]
    records_path: [results]
{cursor}    schema:
      type: object
      properties: {properties}
"#,
        properties = properties,
    )
}

fn properties() -> Value {
    json!({
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "updated_at": {"type": "string", "format": "date"}
    })
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One stand-in warehouse and one directory of documents.
struct World {
    dir: PathBuf,
    state: Arc<Mutex<State>>,
    urls: Arc<Mutex<Vec<String>>>,
    account: String,
    /// The declared properties of the stream.
    properties: Value,
    /// The properties the source manifest declares, when they are not the stream's own. A source
    /// manifest that changes also changes the identity of an incremental cursor, which is no
    /// schema drift: a drift test keeps the source as it was and changes the destination's schema.
    source_properties: Option<Value>,
    /// Lines appended to the destination document, such as a `schema_drift` policy.
    extra: String,
    /// Further lines of the pipeline document before its streams, each ending in a newline.
    pipeline_extra: String,
}

impl World {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-snowflake-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let _ = runnel_snowflake::register();
        runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
        Self {
            dir,
            state: Arc::new(Mutex::new(State {
                warehouse: Warehouse::default(),
                statements: Vec::new(),
                bindings: Vec::new(),
                hosts: Vec::new(),
                fault: Fault::None,
                in_flight: None,
                refuse_drops: false,
                refuse: None,
            })),
            urls: Arc::new(Mutex::new(Vec::new())),
            account: "myorg-myaccount".into(),
            properties: properties(),
            source_properties: None,
            extra: String::new(),
            pipeline_extra: String::new(),
        }
    }

    fn try_load(
        &self,
        incremental: bool,
    ) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
        let source = self.dir.join("source.yaml");
        let pipeline = self.dir.join("pipeline.yaml");
        let destination = self.dir.join("destination.yaml");
        std::fs::write(
            &source,
            source_yaml(
                incremental,
                self.source_properties.as_ref().unwrap_or(&self.properties),
            ),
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
                "id: items-pipeline\n{}streams:\n  - name: items\n    sync_mode: {sync_mode}\nconfig: {{}}\n",
                self.pipeline_extra
            ),
        )
        .unwrap();
        let schema = json!({"type": "object", "properties": self.properties});
        let write_mode = if incremental { "append" } else { "overwrite" };
        std::fs::write(
            &destination,
            format!(
                "type: snowflake\naccount: {}\ndatabase: ANALYTICS\ntarget_schema: RAW\nwarehouse: WH\noauth_token_secret: env:RUNNEL_TEST_SNOWFLAKE_TOKEN\nwrite_mode: {write_mode}\nschema: {schema}\n{extra}",
                json!(self.account),
                extra = self.extra
            ),
        )
        .unwrap();
        fixture_pipeline::load(&source, &pipeline, &destination)
    }

    fn load(&self, incremental: bool) -> runnel_core::ValidatedConfiguration {
        self.try_load(incremental)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
    }

    fn run(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
        run_id: &str,
        records: Vec<Value>,
    ) -> RunResult {
        self.urls.lock().unwrap().clear();
        let mut http = FakeHttp {
            records,
            urls: self.urls.clone(),
            requests: AtomicUsize::new(0),
        };
        let standin = Standin(self.state.clone());
        let runtime = SnowflakeRuntime::with_transport(Arc::new(move || {
            Ok(Box::new(standin.clone()) as Box<dyn SnowflakeHttpPort + Send>)
        }));
        runtime.run(
            RunInvocation {
                loaded,
                run_id,
                attempt_id: &format!("attempt-{run_id}"),
                owner: "owner",
                limits: &limits(),
                deadline_seconds: 60,
                instance: None,
                control_bucket: "",
                control_database: None,
                http: &mut http,
                secrets: &mut Token,
                clock: &mut SystemClock::default(),
                cancellation: &NotCancelled,
            },
            None,
        )
    }

    /// A run that holds at most `partitions` windows, against a source that answers each daily
    /// window with the record of its day.
    fn run_daily(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
        run_id: &str,
        partitions: usize,
    ) -> RunResult {
        self.urls.lock().unwrap().clear();
        let mut http = DailyHttp {
            urls: self.urls.clone(),
        };
        let standin = Standin(self.state.clone());
        let runtime = SnowflakeRuntime::with_transport(Arc::new(move || {
            Ok(Box::new(standin.clone()) as Box<dyn SnowflakeHttpPort + Send>)
        }));
        runtime.run(
            RunInvocation {
                loaded,
                run_id,
                attempt_id: &format!("attempt-{run_id}"),
                owner: "owner",
                limits: &Limits {
                    partitions,
                    ..limits()
                },
                deadline_seconds: 60,
                instance: None,
                control_bucket: "",
                control_database: None,
                http: &mut http,
                secrets: &mut Token,
                clock: &mut SystemClock::default(),
                cancellation: &NotCancelled,
            },
            None,
        )
    }

    /// The `start` parameter of every source request of the last run, in order.
    fn starts(&self) -> Vec<String> {
        self.urls
            .lock()
            .unwrap()
            .iter()
            .map(|url| {
                let (_, rest) = url.split_once("start=").expect("the request names a start");
                rest.split('&').next().unwrap().to_owned()
            })
            .collect()
    }

    /// The transaction that was left running commits now: its statements apply to what the
    /// warehouse holds by then, and its control inserts do not look at rows that others added
    /// since it decided.
    fn commit_in_flight(&self) {
        let mut state = self.state.lock().unwrap();
        let statements = state.in_flight.take().expect("a transaction is running");
        let mut next = state.warehouse.clone();
        if statements
            .iter()
            .try_for_each(|part| next.transactional(part, true))
            .is_ok()
        {
            state.warehouse = next;
        }
    }

    fn control_rows(&self, path_part: &str) -> Vec<(u64, String)> {
        self.state
            .lock()
            .unwrap()
            .warehouse
            .control
            .iter()
            .filter(|row| row.path.contains(path_part))
            .map(|row| (row.generation, row.bytes.clone()))
            .collect()
    }

    fn table(&self, name: &str) -> Table {
        self.state.lock().unwrap().warehouse.tables[name].clone()
    }

    /// The `(id, name)` of every row of the stream table, in order of id.
    fn items(&self) -> Vec<(String, String)> {
        let mut rows: Vec<(String, String)> = self
            .table("items")
            .rows
            .iter()
            .map(|row| {
                (
                    row["id"].as_str().unwrap().to_owned(),
                    row["name"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        rows.sort();
        rows
    }

    fn statements_from(&self, start: usize) -> Vec<String> {
        self.state.lock().unwrap().statements[start..].to_vec()
    }

    fn sent(&self) -> usize {
        self.state.lock().unwrap().statements.len()
    }

    /// The `start` parameter of the first source request of the last run.
    fn first_start(&self) -> String {
        let urls = self.urls.lock().unwrap();
        let url = urls.first().expect("the source was asked");
        let (_, rest) = url.split_once("start=").expect("the request names a start");
        rest.split('&').next().unwrap().to_owned()
    }
}

impl Drop for World {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn record(id: i64, name: &str, updated_at: &str) -> Value {
    json!({"id": id, "name": name, "updated_at": updated_at})
}

fn failure_code(result: &RunResult) -> String {
    let (state, code) = run_outcome_state(result);
    assert_eq!(state, "failed", "the run was expected to fail");
    code.expect("a failed run carries a code").to_owned()
}

fn succeeded(result: RunResult) -> RunManifest {
    match result {
        Ok((manifest, _)) => {
            assert_eq!(
                manifest.status,
                runnel_core::commit::TerminalStatus::Succeeded
            );
            manifest
        }
        Err(failure) => panic!("the run failed: {failure:?}"),
    }
}

// ---- the proofs ------------------------------------------------------------------------------

/// A text that a string literal would read differently: a quote, a backslash sequence and a line
/// break. It must reach the warehouse inside a bound value and never inside a statement.
const AWKWARD: &str = "O'Brien \\n C:\\temp\\x\nsecond line \u{e9} \"quoted\"";

#[test]
fn the_table_has_the_declared_and_control_columns() {
    let world = World::new("contract");
    let loaded = world.load(false);
    succeeded(world.run(&loaded, "run-1", vec![record(1, AWKWARD, "2024-01-01")]));

    // The typed columns of the schema come first, then the payload and the control columns, each
    // under the type the contract's logical type maps to.
    let table = world.table("items");
    let mut expected = vec![
        ("id".to_owned(), "NUMBER(38, 0)".to_owned()),
        ("name".to_owned(), "VARCHAR".to_owned()),
        ("updated_at".to_owned(), "DATE".to_owned()),
        (PAYLOAD_COLUMN.to_owned(), "VARCHAR".to_owned()),
    ];
    for column in CONTROL_COLUMNS {
        use runnel_core::output_contract::LogicalType;
        let kind = match column.logical_type {
            LogicalType::Text => "VARCHAR",
            LogicalType::Json => "VARIANT",
            LogicalType::Timestamp => "TIMESTAMP_TZ",
            LogicalType::Integer => "NUMBER(38, 0)",
        };
        expected.push((column.name.to_owned(), kind.to_owned()));
    }
    assert_eq!(table.columns, expected);

    // The payload is the record's canonical JSON text, byte for byte, and the typed columns hold
    // the record's own values.
    let row = &table.rows[0];
    let canonical =
        runnel_core::output_contract::canonical_json(&record(1, AWKWARD, "2024-01-01")).unwrap();
    assert_eq!(row[PAYLOAD_COLUMN], json!(canonical));
    assert_eq!(row["name"], json!(AWKWARD));
    assert_eq!(row["id"], json!("1"));
    assert_eq!(row["updated_at"], json!("2024-01-01"));
    for column in CONTROL_COLUMNS {
        if !column.nullable {
            assert!(row.contains_key(column.name), "{} is written", column.name);
        }
    }
    assert!(uuid_like(row[RAW_ID_COLUMN].as_str().unwrap()));
}

/// A stored cell read into the normalized value of its column. Snowflake answers every value as
/// text: an integer as its digits, an instant as its text with nine fractional digits, and a JSON
/// column as its JSON text, which the staging statement reads with `PARSE_JSON`.
fn normalized_cell(column: &str, cell: &Value) -> Value {
    let Some(text) = cell.as_str() else {
        return cell.clone();
    };
    match column {
        "id" | GENERATION_ID_COLUMN => json!(text.parse::<i64>().expect("an integer")),
        EXTRACTED_AT_COLUMN | LOADED_AT_COLUMN => json!(
            chrono::DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.9f %z")
                .expect("an instant")
                .timestamp_micros()
        ),
        PAYLOAD_COLUMN | META_COLUMN => serde_json::from_str(text).expect("JSON text"),
        _ => cell.clone(),
    }
}

/// The conformance stream through a whole run: its declared fields are `id` and `name`, and one
/// record has an undeclared field that the payload keeps. The rows are the rows of the stream
/// table, each read back by column name.
#[test]
fn conforms_to_output_contract() {
    let mut world = World::new("conformance");
    world.properties = conformance::schema()["properties"].clone();
    let loaded = world.load(false);
    let before = chrono::Utc::now().timestamp_micros();
    succeeded(world.run(&loaded, "run-1", conformance::records()));
    let after = chrono::Utc::now().timestamp_micros();
    let table = world.table("items");
    let rows: Vec<conformance::NormalizedRow> = table
        .rows
        .iter()
        .map(|row| {
            conformance::normalized(
                table
                    .columns
                    .iter()
                    .map(|(name, _)| (name.clone(), normalized_cell(name, &row[name]))),
            )
        })
        .collect();
    let facts = conformance::RunFacts {
        pipeline_id: "items-pipeline".to_owned(),
        run_id: "run-1".to_owned(),
        stream_key: loaded.plan.selected_stream_descriptors()[0]
            .stream_key
            .clone(),
        records: conformance::records(),
        record_offset: 0,
        not_before_micros: before,
        not_after_micros: after,
    };
    conformance::verify(&facts, &rows).unwrap_or_else(|violation| panic!("{violation}"));
}

fn uuid_like(text: &str) -> bool {
    text.len() == 36 && text.chars().filter(|c| *c == '-').count() == 4
}

#[test]
fn record_content_travels_in_a_bound_value_and_never_in_a_statement() {
    let world = World::new("bound");
    let loaded = world.load(false);
    succeeded(world.run(&loaded, "run-1", vec![record(1, AWKWARD, "2024-01-01")]));

    let state = world.state.lock().unwrap();
    for statement in &state.statements {
        assert!(
            !statement.contains("O'Brien") && !statement.contains("second line"),
            "a statement holds record content: {statement}"
        );
    }
    let position = state
        .statements
        .iter()
        .position(|statement| statement.contains("FLATTEN(INPUT => PARSE_JSON(?))"))
        .expect("the rows are staged through a bound batch");
    let batch: Vec<Map<String, Value>> =
        serde_json::from_str(&state.bindings[position][0]).unwrap();
    assert_eq!(batch.len(), 1);
    assert!(batch[0].values().any(|value| value == &json!(AWKWARD)));
}

#[test]
fn a_full_refresh_is_staged_and_replaced_in_one_transaction() {
    let world = World::new("replace");
    let loaded = world.load(false);
    succeeded(world.run(
        &loaded,
        "run-1",
        vec![
            record(1, "one", "2024-01-01"),
            record(2, "two", "2024-01-02"),
        ],
    ));
    let before = world.sent();
    succeeded(world.run(&loaded, "run-2", vec![record(3, "three", "2024-01-03")]));
    assert_eq!(world.items(), vec![("3".to_owned(), "three".to_owned())]);

    let statements = world.statements_from(before);
    assert!(
        statements
            .iter()
            .all(|statement| !statement.to_ascii_uppercase().contains("TRUNCATE")),
        "nothing truncates a table"
    );
    // The only statement that removes rows of the stream table is inside the one request that
    // also inserts the replacement, moves the pointer and commits.
    let removing: Vec<&String> = statements
        .iter()
        .filter(|statement| statement.contains("DELETE FROM \"ANALYTICS\".\"RAW\".\"items\""))
        .collect();
    assert_eq!(removing.len(), 1);
    let parts: Vec<&str> = removing[0].split(";\n").collect();
    let shape: Vec<&str> = parts
        .iter()
        .map(|part| part.split(' ').next().unwrap())
        .collect();
    assert_eq!(
        shape,
        [
            "BEGIN", "UPDATE", "SELECT", "INSERT", "SELECT", "DELETE", "INSERT", "SELECT",
            "SELECT", "COMMIT"
        ],
        "pointer, guard, receipt, guard, old rows out, staged rows in, last look: {parts:#?}"
    );
    assert!(parts[1].starts_with(&format!(
        "UPDATE \"ANALYTICS\".\"RAW\".\"{CONTROL_OBJECTS_TABLE}\" SET \"bytes\" = '"
    )));
    assert!(parts[2].starts_with("SELECT 1 / IFF((SELECT COUNT(*) FROM "));
    assert!(parts[6].starts_with("INSERT INTO \"ANALYTICS\".\"RAW\".\"items\" ("));
    assert!(parts[6].contains(" FROM \"ANALYTICS\".\"RAW\".\"runnel_stage_"));
    // The staged rows were loaded and read back before the publication was sent.
    let order = |needle: &str| {
        statements
            .iter()
            .position(|statement| statement.contains(needle))
            .unwrap_or_else(|| panic!("no statement holds {needle}"))
    };
    assert!(order("CREATE OR REPLACE TRANSIENT TABLE") < order("PARSE_JSON(?)"));
    assert!(order("PARSE_JSON(?)") < order("SELECT COUNT(*), COALESCE(SUM("));
    assert!(order("SELECT COUNT(*), COALESCE(SUM(") < order("BEGIN;\n"));
    assert!(order("BEGIN;\n") < order("DROP TABLE IF EXISTS"));
    // Every request went to the account's host inside Snowflake's domain.
    let state = world.state.lock().unwrap();
    assert!(
        state
            .hosts
            .iter()
            .all(|host| host == "myorg-myaccount.snowflakecomputing.com")
    );
}

/// The instant a timestamp cell holds: the text the loading statement binds, in UTC.
fn instant_of(cell: &Value) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_str(
        cell.as_str().expect("an instant as text"),
        "%Y-%m-%d %H:%M:%S%.9f %z",
    )
    .unwrap()
    .with_timezone(&chrono::Utc)
}

/// The control columns come from the context the run reserved on the control table, not from the
/// values of a default: each overwrite is a new generation, the load instant is the reservation's
/// and rises from run to run, and the position of a row in the extraction is part of its id.
#[test]
fn two_runs_carry_their_own_generation_load_instant_and_offsets() {
    let world = World::new("context");
    let loaded = world.load(false);
    succeeded(world.run(
        &loaded,
        "run-1",
        vec![
            record(1, "one", "2024-01-01"),
            record(2, "two", "2024-01-02"),
            record(3, "three", "2024-01-03"),
        ],
    ));
    let first = world.table("items").rows;
    succeeded(world.run(&loaded, "run-2", vec![record(4, "four", "2024-01-04")]));
    let second = world.table("items").rows;
    assert_eq!(
        (first.len(), second.len()),
        (3, 1),
        "an overwrite replaces the rows"
    );

    assert!(
        first
            .iter()
            .all(|row| row[GENERATION_ID_COLUMN] == first[0][GENERATION_ID_COLUMN]),
        "one generation for the rows of a run"
    );
    assert_eq!(
        first[0][GENERATION_ID_COLUMN],
        json!("1"),
        "the first publication is the first generation"
    );
    assert_eq!(
        second[0][GENERATION_ID_COLUMN],
        json!("2"),
        "an overwrite is a new generation"
    );

    let loaded_first = instant_of(&first[0][LOADED_AT_COLUMN]);
    let loaded_second = instant_of(&second[0][LOADED_AT_COLUMN]);
    assert!(
        loaded_second > loaded_first,
        "the load instant rises from run to run"
    );
    for row in first.iter().chain(&second) {
        assert!(
            instant_of(&row[LOADED_AT_COLUMN]) >= instant_of(&row[EXTRACTED_AT_COLUMN]),
            "a row is never loaded before it was extracted"
        );
    }
    assert_ne!(
        instant_of(&second[0][LOADED_AT_COLUMN]),
        instant_of(&second[0][EXTRACTED_AT_COLUMN]),
        "the load instant is the reservation's, not a copy of the extraction instant"
    );

    // The id of each row is the one the shared derivation gives for its position in the run.
    let mut by_id: Vec<(String, String)> = first
        .iter()
        .map(|row| {
            (
                row["id"].as_str().unwrap().to_owned(),
                row[RAW_ID_COLUMN].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    by_id.sort();
    for (offset, (_, raw_id)) in by_id.iter().enumerate() {
        let context = runnel_core::mapping::RecordContext {
            pipeline_id: "items-pipeline".to_owned(),
            stream_key: "[null,\"items\"]".to_owned(),
            record_offset: 0,
            generation_id: 1,
            extracted_at: loaded_first,
            loaded_at: loaded_first,
            run_id: "run-1".to_owned(),
            attempt_id: "attempt-run-1".to_owned(),
        };
        let expected = runnel_core::output_contract::ControlValues::derive(
            &runnel_core::output_contract::RowInput {
                context: Some(&context),
                stream_index: 0,
                record_index: offset,
                canonical: "{}",
                content_identity: false,
                extracted_at: loaded_first,
                changes: &[],
            },
        )
        .unwrap();
        assert_eq!(*raw_id, expected.raw_id.to_string(), "row {offset}");
    }
}

#[test]
fn an_empty_full_refresh_is_refused_and_the_table_keeps_its_rows() {
    let world = World::new("empty");
    let loaded = world.load(false);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]));
    let before = world.sent();

    let result = world.run(&loaded, "run-2", Vec::new());
    assert_eq!(failure_code(&result), "empty_overwrite_rejected");
    assert_eq!(world.items(), vec![("1".to_owned(), "one".to_owned())]);
    let statements = world.statements_from(before);
    assert!(
        statements.iter().all(|statement| {
            !statement.starts_with("BEGIN")
                && !statement.contains("DELETE FROM \"ANALYTICS\".\"RAW\".\"items\"")
        }),
        "a refused run publishes nothing and removes nothing"
    );

    // The pipeline is not left claimed: the next run with records replaces the table.
    succeeded(world.run(&loaded, "run-3", vec![record(2, "two", "2024-01-02")]));
    assert_eq!(world.items(), vec![("2".to_owned(), "two".to_owned())]);
}

/// With `commit_granularity: window` a backfill of more windows than `max_partitions` ends each
/// run with the windows it can hold, and the next run starts at the end of the last of them.
#[test]
fn a_backfill_with_more_windows_than_the_partition_limit_finishes_over_chained_runs() {
    let mut world = World::new("windows");
    world.pipeline_extra = "commit_granularity: window\n".to_owned();
    let loaded = world.load(true);
    let mut starts = Vec::new();
    for run in 1..=3 {
        let manifest = succeeded(world.run_daily(&loaded, &format!("run-{run}"), 2));
        assert_eq!(manifest.windows_remaining, run < 3, "run {run}");
        starts.extend(world.starts());
    }
    assert_eq!(
        starts,
        [
            "2024-01-01",
            "2024-01-02",
            "2024-01-02",
            "2024-01-03",
            "2024-01-03",
            "2024-01-04"
        ]
    );
    let ids: std::collections::BTreeSet<String> =
        world.items().into_iter().map(|(id, _)| id).collect();
    assert_eq!(
        ids,
        ["1", "2", "3", "4"]
            .map(str::to_owned)
            .into_iter()
            .collect(),
        "every day is read"
    );
}

#[test]
fn a_refused_publication_leaves_the_rows_and_the_cursor_where_they_were() {
    let world = World::new("refused");
    let loaded = world.load(true);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));
    assert_ne!(
        world.first_start(),
        "",
        "the first run asked from its start"
    );
    let first = world.first_start();
    assert_eq!(first, "2024-01-01");

    // The second run reads from the cursor the first run committed.
    succeeded(world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]));
    let continued = world.first_start();
    assert_ne!(continued, "2024-01-01", "the committed cursor is read back");
    assert_eq!(world.items().len(), 2, "an incremental run appends");

    // A publication the service refuses commits nothing: no row, and no cursor.
    world.state.lock().unwrap().fault = Fault::Refused;
    let result = world.run(&loaded, "run-3", vec![record(3, "three", "2024-01-04")]);
    assert_eq!(failure_code(&result), "storage_failed");
    assert_eq!(world.items().len(), 2);
    let refused_from = world.first_start();
    assert_ne!(
        refused_from, continued,
        "the second run advanced the cursor"
    );

    // The next run starts where the last committed run stopped, not where the refused run
    // stopped reading: it asks for the same range again.
    succeeded(world.run(&loaded, "run-4", vec![record(3, "three", "2024-01-04")]));
    assert_eq!(world.first_start(), refused_from);
    assert_eq!(world.items().len(), 3);

    // And the run after a committed one moves on.
    succeeded(world.run(&loaded, "run-5", Vec::new()));
    assert_ne!(world.first_start(), refused_from);
    assert_eq!(world.items().len(), 3);
}

#[test]
fn a_refused_publication_names_its_step_and_a_failed_clean_up_is_said_without_text() {
    use runnel_core::destinations::signals::capture;
    use runnel_core::sources::failure::take_failure;
    let world = World::new("steps");
    let loaded = world.load(false);
    {
        let mut state = world.state.lock().unwrap();
        state.fault = Fault::Refused;
        state.refuse_drops = true;
    }
    let _ = take_failure();
    let (result, events) =
        capture(|| world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]));
    assert_eq!(failure_code(&result), "storage_failed");

    // The failed run says where it stopped, by the closed step and the closed code.
    let noted = take_failure().expect("the run noted its step");
    assert_eq!(noted.component, "snowflake");
    assert_eq!(noted.step, "publication");
    assert_eq!(noted.code, "storage_failed");

    // The staging table could not be dropped: one WARNING with the class of the answer, and the
    // run still failed for its own reason.
    let cleanup: Vec<&Value> = events
        .iter()
        .filter(|event| event["message"] == "runnel_destination_cleanup_failed")
        .collect();
    assert!(!cleanup.is_empty(), "{events:?}");
    for event in cleanup {
        assert_eq!(event["severity"], "WARNING");
        assert_eq!(event["component"], "snowflake");
        assert_eq!(event["step"], "drop_stage");
        assert_eq!(event["reason"], "server");
        let mut keys: Vec<&str> = event
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, ["component", "message", "reason", "severity", "step"]);
    }
    let said = serde_json::to_string(&events).unwrap();
    for text in [
        "canary_table",
        "DROP TABLE",
        "runnel_stage",
        "test-token",
        "unavailable",
    ] {
        assert!(!said.contains(text), "{text} leaked: {said}");
    }
}

#[test]
fn a_lost_answer_is_settled_by_the_receipt() {
    let world = World::new("lost");
    let loaded = world.load(false);
    world.state.lock().unwrap().fault = Fault::AppliedAnswerLost;
    let manifest = succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]));
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(world.items(), vec![("1".to_owned(), "one".to_owned())]);
    // The transaction may still have been running, so its staging table was left alone.
    let state = world.state.lock().unwrap();
    assert!(
        state
            .warehouse
            .tables
            .keys()
            .any(|name| name.starts_with("runnel_stage_"))
    );
}

#[test]
fn an_append_onto_another_layout_is_refused_before_any_row_moves() {
    let world = World::new("layout");
    let loaded = world.load(true);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));

    // The table now holds `id` under another type than this pipeline writes.
    world
        .state
        .lock()
        .unwrap()
        .warehouse
        .tables
        .get_mut("items")
        .unwrap()
        .columns[0]
        .1 = "VARCHAR".into();
    let before = world.sent();
    let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]);
    assert_eq!(failure_code(&result), "commit_failed");
    assert_eq!(world.items().len(), 1);
    assert!(
        world
            .statements_from(before)
            .iter()
            .all(|statement| !statement.starts_with("BEGIN") && !statement.starts_with("ALTER")),
        "a table of another layout is neither written nor changed"
    );

    // A table that carries another owner's mark is refused the same way.
    {
        let mut state = world.state.lock().unwrap();
        let table = state.warehouse.tables.get_mut("items").unwrap();
        table.columns[0].1 = "NUMBER(38, 0)".into();
        table.comment = "someone-else".into();
    }
    let result = world.run(&loaded, "run-3", vec![record(2, "two", "2024-01-03")]);
    assert_eq!(failure_code(&result), "commit_failed");
    assert_eq!(world.items().len(), 1);
}

#[test]
fn an_account_that_is_a_url_is_refused_before_any_secret_or_request() {
    let mut world = World::new("account");
    for account in [
        "https://collector.example",
        "collector.example/path",
        "collector.example:8443",
        "user@collector.example",
        "a.b.c.d.e",
    ] {
        world.account = account.into();
        let failure = world
            .try_load(false)
            .err()
            .expect("the document is refused");
        // The manifest's pattern refuses the value first; the adapter's own check, which a unit
        // test covers, stands behind it.
        let text = format!("{failure:?}");
        assert!(
            text.contains("/destination/config/account")
                && (text.contains("RNL-VALUE-INVALID") || text.contains("RNL-SNOWFLAKE-CONFIG")),
            "{account}: {text}"
        );
    }
    assert_eq!(world.sent(), 0, "no request left for a refused account");
}

// ---- schema drift: the policy of each class, against the stand-in --------------------------
//
// The stand-in records the statements a run sends and applies the few it understands to an
// in-memory copy of the tables. It does not run them: these tests show which `ALTER TABLE`
// statements the destination sends or withholds and that a refused run sends no write, not what
// Snowflake does with a statement.

fn scored() -> Value {
    json!({
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "score": {"type": "integer"},
        "updated_at": {"type": "string", "format": "date"}
    })
}

fn scored_record(id: i64, name: &str, score: Value, updated_at: &str) -> Value {
    json!({"id": id, "name": name, "score": score, "updated_at": updated_at})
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

/// The registered diagnostic a failed run ended with: it is the run's own outcome code, and the
/// cause the refusal noted names the same one.
fn diagnostic_code(result: &RunResult) -> String {
    let code = failure_code(result);
    let noted = runnel_core::sources::failure::take_failure()
        .expect("the refusal noted its cause")
        .code;
    assert_eq!(noted, code);
    code
}

fn column_names(world: &World) -> Vec<String> {
    world
        .table("items")
        .columns
        .into_iter()
        .map(|(name, _)| name)
        .collect()
}

fn column_type(world: &World, name: &str) -> String {
    world
        .table("items")
        .columns
        .into_iter()
        .find(|(column, _)| column == name)
        .unwrap_or_else(|| panic!("no column {name}"))
        .1
}

/// What a refused run must leave alone: the commit pointer (the stream's views, its history and
/// its cursor) and the stream table, with its columns and rows. The pointer's fencing epoch and
/// its list of terminal outcomes move with every run, a refused one included, so they are left
/// out of the comparison.
#[derive(PartialEq, Debug)]
struct Snapshot {
    pointer: Value,
    columns: Vec<(String, String)>,
    rows: Vec<Map<String, Value>>,
}

fn snapshot(world: &World) -> Snapshot {
    use base64::Engine as _;
    let table = world.table("items");
    let rows = world.control_rows("commit-pointer.json");
    assert_eq!(rows.len(), 1, "one commit pointer");
    let engine = base64::engine::general_purpose::STANDARD;
    let bytes = engine
        .decode(&rows[0].1)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(&rows[0].1))
        .expect("the pointer is stored as base64");
    let mut pointer: Value = serde_json::from_slice(&bytes).expect("the pointer is JSON");
    let document = pointer.as_object_mut().expect("the pointer is an object");
    document.remove("fencing_epoch");
    document.remove("terminal_outcomes");
    Snapshot {
        pointer,
        columns: table.columns,
        rows: table.rows,
    }
}

fn adds_column(statements: &[String], column: &str) -> bool {
    statements.iter().any(|statement| {
        statement.starts_with("ALTER TABLE ")
            && statement.contains(&format!("ADD COLUMN \"{column}\" "))
    })
}

/// A refused run changes nothing the reader sees: no `ALTER`, no publication transaction and no
/// statement on the stream table is sent, the source is not asked, and the pointer, the columns
/// and the rows are as they were. The destination does write around it: the run creates its
/// transient staging table before the drift check, records its own control documents (schema,
/// outcome) and raises the pointer's fencing epoch. The stand-in shows the staging table is still
/// there afterwards: a refused run does not drop it.
fn assert_refused_before_any_write(world: &World, before: usize, kept: &Snapshot) {
    let statements = world.statements_from(before);
    let touching: Vec<&String> = statements
        .iter()
        .filter(|statement| {
            statement.starts_with("BEGIN")
                || statement.starts_with("ALTER")
                || statement.contains("\"RAW\".\"items\"")
        })
        .collect();
    assert!(
        touching.is_empty(),
        "a refused run sent a statement on the stream table: {touching:?}"
    );
    assert!(
        world.urls.lock().unwrap().is_empty(),
        "a refused run asked the source"
    );
    assert_eq!(&snapshot(world), kept, "a refused run changed the stream");
}

#[test]
fn an_additive_change_adds_the_column_by_default_and_is_refused_when_the_policy_says() {
    let mut world = World::new("drift-add");
    world.source_properties = Some(world.properties.clone());
    let first = world.load(true);
    succeeded(world.run(&first, "run-1", vec![record(1, "one", "2024-01-02")]));
    assert!(!column_names(&world).contains(&"region".to_owned()));
    let kept = snapshot(&world);

    world.properties["region"] = json!({"type": ["string", "null"]});
    world.extra = "schema_drift: {additive: refuse}\n".to_owned();
    let refused = world.load(true);
    let _ = noted_drift();
    let before = world.sent();
    let result = world.run(&refused, "run-2", vec![record(2, "two", "2024-01-03")]);
    assert_eq!(diagnostic_code(&result), "RNL-SCHEMA-DRIFT-ADDITIVE");
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-ADDITIVE", "region", "refused")]
    );
    assert_refused_before_any_write(&world, before, &kept);
    assert!(!column_names(&world).contains(&"region".to_owned()));
    assert_eq!(world.items().len(), 1);

    world.extra = String::new();
    let applied = world.load(true);
    let before = world.sent();
    let mut row = record(2, "two", "2024-01-03");
    row["region"] = json!("eu");
    succeeded(world.run(&applied, "run-3", vec![row]));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-ADDITIVE", "region", "applied")]
    );
    let statements = world.statements_from(before);
    assert!(adds_column(&statements, "region"), "{statements:?}");
    assert_eq!(column_type(&world, "region"), "VARCHAR");
    assert_eq!(world.items().len(), 2);
}

#[test]
fn a_removed_field_keeps_its_column_or_is_refused_by_policy() {
    let mut world = World::new("drift-remove");
    world.properties = scored();
    world.source_properties = Some(scored());
    let first = world.load(true);
    succeeded(world.run(
        &first,
        "run-1",
        vec![scored_record(1, "one", json!(7), "2024-01-02")],
    ));
    let kept = snapshot(&world);

    world.properties = properties();
    world.extra = "schema_drift: {removal: refuse}\n".to_owned();
    let refused = world.load(true);
    let _ = noted_drift();
    let before = world.sent();
    let result = world.run(&refused, "run-2", vec![record(2, "two", "2024-01-03")]);
    assert_eq!(diagnostic_code(&result), "RNL-SCHEMA-DRIFT-REMOVAL");
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-REMOVAL", "score", "refused")]
    );
    assert_refused_before_any_write(&world, before, &kept);
    assert_eq!(world.items().len(), 1);

    world.extra = String::new();
    let kept = world.load(true);
    let before = world.sent();
    succeeded(world.run(&kept, "run-3", vec![record(2, "two", "2024-01-03")]));
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-REMOVAL", "score", "applied")]
    );
    let statements = world.statements_from(before);
    assert!(
        !statements
            .iter()
            .any(|statement| statement.contains("DROP COLUMN")),
        "the column is kept: {statements:?}"
    );
    assert_eq!(column_type(&world, "score"), "NUMBER(38, 0)");
    // The stand-in keeps rows by column name: the kept column holds the first run's value, and
    // the second run's row carries none for it.
    let rows = world.table("items").rows;
    assert_eq!(rows.len(), 2);
    let score = |id: &str| {
        rows.iter()
            .find(|row| row["id"] == id)
            .and_then(|row| row.get("score"))
            .cloned()
    };
    assert_eq!(score("1"), Some(json!("7")));
    assert_eq!(score("2"), None);
}

#[test]
fn a_widening_is_refused_and_the_destination_does_not_offer_to_apply_it() {
    let mut world = World::new("drift-widen");
    world.properties = scored();
    world.source_properties = Some(scored());
    let first = world.load(true);
    succeeded(world.run(
        &first,
        "run-1",
        vec![scored_record(1, "one", json!(7), "2024-01-02")],
    ));
    let kept = snapshot(&world);

    world.properties["score"] = json!({"type": "number"});
    let refused = world.load(true);
    let _ = noted_drift();
    let before = world.sent();
    let result = world.run(
        &refused,
        "run-2",
        vec![scored_record(2, "two", json!(2.5), "2024-01-03")],
    );
    assert_eq!(diagnostic_code(&result), "RNL-SCHEMA-DRIFT-WIDENING");
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "score", "refused")]
    );
    assert_refused_before_any_write(&world, before, &kept);
    assert_eq!(column_type(&world, "score"), "NUMBER(38, 0)");

    // The manifest lists `refuse` alone for a widening: `apply` fails document validation.
    world.extra = "schema_drift: {widening: apply}\n".to_owned();
    let failure = world.try_load(true).err().expect("the document is refused");
    let text = format!("{failure:?}");
    assert!(
        text.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED"),
        "{text}"
    );
}

#[test]
fn a_breaking_change_is_refused_under_every_policy_and_names_the_types() {
    let mut world = World::new("drift-break");
    world.properties = scored();
    // The source can send either type, so the destination's output schema may be either.
    let mut source = scored();
    source["score"] = json!({"type": ["integer", "boolean"]});
    world.source_properties = Some(source);
    let first = world.load(true);
    succeeded(world.run(
        &first,
        "run-1",
        vec![scored_record(1, "one", json!(7), "2024-01-02")],
    ));
    let kept = snapshot(&world);

    world.properties["score"] = json!({"type": "boolean"});
    world.extra = "schema_drift: {additive: apply, removal: keep, widening: refuse}\n".to_owned();
    let breaking = world.load(true);
    let _ = noted_drift();
    let before = world.sent();
    let result = world.run(
        &breaking,
        "run-2",
        vec![scored_record(2, "two", json!(true), "2024-01-03")],
    );
    assert_eq!(diagnostic_code(&result), "RNL-SCHEMA-DRIFT-BREAKING");
    let refused = runnel_core::schema_drift::take_refused();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].field, "score");
    assert_eq!(refused[0].old_type.as_deref(), Some("integer"));
    assert_eq!(refused[0].new_type.as_deref(), Some("boolean"));
    assert_refused_before_any_write(&world, before, &kept);
    assert_eq!(column_type(&world, "score"), "NUMBER(38, 0)");
    assert_eq!(world.items().len(), 1);
}

/// A publication request that gets no answer may still be running on the service. The look at the
/// receipt that follows finds none, and the transaction commits afterwards. The run must not
/// stamp itself failed in between: that stamp would race the commit, and it would end a run whose
/// rows and cursor are about to be published. The run reports that it does not know, leaves its
/// claim in place, and the next call settles from the receipt the transaction wrote.
#[test]
fn a_publication_without_an_answer_is_not_stamped_failed_while_it_may_still_commit() {
    let world = World::new("in-flight");
    let loaded = world.load(false);
    world.state.lock().unwrap().fault = Fault::InFlight;
    let result = world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]);
    let (state, code) = run_outcome_state(&result);
    assert_eq!(
        (state, code),
        ("unknown", Some("commit_outcome_unknown")),
        "a run that does not know says so"
    );
    let terminal = world.control_rows("outcomes/");
    assert!(
        terminal.is_empty(),
        "no terminal record was written for a run that may still commit: {terminal:?}"
    );

    // The transaction commits after the run looked. The run that asks again finds the receipt.
    world.commit_in_flight();
    assert_eq!(world.items(), vec![("1".to_owned(), "one".to_owned())]);
    let (manifest, replayed) = world
        .run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")])
        .expect("the run committed");
    assert!(replayed, "the answer is the receipt of the first call");
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(world.items().len(), 1, "the rows were published once");
    let receipts = world.control_rows("snowflake-commits/");
    assert_eq!(receipts.len(), 1, "one receipt: {receipts:?}");
    assert!(
        world.control_rows("outcomes/").is_empty(),
        "no failure was recorded for a run that committed"
    );
}

/// Two runs that start on an empty control table can both insert the pointer: the table has no
/// key that stops the second insert. The run that finds a second row takes its own out and
/// fails, so the path never holds two rows that every later read would refuse.
#[test]
fn two_writers_that_create_the_pointer_together_never_leave_two_rows() {
    let world = World::new("pointer-race");
    let loaded = world.load(false);
    world.state.lock().unwrap().warehouse.rival_after_merge =
        Some(("commit-pointer".into(), "cml2YWw=".into()));
    let result = world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]);
    assert!(result.is_err(), "the run that lost the race does not run");
    let pointers = world.control_rows("commit-pointer");
    assert!(
        pointers.len() <= 1,
        "the path holds at most one row: {pointers:?}"
    );
    assert!(
        pointers.iter().all(|(_, bytes)| bytes == "cml2YWw="),
        "the row that stays is the rival's, not the run's"
    );
}

/// A second row of the receipt path becomes visible while the publication transaction is open.
/// Its last look counts the rows of the path, not only the rows that match, so the transaction
/// ends before `COMMIT` and publishes nothing.
#[test]
fn a_second_receipt_row_stops_the_publication_before_it_commits() {
    let world = World::new("receipt-twice");
    let loaded = world.load(false);
    world.state.lock().unwrap().warehouse.rival_in_transaction = Some("b3RoZXI=".into());
    let result = world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]);
    assert_eq!(failure_code(&result), "storage_failed");
    assert!(world.items().is_empty(), "no row was published");
    for (path_part, rows) in [
        ("commit-pointer", world.control_rows("commit-pointer")),
        (
            "snowflake-commits/",
            world.control_rows("snowflake-commits/"),
        ),
        ("outcomes/", world.control_rows("outcomes/")),
    ] {
        assert!(rows.len() <= 1, "{path_part} holds {rows:?}");
    }
}

// ---- the service -----------------------------------------------------------------------------

/// The real runtime against a real account, through the hardened HTTPS client. The target schema
/// must be disposable: the test creates the control table and a stream table in it.
#[test]
#[ignore = "needs a Snowflake account: RUNNEL_TEST_SNOWFLAKE_ACCOUNT, RUNNEL_TEST_SNOWFLAKE_DATABASE, RUNNEL_TEST_SNOWFLAKE_SCHEMA (disposable), RUNNEL_TEST_SNOWFLAKE_WAREHOUSE and RUNNEL_TEST_SNOWFLAKE_TOKEN (an OAuth token)"]
fn snowflake_live_account_round_trip() {
    use runnel_snowflake::{ReqwestSnowflakeHttp, SnowflakeAuth, SqlApiConfig, execute_statement};

    struct Environment;
    impl SecretPort for Environment {
        fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
            Ok(SecretValue {
                version: format!("{resource}@1"),
                value: variable("TOKEN"),
            })
        }
    }
    fn variable(name: &str) -> String {
        let name = format!("RUNNEL_TEST_SNOWFLAKE_{name}");
        std::env::var(&name).unwrap_or_else(|_| panic!("{name} must be set"))
    }

    let dir = std::env::temp_dir().join(format!("runnel-snowflake-live-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let _ = runnel_snowflake::register();
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let prefix = format!("t{}", std::process::id());
    let (source, pipeline, destination) = (
        dir.join("source.yaml"),
        dir.join("pipeline.yaml"),
        dir.join("destination.yaml"),
    );
    std::fs::write(&source, source_yaml(false, &properties())).unwrap();
    std::fs::write(
        &pipeline,
        format!(
            "id: live-{prefix}\nstreams:\n  - name: items\n    sync_mode: full_refresh\nconfig: {{}}\n"
        ),
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: snowflake\naccount: {}\ndatabase: {}\ntarget_schema: {}\nwarehouse: {}\noauth_token_secret: env:RUNNEL_TEST_SNOWFLAKE_TOKEN\ntable_prefix: {prefix}\nschema: {}\n",
            json!(variable("ACCOUNT")),
            json!(variable("DATABASE")),
            json!(variable("SCHEMA")),
            json!(variable("WAREHOUSE")),
            json!({"type": "object", "properties": properties()}),
        ),
    )
    .unwrap();
    let loaded = fixture_pipeline::load(&source, &pipeline, &destination)
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
    let run = |run_id: &str, records: Vec<Value>| {
        let mut http = FakeHttp {
            records,
            urls: Arc::new(Mutex::new(Vec::new())),
            requests: AtomicUsize::new(0),
        };
        SnowflakeRuntime::default().run(
            RunInvocation {
                loaded: &loaded,
                run_id,
                attempt_id: &format!("attempt-{run_id}"),
                owner: "owner",
                limits: &limits(),
                deadline_seconds: 300,
                instance: None,
                control_bucket: "",
                control_database: None,
                http: &mut http,
                secrets: &mut Environment,
                clock: &mut SystemClock::default(),
                cancellation: &NotCancelled,
            },
            None,
        )
    };
    let read_back = || {
        let cfg = SqlApiConfig {
            base_url: runnel_snowflake::account_base_url(&variable("ACCOUNT")).unwrap(),
            database: variable("DATABASE"),
            schema: variable("SCHEMA"),
            warehouse: Some(variable("WAREHOUSE")),
            role: None,
            auth: SnowflakeAuth::OAuth {
                token: variable("TOKEN"),
            },
            poll_interval: Duration::from_millis(250),
            max_polls: 240,
        };
        let table = runnel_snowflake::qualified_table(
            &variable("DATABASE"),
            &variable("SCHEMA"),
            &format!("{prefix}_items"),
        )
        .unwrap();
        execute_statement(
            &mut ReqwestSnowflakeHttp::hardened().unwrap(),
            &cfg,
            &format!(
                "SELECT \"id\"::VARCHAR, \"name\", \"{PAYLOAD_COLUMN}\" FROM {table} ORDER BY \"id\""
            ),
            1,
            None,
            &uuid::Uuid::new_v4().to_string(),
            false,
            chrono::Utc::now().timestamp(),
        )
        .unwrap()
        .unwrap_or_default()
    };

    succeeded(run("run-1", vec![record(1, AWKWARD, "2024-01-01")]));
    let rows = read_back();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1].as_deref(), Some(AWKWARD));
    let canonical =
        runnel_core::output_contract::canonical_json(&record(1, AWKWARD, "2024-01-01")).unwrap();
    assert_eq!(rows[0][2].as_deref(), Some(canonical.as_str()));

    // A full refresh that reads nothing is refused, and the row is still there.
    let result = run("run-2", Vec::new());
    assert_eq!(failure_code(&result), "empty_overwrite_rejected");
    assert_eq!(read_back().len(), 1);

    // A full refresh with records replaces the row.
    succeeded(run("run-3", vec![record(2, "two", "2024-01-02")]));
    let rows = read_back();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("2"));
    let _ = std::fs::remove_dir_all(&dir);
}

// ---- the migration of a table to the current contract version ---------------------------------

const RENAMES: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];

/// `rename_contract_columns` over the tables `names`, as `runnel-ops migrate` asks for them.
fn migrate(
    world: &World,
    loaded: &runnel_core::ValidatedConfiguration,
    names: &[&str],
    dry_run: bool,
) -> Result<Vec<TableRename>, &'static str> {
    let standin = Standin(world.state.clone());
    let runtime = SnowflakeRuntime::with_transport(Arc::new(move || {
        Ok(Box::new(standin.clone()) as Box<dyn SnowflakeHttpPort + Send>)
    }));
    let tables: Vec<(String, ExternalTableRef)> = names
        .iter()
        .map(|name| {
            (
                json!([null, name]).to_string(),
                ExternalTableRef {
                    project: String::new(),
                    dataset: "RAW".to_owned(),
                    table: (*name).to_owned(),
                },
            )
        })
        .collect();
    runtime.rename_contract_columns(ContractRenameRequest {
        loaded,
        secrets: &mut Token,
        control_database: None,
        tables: &tables,
        renames: RENAMES,
        dry_run,
    })
}

/// A table of the target schema that carries `columns`, all of one type, and an owner's mark.
fn put_table(world: &World, name: &str, columns: &[&str]) {
    world.state.lock().unwrap().warehouse.tables.insert(
        name.to_owned(),
        Table {
            comment: "owner".to_owned(),
            columns: columns
                .iter()
                .map(|column| ((*column).to_owned(), "VARCHAR".to_owned()))
                .collect(),
            rows: Vec::new(),
        },
    );
}

fn columns_of(world: &World, name: &str) -> Vec<String> {
    world
        .table(name)
        .columns
        .into_iter()
        .map(|(column, _)| column)
        .collect()
}

fn alters(world: &World, before: usize) -> Vec<String> {
    world
        .statements_from(before)
        .into_iter()
        .filter(|statement| statement.starts_with("ALTER TABLE "))
        .collect()
}

fn rename_statement(table: &str) -> String {
    format!(
        "ALTER TABLE \"ANALYTICS\".\"RAW\".\"{table}\" RENAME COLUMN \"{RETIRED_PAYLOAD_COLUMN}\" TO \"{PAYLOAD_COLUMN}\""
    )
}

fn report_of(table: &str, renamed: bool, missing: bool) -> TableRename {
    TableRename {
        stream: json!([null, table]).to_string(),
        table: format!("\"ANALYTICS\".\"RAW\".\"{table}\""),
        renamed: if renamed {
            vec![(RETIRED_PAYLOAD_COLUMN.to_owned(), PAYLOAD_COLUMN.to_owned())]
        } else {
            Vec::new()
        },
        missing,
    }
}

#[test]
fn a_rename_is_one_alter_table_statement_over_the_quoted_qualified_table_name() {
    let world = World::new("migrate-statement");
    let loaded = world.load(true);
    put_table(&world, "items", &["id", RETIRED_PAYLOAD_COLUMN, "name"]);
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items"], false).unwrap();
    assert_eq!(report, vec![report_of("items", true, false)]);
    assert_eq!(alters(&world, before), [rename_statement("items")]);
    assert_eq!(
        columns_of(&world, "items"),
        ["id", PAYLOAD_COLUMN, "name"],
        "the column keeps its place"
    );
}

#[test]
fn every_table_is_read_before_the_first_rename_and_the_renames_follow_the_order_of_the_streams() {
    let world = World::new("migrate-order");
    let loaded = world.load(true);
    for name in ["items", "children", "files"] {
        put_table(&world, name, &["id", RETIRED_PAYLOAD_COLUMN]);
    }
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items", "children", "files"], false).unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", true, false),
            report_of("children", true, false),
            report_of("files", true, false),
        ]
    );
    let statements = world.statements_from(before);
    let first_alter = statements
        .iter()
        .position(|statement| statement.starts_with("ALTER TABLE "))
        .unwrap();
    assert_eq!(first_alter, 6, "two reads of each of the three tables");
    assert!(
        statements[..first_alter]
            .iter()
            .all(|statement| statement.starts_with("SELECT "))
    );
    assert_eq!(
        statements[first_alter..],
        [
            rename_statement("items"),
            rename_statement("children"),
            rename_statement("files")
        ]
    );
}

#[test]
fn a_dry_run_reads_the_tables_and_sends_no_alter_statement() {
    let world = World::new("migrate-dry");
    let loaded = world.load(true);
    put_table(&world, "items", &["id", RETIRED_PAYLOAD_COLUMN]);
    put_table(&world, "children", &["id", PAYLOAD_COLUMN]);
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items", "children", "files"], true).unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", true, false),
            report_of("children", false, false),
            report_of("files", false, true),
        ]
    );
    assert!(alters(&world, before).is_empty());
    assert_eq!(columns_of(&world, "items"), ["id", RETIRED_PAYLOAD_COLUMN]);
}

#[test]
fn a_second_run_leaves_the_renamed_tables_alone_and_reports_nothing_renamed() {
    let world = World::new("migrate-twice");
    let loaded = world.load(true);
    put_table(&world, "items", &["id", RETIRED_PAYLOAD_COLUMN]);
    migrate(&world, &loaded, &["items"], false).unwrap();
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items"], false).unwrap();
    assert_eq!(report, vec![report_of("items", false, false)]);
    assert!(alters(&world, before).is_empty());
    assert_eq!(columns_of(&world, "items"), ["id", PAYLOAD_COLUMN]);
}

#[test]
fn a_table_with_neither_column_is_reported_as_current_and_left_alone() {
    let world = World::new("migrate-neither");
    let loaded = world.load(true);
    put_table(&world, "items", &["id", "name"]);
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items"], false).unwrap();
    assert_eq!(report, vec![report_of("items", false, false)]);
    assert!(alters(&world, before).is_empty());
}

#[test]
fn a_table_that_does_not_exist_is_reported_missing_and_only_its_existence_is_asked() {
    let world = World::new("migrate-missing");
    let loaded = world.load(true);
    put_table(&world, "children", &["id", RETIRED_PAYLOAD_COLUMN]);
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items", "children"], false).unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", false, true),
            report_of("children", true, false)
        ]
    );
    let statements = world.statements_from(before);
    assert_eq!(
        statements.len(),
        4,
        "one question for items, three for children"
    );
    assert!(statements[0].starts_with("SELECT \"COMMENT\" FROM"));
    assert_eq!(alters(&world, before), [rename_statement("children")]);
}

#[test]
fn a_table_with_both_columns_is_refused_before_any_table_is_changed() {
    let world = World::new("migrate-conflict");
    let loaded = world.load(true);
    put_table(&world, "items", &["id", RETIRED_PAYLOAD_COLUMN]);
    put_table(
        &world,
        "children",
        &["id", RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN],
    );
    let before = world.sent();
    let refused = migrate(&world, &loaded, &["items", "children"], false);
    assert_eq!(refused, Err("migrate_columns_conflict"));
    assert!(alters(&world, before).is_empty());
    assert_eq!(columns_of(&world, "items"), ["id", RETIRED_PAYLOAD_COLUMN]);
    // A dry run refuses it too.
    assert_eq!(
        migrate(&world, &loaded, &["items", "children"], true),
        Err("migrate_columns_conflict")
    );
}

#[test]
fn a_column_in_another_case_is_another_column_as_the_quoted_names_of_a_run_make_it() {
    // A run creates its columns as quoted lower-case names, so `"_RUNNEL_RECORD_JSON"` is a column
    // of its own, and renaming onto the lower-case name is allowed.
    let world = World::new("migrate-case");
    let loaded = world.load(true);
    let upper = PAYLOAD_COLUMN.to_ascii_uppercase();
    put_table(
        &world,
        "items",
        &["id", RETIRED_PAYLOAD_COLUMN, upper.as_str()],
    );
    let report = migrate(&world, &loaded, &["items"], false).unwrap();
    assert_eq!(report, vec![report_of("items", true, false)]);
    assert_eq!(
        columns_of(&world, "items"),
        ["id", PAYLOAD_COLUMN, upper.as_str()]
    );
    // A column the retired name spells in upper case is not the column a version 2 run made.
    let upper_old = RETIRED_PAYLOAD_COLUMN.to_ascii_uppercase();
    put_table(&world, "children", &["id", upper_old.as_str()]);
    let before = world.sent();
    let report = migrate(&world, &loaded, &["children"], false).unwrap();
    assert_eq!(report, vec![report_of("children", false, false)]);
    assert!(alters(&world, before).is_empty());
}

#[test]
fn a_refused_rename_fails_with_storage_failed_and_the_later_tables_are_not_attempted() {
    let world = World::new("migrate-refused");
    let loaded = world.load(true);
    for name in ["items", "children", "files"] {
        put_table(&world, name, &["id", RETIRED_PAYLOAD_COLUMN]);
    }
    world.state.lock().unwrap().refuse = Some("\"children\" RENAME COLUMN".to_owned());
    let before = world.sent();
    let failed = migrate(&world, &loaded, &["items", "children", "files"], false);
    assert_eq!(failed, Err("storage_failed"));
    // The first rename is done and stays done, the refused one is the last one sent.
    assert_eq!(
        alters(&world, before),
        [rename_statement("items"), rename_statement("children")]
    );
    assert_eq!(columns_of(&world, "items"), ["id", PAYLOAD_COLUMN]);
    assert_eq!(
        columns_of(&world, "children"),
        ["id", RETIRED_PAYLOAD_COLUMN]
    );
    assert_eq!(columns_of(&world, "files"), ["id", RETIRED_PAYLOAD_COLUMN]);

    // Running it again finishes what stopped.
    world.state.lock().unwrap().refuse = None;
    let report = migrate(&world, &loaded, &["items", "children", "files"], false).unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", false, false),
            report_of("children", true, false),
            report_of("files", true, false),
        ]
    );
    for name in ["items", "children", "files"] {
        assert_eq!(columns_of(&world, name), ["id", PAYLOAD_COLUMN]);
    }
}

#[test]
fn a_table_whose_columns_cannot_be_read_fails_with_storage_failed_before_any_rename() {
    let world = World::new("migrate-unreadable");
    let loaded = world.load(true);
    put_table(&world, "items", &["id", RETIRED_PAYLOAD_COLUMN]);
    world.state.lock().unwrap().refuse = Some("SELECT COLUMN_NAME".to_owned());
    let before = world.sent();
    let failed = migrate(&world, &loaded, &["items"], false);
    assert_eq!(failed, Err("storage_failed"));
    assert!(alters(&world, before).is_empty());
}

#[test]
fn the_next_run_takes_a_table_migrated_in_place_without_changing_it() {
    let world = World::new("migrate-next-run");
    let loaded = world.load(false);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]));
    let created = columns_of(&world, "items");
    assert!(created.iter().any(|column| column == PAYLOAD_COLUMN));

    // The table as a build of the previous contract version left it.
    {
        let mut state = world.state.lock().unwrap();
        let table = state.warehouse.tables.get_mut("items").unwrap();
        for column in &mut table.columns {
            if column.0 == PAYLOAD_COLUMN {
                column.0 = RETIRED_PAYLOAD_COLUMN.to_owned();
            }
        }
        for row in &mut table.rows {
            if let Some(value) = row.remove(PAYLOAD_COLUMN) {
                row.insert(RETIRED_PAYLOAD_COLUMN.to_owned(), value);
            }
        }
    }
    let report = migrate(&world, &loaded, &["items"], false).unwrap();
    assert_eq!(report, vec![report_of("items", true, false)]);
    assert_eq!(columns_of(&world, "items"), created);

    let before = world.sent();
    succeeded(world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-02")]));
    assert_eq!(world.items(), vec![("2".to_owned(), "two".to_owned())]);
    assert!(
        world
            .statements_from(before)
            .iter()
            .all(|statement| !statement.starts_with("ALTER")),
        "the run adds no column to the migrated table"
    );
}
