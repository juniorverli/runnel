//! Run-level proofs for the Redshift destination.
//!
//! The offline tests drive the real runtime, with the real commit protocol, against a stand-in for
//! the Data API that keeps the control table and the stream tables in memory and records every
//! statement it is sent. They prove which statements a run sends, in which order and with which
//! named parameters. They do not prove how Amazon Redshift answers them: the one test that does is
//! ignored and needs a workgroup.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runnel_core::commit::{
    ExternalTableRef, RepairDedup, RepairEntry, RepairStatus, RunFailure, RunManifest,
    TerminalStatus, decode_pointer, run_outcome_state,
};
use runnel_core::destinations::{
    ContractRenameRequest, DestinationRuntime, RepairCountRequest, RepairCursorColumn,
    RepairTableCounts, RunInvocation, TableRename,
};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{
    CancellationPort, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits,
    RepairRefusalCode, RepairRequest, SecretPort, SecretValue, SystemClock,
};
use runnel_core::output_contract::{
    EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN, META_COLUMN, PAYLOAD_COLUMN,
    RAW_ID_COLUMN, RETIRED_PAYLOAD_COLUMN, conformance,
};
use runnel_redshift::{
    CONTROL_OBJECTS_TABLE, Connector, DataApiHttpResponse, DataApiMethod, RedshiftHttpPort,
    RedshiftRuntime,
};
use runnel_s3_client::StaticCredentials;
use serde_json::{Value, json};

type RunResult = Result<(RunManifest, bool), RunFailure>;

// ---- the stand-in for the Data API -----------------------------------------------------------

/// What the catalog reports for a column: `information_schema.columns`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Catalog {
    data_type: String,
    length: Option<u64>,
    numeric: Option<(u64, u64)>,
}

#[derive(Clone, Default)]
struct Table {
    /// The column names, lower case, as the definition spelled them.
    columns: Vec<String>,
    /// The type of each column as the catalog reports it, in the same order.
    types: Vec<Catalog>,
    /// The comment of the table.
    comment: Option<String>,
    /// The cells of each row, as the SQL text that was sent.
    rows: Vec<Vec<String>>,
}

/// The rows of the control table. The service enforces no key on it, as it enforces none on any
/// table: two rows of one path are possible, and a reader sees all of them.
#[derive(Clone, Default)]
struct ControlRows(Vec<(String, (u64, String))>);

impl ControlRows {
    fn get(&self, path: &str) -> Option<&(u64, String)> {
        self.0
            .iter()
            .find(|(stored, _)| stored == path)
            .map(|(_, row)| row)
    }

    fn get_mut(&mut self, path: &str) -> Option<&mut (u64, String)> {
        self.0
            .iter_mut()
            .find(|(stored, _)| stored == path)
            .map(|(_, row)| row)
    }

    fn iter(&self) -> impl Iterator<Item = (&String, &(u64, String))> {
        self.0.iter().map(|(path, row)| (path, row))
    }

    fn keys(&self) -> impl Iterator<Item = &String> {
        self.0.iter().map(|(path, _)| path)
    }

    fn count(&self, path: &str) -> usize {
        self.0.iter().filter(|(stored, _)| stored == path).count()
    }

    /// A row, whatever else exists under its path.
    fn insert_row(&mut self, path: &str, generation: u64, bytes: &str) {
        self.0
            .push((path.to_owned(), (generation, bytes.to_owned())));
    }

    /// `INSERT ... WHERE NOT EXISTS (path)`, as evaluated on the rows it is given.
    fn insert_if_absent(&mut self, path: &str, bytes: &str) {
        if self.count(path) == 0 {
            self.insert_row(path, 1, bytes);
        }
    }

    fn remove(&mut self, path: &str, generation: u64) {
        self.0
            .retain(|(stored, row)| !(stored == path && row.0 == generation));
    }

    /// An `UPDATE ... WHERE path AND generation`: every row that matches moves.
    fn advance(&mut self, path: &str, expected: u64, bytes: &str) {
        for (stored, row) in &mut self.0 {
            if stored == path && row.0 == expected {
                *row = (expected + 1, bytes.to_owned());
            }
        }
    }

    fn matching(&self, path: &str, generation: u64) -> usize {
        self.0
            .iter()
            .filter(|(stored, row)| stored == path && row.0 == generation)
            .count()
    }
}

impl std::ops::Index<&String> for ControlRows {
    type Output = (u64, String);

    fn index(&self, path: &String) -> &(u64, String) {
        self.get(path).expect("a row of that path")
    }
}

#[derive(Clone, Default)]
struct Warehouse {
    control: ControlRows,
    tables: BTreeMap<String, Table>,
}

/// What the stand-in does with the next publication batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    /// Fail the batch: the service rolls everything back and says so.
    Refused,
    /// Apply the batch and lose the answer to the request that submitted it.
    AppliedAnswerLost,
    /// Accept the batch and leave it running: the first poll of it fails with a server error, and
    /// every later `DescribeStatement` says it is still running. `CancelStatement` decides it.
    Running(Cancel),
    /// Accept the batch and leave it running, and answer no `DescribeStatement` about it at all.
    Unreachable,
}

/// What `CancelStatement` does to a batch that is still running.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cancel {
    /// The batch is aborted and never applies.
    Aborts,
    /// The batch had reached its commit: it applies, and the statement is finished.
    TooLate,
}

/// What another run did to the warehouse meanwhile.
type Hook = Box<dyn FnOnce(&mut Warehouse) + Send>;

struct State {
    warehouse: Warehouse,
    /// Every statement received, in order. A batch is one entry that starts with `BATCH`, then
    /// one line per statement.
    statements: Vec<String>,
    /// The named parameters of each statement, in the same order.
    parameters: Vec<Vec<(String, String)>>,
    /// The client token of every request.
    tokens: Vec<String>,
    /// The `x-amz-target` of every request.
    actions: Vec<String>,
    fault: Fault,
    /// Runs once, against the warehouse, just before the next publication batch is applied: what
    /// another run of the same pipeline did meanwhile.
    before_publication: Option<Hook>,
    /// Another transaction that commits while the next write to the control table runs. A write
    /// that holds the table's lock is not overtaken: the other transaction waits and commits
    /// after it. A write sent on its own is overtaken after its reads and before it applies.
    concurrent: Option<Hook>,
    /// Another transaction that commits right after the next write to the control table.
    after_write: Option<Hook>,
    /// The batch that is running: its id, its statements, and what cancelling it does; `None`
    /// when the service does not answer about it.
    hung: Option<(String, Vec<String>, Option<Cancel>)>,
    /// Ids whose `DescribeStatement` already failed once, and ids that were cancelled.
    polled: BTreeSet<String>,
    cancelled: BTreeSet<String>,
    committed: BTreeSet<String>,
    failed: BTreeSet<String>,
    /// Ids of batches that failed on a guard: a division by zero.
    guard_failed: BTreeSet<String>,
    results: BTreeMap<String, Value>,
    next_id: usize,
    /// A batch of renames that holds this text fails, and the service rolls it back.
    refuse: Option<String>,
}

#[derive(Clone)]
struct Service(Arc<Mutex<State>>);

fn literals(sql: &str) -> Vec<String> {
    sql.split('\'')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

/// The last quoted name of the qualified name after `keyword`.
fn table_after(sql: &str, keyword: &str) -> String {
    let rest = &sql[sql.find(keyword).unwrap() + keyword.len()..];
    let name: Vec<&str> = rest.trim_start().splitn(7, '"').collect();
    assert_eq!(name[2], ".", "a qualified name follows {keyword}: {sql}");
    name[3].to_owned()
}

fn number_after(sql: &str, marker: &str) -> u64 {
    let rest = &sql[sql.rfind(marker).unwrap() + marker.len()..];
    rest.chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .unwrap()
}

/// `text` split at the top-level occurrences of `separator`: not inside a quoted text and not
/// inside parentheses.
fn split_top(text: &str, separator: &str) -> Vec<String> {
    let bytes = text.as_bytes();
    let (mut parts, mut start, mut depth, mut quoted, mut index) = (Vec::new(), 0, 0, false, 0);
    while index < bytes.len() {
        match bytes[index] {
            b'\'' => quoted = !quoted,
            b'(' if !quoted => depth += 1,
            b')' if !quoted => depth -= 1,
            _ if !quoted && depth == 0 && text[index..].starts_with(separator) => {
                parts.push(text[start..index].to_owned());
                index += separator.len();
                start = index;
                continue;
            }
            _ => {}
        }
        index += 1;
    }
    parts.push(text[start..].to_owned());
    parts
}

/// The rows of an `INSERT ... VALUES` statement, as their cells.
fn tuples(sql: &str) -> Vec<Vec<String>> {
    let values = &sql[sql.find(" VALUES ").unwrap() + 8..];
    split_top(values, ", ")
        .into_iter()
        .map(|tuple| {
            let inner = tuple.strip_prefix('(').unwrap().strip_suffix(')').unwrap();
            split_top(inner, ", ")
        })
        .collect()
}

/// The text a cell of SQL stands for: a quoted text, or the hexadecimal form the encoder uses for
/// a text with a backslash or a control character.
fn unquoted(cell: &str) -> String {
    if let Some(hex) = cell
        .strip_prefix("FROM_VARBYTE(FROM_HEX('")
        .and_then(|rest| rest.strip_suffix("'), 'utf8')"))
    {
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
            .collect();
        return String::from_utf8(bytes).unwrap();
    }
    cell.trim_matches('\'').replace("''", "'")
}

/// The count and the sum of the digests of the rows. `joined` is the verification that hashes the
/// payload and the raw id as one text, which an earlier version of the destination sent.
fn digest_of(table: &Table, joined: bool) -> (usize, u128) {
    let position = |name: &str| {
        table
            .columns
            .iter()
            .position(|column| column == name)
            .unwrap()
    };
    let (payload, raw_id) = (position("_runnel_record_json"), position("_runnel_raw_id"));
    let sum = table
        .rows
        .iter()
        .map(|row| {
            let hex = if joined {
                sha256_hex(format!(
                    "{}{}",
                    unquoted(&row[payload]),
                    unquoted(&row[raw_id])
                ))
            } else {
                sha256_hex(format!(
                    "{}{}",
                    sha256_hex(unquoted(&row[payload])),
                    sha256_hex(unquoted(&row[raw_id]))
                ))
            };
            u128::from(u64::from_str_radix(&hex[..8], 16).unwrap())
        })
        .sum();
    (table.rows.len(), sum)
}

fn records(rows: Vec<Vec<Value>>) -> Value {
    json!({ "Records": rows })
}

fn text(value: impl Into<String>) -> Value {
    json!({"stringValue": value.into()})
}

/// The type of a column as the catalog reports it, from the text of its definition.
fn catalog_of(definition: &str) -> Catalog {
    let kind = definition.trim().trim_end_matches(" NOT NULL");
    let inside = |kind: &str| -> Vec<u64> {
        kind[kind.find('(').unwrap() + 1..kind.rfind(')').unwrap()]
            .split(',')
            .map(|part| part.trim().parse().unwrap())
            .collect()
    };
    let plain = |data_type: &str| Catalog {
        data_type: data_type.to_owned(),
        length: None,
        numeric: None,
    };
    if kind.starts_with("VARCHAR(") {
        Catalog {
            data_type: "character varying".to_owned(),
            length: Some(inside(kind)[0]),
            numeric: None,
        }
    } else if kind.starts_with("DECIMAL(") {
        let shape = inside(kind);
        Catalog {
            data_type: "numeric".to_owned(),
            length: None,
            numeric: Some((shape[0], shape[1])),
        }
    } else {
        plain(match kind {
            "BIGINT" => "bigint",
            "DOUBLE PRECISION" => "double precision",
            "BOOLEAN" => "boolean",
            "DATE" => "date",
            "TIMESTAMP" => "timestamp without time zone",
            "TIMESTAMPTZ" => "timestamp with time zone",
            "TIME" => "time without time zone",
            other => panic!("the stand-in does not know the type {other}"),
        })
    }
}

/// The columns of a `CREATE TABLE`, with their types.
fn typed_definitions(sql: &str) -> (Vec<String>, Vec<Catalog>) {
    let open = sql.find(" (").unwrap() + 2;
    let close = sql.rfind(')').unwrap();
    split_top(&sql[open..close], ", ")
        .into_iter()
        .map(|definition| {
            let rest = definition.trim_start_matches('"');
            let (name, kind) = rest.split_once('"').unwrap();
            (name.to_owned(), catalog_of(kind))
        })
        .unzip()
}

fn new_table(sql: &str) -> Table {
    let (columns, types) = typed_definitions(sql);
    Table {
        columns,
        types,
        comment: None,
        rows: Vec::new(),
    }
}

impl Warehouse {
    /// `ALTER TABLE "schema"."table" RENAME COLUMN "from" TO "to"`.
    fn rename_column(&mut self, sql: &str) {
        let name = table_after(sql, "ALTER TABLE ");
        let (_, rest) = sql
            .split_once(" RENAME COLUMN ")
            .unwrap_or_else(|| panic!("a rename was expected: {sql}"));
        // `"from" TO "to"`, each name quoted.
        let names: Vec<&str> = rest.split('"').collect();
        let (from, to) = (names[1], names[3]);
        let table = self.tables.get_mut(&name).unwrap();
        assert!(
            !table.columns.iter().any(|column| column == to),
            "a column is never renamed onto a name the table holds: {sql}"
        );
        for column in &mut table.columns {
            if column == from {
                *column = to.to_owned();
            }
        }
    }

    /// How many rows satisfy the condition of a guard: the pointer row has this path and
    /// generation and, when the guard names one, the digest of its base64 text.
    fn count(&self, sql: &str) -> usize {
        let condition = &sql[sql.rfind("WHERE \"path\" = ").unwrap()..];
        let found = literals(condition);
        let generation = number_after(condition, "\"generation\" = ");
        self.control
            .iter()
            .filter(|(path, (stored, bytes))| {
                **path == found[0]
                    && *stored == generation
                    && found
                        .get(1)
                        .is_none_or(|hash| sha256_hex(bytes.as_bytes()) == *hash)
            })
            .count()
    }

    /// Whether the guard condition of a publication holds.
    fn holds(&self, sql: &str) -> bool {
        self.count(sql) == 1
    }

    /// The staged rows `winners_sql` selects, read from the text of the statement that holds it:
    /// for each key the row with the greatest extraction position, without that position. The
    /// positions of the key columns come with them; they are the same in the target.
    fn winners(&self, sql: &str) -> (Vec<usize>, Vec<Vec<String>>) {
        let stage = &self.tables[&table_after(sql, "AS \"runnel_stage_rank\" FROM ")];
        let after_partition = &sql[sql.find("PARTITION BY ").expect("a partition") + 13..];
        let key_at: Vec<usize> = after_partition
            .split(" ORDER BY ")
            .next()
            .unwrap()
            .split(", ")
            .map(|key| column_position(stage, key.trim_matches('"')))
            .collect();
        let after_order = &sql[sql.find(" ORDER BY \"").expect("an order") + 11..];
        let ordinal_at = column_position(stage, after_order.split('"').next().unwrap());
        assert_eq!(
            ordinal_at,
            stage.columns.len() - 1,
            "the extraction position is the last column of the staging table"
        );
        let mut best: Vec<(Vec<String>, i64, Vec<String>)> = Vec::new();
        for row in &stage.rows {
            let key: Vec<String> = key_at.iter().map(|at| row[*at].clone()).collect();
            let ordinal: i64 = row[ordinal_at].parse().expect("a position");
            match best.iter_mut().find(|(seen, _, _)| *seen == key) {
                Some(found) if found.1 < ordinal => *found = (key, ordinal, row.clone()),
                Some(_) => {}
                None => best.push((key, ordinal, row.clone())),
            }
        }
        let rows = best
            .into_iter()
            .map(|(_, _, mut row)| {
                row.truncate(ordinal_at);
                row
            })
            .collect();
        (key_at, rows)
    }

    /// `delete_window_sql`: the rows of the target whose cursor lies in `[begin, end)`.
    fn delete_window(&mut self, sql: &str) {
        let target = table_after(sql, "DELETE FROM ");
        let (head, _) = sql.split_once("\" >= CAST('").expect("a lower bound");
        let cursor = head.rsplit("WHERE \"").next().unwrap().to_owned();
        let found = literals(sql);
        let (begin, end) = (found[0].clone(), found[1].clone());
        let table = self.tables.get_mut(&target).unwrap();
        let at = column_position(table, &cursor);
        table.rows.retain(|row| match literals(&row[at]).first() {
            Some(day) => day.as_str() < begin.as_str() || day.as_str() >= end.as_str(),
            None => true,
        });
    }

    /// `delete_changed_sql`: the rows of the target whose key a winner repeats with another
    /// payload.
    fn delete_changed(&mut self, sql: &str) {
        let target = table_after(sql, "DELETE FROM ");
        let (key_at, winners) = self.winners(sql);
        let table = self.tables.get_mut(&target).unwrap();
        let payload = column_position(table, "_runnel_record_json");
        table.rows.retain(|row| {
            !winners.iter().any(|winner| {
                key_at.iter().all(|at| row[*at] == winner[*at]) && row[payload] != winner[payload]
            })
        });
    }

    /// `insert_absent_sql`: the winners whose key the target does not hold.
    fn insert_absent(&mut self, sql: &str) {
        let target = table_after(sql, "INSERT INTO ");
        let (key_at, winners) = self.winners(sql);
        let table = self.tables.get_mut(&target).unwrap();
        for winner in winners {
            let present = table
                .rows
                .iter()
                .any(|row| key_at.iter().all(|at| row[*at] == winner[*at]));
            if !present {
                table.rows.push(winner);
            }
        }
    }

    /// One statement of a transaction. `Err` is a statement that failed.
    fn transactional(&mut self, sql: &str) -> Result<(), ()> {
        assert!(
            sql != "BEGIN" && sql != "COMMIT",
            "the batch is the transaction"
        );
        let control = format!("\"{CONTROL_OBJECTS_TABLE}\"");
        if sql.starts_with("LOCK TABLE ") {
            assert!(sql.contains(&control), "only the control table is locked");
        } else if sql.starts_with("UPDATE ") {
            let found = literals(sql);
            let expected = number_after(sql, "\"generation\" = ");
            self.control.advance(&found[1], expected, &found[0]);
        } else if sql.starts_with("SELECT 1 / COUNT(*)") {
            // A division by zero when no row matches.
            if self.count(sql) == 0 {
                return Err(());
            }
        } else if sql.starts_with("INSERT INTO ") && sql.contains(&format!("{control} (\"path\"")) {
            let found = literals(sql);
            self.control.insert_if_absent(&found[0], &found[1]);
        } else if sql.starts_with("DELETE FROM ")
            && table_after(sql, "DELETE FROM ") == CONTROL_OBJECTS_TABLE
        {
            let found = literals(sql);
            self.control
                .remove(&found[0], number_after(sql, "\"generation\" = "));
        } else if sql.starts_with("DELETE FROM ") && sql.contains("\" >= CAST('") {
            // A repair window's delete: the rows whose cursor lies in `[begin, end)`.
            if self.holds(sql) {
                self.delete_window(sql);
            }
        } else if sql.starts_with("DELETE FROM ") && sql.contains(" WHERE EXISTS (SELECT 1 FROM (")
        {
            // A repair of `when_changed`: the rows a staged winner of the same key changes.
            if self.holds(sql) {
                self.delete_changed(sql);
            }
        } else if sql.starts_with("DELETE FROM ") {
            if self.holds(sql) {
                let target = table_after(sql, "DELETE FROM ");
                self.tables.get_mut(&target).unwrap().rows.clear();
            }
        } else if sql.starts_with("INSERT INTO ")
            && sql.contains(") AS runnel_winner WHERE NOT EXISTS (")
        {
            // A repair of `skip_existing` or `when_changed`: the winners whose key is absent.
            if self.holds(sql) {
                self.insert_absent(sql);
            }
        } else if sql.starts_with("INSERT INTO ") {
            if self.holds(sql) {
                let target = table_after(sql, "INSERT INTO ");
                let stage = self.tables[&table_after(sql, " FROM ")].rows.clone();
                let table = self.tables.get_mut(&target).unwrap();
                // A repair's staging table has the extraction position after the columns of the
                // target, which the move does not select.
                let width = table.columns.len();
                table.rows.extend(stage.into_iter().map(|mut row| {
                    row.truncate(width);
                    row
                }));
            }
        } else {
            panic!("unexpected statement in a transaction: {sql}");
        }
        Ok(())
    }

    /// One statement sent on its own, with its named parameters. The answer is its result set.
    fn single(&mut self, sql: &str, parameters: &BTreeMap<String, String>) -> Value {
        let control = format!("\"{CONTROL_OBJECTS_TABLE}\"");
        let parameter = |name: &str| parameters[name].clone();
        if sql.starts_with("SELECT column_name FROM information_schema.columns") {
            // The names alone: what an earlier version of the destination asked for.
            let table = parameter("table_name");
            let found = if table == CONTROL_OBJECTS_TABLE {
                self.tables.get("(control)")
            } else {
                self.tables.get(&table)
            };
            records(
                found
                    .into_iter()
                    .flat_map(|table| table.columns.clone())
                    .map(|name| vec![text(name)])
                    .collect(),
            )
        } else if sql.starts_with("SELECT column_name, data_type, character_maximum_length") {
            let table = parameter("table_name");
            let found = if table == CONTROL_OBJECTS_TABLE {
                self.tables.get("(control)")
            } else {
                self.tables.get(&table)
            };
            let number = |value: Option<u64>| match value {
                Some(value) => json!({"longValue": value}),
                None => json!({"isNull": true}),
            };
            records(
                found
                    .into_iter()
                    .flat_map(|table| table.columns.iter().zip(&table.types))
                    .map(|(name, catalog)| {
                        vec![
                            text(name.clone()),
                            text(catalog.data_type.clone()),
                            number(catalog.length),
                            number(catalog.numeric.map(|(precision, _)| precision)),
                            number(catalog.numeric.map(|(_, scale)| scale)),
                        ]
                    })
                    .collect(),
            )
        } else if sql.starts_with("SELECT d.description FROM pg_class c") {
            let table = parameter("table_name");
            let found = if table == CONTROL_OBJECTS_TABLE {
                self.tables.get("(control)")
            } else {
                self.tables.get(&table)
            };
            records(
                found
                    .map(|table| {
                        vec![match &table.comment {
                            Some(comment) => text(comment.clone()),
                            None => json!({"isNull": true}),
                        }]
                    })
                    .into_iter()
                    .collect(),
            )
        } else if sql.starts_with("CREATE SCHEMA IF NOT EXISTS ") {
            Value::Null
        } else if sql.starts_with("CREATE TABLE IF NOT EXISTS ") || sql.starts_with("CREATE TABLE ")
        {
            let if_absent = sql.starts_with("CREATE TABLE IF NOT EXISTS ");
            let name = table_after(
                sql,
                if if_absent {
                    "CREATE TABLE IF NOT EXISTS "
                } else {
                    "CREATE TABLE "
                },
            );
            if name == CONTROL_OBJECTS_TABLE {
                self.tables.insert("(control)".into(), new_table(sql));
            } else if !(if_absent && self.tables.contains_key(&name)) {
                self.tables.insert(name, new_table(sql));
            }
            Value::Null
        } else if sql.starts_with("DROP TABLE IF EXISTS ") {
            self.tables
                .remove(&table_after(sql, "DROP TABLE IF EXISTS "));
            Value::Null
        } else if sql.starts_with("SELECT COUNT(*), COALESCE(SUM(STRTOL(") {
            let joined = sql.contains("\"_runnel_record_json\" || \"_runnel_raw_id\"");
            let (rows, sum) = digest_of(&self.tables[&table_after(sql, " FROM ")], joined);
            records(vec![vec![
                json!({"longValue": rows}),
                json!({"longValue": sum as u64}),
            ]])
        } else if sql.starts_with("SELECT \"generation\", \"bytes\" FROM ") {
            records(
                self.control
                    .iter()
                    .filter(|(path, _)| **path == parameter("path"))
                    .map(|(_, (generation, bytes))| {
                        vec![json!({"longValue": generation}), text(bytes.clone())]
                    })
                    .collect(),
            )
        } else if sql.starts_with("INSERT INTO ") && sql.contains("(\"path\", \"generation\"") {
            self.control
                .insert_if_absent(&parameter("path"), &parameter("bytes"));
            Value::Null
        } else if sql.starts_with("UPDATE ") && sql.contains(&control) {
            let expected: u64 = parameter("generation").parse().unwrap();
            self.control
                .advance(&parameter("path"), expected, &parameter("bytes"));
            Value::Null
        } else if sql.starts_with("SELECT COUNT(*) FROM ") && sql.contains(&control) {
            let generation: u64 = parameter("generation").parse().unwrap();
            let present = self.control.matching(&parameter("path"), generation);
            records(vec![vec![json!({"longValue": present as u64})]])
        } else if sql.starts_with("DELETE FROM ") && sql.contains(&control) {
            let generation: u64 = parameter("generation").parse().unwrap();
            self.control.remove(&parameter("path"), generation);
            Value::Null
        } else if sql.starts_with("SELECT \"path\", \"generation\", DATEDIFF") {
            records(
                self.control
                    .iter()
                    .filter(|(path, _)| path.starts_with(&parameter("prefix")))
                    .map(|(path, (generation, bytes))| {
                        vec![
                            text(path.clone()),
                            json!({"longValue": generation}),
                            json!({"longValue": 0}),
                            json!({"longValue": bytes.len() / 4 * 3}),
                        ]
                    })
                    .collect(),
            )
        } else if sql.starts_with("SELECT COUNT(*) FROM (SELECT ")
            && sql.contains(") AS runnel_winner WHERE NOT EXISTS (")
        {
            // `count_inserted_sql`: the winners of the staged window that the table lacks, by key
            // and, for `when_changed`, by key and payload.
            let (key_at, winners) = self.winners(sql);
            let table = &self.tables[&table_after(sql, "SELECT 1 FROM ")];
            let payload = column_position(table, "_runnel_record_json");
            let same_payload = sql.contains(
                "runnel_existing.\"_runnel_record_json\" IS NOT DISTINCT FROM runnel_winner.",
            );
            let inserted = winners
                .iter()
                .filter(|winner| {
                    !table.rows.iter().any(|row| {
                        key_at.iter().all(|at| row[*at] == winner[*at])
                            && (!same_payload || row[payload] == winner[payload])
                    })
                })
                .count();
            records(vec![vec![json!({"longValue": inserted as u64})]])
        } else if sql.starts_with("SELECT COUNT(*) FROM ") && !sql.contains(" WHERE ") {
            // `repair_table_counts`: the rows of a table.
            let rows = self.tables[&table_after(sql, "SELECT COUNT(*) FROM ")]
                .rows
                .len();
            records(vec![vec![json!({"longValue": rows as u64})]])
        } else if sql.starts_with("SELECT TO_CHAR(\"") {
            // `count_by_day_sql` of a DATE cursor: the rows of `[begin, end)` by day.
            assert!(
                sql.contains("AS DATE)"),
                "the stand-in groups a DATE cursor only: {sql}"
            );
            let found = literals(sql);
            let (begin, end) = (found[1].clone(), found[2].clone());
            let cursor = sql["SELECT TO_CHAR(\"".len()..]
                .split('"')
                .next()
                .unwrap()
                .to_owned();
            let table = &self.tables[&table_after(sql, " FROM ")];
            let at = column_position(table, &cursor);
            let mut days: BTreeMap<String, u64> = BTreeMap::new();
            for row in &table.rows {
                if let Some(day) = literals(&row[at]).first()
                    && day.as_str() >= begin.as_str()
                    && day.as_str() < end.as_str()
                {
                    *days.entry(day.clone()).or_default() += 1;
                }
            }
            records(
                days.into_iter()
                    .map(|(day, count)| vec![text(day), json!({"longValue": count})])
                    .collect(),
            )
        } else {
            panic!("unexpected statement: {sql}");
        }
    }
}

/// The position of a column of a table, by name.
fn column_position(table: &Table, name: &str) -> usize {
    table
        .columns
        .iter()
        .position(|column| column == name)
        .unwrap_or_else(|| panic!("no column {name} in {:?}", table.columns))
}

impl RedshiftHttpPort for Service {
    fn send(
        &mut self,
        method: DataApiMethod,
        url: &str,
        headers: &BTreeMap<String, String>,
        body: &str,
    ) -> Result<DataApiHttpResponse, String> {
        assert_eq!(method, DataApiMethod::Post);
        assert!(url.starts_with("https://redshift-data.us-east-1.amazonaws.com"));
        assert!(headers["authorization"].starts_with("AWS4-HMAC-SHA256 Credential=AKIATEST/"));
        let mut state = self.0.lock().unwrap();
        let action = headers["x-amz-target"].clone();
        state.actions.push(action.clone());
        let body: Value = serde_json::from_str(body).unwrap();
        let ok = |value: Value| {
            Ok(DataApiHttpResponse {
                status: 200,
                body: value.to_string(),
            })
        };
        match action.as_str() {
            "RedshiftData.DescribeStatement" => {
                let id = body["Id"].as_str().unwrap().to_owned();
                let unavailable = || {
                    Ok(DataApiHttpResponse {
                        status: 500,
                        body: "unavailable".to_owned(),
                    })
                };
                if state.guard_failed.contains(&id) {
                    ok(json!({"Status": "FAILED", "Error": "ERROR: division by zero"}))
                } else if state.failed.contains(&id) {
                    ok(json!({"Status": "FAILED", "Error": "refused by the stand-in"}))
                } else if state.cancelled.contains(&id) {
                    ok(json!({"Status": "ABORTED"}))
                } else if state.committed.contains(&id) {
                    ok(json!({"Status": "FINISHED"}))
                } else if let Some((hung, _, cancel)) = state.hung.clone()
                    && hung == id
                {
                    // The first poll of a running batch fails; the later ones find it running.
                    if cancel.is_none() || state.polled.insert(id) {
                        unavailable()
                    } else {
                        ok(json!({"Status": "STARTED"}))
                    }
                } else {
                    ok(json!({"Status": "FINISHED"}))
                }
            }
            "RedshiftData.CancelStatement" => {
                let id = body["Id"].as_str().unwrap().to_owned();
                match state.hung.clone() {
                    Some((hung, sqls, Some(cancel))) if hung == id => {
                        state.hung = None;
                        match cancel {
                            Cancel::Aborts => {
                                state.cancelled.insert(id);
                            }
                            Cancel::TooLate => {
                                let mut next = state.warehouse.clone();
                                if sqls
                                    .iter()
                                    .try_for_each(|sql| next.transactional(sql))
                                    .is_ok()
                                {
                                    state.warehouse = next;
                                }
                                state.committed.insert(id);
                            }
                        }
                        ok(json!({}))
                    }
                    _ => Ok(DataApiHttpResponse {
                        status: 500,
                        body: "unavailable".to_owned(),
                    }),
                }
            }
            "RedshiftData.GetStatementResult" => {
                ok(state.results[body["Id"].as_str().unwrap()].clone())
            }
            "RedshiftData.ExecuteStatement" => {
                assert_eq!(body["Database"], "dev");
                assert_eq!(body["WorkgroupName"], "workgroup");
                let sql = body["Sql"].as_str().unwrap().to_owned();
                let parameters: Vec<(String, String)> = body["Parameters"]
                    .as_array()
                    .map(|list| {
                        list.iter()
                            .map(|p| {
                                (
                                    p["name"].as_str().unwrap().to_owned(),
                                    p["value"].as_str().unwrap().to_owned(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                state
                    .tokens
                    .push(body["ClientToken"].as_str().unwrap().to_owned());
                state.statements.push(sql.clone());
                state.parameters.push(parameters.clone());
                let by_name: BTreeMap<String, String> = parameters.into_iter().collect();
                // The service holds a `VARCHAR` to 65535 bytes. A verification that concatenates
                // the payload and the raw id before it hashes them builds a longer text, and
                // fails.
                let overflows = sql.starts_with("SELECT COUNT(*), COALESCE(SUM(STRTOL(")
                    && sql.contains("\"_runnel_record_json\" || \"_runnel_raw_id\"")
                    && {
                        let table = &state.warehouse.tables[&table_after(&sql, " FROM ")];
                        let payload = table
                            .columns
                            .iter()
                            .position(|c| c == "_runnel_record_json")
                            .unwrap();
                        let raw_id = table
                            .columns
                            .iter()
                            .position(|c| c == "_runnel_raw_id")
                            .unwrap();
                        table.rows.iter().any(|row| {
                            unquoted(&row[payload]).len() + unquoted(&row[raw_id]).len() > 65_535
                        })
                    };
                let control_write = sql.contains(CONTROL_OBJECTS_TABLE)
                    && (sql.starts_with("INSERT ")
                        || sql.starts_with("UPDATE ")
                        || sql.starts_with("DELETE "));
                // A write sent on its own holds no lock. What it decided on its reads can be
                // overtaken: an `INSERT ... WHERE NOT EXISTS` found the path absent on its
                // snapshot, and writes its row even when another transaction made the path exist
                // meanwhile. Other writes simply apply to what is there.
                let absent_on_snapshot = by_name
                    .get("path")
                    .is_some_and(|path| state.warehouse.control.count(path) == 0);
                if control_write && let Some(hook) = state.concurrent.take() {
                    hook(&mut state.warehouse);
                }
                let result = if control_write && sql.starts_with("INSERT ") && absent_on_snapshot {
                    state
                        .warehouse
                        .control
                        .insert_row(&by_name["path"], 1, &by_name["bytes"]);
                    Value::Null
                } else if control_write && sql.starts_with("INSERT ") {
                    Value::Null
                } else {
                    state.warehouse.single(&sql, &by_name)
                };
                if control_write && let Some(hook) = state.after_write.take() {
                    hook(&mut state.warehouse);
                }
                let id = format!("statement-{}", state.next_id);
                state.next_id += 1;
                state.results.insert(id.clone(), result);
                if overflows {
                    state.failed.insert(id.clone());
                }
                ok(json!({"Id": id}))
            }
            "RedshiftData.BatchExecuteStatement" => {
                assert!(body.get("Parameters").is_none(), "a batch binds nothing");
                let sqls: Vec<String> = body["Sqls"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|sql| sql.as_str().unwrap().to_owned())
                    .collect();
                assert!(sqls.len() <= 40, "a batch holds at most 40 statements");
                assert!(sqls.iter().all(|sql| sql.len() <= 100_000));
                state
                    .tokens
                    .push(body["ClientToken"].as_str().unwrap().to_owned());
                state.statements.push(format!("BATCH\n{}", sqls.join("\n")));
                state.parameters.push(Vec::new());
                let id = format!("statement-{}", state.next_id);
                state.next_id += 1;
                if sqls[0].starts_with("ALTER TABLE ") {
                    // The renames of a migration: one transaction, which fails as a whole.
                    if let Some(text) = &state.refuse
                        && sqls.iter().any(|sql| sql.contains(text.as_str()))
                    {
                        state.failed.insert(id.clone());
                        return ok(json!({"Id": id}));
                    }
                    let mut next = state.warehouse.clone();
                    for sql in &sqls {
                        next.rename_column(sql);
                    }
                    state.warehouse = next;
                    return ok(json!({"Id": id}));
                }
                if sqls[0].starts_with("CREATE TABLE ") {
                    // The definition of a stream table and its comment: one transaction.
                    let mut next = state.warehouse.clone();
                    let name = table_after(&sqls[0], "CREATE TABLE ");
                    if next.tables.contains_key(&name) {
                        state.failed.insert(id.clone());
                        return ok(json!({"Id": id}));
                    }
                    next.tables.insert(name.clone(), new_table(&sqls[0]));
                    let comment = literals(&sqls[1]).remove(0);
                    assert!(sqls[1].starts_with("COMMENT ON TABLE "));
                    next.tables.get_mut(&name).unwrap().comment = Some(comment);
                    state.warehouse = next;
                    return ok(json!({"Id": id}));
                }
                // A batch that starts with the pointer's `UPDATE` is a publication that takes no
                // lock, as an earlier version of the destination sent it.
                if !sqls[0].starts_with("LOCK TABLE ") && !sqls[0].starts_with("UPDATE ") {
                    // Staging: plain inserts.
                    for sql in &sqls {
                        assert!(sql.starts_with("INSERT INTO ") && sql.contains(" VALUES "));
                        let stage = table_after(sql, "INSERT INTO ");
                        let rows = tuples(sql);
                        state
                            .warehouse
                            .tables
                            .get_mut(&stage)
                            .unwrap()
                            .rows
                            .extend(rows);
                    }
                    return ok(json!({"Id": id}));
                }
                // A transaction that takes the control table's lock first. The publication is
                // the one with a statement per stream; the others are writes of one record.
                let publication = sqls.len() >= 5;
                let mut fault = Fault::None;
                if publication {
                    if let Some(hook) = state.before_publication.take() {
                        hook(&mut state.warehouse);
                    }
                    fault = std::mem::replace(&mut state.fault, Fault::None);
                    if fault == Fault::Refused {
                        state.failed.insert(id.clone());
                        return ok(json!({"Id": id}));
                    }
                    if let Fault::Running(cancel) = fault {
                        state.hung = Some((id.clone(), sqls, Some(cancel)));
                        return ok(json!({"Id": id}));
                    }
                    if fault == Fault::Unreachable {
                        state.hung = Some((id.clone(), sqls, None));
                        return ok(json!({"Id": id}));
                    }
                }
                // The statements apply to a copy, which replaces the warehouse only when none
                // failed: the batch is one transaction.
                let mut next = state.warehouse.clone();
                let applied = sqls
                    .iter()
                    .try_for_each(|sql| next.transactional(sql))
                    .is_ok();
                if applied {
                    state.warehouse = next;
                } else {
                    state.guard_failed.insert(id.clone());
                }
                if !publication {
                    // The lock kept the other transactions waiting: they commit now.
                    if let Some(hook) = state.concurrent.take() {
                        hook(&mut state.warehouse);
                    }
                    if applied && let Some(hook) = state.after_write.take() {
                        hook(&mut state.warehouse);
                    }
                }
                if applied && fault == Fault::AppliedAnswerLost {
                    return Err("connection reset".into());
                }
                ok(json!({"Id": id}))
            }
            other => panic!("unexpected action {other}"),
        }
    }
}

// ---- the source side -------------------------------------------------------------------------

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

/// A source that keeps a list of records for each day: a request answers with the list of the day
/// its `start` names (its first ten characters), and with none for a day it has no list for.
struct DaysHttp {
    days: Days,
    urls: Arc<Mutex<Vec<String>>>,
}

type Days = Arc<Mutex<BTreeMap<String, Vec<Value>>>>;

impl HttpPort for DaysHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.urls.lock().unwrap().push(request.url.clone());
        let day: String = request
            .url
            .split("start=")
            .nth(1)
            .expect("the request names a start")
            .chars()
            .take(10)
            .collect();
        let found = self
            .days
            .lock()
            .unwrap()
            .get(&day)
            .cloned()
            .unwrap_or_default();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({ "results": found })).unwrap(),
        })
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("the Redshift destination resolves no secret ({resource})");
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

fn properties() -> Value {
    json!({
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "updated_at": {"type": "string", "format": "date"}
    })
}

fn source_yaml(incremental: bool, fields: &Value) -> String {
    source_yaml_requiring(incremental, fields, &[])
}

/// As [`source_yaml`], with the schema naming `required` fields.
fn source_yaml_requiring(incremental: bool, fields: &Value, required: &[&str]) -> String {
    let required = if required.is_empty() {
        String::new()
    } else {
        format!("      required: {}\n", json!(required))
    };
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
{required}"#,
        properties = fields,
    )
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// One stand-in service and one directory of documents.
struct World {
    dir: PathBuf,
    state: Arc<Mutex<State>>,
    urls: Arc<Mutex<Vec<String>>>,
    /// Further lines of the pipeline document before its streams, each ending in a newline.
    pipeline_extra: String,
    /// Rewrites the source document before it is written: a cursor of another shape.
    source_edit: Option<fn(String) -> String>,
}

impl World {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-redshift-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let _ = runnel_redshift::register();
        Self {
            dir,
            state: Arc::new(Mutex::new(State {
                warehouse: Warehouse::default(),
                statements: Vec::new(),
                parameters: Vec::new(),
                tokens: Vec::new(),
                actions: Vec::new(),
                fault: Fault::None,
                before_publication: None,
                concurrent: None,
                after_write: None,
                hung: None,
                polled: BTreeSet::new(),
                cancelled: BTreeSet::new(),
                committed: BTreeSet::new(),
                failed: BTreeSet::new(),
                guard_failed: BTreeSet::new(),
                results: BTreeMap::new(),
                next_id: 0,
                refuse: None,
            })),
            urls: Arc::new(Mutex::new(Vec::new())),
            pipeline_extra: String::new(),
            source_edit: None,
        }
    }

    fn load(&self, incremental: bool) -> runnel_core::ValidatedConfiguration {
        self.load_with(incremental, properties())
    }

    fn load_with(
        &self,
        incremental: bool,
        properties: Value,
    ) -> runnel_core::ValidatedConfiguration {
        self.try_load_with(incremental, properties, &[], "")
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
    }

    /// As [`World::load_with`], with `extra` (whole YAML lines) added to the destination document
    /// and the failure of validation returned instead of raised.
    fn try_load_with(
        &self,
        incremental: bool,
        properties: Value,
        required: &[&str],
        extra: &str,
    ) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
        let source = self.dir.join("source.yaml");
        let pipeline = self.dir.join("pipeline.yaml");
        let destination = self.dir.join("destination.yaml");
        let mut source_text = source_yaml_requiring(incremental, &properties, required);
        if let Some(edit) = self.source_edit {
            source_text = edit(source_text);
        }
        std::fs::write(&source, source_text).unwrap();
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
        let mut schema = json!({"type": "object", "properties": properties});
        if !required.is_empty() {
            schema["required"] = json!(required);
        }
        let write_mode = if incremental { "append" } else { "overwrite" };
        std::fs::write(
            &destination,
            format!(
                "type: redshift\nregion: us-east-1\ndatabase: dev\ntarget_schema: analytics\nworkgroup_name: workgroup\ns3_bucket: bucket\niam_role_arn: arn:aws:iam::123456789012:role/Read\nwrite_mode: {write_mode}\n{extra}schema: {schema}\n"
            ),
        )
        .unwrap();
        fixture_pipeline::load(&source, &pipeline, &destination)
    }

    fn runtime(&self) -> RedshiftRuntime {
        let service = Service(self.state.clone());
        RedshiftRuntime::with_connector(Arc::new(move || {
            Ok(Connector {
                http: Box::new(service.clone()),
                credentials: Arc::new(StaticCredentials::new("AKIATEST", "SECRETTEST", None)),
            })
        }))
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
        self.runtime().run(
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
                secrets: &mut NoSecrets,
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
        self.runtime().run(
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
                secrets: &mut NoSecrets,
                clock: &mut SystemClock::default(),
                cancellation: &NotCancelled,
            },
            None,
        )
    }

    /// A run against a source that answers each window with the records `days` holds for the day
    /// the window starts on.
    fn run_days(
        &self,
        loaded: &runnel_core::ValidatedConfiguration,
        run_id: &str,
        days: &Days,
    ) -> RunResult {
        self.urls.lock().unwrap().clear();
        let mut http = DaysHttp {
            days: days.clone(),
            urls: self.urls.clone(),
        };
        self.runtime().run(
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
                secrets: &mut NoSecrets,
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

    /// The control store of the destination, as a tool opens it: its own session.
    fn store(&self) -> runnel_core::destinations::DestinationStore {
        let destination = std::fs::read(self.dir.join("destination.yaml")).unwrap();
        let secrets = || Err("the Redshift destination resolves no secret");
        self.runtime()
            .open_store(runnel_core::destinations::StoreRequest {
                destination_bytes: &destination,
                bucket: "",
                prefix: "",
                access: runnel_core::destinations::StoreAccess::Create,
                secrets: &secrets,
            })
            .unwrap_or_else(|_| panic!("the store opens"))
            .expect("the store exists")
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
            .map(|row| (row[0].clone(), unquoted(&row[1])))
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

    /// The publication batch among `statements`, as its statements.
    fn publications(statements: &[String]) -> Vec<Vec<String>> {
        statements
            .iter()
            .filter(|statement| is_publication(statement))
            .map(|batch| batch.lines().skip(1).map(str::to_owned).collect())
            .collect()
    }
}

/// Whether a recorded statement is a publication batch: the one that locks the control table and
/// then holds a statement per stream, unlike the writes of one control record.
fn is_publication(statement: &str) -> bool {
    statement.starts_with("BATCH\nLOCK TABLE ") && statement.lines().count() > 5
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
            assert_eq!(manifest.status, TerminalStatus::Succeeded);
            manifest
        }
        Err(failure) => panic!("the run failed: {failure:?}"),
    }
}

/// The first words of each statement, which is enough to read the order of a run.
fn shape(statements: &[String]) -> Vec<String> {
    statements
        .iter()
        .map(|statement| {
            let first = statement.lines().next().unwrap();
            if first == "BATCH" {
                let words: Vec<&str> = statement
                    .lines()
                    .skip(1)
                    .map(|sql| sql.split(' ').next().unwrap())
                    .collect();
                format!("BATCH {}", words.join(" "))
            } else {
                first.chars().take(44).collect()
            }
        })
        .collect()
}

// ---- the proofs ------------------------------------------------------------------------------

/// A first run: the control table is made, the rows are staged and read back, and one batch moves
/// the pointer, the receipt and the rows, with no `BEGIN`, no `COMMIT` and no `TRUNCATE`.
#[test]
fn a_first_run_stages_reads_back_and_publishes_in_one_batch() {
    let world = World::new("first");
    let loaded = world.load(false);
    let manifest = succeeded(world.run(
        &loaded,
        "run-1",
        vec![
            record(1, "one", "2024-01-01"),
            record(2, "two", "2024-01-02"),
        ],
    ));
    assert_eq!(manifest.counts.records, 2);
    assert_eq!(
        world.items(),
        vec![
            ("1".to_owned(), "one".to_owned()),
            ("2".to_owned(), "two".to_owned())
        ]
    );

    let statements = world.statements_from(0);
    let shapes = shape(&statements);
    let control = format!("\"analytics\".\"{CONTROL_OBJECTS_TABLE}\"");
    // The control table is made first, with the four columns of the store.
    assert_eq!(shapes[0], "CREATE SCHEMA IF NOT EXISTS \"analytics\"");
    assert_eq!(shapes[1], "SELECT column_name, data_type, character_max");
    assert_eq!(shapes[2], "CREATE TABLE IF NOT EXISTS \"analytics\".\"_run");
    assert!(statements[2].starts_with(&format!("CREATE TABLE IF NOT EXISTS {control} (\"path\" VARCHAR(1024) NOT NULL, \"generation\" BIGINT NOT NULL, \"bytes\" VARCHAR(65535) NOT NULL, \"updated_at\" TIMESTAMP NOT NULL)")));
    // The order of what follows: the layout of the stream table, the staging table, the staged
    // rows, the read-back, and the publication last, then the staging table is dropped.
    let position = |needle: &str| {
        statements
            .iter()
            .position(|statement| statement.starts_with(needle))
            .unwrap_or_else(|| panic!("no statement starts with {needle}: {shapes:#?}"))
    };
    let stage = position("CREATE TABLE \"analytics\".\"_runnel_stage_");
    let drop_before = position("DROP TABLE IF EXISTS \"analytics\".\"_runnel_stage_");
    assert!(
        drop_before < stage,
        "a leftover of this attempt is removed first"
    );
    let staged = position("BATCH\nINSERT INTO \"analytics\".\"_runnel_stage_");
    let read_back = position("SELECT COUNT(*), COALESCE(SUM(STRTOL(");
    let publication = statements
        .iter()
        .position(|statement| is_publication(statement))
        .unwrap();
    let last_drop = statements
        .iter()
        .rposition(|statement| statement.starts_with("DROP TABLE IF EXISTS"))
        .unwrap();
    assert!(stage < staged && staged < read_back && read_back < publication);
    assert!(publication < last_drop);
    // The publication is exactly this shape, and it is the only statement that touches the stream
    // table.
    let batches = World::publications(&statements);
    assert_eq!(batches.len(), 1);
    let parts = &batches[0];
    let words: Vec<&str> = parts
        .iter()
        .map(|part| part.split(' ').next().unwrap())
        .collect();
    assert_eq!(
        words,
        [
            "LOCK", "UPDATE", "SELECT", "INSERT", "SELECT", "DELETE", "INSERT"
        ],
        "lock, pointer, guard, receipt, guard, old rows out, staged rows in: {parts:#?}"
    );
    assert_eq!(parts[0], format!("LOCK TABLE {control}"));
    assert!(parts[1].starts_with(&format!("UPDATE {control} SET \"bytes\" = '")));
    assert!(parts[1].contains("\"generation\" = \"generation\" + 1, \"updated_at\" = SYSDATE"));
    assert!(parts[2].starts_with(&format!("SELECT 1 / COUNT(*) FROM {control} WHERE")));
    assert!(
        parts[5].starts_with("DELETE FROM \"analytics\".\"items\" WHERE (SELECT COUNT(*) FROM ")
    );
    assert!(parts[6].starts_with("INSERT INTO \"analytics\".\"items\" (\"id\", \"name\", "));
    assert!(parts[6].contains(" FROM \"analytics\".\"_runnel_stage_"));
    for statement in &statements {
        for line in statement.lines() {
            assert!(
                !line.to_ascii_uppercase().contains("TRUNCATE")
                    && line != "BEGIN"
                    && line != "COMMIT",
                "{line}"
            );
        }
    }
    // The staging table is gone, and every client token is its own.
    let state = world.state.lock().unwrap();
    assert!(
        state
            .warehouse
            .tables
            .keys()
            .all(|name| !name.starts_with("_runnel_stage_"))
    );
    let distinct: BTreeSet<&String> = state.tokens.iter().collect();
    assert_eq!(distinct.len(), state.tokens.len(), "a client token repeats");
    // The control table holds the pointer and the receipt.
    assert!(
        state
            .warehouse
            .control
            .keys()
            .any(|path| path.starts_with("redshift-commits/"))
    );
}

/// A second run, resumed from what the first committed: the control table is not made again, the
/// source asks from the committed cursor, the rows are appended and the pointer moves one
/// generation.
#[test]
fn a_resumed_incremental_run_continues_from_the_committed_cursor() {
    let world = World::new("resumed");
    let loaded = world.load(true);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));
    assert_eq!(world.first_start(), "2024-01-01");
    let generation_after_first: u64 = world
        .state
        .lock()
        .unwrap()
        .warehouse
        .control
        .iter()
        .find(|(path, _)| path.contains("/pointer") || !path.starts_with("redshift-commits/"))
        .map(|(_, row)| row.0)
        .unwrap();

    let before = world.sent();
    succeeded(world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]));
    assert_ne!(
        world.first_start(),
        "2024-01-01",
        "the committed cursor is read back"
    );
    assert_eq!(world.items().len(), 2, "an incremental run appends");
    let statements = world.statements_from(before);
    assert!(
        statements.iter().all(|statement| !statement
            .starts_with("CREATE TABLE IF NOT EXISTS \"analytics\".\"_runnel_control")),
        "the control table exists"
    );
    let batches = World::publications(&statements);
    assert_eq!(batches.len(), 1);
    let words: Vec<&str> = batches[0]
        .iter()
        .map(|part| part.split(' ').next().unwrap())
        .collect();
    assert_eq!(
        words,
        ["LOCK", "UPDATE", "SELECT", "INSERT", "SELECT", "INSERT"],
        "an append deletes nothing: {:#?}",
        batches[0]
    );
    assert!(
        batches[0]
            .iter()
            .all(|part| !part.starts_with("DELETE FROM \"analytics\".\"items\""))
    );
    let generation_after_second: u64 = world
        .state
        .lock()
        .unwrap()
        .warehouse
        .control
        .iter()
        .find(|(_, row)| row.0 > generation_after_first)
        .map(|(_, row)| row.0)
        .expect("the pointer moved");
    assert!(generation_after_second > generation_after_first);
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
    let ids: BTreeSet<String> = world.items().into_iter().map(|(id, _)| id).collect();
    assert_eq!(
        ids,
        ["1", "2", "3", "4"]
            .map(str::to_owned)
            .into_iter()
            .collect(),
        "every day is read"
    );
}

/// A publication the service refuses commits nothing: no row, and no cursor. The next run asks
/// for the same range again.
#[test]
fn a_refused_publication_leaves_the_rows_and_the_cursor_where_they_were() {
    let world = World::new("refused");
    let loaded = world.load(true);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));
    succeeded(world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]));
    let continued = world.first_start();
    assert_eq!(world.items().len(), 2);

    world.state.lock().unwrap().fault = Fault::Refused;
    let result = world.run(&loaded, "run-3", vec![record(3, "three", "2024-01-04")]);
    assert_eq!(failure_code(&result), "storage_failed");
    assert_eq!(world.items().len(), 2);
    let refused_from = world.first_start();
    assert_ne!(
        refused_from, continued,
        "the second run advanced the cursor"
    );

    // The next run starts where the last committed run stopped: the same range again.
    succeeded(world.run(&loaded, "run-4", vec![record(3, "three", "2024-01-04")]));
    assert_eq!(world.first_start(), refused_from);
    assert_eq!(world.items().len(), 3);
}

/// The answer to the publication batch is lost after the service applied it: the receipt settles
/// the run as committed, the staging table is dropped, and the retry of the same run sends no
/// second publication and appends nothing again.
#[test]
fn a_lost_acknowledgement_is_settled_by_the_receipt_and_the_retry_publishes_nothing() {
    let world = World::new("lost");
    let loaded = world.load(true);
    world.state.lock().unwrap().fault = Fault::AppliedAnswerLost;
    let manifest = succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(world.items(), vec![("1".to_owned(), "one".to_owned())]);
    let statements = world.statements_from(0);
    let publication = statements
        .iter()
        .position(|statement| is_publication(statement))
        .unwrap();
    // After the lost answer the run looks at the control table again, on a new session, and
    // drops its staging table only once the receipt proved the batch committed.
    let after = shape(&statements[publication + 1..]);
    assert_eq!(
        after
            .iter()
            .filter(|line| line.starts_with("DROP TABLE IF EXISTS"))
            .count(),
        1,
        "{after:#?}"
    );
    assert!(
        after
            .iter()
            .any(|line| line.starts_with("SELECT \"generation\", \"bytes\" FROM"))
    );

    // The retry of the same run finds its receipt and replays the manifest.
    let before = world.sent();
    let (retried, replayed) = world
        .run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")])
        .unwrap();
    assert!(replayed, "the run was already committed");
    assert_eq!(retried.counts.records, 1);
    assert_eq!(world.items().len(), 1, "nothing was appended again");
    assert!(World::publications(&world.statements_from(before)).is_empty());
}

/// Two runs of one pipeline that both leased the pointer at one generation: the one that
/// publishes second finds the pointer moved, its guard fails, the service rolls the batch back,
/// and it changes neither the rows nor the pointer of the one that won.
#[test]
fn two_competing_runs_cannot_both_commit() {
    let world = World::new("competing");
    let loaded = world.load(false);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-01")]));
    let pointer = runnel_core::commit::pointer_path("items-pipeline");
    assert!(
        world
            .state
            .lock()
            .unwrap()
            .warehouse
            .control
            .get(&pointer)
            .is_some()
    );

    // Just before the second run's batch is applied, another run commits: it moves the pointer a
    // generation and replaces the rows with its own.
    let winner = pointer.clone();
    world.state.lock().unwrap().before_publication = Some(Box::new(move |warehouse| {
        let row = warehouse.control.get_mut(&winner).unwrap();
        *row = (row.0 + 1, "other-run-bytes".to_owned());
        let items = warehouse.tables.get_mut("items").unwrap();
        items.rows = vec![vec!["9".into(), "'winner'".into()]];
    }));
    let before = world.sent();
    let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-02")]);
    assert_eq!(failure_code(&result), "storage_failed");
    // The winner's rows and pointer stand: the loser's batch changed nothing.
    assert_eq!(world.items(), vec![("9".to_owned(), "winner".to_owned())]);
    assert_eq!(
        world.state.lock().unwrap().warehouse.control[&pointer].1,
        "other-run-bytes"
    );
    // The loser's batch was sent once, was refused as a whole, and was not retried.
    assert_eq!(World::publications(&world.statements_from(before)).len(), 1);
    assert!(
        world
            .state
            .lock()
            .unwrap()
            .warehouse
            .tables
            .keys()
            .all(|name| !name.starts_with("_runnel_stage_")),
        "a batch the service refused leaves no staging table"
    );
}

/// What a row of the stream table holds in its control columns: the text of each cell.
fn control_cells(world: &World) -> Vec<BTreeMap<String, String>> {
    let table = world.table("items");
    table
        .rows
        .iter()
        .map(|row| {
            table
                .columns
                .iter()
                .zip(row)
                .filter(|(name, _)| {
                    name.starts_with(runnel_core::output_contract::COLUMN_PREFIX)
                        || name.as_str() == "id"
                })
                .map(|(name, cell)| (name.clone(), unquoted(cell)))
                .collect()
        })
        .collect()
}

/// The instant a timestamp cell (`CAST('...' AS TIMESTAMPTZ)`) holds.
fn instant_of(cell: &str) -> chrono::DateTime<chrono::Utc> {
    let text = cell.split('\'').nth(1).expect("a quoted instant");
    chrono::DateTime::parse_from_rfc3339(text)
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
    let first = control_cells(&world);
    succeeded(world.run(&loaded, "run-2", vec![record(4, "four", "2024-01-04")]));
    let second = control_cells(&world);
    assert_eq!(
        (first.len(), second.len()),
        (3, 1),
        "an overwrite replaces the rows"
    );

    let generation =
        |row: &BTreeMap<String, String>| row[GENERATION_ID_COLUMN].parse::<i64>().unwrap();
    assert!(
        first
            .iter()
            .all(|row| generation(row) == generation(&first[0])),
        "one generation for the rows of a run"
    );
    assert_eq!(
        generation(&first[0]),
        1,
        "the first publication of a stream is its first generation"
    );
    assert_eq!(
        generation(&second[0]),
        2,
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
    let mut by_id: Vec<(i64, String)> = first
        .iter()
        .map(|row| (row["id"].parse().unwrap(), row[RAW_ID_COLUMN].clone()))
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

/// A stored cell read into the normalized value of its column. Redshift holds each cell as the SQL
/// text that was sent: a number bare, a text quoted, an instant as `CAST('...' AS TIMESTAMPTZ)`,
/// and a JSON column as its JSON text.
fn normalized_cell(column: &str, cell: &str) -> Value {
    if cell == "NULL" {
        return Value::Null;
    }
    if cell.starts_with("CAST(") {
        return json!(instant_of(cell).timestamp_micros());
    }
    if cell.starts_with('\'') || cell.starts_with("FROM_VARBYTE(") {
        let text = unquoted(cell);
        return match column {
            PAYLOAD_COLUMN | META_COLUMN => serde_json::from_str(&text).expect("JSON text"),
            _ => json!(text),
        };
    }
    json!(cell.parse::<i64>().expect("an integer"))
}

/// The conformance stream through a whole run: its declared fields are `id` and `name`, and one
/// record has an undeclared field that the payload keeps. The rows are the rows of the stream
/// table, each read back by column name.
#[test]
fn conforms_to_output_contract() {
    let world = World::new("conformance");
    let loaded = world.load_with(false, conformance::schema()["properties"].clone());
    let before = chrono::Utc::now().timestamp_micros();
    succeeded(world.run(&loaded, "run-1", conformance::records()));
    let after = chrono::Utc::now().timestamp_micros();
    let table = world.table("items");
    let rows: Vec<conformance::NormalizedRow> = table
        .rows
        .iter()
        .map(|cells| {
            conformance::normalized(
                table
                    .columns
                    .iter()
                    .zip(cells)
                    .map(|(name, cell)| (name.clone(), normalized_cell(name, cell))),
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
            !is_publication(statement) && !statement.contains("DELETE FROM \"analytics\".\"items\"")
        }),
        "a refused run publishes nothing and removes nothing"
    );

    // The pipeline is not left claimed: the next run with records replaces the table.
    succeeded(world.run(&loaded, "run-3", vec![record(2, "two", "2024-01-02")]));
    assert_eq!(world.items(), vec![("2".to_owned(), "two".to_owned())]);
}

#[test]
fn a_table_with_another_layout_is_refused_before_the_source_is_read() {
    let world = World::new("layout");
    let loaded = world.load(true);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));

    // The same columns in another order are another layout.
    world
        .state
        .lock()
        .unwrap()
        .warehouse
        .tables
        .get_mut("items")
        .unwrap()
        .columns
        .swap(0, 1);
    let before = world.sent();
    let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]);
    assert_eq!(failure_code(&result), "commit_failed");
    assert_eq!(world.items().len(), 1);
    assert!(
        world.urls.lock().unwrap().is_empty(),
        "the source was not read"
    );
    assert!(
        world
            .statements_from(before)
            .iter()
            .all(|statement| !is_publication(statement)
                && !statement.contains("CREATE TABLE \"analytics\".\"_runnel_stage_")),
        "a table of another layout is neither staged for nor written"
    );
}

/// The rows of a stream with a text no string literal could carry unchanged still arrive as they
/// were sent: the stand-in compares a digest of what it stored with what the run computed.
#[test]
fn awkward_text_is_staged_and_read_back() {
    let world = World::new("awkward");
    let loaded = world.load(false);
    succeeded(world.run(
        &loaded,
        "run-1",
        vec![record(
            1,
            "O'Brien \\ C:\\temp\nsecond \"line\"",
            "2024-01-01",
        )],
    ));
    assert_eq!(world.table("items").rows.len(), 1);
}

#[test]
fn records_are_inside_values_statements_only_and_no_secret_is_resolved() {
    let world = World::new("values");
    let loaded = world.load(false);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "findable", "2024-01-01")]));
    let state = world.state.lock().unwrap();
    for (statement, parameters) in state.statements.iter().zip(&state.parameters) {
        if statement.contains("findable") {
            assert!(statement.starts_with("BATCH\nINSERT INTO \"analytics\".\"_runnel_stage_"));
        }
        assert!(
            parameters
                .iter()
                .all(|(_, value)| !value.contains("findable"))
        );
    }
    assert!(
        state
            .actions
            .iter()
            .all(|action| action.starts_with("RedshiftData."))
    );
}

// ---- the proofs of the second review ----------------------------------------------------------

/// The control table enforces no key. Two writers that both find a path absent, on a snapshot
/// that predates the other's commit, both insert it, and every later read of the path finds two
/// rows. The write takes the table's lock before it looks for the path, so the other writer
/// waits, finds the row and inserts nothing.
#[test]
fn a_competing_first_write_of_one_path_leaves_one_row() {
    use runnel_core::commit::{CasResult, CommitControlPort};
    let world = World::new("insert-race");
    let _ = world.load(false);
    let mut store = world.store();
    let path = "pipelines/race/commit-pointer.json";
    // The other writer's `INSERT ... WHERE NOT EXISTS`, committing while this one runs.
    world.state.lock().unwrap().concurrent = Some(Box::new(move |warehouse| {
        warehouse.control.insert_if_absent(path, "b3RoZXI=");
    }));
    let written = store
        .compare_and_swap(path, None, b"mine".to_vec(), Duration::from_secs(5))
        .unwrap_or_else(|error| panic!("the write failed: {error:?}"));
    assert!(matches!(written, CasResult::Written { generation: 1 }));
    assert_eq!(
        world.state.lock().unwrap().warehouse.control.count(path),
        1,
        "the table holds one row of the path"
    );
    let read = store.read(path, Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(read.bytes, b"mine");
}

/// A swap that moved the row is reported as written even when another writer moves the row again
/// right after: the answer comes from the batch, not from a second query that the later write
/// can change.
#[test]
fn a_swap_that_took_effect_is_reported_although_the_row_moves_again_right_after() {
    use runnel_core::commit::{CasResult, CommitControlPort};
    let world = World::new("swap-race");
    let _ = world.load(false);
    let mut store = world.store();
    let path = "pipelines/race/commit-pointer.json";
    let timeout = Duration::from_secs(5);
    store
        .compare_and_swap(path, None, b"first".to_vec(), timeout)
        .unwrap();
    world.state.lock().unwrap().after_write = Some(Box::new(move |warehouse| {
        warehouse.control.advance(path, 2, "b3RoZXI=");
    }));
    let swapped = store
        .compare_and_swap(path, Some(1), b"second".to_vec(), timeout)
        .unwrap();
    assert!(
        matches!(swapped, CasResult::Written { generation: 2 }),
        "the swap moved the row from 1 to 2"
    );
    assert_eq!(
        world.state.lock().unwrap().warehouse.control[&path.to_owned()].0,
        3
    );
    // A swap from a generation the row has left is a conflict, not a failure.
    let stale = store
        .compare_and_swap(path, Some(1), b"third".to_vec(), timeout)
        .unwrap();
    assert!(matches!(stale, CasResult::Conflict));
}

/// A delete that another writer overtakes reports what happened to the row: `true` only when the
/// row of that generation is gone, and `false` for a row that was not there.
#[test]
fn a_delete_reports_the_row_it_removed_and_nothing_else() {
    use runnel_core::commit::CommitControlPort;
    let world = World::new("delete-race");
    let _ = world.load(false);
    let mut store = world.store();
    let path = "pipelines/race/commit-pointer.json";
    let timeout = Duration::from_secs(5);
    store
        .compare_and_swap(path, None, b"first".to_vec(), timeout)
        .unwrap();
    world.state.lock().unwrap().concurrent = Some(Box::new(move |warehouse| {
        warehouse.control.advance(path, 1, "b3RoZXI=");
    }));
    let deleted = store.delete_object_generation(path, 1, timeout).unwrap();
    let remaining = world.state.lock().unwrap().warehouse.control.count(path);
    assert!(deleted, "the row of generation 1 was there");
    assert_eq!(
        remaining, 0,
        "and it is gone, whatever another writer did meanwhile"
    );
    assert!(!store.delete_object_generation(path, 1, timeout).unwrap());
}

/// The first run of a pair: an incremental pipeline that committed once, so a second run has a
/// pointer to publish against.
fn committed_once(label: &str) -> (World, runnel_core::ValidatedConfiguration) {
    let world = World::new(label);
    let loaded = world.load(true);
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));
    (world, loaded)
}

fn pointer_has_active_run(world: &World) -> bool {
    let path = runnel_core::commit::pointer_path("items-pipeline");
    let state = world.state.lock().unwrap();
    let bytes = state
        .warehouse
        .control
        .get(&path)
        .expect("the pointer")
        .1
        .clone();
    let decoded = base64_decode(&bytes);
    let pointer: Value = serde_json::from_slice(&decoded).unwrap();
    !pointer["active_run"].is_null()
}

fn base64_decode(text: &str) -> Vec<u8> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap()
}

fn actions(world: &World) -> Vec<String> {
    world.state.lock().unwrap().actions.clone()
}

/// A publication batch that is still running when its poll fails is not failed by guesswork. The
/// service is asked about it, it is cancelled, and only when the service says it ended without
/// committing is the run failed, so that no commit can follow a failed outcome.
#[test]
fn a_publication_still_running_is_cancelled_before_the_run_is_failed() {
    let (world, loaded) = committed_once("running-aborted");
    world.state.lock().unwrap().fault = Fault::Running(Cancel::Aborts);
    let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]);
    assert_eq!(failure_code(&result), "storage_failed");
    assert!(
        actions(&world)
            .iter()
            .any(|a| a == "RedshiftData.CancelStatement"),
        "the batch that may still be running was cancelled"
    );
    assert_eq!(
        world.items().len(),
        1,
        "the cancelled batch published nothing"
    );
    assert!(
        !pointer_has_active_run(&world),
        "the run was failed once the batch was stopped"
    );
    // The same range is read again by the next run, which publishes it.
    succeeded(world.run(&loaded, "run-3", vec![record(2, "two", "2024-01-03")]));
    assert_eq!(world.items().len(), 2);
}

/// The batch had reached its commit when it was cancelled: the service says it finished, the
/// receipt is there, and the run reports the commit instead of a failure.
#[test]
fn a_publication_that_committed_before_it_was_cancelled_is_reported_as_committed() {
    let (world, loaded) = committed_once("running-committed");
    world.state.lock().unwrap().fault = Fault::Running(Cancel::TooLate);
    let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]);
    let manifest = succeeded(result);
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(
        world.items().len(),
        2,
        "the rows of the committed batch are there"
    );
}

/// When the service cannot say what became of the batch, the run is not failed: a failed outcome
/// written now could be followed by the commit of the batch. The pointer keeps the run active, its
/// lease decides, and the run reports an unknown outcome.
#[test]
fn a_publication_the_service_cannot_describe_leaves_the_run_active_and_unfailed() {
    let (world, loaded) = committed_once("running-unreachable");
    world.state.lock().unwrap().fault = Fault::Unreachable;
    let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]);
    let (state, code) = run_outcome_state(&result);
    assert_eq!(state, "unknown", "{result:?}");
    assert_eq!(code, Some("commit_outcome_unknown"), "{result:?}");
    assert!(
        pointer_has_active_run(&world),
        "no failed outcome was written for the run"
    );
    assert!(
        world
            .state
            .lock()
            .unwrap()
            .warehouse
            .control
            .keys()
            .all(|path| !path.starts_with("outcomes/items-pipeline/run-2")),
        "nothing says the run failed"
    );
    assert_eq!(world.items().len(), 1);
}

fn set_column_type(world: &World, index: usize, data_type: &str, length: Option<u64>) {
    let mut state = world.state.lock().unwrap();
    let table = state.warehouse.tables.get_mut("items").unwrap();
    table.types[index].data_type = data_type.to_owned();
    table.types[index].length = length;
}

/// A table whose columns carry the right names in the right order under other types is not the
/// table this run would write: the type of a column and the length of a text are compared too.
#[test]
fn a_table_whose_columns_hold_other_types_is_refused_before_the_source_is_read() {
    for (data_type, length) in [("bigint", None), ("character varying", Some(100))] {
        let (world, loaded) = committed_once("types");
        set_column_type(&world, 1, data_type, length);
        let before = world.sent();
        let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]);
        assert_eq!(failure_code(&result), "commit_failed", "{data_type}");
        assert_eq!(world.items().len(), 1);
        assert!(
            world.urls.lock().unwrap().is_empty(),
            "the source was not read"
        );
        assert!(
            world
                .statements_from(before)
                .iter()
                .all(|s| !is_publication(s)),
            "a table of other types is not written"
        );
    }
}

/// A table that exists under the name of a stream but carries no mark of this pipeline and
/// stream, or the mark of another, was not made by this destination for this stream: it is
/// neither appended to nor replaced.
#[test]
fn a_table_that_another_writer_owns_is_refused_before_the_source_is_read() {
    for comment in [
        None,
        Some("runnel-redshift-v1-of-another-pipeline".to_owned()),
    ] {
        let (world, loaded) = committed_once("owner");
        world
            .state
            .lock()
            .unwrap()
            .warehouse
            .tables
            .get_mut("items")
            .unwrap()
            .comment = comment.clone();
        let before = world.sent();
        let result = world.run(&loaded, "run-2", vec![record(2, "two", "2024-01-03")]);
        assert_eq!(failure_code(&result), "commit_failed", "{comment:?}");
        assert_eq!(world.items().len(), 1);
        assert!(
            world.urls.lock().unwrap().is_empty(),
            "the source was not read"
        );
        assert!(
            world
                .statements_from(before)
                .iter()
                .all(|s| !is_publication(s))
        );
    }
}

/// A payload close to the limit of a `VARCHAR` is staged and read back: the read-back hashes the
/// payload and the raw id apart, because a text that joins them is longer than the service
/// allows.
#[test]
fn a_payload_at_the_edge_of_a_varchar_is_staged_and_read_back() {
    let world = World::new("edge");
    let loaded = world.load(false);
    let mut record = record(1, "one", "2024-01-01");
    record["blob"] = json!("");
    let overhead = runnel_core::output_contract::canonical_json(&record)
        .unwrap()
        .len();
    record["blob"] = json!("x".repeat(65_520 - overhead));
    let payload = runnel_core::output_contract::canonical_json(&record).unwrap();
    assert!(
        (65_500..=65_535).contains(&payload.len()),
        "{}",
        payload.len()
    );
    let manifest = succeeded(world.run(&loaded, "run-1", vec![record]));
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(world.table("items").rows.len(), 1);
}

/// A row that needs a statement of more than 100 KB cannot be staged: the run says so before
/// anything is sent, and nothing is published. A text with a backslash takes twice its length.
#[test]
fn a_row_that_cannot_fit_one_statement_is_refused_before_it_is_sent() {
    let world = World::new("too-large");
    let loaded = world.load(false);
    let mut big = record(1, "one", "2024-01-01");
    big["blob"] = json!("\\".repeat(30_000));
    let result = world.run(&loaded, "run-1", vec![big]);
    assert_eq!(failure_code(&result), "execution_failed");
    let statements = world.statements_from(0);
    assert!(
        statements.iter().all(|s| !s.contains(" VALUES ")),
        "no row was sent"
    );
    assert!(statements.iter().all(|s| !is_publication(s)));
}

// ---- schema drift ----------------------------------------------------------------------------
//
// Experimental schema drift is decided by the core before the source is read, from the schema of
// the last committed run and the one of this run. These tests prove what a Redshift run does with
// each class: which statements it sends, which diagnostic ends it, and that nothing is written.
//
// The stand-in records statements and keeps tables in memory. It does not run SQL: it executes no
// `ALTER TABLE`, it retypes no column, and it panics on a statement it does not know. So "no
// `ALTER` was sent" is proven, and "Redshift would have accepted it" is not.
//
// What the runs show: this destination reads the layout of an existing table before the core
// compares the two schemas, and refuses a table whose columns, order or types differ from the
// columns of the run (`RNL-REDSHIFT-DESTINATION-LAYOUT-MISMATCH`). It never adds, drops or
// retypes a column. So an added field, a removed field and a type change that changes the
// column type end in that diagnostic under every policy, and the drift diagnostic is reached only
// for a change that leaves every column as it is: text, object and array all land in the same
// `VARCHAR(max)` column, and every column is nullable.

/// Every drift note of the calling thread since the last call: `(code, field, outcome)`.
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

/// The registered diagnostic a failed run noted for the command line (thread-local), after
/// checking that the run failed.
fn noted_code(result: &RunResult) -> String {
    let _ = failure_code(result);
    runnel_core::sources::failure::take_failure()
        .expect("the failed run noted its cause")
        .code
}

/// What a refused run must leave: no source request, no `ALTER`, no row staged, nothing
/// published, and the table as it was.
fn assert_nothing_written(world: &World, before: usize, columns: usize) {
    assert!(
        world.urls.lock().unwrap().is_empty(),
        "the source was not read"
    );
    let statements = world.statements_from(before);
    assert!(
        statements
            .iter()
            .all(|s| !s.contains("ALTER") && !s.contains(" VALUES ") && !is_publication(s)),
        "a refused run wrote something: {statements:?}"
    );
    assert_eq!(world.items().len(), 1, "the rows are as they were");
    assert_eq!(world.table("items").columns.len(), columns);
}

/// A world whose first run committed `properties` (with `required`) in the table `items`.
fn drift_world(label: &str, properties: &Value, required: &[&str]) -> World {
    let world = World::new(label);
    let loaded = world
        .try_load_with(true, properties.clone(), required, "")
        .unwrap();
    succeeded(world.run(&loaded, "run-1", vec![record(1, "one", "2024-01-02")]));
    let _ = noted_drift();
    world
}

fn with_region() -> Value {
    let mut wider = properties();
    wider["region"] = json!({"type": ["string", "null"]});
    wider
}

fn without_name() -> Value {
    json!({"id": {"type": "integer"}, "updated_at": {"type": "string", "format": "date"}})
}

/// A later run, `run_id`, under `properties`, `required` and the policy lines `extra`.
fn second_run(
    world: &World,
    run_id: &str,
    properties: Value,
    required: &[&str],
    extra: &str,
) -> (RunResult, usize) {
    let changed = world
        .try_load_with(true, properties, required, extra)
        .unwrap();
    let before = world.sent();
    (
        world.run(&changed, run_id, vec![record(2, "two", "2024-01-03")]),
        before,
    )
}

fn validation_message(
    result: Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure>,
) -> String {
    match result {
        Ok(_) => panic!("the document was accepted"),
        Err(failure) => failure.to_string(),
    }
}

const LAYOUT: &str = "RNL-REDSHIFT-DESTINATION-LAYOUT-MISMATCH";

/// An added field makes a column the table does not have. The destination sends no
/// `ALTER TABLE ... ADD COLUMN` and refuses the table before the source is read, under the
/// default policy and `additive: refuse` alike. The additive drift diagnostic is never reached,
/// and no change is reported as applied. `additive: apply` is not a value this destination lists,
/// so validation refuses it.
#[test]
fn an_added_field_is_refused_as_a_layout_mismatch_under_every_additive_policy() {
    for extra in ["", "schema_drift: {additive: refuse}\n"] {
        let world = drift_world("drift-additive", &properties(), &[]);
        let columns = world.table("items").columns.len();
        let (result, before) = second_run(&world, "run-2", with_region(), &[], extra);
        assert_eq!(noted_code(&result), LAYOUT, "{extra:?}");
        assert_eq!(noted_drift(), vec![], "{extra:?}");
        assert_nothing_written(&world, before, columns);
    }
}

/// A removed field leaves a column the run does not write: the layout differs, whatever the
/// policy. `removal: keep` is not a value this destination lists, so validation refuses it.
#[test]
fn a_removed_field_is_refused_as_a_layout_mismatch_and_removal_keep_fails_validation() {
    for extra in ["", "schema_drift: {removal: refuse}\n"] {
        let world = drift_world("drift-removal", &properties(), &[]);
        let columns = world.table("items").columns.len();
        let (result, before) = second_run(&world, "run-2", without_name(), &[], extra);
        assert_eq!(noted_code(&result), LAYOUT, "{extra:?}");
        assert_eq!(noted_drift(), vec![], "{extra:?}");
        assert_nothing_written(&world, before, columns);
    }

    let world = World::new("drift-removal-keep");
    let message = validation_message(world.try_load_with(
        true,
        without_name(),
        &[],
        "schema_drift: {removal: keep}\n",
    ));
    assert!(
        message.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED"),
        "{message}"
    );
}

/// A required field that becomes optional is a widening, and it leaves every column as it was
/// (every column is nullable), so the run reaches the drift check and the default policy refuses
/// it before anything is written. `widening: apply` is not a value this destination lists:
/// validation refuses it.
#[test]
fn a_widening_is_refused_by_the_drift_policy_and_widening_apply_fails_validation() {
    let world = drift_world("drift-widening", &properties(), &["name"]);
    let columns = world.table("items").columns.len();
    let (result, before) = second_run(&world, "run-2", properties(), &[], "");
    assert_eq!(noted_code(&result), "RNL-SCHEMA-DRIFT-WIDENING");
    assert_eq!(
        noted_drift(),
        vec![drift("RNL-SCHEMA-DRIFT-WIDENING", "name", "refused")]
    );
    assert_nothing_written(&world, before, columns);

    // The same under the policy written out.
    let (result, before) = second_run(
        &world,
        "run-3",
        properties(),
        &[],
        "schema_drift: {widening: refuse}\n",
    );
    assert_eq!(noted_code(&result), "RNL-SCHEMA-DRIFT-WIDENING");
    assert_nothing_written(&world, before, columns);
    let _ = noted_drift();

    let message = validation_message(world.try_load_with(
        true,
        properties(),
        &[],
        "schema_drift: {widening: apply}\n",
    ));
    assert!(
        message.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED"),
        "{message}"
    );
}

/// A widening that changes the column type (`integer` to `number` is `BIGINT` to
/// `DOUBLE PRECISION`) is a layout mismatch: this destination retypes no column.
#[test]
fn a_widening_that_retypes_a_column_is_refused_as_a_layout_mismatch() {
    let world = drift_world("drift-widening-type", &properties(), &[]);
    let columns = world.table("items").columns.len();
    let mut wider = properties();
    wider["id"] = json!({"type": "number"});
    let (result, before) = second_run(&world, "run-2", wider, &[], "");
    assert_eq!(noted_code(&result), LAYOUT);
    assert_eq!(noted_drift(), vec![]);
    assert_nothing_written(&world, before, columns);
}

/// A scalar that becomes an object is breaking, and both land in the same `VARCHAR(max)`
/// column, so the run reaches the drift check: refused under every policy, naming both types.
/// A change that also changes the column type (`integer` to `boolean`) is a layout mismatch.
#[test]
fn a_breaking_change_is_refused_under_every_policy_and_names_the_types() {
    for extra in [
        "",
        "schema_drift: {additive: refuse, removal: refuse, widening: refuse}\n",
    ] {
        let world = drift_world("drift-breaking", &properties(), &[]);
        let columns = world.table("items").columns.len();
        let mut retyped = properties();
        retyped["name"] = json!({"type": "object"});
        let (result, before) = second_run(&world, "run-2", retyped, &[], extra);
        assert_eq!(
            noted_code(&result),
            "RNL-SCHEMA-DRIFT-BREAKING",
            "{extra:?}"
        );
        let refused = runnel_core::schema_drift::take_refused();
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!(refused[0].field, "name");
        assert_eq!(refused[0].old_type.as_deref(), Some("string"));
        // The type the classification names for an object or an array.
        assert_eq!(refused[0].new_type.as_deref(), Some("json"));
        assert_nothing_written(&world, before, columns);
    }

    let world = drift_world("drift-breaking-type", &properties(), &[]);
    let columns = world.table("items").columns.len();
    let mut retyped = properties();
    retyped["id"] = json!({"type": "boolean"});
    let (result, before) = second_run(&world, "run-2", retyped, &[], "");
    assert_eq!(noted_code(&result), LAYOUT);
    assert_nothing_written(&world, before, columns);
}

/// The values the manifest lists validate, and the ones it does not list are refused with the
/// code for it. Only keys that are written are checked: a document with no policy is valid.
#[test]
fn only_the_policy_values_the_manifest_lists_pass_validation() {
    let world = World::new("drift-policy");
    for accepted in [
        "",
        "schema_drift: {additive: refuse}\n",
        "schema_drift: {removal: refuse}\n",
        "schema_drift: {widening: refuse}\n",
    ] {
        world
            .try_load_with(true, properties(), &[], accepted)
            .unwrap_or_else(|failure| panic!("{accepted:?}: {failure}"));
    }
    for refused in [
        "schema_drift: {additive: apply}\n",
        "schema_drift: {removal: keep}\n",
        "schema_drift: {widening: apply}\n",
    ] {
        let message = validation_message(world.try_load_with(true, properties(), &[], refused));
        assert!(
            message.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED"),
            "{refused:?}: {message}"
        );
    }
}

/// Live round trip against a Redshift Serverless workgroup, with the real transport and the AWS
/// credential chain. Set `RUNNEL_TEST_REDSHIFT_WORKGROUP`, and optionally
/// `RUNNEL_TEST_REDSHIFT_DATABASE`, `AWS_REGION` and `RUNNEL_TEST_REDSHIFT_SECRET_ARN`.
#[test]
#[ignore = "needs Redshift Serverless workgroup (RUNNEL_TEST_REDSHIFT_WORKGROUP)"]
fn redshift_serverless_incremental_round_trip() {
    use runnel_redshift::{
        DataApiConfig, RedshiftTarget, ReqwestRedshiftHttp, execute_statement, get_statement_result,
    };
    use runnel_s3_client::DefaultCredentialsChain;

    let workgroup = std::env::var("RUNNEL_TEST_REDSHIFT_WORKGROUP")
        .expect("RUNNEL_TEST_REDSHIFT_WORKGROUP must be set");
    let database =
        std::env::var("RUNNEL_TEST_REDSHIFT_DATABASE").unwrap_or_else(|_| "dev".to_owned());
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_owned());
    let schema = format!("runnel_it_{}", uuid::Uuid::new_v4().simple());
    let world = World::new("live");
    let source = world.dir.join("source.yaml");
    let pipeline = world.dir.join("pipeline.yaml");
    let destination = world.dir.join("destination.yaml");
    std::fs::write(&source, source_yaml(true, &properties())).unwrap();
    std::fs::write(
        &pipeline,
        "id: items-pipeline\nstreams:\n  - name: items\n    sync_mode: incremental\nconfig: {}\n",
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: redshift\nregion: {region}\ndatabase: {database}\ntarget_schema: {schema}\nworkgroup_name: {workgroup}\ns3_bucket: unused\niam_role_arn: arn:aws:iam::123456789012:role/unused\nwrite_mode: append\nschema: {}\n",
            json!({"type": "object", "properties": properties()})
        ),
    )
    .unwrap();
    let loaded = fixture_pipeline::load(&source, &pipeline, &destination).unwrap();

    let mut http = FakeHttp {
        records: vec![record(1, "a'b\\c\nd", "2024-01-02")],
        urls: world.urls.clone(),
        requests: AtomicUsize::new(0),
    };
    let runtime = RedshiftRuntime::default();
    let run = |run_id: &str, http: &mut FakeHttp| {
        runtime.run(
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
                http,
                secrets: &mut NoSecrets,
                clock: &mut SystemClock::default(),
                cancellation: &NotCancelled,
            },
            None,
        )
    };
    succeeded(run("run-1", &mut http));
    let mut http = FakeHttp {
        records: vec![record(2, "second", "2024-01-03")],
        urls: world.urls.clone(),
        requests: AtomicUsize::new(0),
    };
    succeeded(run("run-2", &mut http));

    let cfg = DataApiConfig {
        region,
        target: RedshiftTarget::Serverless {
            workgroup_name: workgroup,
            database,
            secret_arn: std::env::var("RUNNEL_TEST_REDSHIFT_SECRET_ARN").ok(),
        },
        endpoint_override: None,
        poll_interval: Duration::from_millis(500),
        poll_timeout: Duration::from_secs(120),
    };
    let creds = DefaultCredentialsChain;
    let mut client = ReqwestRedshiftHttp::new(Duration::from_secs(30)).unwrap();
    let now = chrono::Utc::now().timestamp();
    let id = execute_statement(
        &mut client,
        &cfg,
        &creds,
        &format!("SELECT COUNT(*) FROM \"{schema}\".\"items\""),
        &[],
        &uuid::Uuid::new_v4().to_string(),
        now,
    )
    .unwrap();
    let result = get_statement_result(&mut client, &cfg, &creds, &id, now).unwrap();
    assert_eq!(result["Records"][0][0]["longValue"], 2);
    execute_statement(
        &mut client,
        &cfg,
        &creds,
        &format!("DROP SCHEMA \"{schema}\" CASCADE"),
        &[],
        &uuid::Uuid::new_v4().to_string(),
        now,
    )
    .expect("drop the test schema");
}

// ---- repair ----------------------------------------------------------------------------------
//
// A repair is run the way `repair run` runs it: a live run first, then the request is resolved
// against the pointer the control table holds, the plan is told to run the resolution, and the
// destination's `run` commits one batch per window. The stand-in reads the extra statements of a
// window (the delete of a cursor range, the insert of the winners of a key, the delete of the rows
// a winner changes) from their own text, so each reading is tied to the SQL the builders of
// `adapters/redshift/src/repair.rs` make. What it cannot show is how Amazon Redshift runs them.

/// The rows of the stream table after the live run: one per day.
const LIVE_ROWS: [&str; 4] = [
    "2024-01-01 1 day-1",
    "2024-01-02 2 day-2",
    "2024-01-03 3 day-3",
    "2024-01-04 4 day-4",
];

/// The rows after a repair of 2024-01-02 alone that replaced its row.
const FIXED_ROWS: [&str; 4] = [
    "2024-01-01 1 day-1",
    "2024-01-02 2 fixed-2",
    "2024-01-03 3 day-3",
    "2024-01-04 4 day-4",
];

fn at(day: u32) -> chrono::DateTime<chrono::Utc> {
    use chrono::TimeZone;
    chrono::Utc.with_ymd_and_hms(2024, 1, day, 0, 0, 0).unwrap()
}

/// One record per day, 2024-01-01 to 2024-01-04: the record of `2024-01-0N` has id N and name
/// `day-N`.
fn source_days() -> Days {
    let days: BTreeMap<String, Vec<Value>> = (1..=4)
        .map(|n| {
            let day = format!("2024-01-0{n}");
            (day.clone(), vec![record(n, &format!("day-{n}"), &day)])
        })
        .collect();
    Arc::new(Mutex::new(days))
}

fn set_day(days: &Days, day: &str, rows: Vec<Value>) {
    days.lock().unwrap().insert(day.to_owned(), rows);
}

/// Each row of the stream table as `day id name`, sorted.
fn rows_of(world: &World) -> Vec<String> {
    let table = world.table("items");
    let day = column_position(&table, "updated_at");
    let mut rows: Vec<String> = table
        .rows
        .iter()
        .map(|row| {
            format!(
                "{} {} {}",
                literals(&row[day]).first().cloned().unwrap_or_default(),
                row[0],
                unquoted(&row[1])
            )
        })
        .collect();
    rows.sort();
    rows
}

/// The pipeline's pointer as the control table holds it now.
fn pointer_of(world: &World) -> runnel_core::commit::CommitPointer {
    let path = runnel_core::commit::pointer_path("items-pipeline");
    let bytes = world
        .state
        .lock()
        .unwrap()
        .warehouse
        .control
        .get(&path)
        .expect("the pointer")
        .1
        .clone();
    decode_pointer(&base64_decode(&bytes)).expect("a valid pointer")
}

/// The one repair the pointer records.
fn repair_entry(world: &World) -> RepairEntry {
    pointer_of(world)
        .repairs
        .expect("the pointer records the repair")
        .entries
        .into_values()
        .next()
        .expect("one repair")
}

/// A world whose live run read the four days into the stream table.
fn live_world(label: &str) -> (World, runnel_core::ValidatedConfiguration, Days) {
    let world = World::new(label);
    let loaded = world.load(true);
    let days = source_days();
    succeeded(world.run_days(&loaded, "run-1", &days));
    assert_eq!(rows_of(&world), LIVE_ROWS, "the live run read every day");
    (world, loaded, days)
}

/// A repair of `items` over `[from, to)` in windows of a day, as `repair run` makes it: the
/// pointer is read, the request resolved against it, and the plan told to run the resolution.
fn repair(
    world: &World,
    loaded: &mut runnel_core::ValidatedConfiguration,
    days: &Days,
    (from, to): (&str, &str),
    dedup: RepairDedup,
) -> RunResult {
    let pointer = pointer_of(world);
    let request = RepairRequest {
        pipeline_id: &loaded.pipeline_id,
        stream: "items",
        from,
        to,
        step: "P1D",
        dedup,
        allow_before_start_date: false,
        destination_supported: true,
        now: chrono::Utc::now(),
    };
    let resolution = match loaded.plan.resolve_repair(&request, Some(&pointer)) {
        Ok(resolution) => resolution,
        Err(refusal) => panic!(
            "the repair is refused: {} {}",
            refusal.code.code(),
            refusal.detail
        ),
    };
    let run_id = resolution
        .run_id
        .clone()
        .expect("an open repair has its run's ID");
    loaded.plan.set_repair(resolution);
    world.run_days(loaded, &run_id, days)
}

/// The batches of `statements` that commit a window that staged rows: those that empty the staging
/// table, as a statement of their own.
fn window_batches(statements: &[String]) -> Vec<Vec<String>> {
    statements
        .iter()
        .filter(|statement| statement.starts_with("BATCH\nLOCK TABLE "))
        .map(|batch| {
            batch
                .lines()
                .skip(1)
                .map(str::to_owned)
                .collect::<Vec<String>>()
        })
        .filter(|parts| {
            parts
                .iter()
                .any(|sql| sql.starts_with("DELETE FROM \"analytics\".\"_runnel_stage_"))
        })
        .collect()
}

/// The first word of each statement.
fn words(parts: &[String]) -> Vec<&str> {
    parts
        .iter()
        .map(|part| part.split(' ').next().unwrap())
        .collect()
}

/// The statements of `statements` that delete from the stream table, one per line.
fn table_deletes(statements: &[String]) -> usize {
    statements
        .iter()
        .flat_map(|statement| statement.lines())
        .filter(|line| line.starts_with("DELETE FROM \"analytics\".\"items\" "))
        .count()
}

/// The condition each data statement of a window carries: the pointer row holds exactly the
/// generation and bytes this batch wrote.
fn fence_of(statement: &str) -> &str {
    &statement[statement
        .rfind("(SELECT COUNT(*) FROM ")
        .expect("a statement that carries the fence")..]
}

/// A `replace` repair of 2024-01-02 to 2024-01-04: each day is a window, committed by one batch
/// that locks the control table, moves the pointer, deletes the window's cursor range, inserts the
/// staged rows and empties the staging table, each data statement behind the pointer's fence. The
/// rows outside the range stay, and the live cursor does not move.
#[test]
fn a_replace_repair_commits_each_window_in_one_fenced_batch() {
    let (world, mut loaded, days) = live_world("repair-replace");
    let cursor_before = pointer_of(&world).cursor_states;
    set_day(
        &days,
        "2024-01-02",
        vec![
            record(2, "fixed-2", "2024-01-02"),
            record(22, "added-22", "2024-01-02"),
        ],
    );

    let before = world.sent();
    succeeded(repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-04"),
        RepairDedup::Replace,
    ));
    assert_eq!(world.starts(), ["2024-01-02", "2024-01-03"]);
    assert_eq!(
        rows_of(&world),
        [
            "2024-01-01 1 day-1",
            "2024-01-02 2 fixed-2",
            "2024-01-02 22 added-22",
            "2024-01-03 3 day-3",
            "2024-01-04 4 day-4",
        ],
        "the window replaced its day; the days outside the range are as they were"
    );

    let statements = world.statements_from(before);
    let windows = window_batches(&statements);
    assert_eq!(windows.len(), 2, "one batch per window: {statements:#?}");
    for (parts, (begin, end)) in windows
        .iter()
        .zip([("2024-01-02", "2024-01-03"), ("2024-01-03", "2024-01-04")])
    {
        assert_eq!(
            words(parts),
            ["LOCK", "UPDATE", "SELECT", "DELETE", "INSERT", "DELETE"],
            "lock, pointer, guard, range out, staged rows in, staging emptied: {parts:#?}"
        );
        assert!(parts[0].starts_with("LOCK TABLE "));
        assert!(parts[1].contains("\"generation\" = \"generation\" + 1"));
        assert!(parts[2].starts_with("SELECT 1 / COUNT(*) FROM "));
        let delete = format!(
            "DELETE FROM \"analytics\".\"items\" WHERE \"updated_at\" >= CAST('{begin}' AS DATE) AND \"updated_at\" < CAST('{end}' AS DATE) AND (SELECT COUNT(*) FROM "
        );
        assert!(parts[3].starts_with(&delete), "{}", parts[3]);
        let fence = fence_of(&parts[3]);
        assert!(fence.ends_with(") = 1"), "{fence}");
        assert!(parts[4].starts_with("INSERT INTO \"analytics\".\"items\" (\"id\", \"name\", "));
        assert!(parts[4].contains(" FROM \"analytics\".\"_runnel_stage_"));
        assert!(parts[4].ends_with(fence), "{}", parts[4]);
        assert!(parts[5].starts_with("DELETE FROM \"analytics\".\"_runnel_stage_"));
        assert!(parts[5].ends_with(fence), "{}", parts[5]);
    }
    assert_eq!(
        table_deletes(&statements),
        2,
        "no statement but the two windows deletes from the table"
    );

    let pointer = pointer_of(&world);
    assert_eq!(
        pointer.cursor_states, cursor_before,
        "a repair never moves the live cursor"
    );
    assert!(pointer.active_run.is_none(), "the run ended");
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.done_through, at(4));
    assert_eq!(entry.windows_committed, 2);
    assert_eq!(entry.counts.rows_written, 3);
    assert_eq!(entry.counts.rows_skipped_existing, 0);
    assert_eq!(entry.counts.rows_skipped_unchanged, 0);
    assert!(
        world
            .state
            .lock()
            .unwrap()
            .warehouse
            .tables
            .keys()
            .all(|name| !name.starts_with("_runnel_stage_")),
        "the staging table is dropped"
    );
}

/// A window whose source answer holds no row is carried, not committed with data: it sends no
/// delete and no insert, and the rows of its period stay. Its progress rides on the next commit
/// or on one of its own after the last window.
#[test]
fn a_window_with_no_staged_row_sends_no_data_statement_and_keeps_its_period() {
    let (world, mut loaded, days) = live_world("repair-quiet");
    set_day(
        &days,
        "2024-01-02",
        vec![record(2, "fixed-2", "2024-01-02")],
    );
    set_day(&days, "2024-01-03", Vec::new());
    let before = world.sent();
    succeeded(repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-04"),
        RepairDedup::Replace,
    ));
    assert_eq!(rows_of(&world), FIXED_ROWS);
    let statements = world.statements_from(before);
    let windows = window_batches(&statements);
    assert_eq!(windows.len(), 1, "only the first window staged rows");
    assert!(windows[0][3].contains("CAST('2024-01-02' AS DATE)"));
    assert!(
        statements
            .iter()
            .all(|statement| !statement.contains("\"updated_at\" >= CAST('2024-01-03' AS DATE)")),
        "the quiet window deleted nothing"
    );
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.done_through, at(4));
    assert_eq!(entry.windows_committed, 2, "the quiet window counts");
    assert_eq!(entry.counts.rows_written, 1);

    // Every window quiet: nothing is staged, nothing is deleted, and the progress is committed.
    let (world, mut loaded, days) = live_world("repair-all-quiet");
    set_day(&days, "2024-01-02", Vec::new());
    set_day(&days, "2024-01-03", Vec::new());
    let before = world.sent();
    succeeded(repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-04"),
        RepairDedup::Replace,
    ));
    assert_eq!(rows_of(&world), LIVE_ROWS);
    let statements = world.statements_from(before);
    assert!(window_batches(&statements).is_empty());
    assert_eq!(table_deletes(&statements), 0);
    assert!(
        statements
            .iter()
            .all(|statement| !statement
                .starts_with("BATCH\nINSERT INTO \"analytics\".\"_runnel_stage_")),
        "no row was staged"
    );
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.done_through, at(4));
    assert_eq!(entry.windows_committed, 2);
    assert_eq!(entry.counts.rows_written, 0);
}

/// `skip_existing` adds the window's rows whose key the table lacks and counts the others as
/// skipped. Each window asks how many rows it will insert before its batch, and the batch holds
/// one insert of the winners that are absent, behind the fence, and no delete of the table.
#[test]
fn a_skip_existing_repair_adds_the_absent_keys_and_counts_the_skipped_ones() {
    let (world, mut loaded, days) = live_world("repair-skip");
    set_day(
        &days,
        "2024-01-02",
        vec![
            record(2, "changed-2", "2024-01-02"),
            record(22, "added-22", "2024-01-02"),
        ],
    );
    let before = world.sent();
    succeeded(repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-04"),
        RepairDedup::SkipExisting,
    ));
    assert_eq!(
        rows_of(&world),
        [
            "2024-01-01 1 day-1",
            "2024-01-02 2 day-2",
            "2024-01-02 22 added-22",
            "2024-01-03 3 day-3",
            "2024-01-04 4 day-4",
        ],
        "a key the table holds keeps its row, whatever the source says now"
    );
    let statements = world.statements_from(before);
    assert_eq!(
        statements
            .iter()
            .filter(|statement| statement.starts_with("SELECT COUNT(*) FROM (SELECT "))
            .count(),
        2,
        "each window counts the rows it will insert before its batch"
    );
    let windows = window_batches(&statements);
    assert_eq!(windows.len(), 2);
    for parts in &windows {
        assert_eq!(
            words(parts),
            ["LOCK", "UPDATE", "SELECT", "INSERT", "DELETE"],
            "{parts:#?}"
        );
        assert!(parts[3].starts_with("INSERT INTO \"analytics\".\"items\" ("));
        assert!(parts[3].contains(") AS runnel_winner WHERE NOT EXISTS (SELECT 1 FROM \"analytics\".\"items\" AS runnel_existing WHERE runnel_existing.\"id\" IS NOT DISTINCT FROM runnel_winner.\"id\") AND (SELECT COUNT(*) FROM "));
        assert!(
            parts[3].contains("PARTITION BY \"id\" ORDER BY \"runnel_stage_ordinal\" DESC) AS \"runnel_stage_rank\" FROM \"analytics\".\"_runnel_stage_"),
            "the winner of a key is the row extracted last"
        );
        assert!(parts[3].ends_with(fence_of(&parts[3])));
        assert!(parts[4].ends_with(fence_of(&parts[3])));
    }
    assert_eq!(
        table_deletes(&statements),
        0,
        "skip_existing deletes nothing"
    );
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.windows_committed, 2);
    assert_eq!(entry.counts.rows_written, 1);
    assert_eq!(entry.counts.rows_skipped_existing, 2);
    assert_eq!(entry.counts.rows_skipped_unchanged, 0);
}

/// `when_changed` replaces a row whose key the window repeats with another payload, adds the keys
/// the table lacks, and counts a row that came back the same as skipped. The batch deletes the
/// changed rows first and then inserts the winners that are absent.
#[test]
fn a_when_changed_repair_replaces_the_changed_rows_and_skips_the_unchanged_ones() {
    let (world, mut loaded, days) = live_world("repair-changed");
    set_day(
        &days,
        "2024-01-02",
        vec![
            record(2, "changed-2", "2024-01-02"),
            record(22, "added-22", "2024-01-02"),
        ],
    );
    let before = world.sent();
    succeeded(repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-04"),
        RepairDedup::WhenChanged,
    ));
    assert_eq!(
        rows_of(&world),
        [
            "2024-01-01 1 day-1",
            "2024-01-02 2 changed-2",
            "2024-01-02 22 added-22",
            "2024-01-03 3 day-3",
            "2024-01-04 4 day-4",
        ]
    );
    let statements = world.statements_from(before);
    let windows = window_batches(&statements);
    assert_eq!(windows.len(), 2);
    for parts in &windows {
        assert_eq!(
            words(parts),
            ["LOCK", "UPDATE", "SELECT", "DELETE", "INSERT", "DELETE"],
            "{parts:#?}"
        );
        assert!(parts[3].starts_with(
            "DELETE FROM \"analytics\".\"items\" WHERE EXISTS (SELECT 1 FROM (SELECT "
        ));
        assert!(parts[3].contains("IS DISTINCT FROM runnel_winner.\"_runnel_record_json\""));
        assert!(parts[3].ends_with(fence_of(&parts[3])));
        assert!(parts[4].contains(") AS runnel_winner WHERE NOT EXISTS (SELECT 1 FROM \"analytics\".\"items\" AS runnel_existing WHERE runnel_existing.\"id\" IS NOT DISTINCT FROM runnel_winner.\"id\") AND (SELECT COUNT(*) FROM "));
    }
    let counted: Vec<&String> = statements
        .iter()
        .filter(|statement| statement.starts_with("SELECT COUNT(*) FROM (SELECT "))
        .collect();
    assert_eq!(counted.len(), 2);
    assert!(
        counted.iter().all(|sql| sql.contains(
            "runnel_existing.\"_runnel_record_json\" IS NOT DISTINCT FROM runnel_winner.\"_runnel_record_json\""
        )),
        "a row that came back with the payload the table holds is not inserted again"
    );
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.counts.rows_written, 2);
    assert_eq!(entry.counts.rows_skipped_unchanged, 1);
    assert_eq!(entry.counts.rows_skipped_existing, 0);
}

/// A window whose pointer row another writer moved meanwhile changes nothing: the pointer's guard
/// fails inside the batch, the service rolls it back, the rows stay, and the repair's progress does
/// not move.
#[test]
fn a_window_whose_pointer_another_writer_moved_changes_nothing() {
    let (world, mut loaded, days) = live_world("repair-fence");
    set_day(
        &days,
        "2024-01-02",
        vec![record(2, "fixed-2", "2024-01-02")],
    );
    let path = runnel_core::commit::pointer_path("items-pipeline");
    world.state.lock().unwrap().before_publication = Some(Box::new(move |warehouse| {
        warehouse.control.get_mut(&path).expect("the pointer").0 += 1;
    }));
    let result = repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-03"),
        RepairDedup::Replace,
    );
    assert!(result.is_err(), "{result:?}");
    assert_eq!(rows_of(&world), LIVE_ROWS, "the window changed nothing");
    assert!(
        !world.state.lock().unwrap().guard_failed.is_empty(),
        "the batch was refused on its guard"
    );
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Open);
    assert_eq!(entry.done_through, at(2), "no window is marked done");
    assert_eq!(entry.windows_committed, 0);
    assert_eq!(entry.counts.rows_written, 0);
}

/// A repair of 2024-01-02 alone, with the stand-in told to do `fault` to the window's batch.
fn faulted_repair(
    label: &str,
    fault: Fault,
) -> (World, runnel_core::ValidatedConfiguration, Days, RunResult) {
    let (world, mut loaded, days) = live_world(label);
    set_day(
        &days,
        "2024-01-02",
        vec![record(2, "fixed-2", "2024-01-02")],
    );
    world.state.lock().unwrap().fault = fault;
    let result = repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-03"),
        RepairDedup::Replace,
    );
    (world, loaded, days, result)
}

/// The answer to the window's batch is lost after the service applied it: the pointer row shows
/// the generation the batch wrote, so the window is committed and the run ends as any repair does.
#[test]
fn a_window_whose_answer_was_lost_after_it_applied_is_committed() {
    let (world, _loaded, _days, result) =
        faulted_repair("repair-lost-applied", Fault::AppliedAnswerLost);
    succeeded(result);
    assert_eq!(rows_of(&world), FIXED_ROWS);
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.windows_committed, 1);
    assert_eq!(entry.counts.rows_written, 1);
    assert!(pointer_of(&world).active_run.is_none());
}

/// The batch is still running when its poll fails and had reached its commit when it was
/// cancelled: the service says it finished, and the window is committed.
#[test]
fn a_window_that_committed_before_it_was_cancelled_is_committed() {
    let (world, _loaded, _days, result) =
        faulted_repair("repair-too-late", Fault::Running(Cancel::TooLate));
    succeeded(result);
    assert!(
        actions(&world)
            .iter()
            .any(|action| action == "RedshiftData.CancelStatement"),
        "the batch that may still be running was cancelled"
    );
    assert_eq!(rows_of(&world), FIXED_ROWS);
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.windows_committed, 1);
}

/// A window whose batch never applied (the service rolled it back, aborted it on a cancel, or
/// could not say what became of it and the pointer row did not move) ends the run without marking
/// the window done and leaves the rows alone; the next run of the same repair reads the window
/// again and reaches the table a clean run reaches.
fn a_window_that_did_not_land_is_read_again(label: &str, fault: Fault) {
    let (world, mut loaded, days, result) = faulted_repair(label, fault);
    assert!(result.is_err(), "{result:?}");
    assert_eq!(rows_of(&world), LIVE_ROWS, "the batch changed nothing");
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Open);
    assert_eq!(entry.done_through, at(2), "the window is not marked done");
    assert_eq!(entry.windows_committed, 0);
    assert_eq!(entry.counts.rows_written, 0);

    succeeded(repair(
        &world,
        &mut loaded,
        &days,
        ("2024-01-02", "2024-01-03"),
        RepairDedup::Replace,
    ));
    assert_eq!(rows_of(&world), FIXED_ROWS);
    let entry = repair_entry(&world);
    assert_eq!(entry.status, RepairStatus::Complete);
    assert_eq!(entry.done_through, at(3));
    assert_eq!(entry.windows_committed, 1);
    assert_eq!(entry.counts.rows_written, 1);
}

#[test]
fn a_window_the_service_refused_is_read_again_by_the_next_run() {
    a_window_that_did_not_land_is_read_again("repair-refused", Fault::Refused);
}

#[test]
fn a_window_that_was_aborted_on_cancel_is_read_again_by_the_next_run() {
    a_window_that_did_not_land_is_read_again("repair-aborted", Fault::Running(Cancel::Aborts));
}

#[test]
fn a_window_the_service_cannot_describe_is_read_again_by_the_next_run() {
    a_window_that_did_not_land_is_read_again("repair-unreachable", Fault::Unreachable);
}

/// What the adapter answers about a repair from the declared schema alone: the write mode, the
/// column a window's bounds are held in, and which columns carry which deduplication.
#[test]
fn the_adapter_answers_which_repairs_the_declared_columns_can_carry() {
    let world = World::new("repair-support");
    let runtime = world.runtime();
    let dated = world.load(true);
    assert_eq!(runtime.repair_support(&dated), Ok(()));
    assert_eq!(
        runtime.repair_cursor_column(&dated, "updated_at"),
        Some(RepairCursorColumn::new("DATE", 86_400_000_000))
    );
    assert_eq!(runtime.repair_cursor_column(&dated, "name"), None);
    assert_eq!(runtime.repair_cursor_column(&dated, "missing"), None);
    let key = [vec!["id".to_owned()]];
    assert_eq!(
        runtime.repair_dedup_support(&dated, RepairDedup::Replace, "updated_at", &[]),
        Ok(())
    );
    assert_eq!(
        runtime.repair_dedup_support(&dated, RepairDedup::Replace, "name", &[]),
        Err("RNL-REPAIR-CURSOR-COLUMN-TYPE")
    );
    for dedup in [RepairDedup::SkipExisting, RepairDedup::WhenChanged] {
        assert_eq!(
            runtime.repair_dedup_support(&dated, dedup, "name", &key),
            Ok(()),
            "a repair that compares keys needs no date column"
        );
        assert_eq!(
            runtime.repair_dedup_support(&dated, dedup, "updated_at", &[]),
            Err("RNL-REPAIR-KEY-COLUMN")
        );
    }

    let timestamped = world.load_with(
        true,
        json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "updated_at": {"type": "string", "format": "date-time"}
        }),
    );
    assert_eq!(
        runtime.repair_cursor_column(&timestamped, "updated_at"),
        Some(RepairCursorColumn::new("TIMESTAMPTZ", 1))
    );

    // An overwrite replaces the whole table: a window of it cannot be repaired.
    let overwritten = world.load(false);
    assert_eq!(
        runtime.repair_support(&overwritten),
        Err("RNL-REPAIR-WRITE-MODE-UNSUPPORTED")
    );
}

/// The source of the run with seconds in its request and dates in its records: the cursor column
/// is a DATE, and a window bound at noon is one it cannot hold.
fn seconds_over_dates(source: String) -> String {
    let edited = source
        .replace(
            "format: \"%Y-%m-%d\"\n",
            "format: \"%Y-%m-%dT%H:%M:%SZ\"\n      read_formats: [\"%Y-%m-%d\"]\n",
        )
        .replace("granularity: P1D", "granularity: PT1S")
        .replace("start: \"2024-01-01\"", "start: \"2024-01-01T00:00:00Z\"")
        .replace("end: \"2024-01-04\"", "end: \"2024-01-04T00:00:00Z\"");
    assert!(edited.contains("read_formats") && edited.contains("PT1S"));
    assert!(edited.contains("start: \"2024-01-01T00:00:00Z\""));
    assert!(edited.contains("end: \"2024-01-04T00:00:00Z\""));
    edited
}

/// A repair whose window bounds fall inside a day of a DATE column is refused with the code the
/// other table destinations give, naming the type and the bound; midnight bounds are accepted, and
/// a column that holds microseconds holds noon.
#[test]
fn a_noon_bound_is_refused_against_a_date_column_and_midnight_is_not() {
    let mut world = World::new("repair-bounds");
    world.source_edit = Some(seconds_over_dates);
    let loaded = world.load(true);
    let days = source_days();
    succeeded(world.run_days(&loaded, "run-1", &days));
    let date = world
        .runtime()
        .repair_cursor_column(&loaded, "updated_at")
        .expect("the cursor column is a DATE");
    assert_eq!(date, RepairCursorColumn::new("DATE", 86_400_000_000));

    let pointer = pointer_of(&world);
    let resolve = |from: &str, to: &str| {
        loaded.plan.resolve_repair(
            &RepairRequest {
                pipeline_id: &loaded.pipeline_id,
                stream: "items",
                from,
                to,
                step: "P1D",
                dedup: RepairDedup::Replace,
                allow_before_start_date: false,
                destination_supported: true,
                now: chrono::Utc::now(),
            },
            Some(&pointer),
        )
    };
    let noon = match resolve("2024-01-01T12:00:00Z", "2024-01-02T12:00:00Z") {
        Ok(resolution) => resolution,
        Err(refusal) => panic!("{} {}", refusal.code.code(), refusal.detail),
    };
    let refusal = noon
        .check_bounds_representable(&date)
        .expect_err("noon is not a DATE bound");
    assert_eq!(refusal.code, RepairRefusalCode::BoundUnrepresentable);
    assert_eq!(refusal.code.code(), "RNL-REPAIR-BOUND-UNREPRESENTABLE");
    assert!(refusal.detail.contains("DATE"), "{}", refusal.detail);
    assert!(
        refusal.detail.contains("2024-01-01T12:00:00Z"),
        "{}",
        refusal.detail
    );
    assert!(
        noon.check_bounds_representable(&RepairCursorColumn::new("TIMESTAMPTZ", 1))
            .is_ok(),
        "a column that holds microseconds holds noon"
    );

    let midnight = match resolve("2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z") {
        Ok(resolution) => resolution,
        Err(refusal) => panic!("{} {}", refusal.code.code(), refusal.detail),
    };
    assert!(midnight.check_bounds_representable(&date).is_ok());
}

fn counts_of(
    world: &World,
    loaded: &runnel_core::ValidatedConfiguration,
    key_only: bool,
) -> Result<Option<RepairTableCounts>, &'static str> {
    world.runtime().repair_table_counts(RepairCountRequest {
        loaded,
        secrets: &mut NoSecrets,
        stream: "[null,\"items\"]",
        cursor_field: "updated_at",
        from: at(2),
        to: at(4),
        key_only,
    })
}

/// `repair plan` reads the table's rows by the day of the cursor column inside the range, and its
/// total; a table that does not exist yet has none; a repair that compares keys takes the total
/// from a table whose cursor column is not a date, and `replace` is refused there.
#[test]
fn the_plan_counts_the_table_by_day_and_gives_only_the_total_for_a_key_repair_on_a_text_cursor() {
    let (world, loaded, _days) = live_world("repair-counts");
    for key_only in [false, true] {
        let counts = counts_of(&world, &loaded, key_only)
            .expect("the table is counted")
            .expect("a table destination counts");
        assert_eq!(counts.total_rows, 4, "the whole table");
        assert_eq!(
            counts.days,
            BTreeMap::from([
                (chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap(), 1),
                (chrono::NaiveDate::from_ymd_opt(2024, 1, 3).unwrap(), 1),
            ]),
            "the days of [2024-01-02, 2024-01-04) and no other"
        );
        assert!(!counts.daily_unavailable);
    }

    let absent = World::new("repair-counts-absent");
    let loaded = absent.load(true);
    let counts = counts_of(&absent, &loaded, false)
        .expect("an absent table is counted")
        .expect("a table destination counts");
    assert_eq!(counts.total_rows, 0);
    assert!(counts.days.is_empty());

    let world = World::new("repair-counts-text");
    let loaded = world.load_with(
        true,
        json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "updated_at": {"type": "string"}
        }),
    );
    succeeded(world.run_days(&loaded, "run-1", &source_days()));
    assert_eq!(world.items().len(), 4);
    let counts = counts_of(&world, &loaded, true)
        .expect("a key repair is counted")
        .expect("a table destination counts");
    assert_eq!(counts.total_rows, 4);
    assert!(counts.days.is_empty());
    assert!(
        counts.daily_unavailable,
        "the text column cannot be grouped by day"
    );
    assert_eq!(
        counts_of(&world, &loaded, false),
        Err("repair_cursor_column_unsupported"),
        "a replace needs a cursor column the destination can group by day"
    );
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
    let tables: Vec<(String, ExternalTableRef)> = names
        .iter()
        .map(|name| {
            (
                json!([null, name]).to_string(),
                ExternalTableRef {
                    project: "dev".to_owned(),
                    dataset: "analytics".to_owned(),
                    table: (*name).to_owned(),
                },
            )
        })
        .collect();
    world
        .runtime()
        .rename_contract_columns(ContractRenameRequest {
            loaded,
            secrets: &mut NoSecrets,
            control_database: None,
            tables: &tables,
            renames: RENAMES,
            dry_run,
        })
}

/// A table of the target schema that carries `columns`, all of one type, and an owner's mark.
fn put_table(world: &World, name: &str, columns: &[&str]) {
    let kind = Catalog {
        data_type: "character varying".to_owned(),
        length: Some(65535),
        numeric: None,
    };
    world.state.lock().unwrap().warehouse.tables.insert(
        name.to_owned(),
        Table {
            columns: columns.iter().map(|column| (*column).to_owned()).collect(),
            types: vec![kind; columns.len()],
            comment: Some("owner".to_owned()),
            rows: Vec::new(),
        },
    );
}

fn columns_of(world: &World, name: &str) -> Vec<String> {
    world.table(name).columns
}

/// The statements of a migration since `before` that were sent as a batch.
fn batches(world: &World, before: usize) -> Vec<String> {
    world
        .statements_from(before)
        .into_iter()
        .filter(|statement| statement.starts_with("BATCH\n"))
        .collect()
}

fn rename_statement(table: &str) -> String {
    format!(
        "ALTER TABLE \"analytics\".\"{table}\" RENAME COLUMN \"{RETIRED_PAYLOAD_COLUMN}\" TO \"{PAYLOAD_COLUMN}\""
    )
}

fn report_of(table: &str, renamed: bool, missing: bool) -> TableRename {
    TableRename {
        stream: json!([null, table]).to_string(),
        table: format!("\"analytics\".\"{table}\""),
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
    assert_eq!(
        batches(&world, before),
        [format!("BATCH\n{}", rename_statement("items"))]
    );
    assert_eq!(
        columns_of(&world, "items"),
        ["id", PAYLOAD_COLUMN, "name"],
        "the column keeps its place"
    );
}

#[test]
fn every_table_is_read_first_and_all_renames_go_in_one_batch_in_the_order_of_the_streams() {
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
    assert_eq!(
        statements.len(),
        7,
        "two reads of each table, then the batch"
    );
    assert!(
        statements[..6]
            .iter()
            .all(|statement| statement.starts_with("SELECT "))
    );
    assert_eq!(
        statements[6],
        format!(
            "BATCH\n{}\n{}\n{}",
            rename_statement("items"),
            rename_statement("children"),
            rename_statement("files")
        )
    );
}

#[test]
fn a_dry_run_reads_the_tables_and_sends_no_batch() {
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
    assert!(batches(&world, before).is_empty());
    assert_eq!(columns_of(&world, "items"), ["id", RETIRED_PAYLOAD_COLUMN]);
}

#[test]
fn a_second_run_leaves_the_renamed_tables_alone_and_sends_no_batch() {
    let world = World::new("migrate-twice");
    let loaded = world.load(true);
    put_table(&world, "items", &["id", RETIRED_PAYLOAD_COLUMN]);
    migrate(&world, &loaded, &["items"], false).unwrap();
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items"], false).unwrap();
    assert_eq!(report, vec![report_of("items", false, false)]);
    assert!(batches(&world, before).is_empty());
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
    assert!(batches(&world, before).is_empty());
}

#[test]
fn a_table_that_does_not_exist_is_reported_missing_and_the_others_are_still_renamed() {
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
    assert_eq!(
        batches(&world, before),
        [format!("BATCH\n{}", rename_statement("children"))]
    );

    // Nothing to rename and no table at all: no batch.
    let before = world.sent();
    let report = migrate(&world, &loaded, &["items"], false).unwrap();
    assert_eq!(report, vec![report_of("items", false, true)]);
    assert!(batches(&world, before).is_empty());
}

#[test]
fn a_table_with_both_columns_is_refused_before_any_batch_is_sent() {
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
    assert!(batches(&world, before).is_empty());
    assert_eq!(columns_of(&world, "items"), ["id", RETIRED_PAYLOAD_COLUMN]);
    assert_eq!(
        migrate(&world, &loaded, &["items", "children"], true),
        Err("migrate_columns_conflict")
    );
}

#[test]
fn a_refused_batch_fails_with_storage_failed_and_renames_no_table_until_it_is_run_again() {
    let world = World::new("migrate-refused");
    let loaded = world.load(true);
    for name in ["items", "children", "files"] {
        put_table(&world, name, &["id", RETIRED_PAYLOAD_COLUMN]);
    }
    world.state.lock().unwrap().refuse = Some("\"children\"".to_owned());
    let before = world.sent();
    let failed = migrate(&world, &loaded, &["items", "children", "files"], false);
    assert_eq!(failed, Err("storage_failed"));
    assert_eq!(batches(&world, before).len(), 1);
    // The batch is one transaction: no table is half renamed.
    for name in ["items", "children", "files"] {
        assert_eq!(columns_of(&world, name), ["id", RETIRED_PAYLOAD_COLUMN]);
    }

    world.state.lock().unwrap().refuse = None;
    let report = migrate(&world, &loaded, &["items", "children", "files"], false).unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", true, false),
            report_of("children", true, false),
            report_of("files", true, false),
        ]
    );
    for name in ["items", "children", "files"] {
        assert_eq!(columns_of(&world, name), ["id", PAYLOAD_COLUMN]);
    }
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
            if column == PAYLOAD_COLUMN {
                *column = RETIRED_PAYLOAD_COLUMN.to_owned();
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
            .all(|statement| !statement.contains("ALTER TABLE")),
        "the run changes no column of the migrated table"
    );
}
