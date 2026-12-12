//! The control table in the target schema and the session that reaches it.
//!
//! The table holds the commit pointer, the run receipts and the other control records of the
//! shared commit protocol, one row per record: `path`, `generation`, `bytes` (base64 text) and
//! `updated_at`. Every statement that carries a path or bytes binds them as parameters. The one
//! exception is the publication transaction: the SQL API accepts no bound parameter in a request
//! of several statements, so that request carries base64 text and checked paths as literals,
//! which hold no character a string literal treats specially.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, VersionedObject,
};
use runnel_core::digest::sha256_hex;

use crate::columns::DescribedColumn;
use crate::planner::{BindParam, quote_ident};
use crate::sql_api::{SnowflakeHttpPort, SqlApiConfig, SqlApiError, execute_statement};

pub(crate) const IO: Duration = Duration::from_secs(30);
pub(crate) const STORAGE: CommitError = CommitError::StoreFailure;
/// The control table of the shared commit protocol, in the target schema.
pub const OBJECTS: &str = "runnel_control_objects";
/// The comment of a control table this destination made.
const OBJECTS_COMMENT: &str = "runnel-snowflake-control-v1";

pub(crate) type Result<T> = std::result::Result<T, CommitError>;
pub(crate) type Rows = Vec<Vec<Option<String>>>;
pub(crate) type Transport = Box<dyn SnowflakeHttpPort + Send>;
pub(crate) type Shared = Arc<Mutex<Session>>;

/// One authenticated route to the SQL API. Every statement is a request of its own.
pub(crate) struct Session {
    http: Transport,
    cfg: SqlApiConfig,
}

impl Session {
    pub fn new(http: Transport, cfg: SqlApiConfig) -> Self {
        Self { http, cfg }
    }

    fn bounded(&self, timeout: Duration) -> SqlApiConfig {
        let mut cfg = self.cfg.clone();
        let interval = cfg.poll_interval.as_millis().max(1);
        cfg.max_polls = usize::try_from(timeout.as_millis() / interval)
            .unwrap_or(usize::MAX)
            .max(1);
        cfg
    }

    /// Run one statement with its values bound in the order of its placeholders.
    pub fn statement(
        &mut self,
        sql: &str,
        values: &[BindParam],
        timeout: Duration,
    ) -> std::result::Result<Rows, SqlApiError> {
        let bindings: BTreeMap<String, BindParam> = values
            .iter()
            .enumerate()
            .map(|(index, value)| ((index + 1).to_string(), value.clone()))
            .collect();
        let cfg = self.bounded(timeout);
        let request = uuid::Uuid::new_v4().to_string();
        execute_statement(
            self.http.as_mut(),
            &cfg,
            sql,
            1,
            (!bindings.is_empty()).then_some(&bindings),
            &request,
            false,
            chrono::Utc::now().timestamp(),
        )
        .map(Option::unwrap_or_default)
    }

    /// Run several statements as one request, which is the only way the SQL API keeps them in one
    /// transaction. The request stops at the first statement that fails.
    pub fn request(
        &mut self,
        statements: &[String],
        timeout: Duration,
    ) -> std::result::Result<(), SqlApiError> {
        let cfg = self.bounded(timeout);
        let request = uuid::Uuid::new_v4().to_string();
        execute_statement(
            self.http.as_mut(),
            &cfg,
            &statements.join(";\n"),
            statements.len(),
            None,
            &request,
            false,
            chrono::Utc::now().timestamp(),
        )
        .map(|_| ())
    }

    pub fn query(&mut self, sql: &str, values: &[BindParam], timeout: Duration) -> Result<Rows> {
        self.statement(sql, values, timeout).map_err(|_| STORAGE)
    }

    fn information_schema(&self, view: &str) -> Result<String> {
        Ok(format!(
            "{}.INFORMATION_SCHEMA.{view}",
            quote_ident(&self.cfg.database).map_err(|_| STORAGE)?
        ))
    }

    /// The comment of a table of the target schema, or `None` when no such table exists. A table
    /// without a comment answers an empty comment.
    pub fn table_comment(&mut self, name: &str, timeout: Duration) -> Result<Option<String>> {
        let sql = format!(
            "SELECT \"COMMENT\" FROM {} WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            self.information_schema("TABLES")?
        );
        let schema = self.cfg.schema.clone();
        let rows = self.query(
            &sql,
            &[BindParam::text(schema), BindParam::text(name)],
            timeout,
        )?;
        match rows.as_slice() {
            [] => Ok(None),
            [row] => Ok(Some(row.first().cloned().flatten().unwrap_or_default())),
            _ => Err(CommitError::InvalidPreparedOutput),
        }
    }

    /// The columns of a table of the target schema, in the table's order.
    pub fn table_columns(&mut self, name: &str, timeout: Duration) -> Result<Vec<DescribedColumn>> {
        let sql = format!(
            "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE FROM {} WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
            self.information_schema("COLUMNS")?
        );
        let schema = self.cfg.schema.clone();
        let rows = self.query(
            &sql,
            &[BindParam::text(schema), BindParam::text(name)],
            timeout,
        )?;
        rows.into_iter()
            .map(|row| {
                let cell = |index: usize| row.get(index).cloned().flatten();
                let number = |index: usize| cell(index).and_then(|text| text.parse::<u32>().ok());
                Ok(DescribedColumn {
                    name: cell(0).ok_or(STORAGE)?,
                    data_type: cell(1).ok_or(STORAGE)?,
                    precision: number(2),
                    scale: number(3),
                })
            })
            .collect()
    }

    /// `"DATABASE"."SCHEMA"."name"`.
    pub fn qualified(&self, name: &str) -> Result<String> {
        crate::planner::qualified_table(&self.cfg.database, &self.cfg.schema, name)
            .map_err(|_| CommitError::InvalidPreparedOutput)
    }
}

/// The first cell of the first row as a count: what a DML statement answers.
fn affected(rows: &Rows) -> Option<u64> {
    rows.first()?.first()?.as_deref()?.parse().ok()
}

fn decode(text: &str) -> Result<Vec<u8>> {
    BASE64.decode(text).map_err(|_| STORAGE)
}

/// `text` as a string literal, for the publication request only. A text with a character outside
/// the base64 alphabet and the path characters is refused, so nothing in the literal can end it
/// or start an escape sequence.
fn literal(text: &str) -> Result<String> {
    if !text.is_empty()
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._/=+-".contains(&b))
    {
        Ok(format!("'{text}'"))
    } else {
        Err(CommitError::InvalidPreparedOutput)
    }
}

pub(crate) struct Control {
    pub db: Shared,
    /// The qualified name of the control table.
    pub table: String,
}

impl Control {
    /// Make sure the control table exists. Nothing is ever dropped, and a table of that name which
    /// this destination did not make is refused.
    pub fn open(db: Shared) -> Result<Self> {
        let table = {
            let mut session = db.lock().map_err(|_| STORAGE)?;
            let table = session.qualified(OBJECTS)?;
            if session.table_comment(OBJECTS, IO)?.is_none() {
                session.query(
                    &format!(
                        "CREATE TABLE IF NOT EXISTS {table} (\"path\" VARCHAR NOT NULL, \"generation\" NUMBER(20, 0) NOT NULL, \"bytes\" VARCHAR NOT NULL, \"updated_at\" TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()) COMMENT = '{OBJECTS_COMMENT}'"
                    ),
                    &[],
                    IO,
                )?;
            }
            if session.table_comment(OBJECTS, IO)?.as_deref() != Some(OBJECTS_COMMENT) {
                return Err(CommitError::InvalidPreparedOutput);
            }
            table
        };
        Ok(Self { db, table })
    }

    /// Reach a control table a run already made. Nothing is created: a schema without the table is
    /// `None`.
    pub fn open_existing(db: Shared) -> Result<Option<Self>> {
        let (comment, table) = {
            let mut session = db.lock().map_err(|_| STORAGE)?;
            (
                session.table_comment(OBJECTS, IO)?,
                session.qualified(OBJECTS)?,
            )
        };
        match comment.as_deref() {
            None => Ok(None),
            Some(OBJECTS_COMMENT) => Ok(Some(Self { db, table })),
            Some(_) => Err(CommitError::InvalidPreparedOutput),
        }
    }

    pub fn publisher(&self) -> Self {
        Self {
            db: self.db.clone(),
            table: self.table.clone(),
        }
    }

    fn query(&self, sql: &str, values: &[BindParam], timeout: Duration) -> Result<Rows> {
        self.db
            .lock()
            .map_err(|_| STORAGE)?
            .query(sql, values, timeout)
    }

    /// Insert a row unless the path exists, and answer how many rows the statement inserted.
    ///
    /// Snowflake does not enforce a primary key on a standard table, and an `INSERT` is not held
    /// back by the lock that `UPDATE`, `DELETE` and `MERGE` take. Two writers that both saw the
    /// path absent can therefore both insert it. The statement alone proves nothing; [`claim`]
    /// checks the outcome afterwards.
    ///
    /// [`claim`]: Self::claim
    fn insert_absent(&self, path: &str, bytes: &[u8], timeout: Duration) -> Result<Rows> {
        self.query(
            &format!(
                "MERGE INTO {} AS t USING (SELECT ? AS \"path\", ? AS \"bytes\") AS s ON t.\"path\" = s.\"path\" WHEN NOT MATCHED THEN INSERT (\"path\", \"generation\", \"bytes\") VALUES (s.\"path\", 1, s.\"bytes\")",
                self.table
            ),
            &[BindParam::text(path), BindParam::text(BASE64.encode(bytes))],
            timeout,
        )
    }

    /// Insert a row unless the path exists, and prove that this writer is the only one that
    /// created it.
    ///
    /// The row is inserted, and the rows of the path are counted after the insert has committed.
    /// Of two writers that raced, each counts after its own insert, so at least one of them counts
    /// both rows (the later insert cannot have been missed by the later count). A writer that
    /// counts more than one row removes the rows that carry its own bytes and reports that it did
    /// not create the path. Both may back off: that leaves the path absent for a retry, and never
    /// leaves two rows that every later read would refuse.
    ///
    /// `Ok(true)` means this writer's row is the only row of the path.
    fn claim(&self, path: &str, bytes: &[u8], timeout: Duration) -> Result<bool> {
        let rows = self.insert_absent(path, bytes, timeout)?;
        match affected(&rows) {
            Some(0) => return Ok(false),
            Some(1) => {}
            // A statement that answers no count may or may not have inserted: the caller decides
            // from the state, and the row stays as it is.
            _ => return Err(CommitError::OutcomeUnknown),
        }
        let counted = self.query(
            &format!("SELECT COUNT(*) FROM {} WHERE \"path\" = ?", self.table),
            &[BindParam::text(path)],
            timeout,
        )?;
        match affected(&counted) {
            Some(1) => Ok(true),
            Some(0) => Ok(false),
            Some(_) => {
                self.query(
                    &format!(
                        "DELETE FROM {} WHERE \"path\" = ? AND \"bytes\" = ?",
                        self.table
                    ),
                    &[BindParam::text(path), BindParam::text(BASE64.encode(bytes))],
                    timeout,
                )?;
                Ok(false)
            }
            None => Err(CommitError::OutcomeUnknown),
        }
    }
}

impl CommitControlPort for Control {
    fn read(&mut self, path: &str, timeout: Duration) -> Result<Option<VersionedObject>> {
        let rows = self.query(
            &format!(
                "SELECT \"generation\", \"bytes\" FROM {} WHERE \"path\" = ?",
                self.table
            ),
            &[BindParam::text(path)],
            timeout,
        )?;
        match rows.as_slice() {
            [] => Ok(None),
            [row] => {
                let generation = row
                    .first()
                    .and_then(|cell| cell.as_deref())
                    .and_then(|text| text.parse::<u64>().ok())
                    .ok_or(STORAGE)?;
                let bytes = decode(row.get(1).and_then(|cell| cell.as_deref()).ok_or(STORAGE)?)?;
                Ok(Some(VersionedObject { bytes, generation }))
            }
            // The table has no enforced key: two rows of one path mean the store is damaged.
            _ => Err(CommitError::InvalidPointer),
        }
    }

    fn create_immutable(&mut self, path: &str, bytes: Vec<u8>, timeout: Duration) -> Result<u64> {
        // Idempotent for the same bytes, so the retry of a write whose answer was lost finds its
        // own record. A record that exists with other bytes is never replaced. When two writers
        // raced for the path, the one that finds a second row backs off and reads what remains.
        self.claim(path, &bytes, timeout)?;
        match self.read(path, timeout)? {
            Some(stored) if stored.bytes == bytes => Ok(stored.generation),
            _ => Err(CommitError::ConcurrentModification),
        }
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>> {
        let limit = max_objects.saturating_add(1);
        let rows = self.query(
            &format!(
                "SELECT \"path\", \"generation\", DATE_PART(EPOCH_MICROSECOND, \"updated_at\"), LENGTH(BASE64_DECODE_BINARY(\"bytes\")) FROM {} WHERE STARTSWITH(\"path\", ?) ORDER BY \"path\" LIMIT {limit}",
                self.table
            ),
            &[BindParam::text(prefix)],
            timeout,
        )?;
        if rows.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        rows.into_iter()
            .map(|row| {
                let cell = |index: usize| row.get(index).cloned().flatten().ok_or(STORAGE);
                Ok(ListedObject {
                    path: cell(0)?,
                    generation: cell(1)?.parse().map_err(|_| STORAGE)?,
                    updated_at: chrono::DateTime::from_timestamp_micros(
                        cell(2)?.parse().map_err(|_| STORAGE)?,
                    )
                    .ok_or(STORAGE)?,
                    bytes: cell(3)?.parse().map_err(|_| STORAGE)?,
                })
            })
            .collect()
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool> {
        let rows = self.query(
            &format!(
                "DELETE FROM {} WHERE \"path\" = ? AND \"generation\" = ?",
                self.table
            ),
            &[
                BindParam::text(path),
                BindParam::fixed(i64::try_from(generation).map_err(|_| STORAGE)?),
            ],
            timeout,
        )?;
        // `DELETE` answers the rows it removed, in the same statement that matched them. A
        // count that is not 0 or 1 means the path holds more rows than the store allows.
        match affected(&rows) {
            Some(0) => Ok(false),
            Some(1) => Ok(true),
            Some(_) => Err(CommitError::InvalidPointer),
            None => Err(CommitError::OutcomeUnknown),
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult> {
        match expected {
            Some(expected) if expected < i64::MAX as u64 => {
                // `UPDATE` takes the table's lock: of two writers that saw one generation, the
                // second waits and then matches no row. The statement answers the rows it
                // changed, so the answer says whether this write moved the row. A later look at
                // the row could not: another writer may have moved it on again.
                let rows = self.query(
                    &format!(
                        "UPDATE {} SET \"bytes\" = ?, \"generation\" = \"generation\" + 1, \"updated_at\" = CURRENT_TIMESTAMP() WHERE \"path\" = ? AND \"generation\" = ?",
                        self.table
                    ),
                    &[
                        BindParam::text(BASE64.encode(&bytes)),
                        BindParam::text(path),
                        BindParam::fixed(expected as i64),
                    ],
                    timeout,
                )?;
                match affected(&rows) {
                    Some(1) => Ok(CasResult::Written {
                        generation: expected + 1,
                    }),
                    Some(0) => Ok(CasResult::Conflict),
                    // Two rows moved: the path was duplicated and the store is damaged.
                    Some(_) => Err(CommitError::InvalidPointer),
                    // No count: the write may or may not have applied. The caller reads the
                    // record and decides, and this store does not guess.
                    None => Err(CommitError::OutcomeUnknown),
                }
            }
            Some(_) => Err(CommitError::InvalidPointer),
            None => Ok(if self.claim(path, &bytes, timeout)? {
                CasResult::Written { generation: 1 }
            } else {
                CasResult::Conflict
            }),
        }
    }
}

/// A control store that records the writes of a publication instead of sending them. The reads
/// go to the table. The recorded writes become statements of the publication transaction, so the
/// pointer, the receipt and the rows commit together or not at all.
pub(crate) struct Planned<'a> {
    inner: &'a mut Control,
    pub creates: Vec<(String, Vec<u8>)>,
    pub swap: Option<(String, u64, Vec<u8>)>,
}

impl<'a> Planned<'a> {
    pub fn new(inner: &'a mut Control) -> Self {
        Self {
            inner,
            creates: Vec::new(),
            swap: None,
        }
    }
}

impl CommitControlPort for Planned<'_> {
    fn read(&mut self, path: &str, timeout: Duration) -> Result<Option<VersionedObject>> {
        if let Some((_, bytes)) = self.creates.iter().find(|(created, _)| created == path) {
            return Ok(Some(VersionedObject {
                bytes: bytes.clone(),
                generation: 1,
            }));
        }
        self.inner.read(path, timeout)
    }

    fn create_immutable(&mut self, path: &str, bytes: Vec<u8>, timeout: Duration) -> Result<u64> {
        match self.read(path, timeout)? {
            Some(stored) if stored.bytes == bytes => Ok(stored.generation),
            Some(_) => Err(CommitError::ConcurrentModification),
            None => {
                self.creates.push((path.to_owned(), bytes));
                Ok(1)
            }
        }
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>> {
        self.inner.list_objects(prefix, max_objects, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult> {
        let expected = expected
            .filter(|generation| *generation < i64::MAX as u64)
            .ok_or(CommitError::InvalidPointer)?;
        if self.swap.is_some() {
            return Err(CommitError::InvalidPreparedOutput);
        }
        self.swap = Some((path.to_owned(), expected, bytes));
        Ok(CasResult::Written {
            generation: expected + 1,
        })
    }
}

/// One stream's move from its staging table into its target, inside the publication.
pub(crate) struct Move {
    /// Qualified names.
    pub target: String,
    pub stage: String,
    /// The quoted column names, joined by commas.
    pub columns: String,
    /// Replace the rows of the target instead of adding to them.
    pub overwrite: bool,
}

/// A statement that fails with a division by zero unless `condition` holds.
fn guard(condition: &str) -> String {
    format!("SELECT 1 / IFF({condition}, 1, 0)")
}

/// The statements of the publication transaction, in order.
///
/// 1. `BEGIN`.
/// 2. The pointer moves from the generation this run was leased at, in an `UPDATE` that takes the
///    control table's lock for the rest of the transaction.
/// 3. A guard that fails with a division by zero unless the pointer path holds one row and that
///    row holds exactly this run's bytes. A failed statement ends the request before `COMMIT`, so a run that lost its
///    lease changes nothing.
/// 4. The receipt and any other recorded record, each followed by the same kind of guard.
/// 5. For each stream, the rows: an overwrite deletes the old rows and inserts the staged ones,
///    an append inserts. Both are DML, so a reader sees the old rows until `COMMIT`. Each carries
///    the guard's condition too and changes nothing when it does not hold.
/// 6. The guards again, so a second row of the pointer or of a record that became visible
///    during the transaction stops it before `COMMIT`.
/// 7. `COMMIT`.
pub(crate) fn publication_statements(
    control: &str,
    swap: &(String, u64, Vec<u8>),
    creates: &[(String, Vec<u8>)],
    moves: &[Move],
) -> Result<Vec<String>> {
    publication_with(control, swap, creates, |fenced| {
        let mut statements = Vec::new();
        for step in moves {
            if step.overwrite {
                statements.push(format!("DELETE FROM {} WHERE {fenced}", step.target));
            }
            statements.push(format!(
                "INSERT INTO {} ({columns}) SELECT {columns} FROM {} WHERE {fenced}",
                step.target,
                step.stage,
                columns = step.columns
            ));
        }
        Ok(statements)
    })
}

/// The statements of a publication transaction whose data statements `body` builds. `body` is given
/// the condition that holds only while the pointer row is exactly the expected one, and returns the
/// statements that change data; each of them carries the condition, so that a statement of a run
/// that lost its lease changes nothing.
pub(crate) fn publication_with(
    control: &str,
    swap: &(String, u64, Vec<u8>),
    creates: &[(String, Vec<u8>)],
    body: impl FnOnce(&str) -> Result<Vec<String>>,
) -> Result<Vec<String>> {
    let (path, expected, bytes) = swap;
    let path = literal(path)?;
    let encoded = BASE64.encode(bytes);
    let next = expected.checked_add(1).ok_or(CommitError::InvalidPointer)?;
    let digest = sha256_hex(encoded.as_bytes());
    // The rows of a path are exactly one, and that one is the expected row. A path that holds a
    // second row, which an unenforced key allows, fails the guard instead of passing it.
    let exactly = |path: &str, generation: u64, digest: &str| {
        format!(
            "(SELECT COUNT(*) FROM {control} WHERE \"path\" = {path}) = 1 AND (SELECT COUNT(*) FROM {control} WHERE \"path\" = {path} AND \"generation\" = {generation} AND SHA2(\"bytes\", 256) = '{digest}') = 1"
        )
    };
    let fenced = exactly(&path, next, &digest);
    let mut statements = vec![
        "BEGIN".to_owned(),
        format!(
            "UPDATE {control} SET \"bytes\" = {}, \"generation\" = \"generation\" + 1, \"updated_at\" = CURRENT_TIMESTAMP() WHERE \"path\" = {path} AND \"generation\" = {expected}",
            literal(&encoded)?
        ),
        guard(&fenced),
    ];
    for (created, bytes) in creates {
        let created = literal(created)?;
        let encoded = BASE64.encode(bytes);
        statements.push(format!(
            "INSERT INTO {control} (\"path\", \"generation\", \"bytes\") SELECT {created}, 1, {} WHERE NOT EXISTS (SELECT 1 FROM {control} WHERE \"path\" = {created})",
            literal(&encoded)?
        ));
        statements.push(guard(&exactly(
            &created,
            1,
            &sha256_hex(encoded.as_bytes()),
        )));
    }
    statements.extend(body(&fenced)?);
    // The last look before the commit: the pointer and every record are still the single expected
    // rows, after the rows of the streams moved.
    statements.push(guard(&fenced));
    for (created, bytes) in creates {
        statements.push(guard(&exactly(
            &literal(created)?,
            1,
            &sha256_hex(BASE64.encode(bytes).as_bytes()),
        )));
    }
    statements.push("COMMIT".to_owned());
    Ok(statements)
}

/// Whether a failed request certainly did not apply. Anything else (no answer, a timeout, a
/// server error) leaves the outcome unknown, and the receipt decides on the next look.
pub(crate) fn certainly_failed(error: &SqlApiError) -> bool {
    matches!(
        error,
        SqlApiError::ExecutionFailed { status, .. }
            if (400..500).contains(status) && !matches!(status, 408 | 429)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::SnowflakeAuth;
    use crate::sql_api::{SqlApiHttpResponse, SqlApiMethod};
    use serde_json::json;

    type Log = Arc<Mutex<Vec<(String, Vec<String>)>>>;
    type Answer = Box<dyn FnMut(&str, &[String]) -> Rows + Send>;

    /// Answers every statement from a function of its text and bound values, and records it.
    struct Scripted {
        answer: Answer,
        log: Log,
    }

    impl SnowflakeHttpPort for Scripted {
        fn send(
            &mut self,
            _: SqlApiMethod,
            _: &str,
            _: &[(String, String)],
            body: Option<&str>,
        ) -> std::result::Result<SqlApiHttpResponse, SqlApiError> {
            let body: serde_json::Value = serde_json::from_str(body.unwrap()).unwrap();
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
            self.log.lock().unwrap().push((sql.clone(), bound.clone()));
            let data = (self.answer)(&sql, &bound);
            Ok(SqlApiHttpResponse {
                status: 200,
                body: json!({"code": "090001", "message": "ok", "data": data}).to_string(),
            })
        }
    }

    fn control_with(
        answer: impl FnMut(&str, &[String]) -> Rows + Send + 'static,
    ) -> (Control, Log) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let transport = Scripted {
            answer: Box::new(answer),
            log: log.clone(),
        };
        let cfg = SqlApiConfig {
            base_url: "https://myorg-myaccount.snowflakecomputing.com".into(),
            database: "DB".into(),
            schema: "RAW".into(),
            warehouse: None,
            role: None,
            auth: SnowflakeAuth::OAuth { token: "t".into() },
            poll_interval: Duration::from_millis(1),
            max_polls: 1,
        };
        let db = Arc::new(Mutex::new(Session::new(Box::new(transport), cfg)));
        (
            Control {
                db,
                table: "\"DB\".\"RAW\".\"runnel_control_objects\"".into(),
            },
            log,
        )
    }

    fn cells(rows: &[&[&str]]) -> Rows {
        rows.iter()
            .map(|row| row.iter().map(|cell| Some((*cell).to_owned())).collect())
            .collect()
    }

    const TIMEOUT: Duration = Duration::from_secs(1);

    /// An `UPDATE` that answers no count while another writer moves the row on again: the row
    /// read afterwards is two generations past the expected one. The write may have landed, and
    /// the store must say so instead of reading the row and calling the write a conflict.
    #[test]
    fn an_update_without_a_count_is_unknown_even_when_the_row_moved_on() {
        let (mut control, log) = control_with(|sql, _| {
            if sql.starts_with("UPDATE ") {
                Vec::new()
            } else {
                cells(&[&["3", "b3RoZXI="]])
            }
        });
        let result = control.compare_and_swap("p", Some(1), b"mine".to_vec(), TIMEOUT);
        assert_eq!(result, Err(CommitError::OutcomeUnknown));
        assert_eq!(log.lock().unwrap().len(), 1, "the row is not read back");
    }

    #[test]
    fn an_update_that_moved_two_rows_is_a_damaged_store_and_not_a_conflict() {
        let (mut control, _) = control_with(|_, _| cells(&[&["2", "0"]]));
        let result = control.compare_and_swap("p", Some(1), b"mine".to_vec(), TIMEOUT);
        assert_eq!(result, Err(CommitError::InvalidPointer));
    }

    #[test]
    fn a_delete_that_removed_two_rows_is_not_a_success() {
        let (mut control, _) = control_with(|_, _| cells(&[&["2"]]));
        assert_eq!(
            control.delete_object_generation("p", 1, TIMEOUT),
            Err(CommitError::InvalidPointer)
        );
        let (mut control, _) = control_with(|_, _| Vec::new());
        assert_eq!(
            control.delete_object_generation("p", 1, TIMEOUT),
            Err(CommitError::OutcomeUnknown)
        );
    }

    /// Both writers inserted the absent path. This writer counts two rows after its insert, so it
    /// takes out the rows that carry its bytes and reports a conflict. Nothing reports a write.
    #[test]
    fn a_writer_that_finds_a_second_row_of_a_new_path_backs_off() {
        let (mut control, log) = control_with(|sql, _| {
            if sql.starts_with("MERGE ") || sql.starts_with("SELECT COUNT(*)") {
                cells(&[&[if sql.starts_with("MERGE ") { "1" } else { "2" }]])
            } else {
                cells(&[&["1"]])
            }
        });
        let result = control.compare_and_swap("p", None, b"mine".to_vec(), TIMEOUT);
        assert_eq!(result, Ok(CasResult::Conflict));
        let log = log.lock().unwrap();
        let (sql, bound) = log.last().unwrap();
        assert!(sql.starts_with("DELETE FROM "), "{sql}");
        assert_eq!(bound, &["p".to_owned(), BASE64.encode(b"mine")]);
    }

    #[test]
    fn a_writer_that_is_alone_in_its_path_wrote() {
        let (mut control, _) = control_with(|_, _| cells(&[&["1"]]));
        let result = control.compare_and_swap("p", None, b"mine".to_vec(), TIMEOUT);
        assert_eq!(result, Ok(CasResult::Written { generation: 1 }));
    }

    #[test]
    fn the_publication_ends_with_the_guards_that_count_the_rows_of_a_path() {
        let statements = publication_statements(
            "\"T\"",
            &(
                "connections/c/commit-pointer.json".to_owned(),
                4,
                b"x".to_vec(),
            ),
            &[("outcomes/c/r/a.json".to_owned(), b"y".to_vec())],
            &[],
        )
        .unwrap();
        let before_commit = &statements[statements.len() - 3..];
        assert!(
            before_commit[0].starts_with("SELECT 1 / IFF("),
            "{before_commit:?}"
        );
        assert!(
            before_commit[1].starts_with("SELECT 1 / IFF("),
            "{before_commit:?}"
        );
        assert_eq!(before_commit[2], "COMMIT");
        assert!(
            statements
                .iter()
                .filter(|statement| statement.starts_with("SELECT 1 / IFF("))
                .all(
                    |statement| statement.contains("COUNT(*) FROM \"T\" WHERE \"path\" = '")
                        && statement.contains(") = 1 AND (SELECT COUNT(*)")
                ),
            "{statements:#?}"
        );
    }
}
