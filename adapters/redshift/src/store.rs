//! The control table in the target schema and the session that reaches it.
//!
//! The table holds the commit pointer, the run receipts and the other control records of the
//! shared commit protocol, one row per record: `path`, `generation`, `bytes` (base64 text) and
//! `updated_at`. Every statement sent on its own binds the path and the bytes as named
//! parameters. The one exception is the publication batch: `BatchExecuteStatement` takes no
//! parameter, so that request carries base64 text and checked paths as literals, which hold no
//! character a string literal treats specially.
//!
//! `BatchExecuteStatement` runs its statements as one transaction by default and rolls all of it
//! back when one fails. The publication relies on that: it carries no `BEGIN` and no `COMMIT`.
//!
//! The service enforces no key on this table, and under snapshot isolation two transactions that
//! both read the table, find a path absent and insert it, both commit. So every write to the
//! control table is one batch that takes `LOCK TABLE` first, before any read of the table, and
//! carries its own guard: a competing writer waits for the commit of the one before it, then reads
//! the table as that commit left it. The outcome of a compare-and-swap or a delete is what the
//! batch itself reports, not a second query that a later write could have changed.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, VersionedObject,
};
use runnel_core::digest::sha256_hex;
use runnel_core::sources::failure::note_code;
use runnel_s3_client::credentials::CredentialsProvider;
use serde_json::Value;

use crate::columns::{CatalogType, Column, column_definitions};
use crate::data_api::{
    DataApiConfig, DataApiError, PollState, RedshiftHttpPort, SqlParameter, cancel_statement,
    describe_statement, execute_statement, get_statement_result, submit_batch, wait_for_statement,
};
use crate::planner::{qualified_table, quote_ident};

pub(crate) const IO: Duration = Duration::from_secs(30);
pub(crate) const STORAGE: CommitError = CommitError::StoreFailure;
/// The component named in a failure line.
pub(crate) const COMPONENT: &str = "redshift";
/// The control table of the shared commit protocol, in the target schema. A stream table cannot
/// take this name: names that start with `_runnel_` are refused.
pub const OBJECTS: &str = "_runnel_control_objects";
/// The columns of the control table, in order, with the types the catalog reports for them. A
/// table of that name with other columns, in another order or under other types, is not one this
/// destination made, and it is refused.
const OBJECTS_COLUMNS: [(&str, CatalogType); 4] = [
    ("path", varchar(1024)),
    ("generation", plain("bigint")),
    ("bytes", varchar(65_535)),
    ("updated_at", plain("timestamp without time zone")),
];

const fn varchar(length: u32) -> CatalogType {
    CatalogType {
        data_type: "character varying",
        length: Some(length),
        numeric: None,
    }
}

const fn plain(data_type: &'static str) -> CatalogType {
    CatalogType {
        data_type,
        length: None,
        numeric: None,
    }
}
/// The most statements one `BatchExecuteStatement` takes.
pub const MAX_BATCH_STATEMENTS: usize = 40;
/// The most bytes of SQL one statement of a batch is kept under: the service takes 100 KB.
pub(crate) const MAX_STATEMENT_BYTES: usize = 100_000;
/// The most characters a control record holds as base64 text.
const MAX_RECORD_CHARS: usize = 65_535;

pub(crate) type Result<T> = std::result::Result<T, CommitError>;
pub(crate) type Rows = Vec<Vec<Option<String>>>;
pub(crate) type Transport = Box<dyn RedshiftHttpPort + Send>;
pub(crate) type Shared = Arc<Mutex<Session>>;

/// Whether a failed request leaves its outcome unknown: no answer, a timeout, a server error. The
/// statement may still be running, and the receipt decides on the next look.
pub(crate) fn outcome_unknown(error: &DataApiError) -> bool {
    matches!(
        error,
        DataApiError::Transport(_)
            | DataApiError::Timeout
            | DataApiError::ExecutionFailed {
                status: 429 | 500..=599,
                ..
            }
    )
}

/// One authenticated route to the Data API. Every statement is a request of its own.
pub(crate) struct Session {
    http: Transport,
    creds: Arc<dyn CredentialsProvider>,
    cfg: DataApiConfig,
    schema: String,
    /// The id of the last batch this session submitted, until the service has said how it ended.
    /// A batch whose poll timed out may still be running; the id is how it is asked about.
    in_flight: Option<String>,
}

/// How the service says a batch that was in flight ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settled {
    /// The batch finished: its transaction committed.
    Committed,
    /// The batch failed or was aborted: the transaction rolled back, and nothing it held remains.
    RolledBack,
    /// The service did not say, or the batch could not be stopped. It may still be running.
    Unknown,
}

/// One column of a table as the catalog reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Described {
    pub name: String,
    pub data_type: String,
    pub length: Option<u32>,
    pub numeric: Option<(u32, u32)>,
}

impl Described {
    fn matches(&self, name: &str, expected: &CatalogType) -> bool {
        self.name == name
            && self.data_type == expected.data_type
            && (expected.length.is_none() || self.length == expected.length)
            && (expected.numeric.is_none() || self.numeric == expected.numeric)
    }
}

/// A table of the target schema as the service reports it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Inspected {
    /// The columns in their order; empty when the table is absent.
    pub columns: Vec<Described>,
    /// The comment of the table: the mark of the connection and stream that own it.
    pub comment: Option<String>,
}

impl Inspected {
    pub fn is_absent(&self) -> bool {
        self.columns.is_empty()
    }

    /// Whether the table holds exactly these columns, in this order, under these types.
    pub fn holds<'a>(&self, expected: impl IntoIterator<Item = (&'a str, CatalogType)>) -> bool {
        let expected: Vec<(&str, CatalogType)> = expected.into_iter().collect();
        self.columns.len() == expected.len()
            && self
                .columns
                .iter()
                .zip(&expected)
                .all(|(found, (name, kind))| found.matches(name, kind))
    }
}

fn parameter(name: &str, value: impl Into<String>) -> SqlParameter {
    SqlParameter {
        name: name.to_owned(),
        value: value.into(),
    }
}

/// The text of one cell of a result row, or `None` for a null.
fn cell_text(cell: &Value) -> Option<String> {
    if cell.get("isNull").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    ["stringValue", "longValue", "doubleValue", "booleanValue"]
        .into_iter()
        .find_map(|key| cell.get(key))
        .map(|value| match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        })
}

impl Session {
    pub fn new(
        http: Transport,
        creds: Arc<dyn CredentialsProvider>,
        cfg: DataApiConfig,
        schema: String,
    ) -> Self {
        Self {
            http,
            creds,
            cfg,
            schema,
            in_flight: None,
        }
    }

    fn bounded(&self, timeout: Duration) -> DataApiConfig {
        let mut cfg = self.cfg.clone();
        cfg.poll_timeout = timeout;
        cfg
    }

    fn token() -> String {
        crate::planner::client_token_for_run(&uuid::Uuid::new_v4().to_string())
    }

    /// Run one statement that has no result set, with its named parameters.
    pub fn execute(
        &mut self,
        sql: &str,
        parameters: &[SqlParameter],
        timeout: Duration,
    ) -> std::result::Result<String, DataApiError> {
        let cfg = self.bounded(timeout);
        execute_statement(
            self.http.as_mut(),
            &cfg,
            self.creds.as_ref(),
            sql,
            parameters,
            &Self::token(),
            chrono::Utc::now().timestamp(),
        )
    }

    /// Run several statements as one request, which the service runs as one transaction.
    ///
    /// The id of the batch is kept until the service has said how it ended. An error that leaves
    /// the outcome unknown (see [`outcome_unknown`]) leaves the id in place for
    /// [`Session::settle_batch`].
    pub fn batch(
        &mut self,
        sqls: &[String],
        timeout: Duration,
    ) -> std::result::Result<(), DataApiError> {
        let cfg = self.bounded(timeout);
        self.in_flight = None;
        let now = chrono::Utc::now().timestamp();
        let id = submit_batch(
            self.http.as_mut(),
            &cfg,
            self.creds.as_ref(),
            sqls,
            &Self::token(),
            now,
        )?;
        self.in_flight = Some(id.clone());
        let waited = wait_for_statement(self.http.as_mut(), &cfg, self.creds.as_ref(), &id, now);
        if !matches!(&waited, Err(error) if outcome_unknown(error)) {
            self.in_flight = None;
        }
        waited
    }

    /// Ask the service what became of the batch whose outcome was unknown. A batch that still
    /// runs is cancelled and then asked about again, so that nothing of it can land after the
    /// caller has decided it did not.
    pub fn settle_batch(&mut self, timeout: Duration) -> Settled {
        let Some(id) = self.in_flight.clone() else {
            return Settled::Unknown;
        };
        let cfg = self.bounded(timeout);
        let now = chrono::Utc::now().timestamp();
        let settled =
            match describe_statement(self.http.as_mut(), &cfg, self.creds.as_ref(), &id, now) {
                Ok(PollState::Finished) => Settled::Committed,
                Ok(PollState::Aborted | PollState::Failed(_)) => Settled::RolledBack,
                Ok(PollState::Pending) => {
                    // A refused cancellation changes nothing: the statement is asked about again
                    // either way.
                    let _ =
                        cancel_statement(self.http.as_mut(), &cfg, self.creds.as_ref(), &id, now);
                    match wait_for_statement(
                        self.http.as_mut(),
                        &cfg,
                        self.creds.as_ref(),
                        &id,
                        now,
                    ) {
                        Ok(()) => Settled::Committed,
                        Err(
                            DataApiError::Aborted
                            | DataApiError::ExecutionFailed { status: 200, .. },
                        ) => Settled::RolledBack,
                        Err(_) => Settled::Unknown,
                    }
                }
                Err(_) => Settled::Unknown,
            };
        if settled != Settled::Unknown {
            self.in_flight = None;
        }
        settled
    }

    /// Run one statement and read its result set. A result that continues on another page is not
    /// read: a partial answer must never pass for the whole.
    pub fn query_rows(
        &mut self,
        sql: &str,
        parameters: &[SqlParameter],
        timeout: Duration,
    ) -> std::result::Result<Rows, DataApiError> {
        let id = self.execute(sql, parameters, timeout)?;
        let cfg = self.bounded(timeout);
        let result = get_statement_result(
            self.http.as_mut(),
            &cfg,
            self.creds.as_ref(),
            &id,
            chrono::Utc::now().timestamp(),
        )?;
        let invalid = || DataApiError::InvalidResponse("unreadable result".to_owned());
        if result
            .get("NextToken")
            .and_then(Value::as_str)
            .is_some_and(|token| !token.is_empty())
        {
            return Err(invalid());
        }
        result
            .get("Records")
            .and_then(Value::as_array)
            .ok_or_else(invalid)?
            .iter()
            .map(|row| {
                Ok(row
                    .as_array()
                    .ok_or_else(invalid)?
                    .iter()
                    .map(cell_text)
                    .collect())
            })
            .collect()
    }

    pub fn query(
        &mut self,
        sql: &str,
        parameters: &[SqlParameter],
        timeout: Duration,
    ) -> Result<Rows> {
        self.query_rows(sql, parameters, timeout)
            .map_err(|_| STORAGE)
    }

    pub fn run(&mut self, sql: &str, timeout: Duration) -> Result<()> {
        self.execute(sql, &[], timeout)
            .map(|_| ())
            .map_err(|_| STORAGE)
    }

    /// The columns of a table of the target schema in their order, with their types, and the
    /// comment of the table. The names are lower case. An absent table has no columns.
    pub fn inspect(&mut self, table: &str, timeout: Duration) -> Result<Inspected> {
        let names = [
            parameter("table_schema", self.schema.clone()),
            parameter("table_name", table),
        ];
        let rows = self.query(
            "SELECT column_name, data_type, character_maximum_length, numeric_precision, numeric_scale \
             FROM information_schema.columns \
             WHERE LOWER(table_schema) = LOWER(:table_schema) \
             AND LOWER(table_name) = LOWER(:table_name) ORDER BY ordinal_position",
            &names,
            timeout,
        )?;
        let number = |cell: Option<&Option<String>>| {
            cell.and_then(|cell| cell.as_deref())
                .and_then(|text| text.parse::<u32>().ok())
        };
        let columns: Vec<Described> = rows
            .iter()
            .map(|row| {
                let text = |index: usize| row.get(index).cloned().flatten();
                Ok(Described {
                    name: text(0).ok_or(STORAGE)?.to_lowercase(),
                    data_type: text(1).ok_or(STORAGE)?.to_lowercase(),
                    length: number(row.get(2)),
                    numeric: number(row.get(3)).zip(number(row.get(4))),
                })
            })
            .collect::<Result<_>>()?;
        if columns.is_empty() {
            return Ok(Inspected::default());
        }
        let rows = self.query(
            "SELECT d.description FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             LEFT JOIN pg_description d ON d.objoid = c.oid AND d.objsubid = 0 \
             WHERE LOWER(n.nspname) = LOWER(:table_schema) AND LOWER(c.relname) = LOWER(:table_name)",
            &names,
            timeout,
        )?;
        let comment = match rows.as_slice() {
            [row] => row.first().cloned().flatten(),
            _ => return Err(STORAGE),
        };
        Ok(Inspected { columns, comment })
    }

    /// `"schema"."name"`.
    pub fn qualified(&self, name: &str) -> String {
        qualified_table(&self.schema, name)
    }

    pub fn create_schema(&mut self, timeout: Duration) -> Result<()> {
        let sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(&self.schema));
        self.run(&sql, timeout)
    }

    /// Remove staging tables. Called once the outcome of the publication is known; a failure
    /// here leaves a table behind and changes nothing else.
    pub fn drop_tables(&mut self, names: &[String]) {
        for name in names {
            let sql = format!("DROP TABLE IF EXISTS {}", self.qualified(name));
            let _ = self.run(&sql, IO);
        }
    }
}

fn decode(text: &str) -> Result<Vec<u8>> {
    BASE64.decode(text).map_err(|_| STORAGE)
}

/// `text` as a string literal, for the publication request only. A text with a character outside
/// the base64 alphabet and the path characters is refused, so nothing in the literal can end it
/// or start an escape sequence.
fn literal(text: &str) -> Result<String> {
    if !text.is_empty()
        && text.len() <= MAX_RECORD_CHARS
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

/// Whether the service said that a guard of the batch failed: the guard divides by the number
/// of matching rows, so a failed guard is a division by zero, and a transaction the service
/// refused for a concurrent write is a serialization failure. Either way the batch changed
/// nothing.
fn guard_failed(error: &DataApiError) -> bool {
    match error {
        DataApiError::ExecutionFailed {
            status: 200,
            message,
        } => {
            let message = message.to_lowercase();
            message.contains("zero") || message.contains("serializable isolation")
        }
        _ => false,
    }
}

impl Control {
    fn expected() -> impl Iterator<Item = (&'static str, CatalogType)> {
        OBJECTS_COLUMNS.iter().copied()
    }

    /// Make sure the control table exists. Nothing is ever dropped, and a table of that name with
    /// other columns or other types, which this destination did not make, is refused.
    pub fn open(db: Shared) -> Result<Self> {
        let table = {
            let mut session = db.lock().map_err(|_| STORAGE)?;
            session.create_schema(IO)?;
            let table = session.qualified(OBJECTS);
            if session.inspect(OBJECTS, IO)?.is_absent() {
                session.run(
                    &format!(
                        "CREATE TABLE IF NOT EXISTS {table} (\"path\" VARCHAR(1024) NOT NULL, \"generation\" BIGINT NOT NULL, \"bytes\" VARCHAR(65535) NOT NULL, \"updated_at\" TIMESTAMP NOT NULL)"
                    ),
                    IO,
                )?;
            }
            if !session.inspect(OBJECTS, IO)?.holds(Self::expected()) {
                return Err(CommitError::InvalidPreparedOutput);
            }
            table
        };
        Ok(Self { db, table })
    }

    /// Reach a control table a run already made. Nothing is created: a schema without the table is
    /// `None`.
    pub fn open_existing(db: Shared) -> Result<Option<Self>> {
        let (found, table) = {
            let mut session = db.lock().map_err(|_| STORAGE)?;
            (session.inspect(OBJECTS, IO)?, session.qualified(OBJECTS))
        };
        if found.is_absent() {
            Ok(None)
        } else if found.holds(Self::expected()) {
            Ok(Some(Self { db, table }))
        } else {
            Err(CommitError::InvalidPreparedOutput)
        }
    }

    pub fn publisher(&self) -> Self {
        Self {
            db: self.db.clone(),
            table: self.table.clone(),
        }
    }

    fn query(&self, sql: &str, values: &[SqlParameter], timeout: Duration) -> Result<Rows> {
        self.db
            .lock()
            .map_err(|_| STORAGE)?
            .query(sql, values, timeout)
    }

    /// Run `statements` as one transaction that holds the table's lock from the first statement
    /// on, and say whether it applied. A failed guard is `Ok(false)`; the batch changed nothing.
    /// Any other failure, including a lost answer, is an error: the caller reads the table to
    /// learn what the batch did.
    fn transaction(&self, statements: Vec<String>, timeout: Duration) -> Result<bool> {
        let mut batch = vec![format!("LOCK TABLE {}", self.table)];
        batch.extend(statements);
        if batch.iter().any(|sql| sql.len() > MAX_STATEMENT_BYTES) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        match self.db.lock().map_err(|_| STORAGE)?.batch(&batch, timeout) {
            Ok(()) => Ok(true),
            Err(error) if guard_failed(&error) => Ok(false),
            Err(_) => Err(STORAGE),
        }
    }

    /// The statement that inserts a row at generation 1 unless the path exists.
    fn insert_statement(&self, path: &str, encoded: &str) -> Result<String> {
        let path = literal(path)?;
        Ok(format!(
            "INSERT INTO {t} (\"path\", \"generation\", \"bytes\", \"updated_at\") SELECT {path}, 1, {}, SYSDATE WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE \"path\" = {path})",
            literal(encoded)?,
            t = self.table
        ))
    }

    /// The statement that fails, by a division by zero, unless the row of `path` holds exactly
    /// this generation and these bytes.
    fn holds_statement(&self, path: &str, generation: u64, encoded: &str) -> Result<String> {
        Ok(format!(
            "SELECT 1 / COUNT(*) FROM {} WHERE \"path\" = {} AND \"generation\" = {generation} AND SHA2(\"bytes\", 256) = '{}'",
            self.table,
            literal(path)?,
            sha256_hex(encoded.as_bytes())
        ))
    }

    /// Insert a row unless the path exists. The lock is taken before the path is looked for, so
    /// two writers of one path cannot both find it absent: the second waits for the commit of the
    /// first and then finds the row. The table enforces no key, and nothing here relies on one.
    fn insert_absent(&self, path: &str, bytes: &[u8], timeout: Duration) -> Result<()> {
        let statement = self.insert_statement(path, &BASE64.encode(bytes))?;
        self.transaction(vec![statement], timeout).map(|_| ())
    }
}

impl CommitControlPort for Control {
    fn read(&mut self, path: &str, timeout: Duration) -> Result<Option<VersionedObject>> {
        let rows = self.query(
            &format!(
                "SELECT \"generation\", \"bytes\" FROM {} WHERE \"path\" = :path",
                self.table
            ),
            &[parameter("path", path)],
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
        // own record. A record that exists with other bytes is never replaced.
        self.insert_absent(path, &bytes, timeout)?;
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
                "SELECT \"path\", \"generation\", DATEDIFF(microsecond, TIMESTAMP '1970-01-01 00:00:00', \"updated_at\"), (LENGTH(\"bytes\") / 4) * 3 - CASE WHEN \"bytes\" LIKE '%==' THEN 2 WHEN \"bytes\" LIKE '%=' THEN 1 ELSE 0 END FROM {} WHERE LEFT(\"path\", LENGTH(:prefix)) = :prefix ORDER BY \"path\" LIMIT {limit}",
                self.table
            ),
            &[parameter("prefix", prefix)],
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
        let generation = i64::try_from(generation).map_err(|_| STORAGE)?;
        let path = literal(path)?;
        // One transaction under the table's lock: the guard fails, by a division by zero, when no
        // row of this path and generation exists, and then nothing is deleted. When the guard
        // holds, the delete that follows cannot be overtaken by a write to the row.
        self.transaction(
            vec![
                format!(
                    "SELECT 1 / COUNT(*) FROM {} WHERE \"path\" = {path} AND \"generation\" = {generation}",
                    self.table
                ),
                format!(
                    "DELETE FROM {} WHERE \"path\" = {path} AND \"generation\" = {generation}",
                    self.table
                ),
            ],
            timeout,
        )
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult> {
        let encoded = BASE64.encode(&bytes);
        let (write, written) = match expected {
            Some(expected) if expected < i64::MAX as u64 => (
                format!(
                    "UPDATE {} SET \"bytes\" = {}, \"generation\" = \"generation\" + 1, \"updated_at\" = SYSDATE WHERE \"path\" = {} AND \"generation\" = {expected}",
                    self.table,
                    literal(&encoded)?,
                    literal(path)?
                ),
                expected + 1,
            ),
            Some(_) => return Err(CommitError::InvalidPointer),
            None => (self.insert_statement(path, &encoded)?, 1),
        };
        // The batch is the answer: under the lock, the guard holds exactly when this write is the
        // one that produced the row, and a concurrent advance of the generation after it cannot
        // change that. A lost answer is an error, and the commit protocol reads the row.
        let guard = self.holds_statement(path, written, &encoded)?;
        Ok(if self.transaction(vec![write, guard], timeout)? {
            CasResult::Written {
                generation: written,
            }
        } else {
            CasResult::Conflict
        })
    }
}

/// A control store that records the writes of a publication instead of sending them. The reads
/// go to the table. The recorded writes become statements of the publication batch, so the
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

/// How many statements a publication of `moves` takes: the lock, the pointer and its guard, the
/// receipt and its guard, and one or two statements per stream.
#[must_use]
pub(crate) fn publication_size(overwrites: impl IntoIterator<Item = bool>) -> usize {
    5 + overwrites
        .into_iter()
        .map(|overwrite| if overwrite { 2 } else { 1 })
        .sum::<usize>()
}

/// The statements of the publication batch, in order.
///
/// 0. The control table is locked, before any read of it, so that a writer of the control table
///    that began earlier commits first and this batch reads the table as that commit left it.
/// 1. The pointer moves from the generation this run was leased at.
/// 2. A guard that fails with a division by zero unless the pointer row now holds exactly this
///    run's bytes. A failed statement ends the batch, and the service rolls back everything it
///    ran, so a run that lost its lease changes nothing.
/// 3. The receipt and any other recorded record, each followed by the same kind of guard.
/// 4. For each stream, the rows: an overwrite deletes the old rows and inserts the staged ones,
///    an append inserts. Both are DML, so a reader sees the old rows until the batch commits.
///    Each carries the guard's condition too and changes nothing when it does not hold.
///
/// # Errors
/// A text that cannot be a literal, a batch of more than [`MAX_BATCH_STATEMENTS`] statements and a
/// statement of more than 100 KB cannot be published in one transaction, and are refused.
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

/// The statements of a publication batch whose data statements `body` builds. `body` is given the
/// condition that holds only while the pointer row is exactly the expected one, and returns the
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
    let held = format!(
        "\"path\" = {path} AND \"generation\" = {next} AND SHA2(\"bytes\", 256) = '{}'",
        sha256_hex(encoded.as_bytes())
    );
    let fenced = format!("(SELECT COUNT(*) FROM {control} WHERE {held}) = 1");
    let mut statements = vec![
        format!("LOCK TABLE {control}"),
        format!(
            "UPDATE {control} SET \"bytes\" = {}, \"generation\" = \"generation\" + 1, \"updated_at\" = SYSDATE WHERE \"path\" = {path} AND \"generation\" = {expected}",
            literal(&encoded)?
        ),
        format!("SELECT 1 / COUNT(*) FROM {control} WHERE {held}"),
    ];
    for (created, bytes) in creates {
        let created = literal(created)?;
        let encoded = BASE64.encode(bytes);
        statements.push(format!(
            "INSERT INTO {control} (\"path\", \"generation\", \"bytes\", \"updated_at\") SELECT {created}, 1, {}, SYSDATE WHERE NOT EXISTS (SELECT 1 FROM {control} WHERE \"path\" = {created})",
            literal(&encoded)?
        ));
        statements.push(format!(
            "SELECT 1 / COUNT(*) FROM {control} WHERE \"path\" = {created} AND \"generation\" = 1 AND SHA2(\"bytes\", 256) = '{}'",
            sha256_hex(encoded.as_bytes())
        ));
    }
    statements.extend(body(&fenced)?);
    if statements.len() > MAX_BATCH_STATEMENTS
        || statements
            .iter()
            .any(|statement| statement.len() > MAX_STATEMENT_BYTES)
    {
        note_code(
            COMPONENT,
            "batch_too_large",
            "RNL-REDSHIFT-DESTINATION-BATCH-TOO-LARGE",
        );
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(statements)
}

/// The staging table definition of a stream: the columns of the run.
pub(crate) fn create_stage_sql(stage: &str, columns: &[Column]) -> String {
    format!("CREATE TABLE {stage} ({})", column_definitions(columns))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn moves(count: usize, overwrite: bool) -> Vec<Move> {
        (0..count)
            .map(|index| Move {
                target: format!("t{index}"),
                stage: format!("s{index}"),
                columns: "\"a\"".to_owned(),
                overwrite,
            })
            .collect()
    }

    fn statements(count: usize, overwrite: bool) -> Result<Vec<String>> {
        publication_statements(
            "c",
            &("pointer/x".to_owned(), 4, b"pointer".to_vec()),
            &[("receipt/y.json".to_owned(), b"receipt".to_vec())],
            &moves(count, overwrite),
        )
    }

    /// A batch holds 40 statements: the lock, the pointer and its guard, the receipt and its
    /// guard, and one or two per stream. The size the sink checks before the source is read is
    /// the size built here.
    #[test]
    fn a_publication_that_does_not_fit_one_batch_is_refused() {
        assert_eq!(statements(17, true).unwrap().len(), 39);
        assert_eq!(publication_size([true; 17]), 39);
        assert!(statements(18, true).is_err());
        assert_eq!(statements(35, false).unwrap().len(), 40);
        assert_eq!(publication_size([false; 35]), 40);
        assert!(statements(36, false).is_err());
    }

    /// Every statement after the pointer carries the fence, and no statement begins or ends a
    /// transaction of its own.
    #[test]
    fn every_move_is_fenced_and_the_batch_is_the_transaction() {
        let sqls = statements(2, true).unwrap();
        assert_eq!(
            sqls[0], "LOCK TABLE c",
            "the lock comes before any read of the table"
        );
        assert!(sqls[1].starts_with("UPDATE c SET \"bytes\" = '"));
        assert!(sqls[2].starts_with("SELECT 1 / COUNT(*) FROM c WHERE \"path\" = 'pointer/x'"));
        assert!(sqls[2].contains("\"generation\" = 5"));
        for sql in &sqls[5..] {
            assert!(sql.contains(" WHERE (SELECT COUNT(*) FROM c WHERE \"path\" = 'pointer/x'"));
        }
        assert!(
            sqls.iter()
                .all(|sql| !matches!(sql.as_str(), "BEGIN" | "COMMIT") && !sql.contains("TRUNCATE"))
        );
    }

    /// A path that holds a quote or a space cannot become a literal.
    #[test]
    fn a_path_that_is_not_plain_is_refused() {
        for path in ["a'b", "a b", "a\\b", ""] {
            assert!(literal(path).is_err(), "{path}");
        }
        assert!(literal("redshift-commits/conn_1/run.1/attempt-1.json").is_ok());
    }
}
