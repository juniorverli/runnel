use mysql_async::{
    Conn, Opts, Params,
    prelude::{FromRow, Queryable},
};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, VersionedObject,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::sql::quote;

pub(crate) const IO: Duration = Duration::from_secs(10);
/// The control table. Same name and columns as the PostgreSQL destination's (`path`, `generation`,
/// `bytes`, `updated_at`); MySQL needs a bounded `path` to index it.
pub(crate) const OBJECTS: &str = "runnel_control_objects";
const OBJECTS_COMMENT: &str = "runnel-mysql-control-v1";
pub(crate) const STORAGE: CommitError = CommitError::StoreFailure;

pub(crate) type Shared = Arc<Mutex<Session>>;
pub(crate) type Result<T> = std::result::Result<T, CommitError>;

pub(crate) struct Session {
    runtime: tokio::runtime::Runtime,
    conn: Option<Conn>,
}

impl Session {
    pub fn connect(options: Opts) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| STORAGE)?;
        let conn = runtime
            .block_on(async { tokio::time::timeout(IO, Conn::new(options)).await })
            .map_err(|_| {
                crate::refusal::saw_class("timeout");
                STORAGE
            })?
            .map_err(|error| {
                crate::refusal::saw(&error);
                STORAGE
            })?;
        let mut session = Self {
            runtime,
            conn: Some(conn),
        };
        session.text("SET NAMES utf8mb4 COLLATE utf8mb4_0900_bin", IO)?;
        session.text("SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE', time_zone = '+00:00'", IO)?;
        Ok(session)
    }

    pub fn text(&mut self, sql: &str, timeout: Duration) -> Result<u64> {
        let conn = self.conn.as_mut().ok_or(STORAGE)?;
        match self
            .runtime
            .block_on(async { tokio::time::timeout(timeout, conn.query_drop(sql)).await })
        {
            Ok(Ok(())) => Ok(conn.affected_rows()),
            Ok(Err(error)) => {
                crate::refusal::saw(&error);
                Err(STORAGE)
            }
            Err(_) => {
                crate::refusal::saw_class("timeout");
                self.conn.take();
                Err(STORAGE)
            }
        }
    }

    pub fn exec(
        &mut self,
        sql: &str,
        params: impl Into<Params> + Send,
        timeout: Duration,
    ) -> Result<u64> {
        let conn = self.conn.as_mut().ok_or(STORAGE)?;
        match self
            .runtime
            .block_on(async { tokio::time::timeout(timeout, conn.exec_drop(sql, params)).await })
        {
            Ok(Ok(())) => Ok(conn.affected_rows()),
            Ok(Err(error)) => {
                crate::refusal::saw(&error);
                Err(STORAGE)
            }
            Err(_) => {
                crate::refusal::saw_class("timeout");
                self.conn.take();
                Err(STORAGE)
            }
        }
    }

    pub fn query<T: FromRow + Send + 'static>(
        &mut self,
        sql: &str,
        params: impl Into<Params> + Send,
        timeout: Duration,
    ) -> Result<Vec<T>> {
        let conn = self.conn.as_mut().ok_or(STORAGE)?;
        match self
            .runtime
            .block_on(async { tokio::time::timeout(timeout, conn.exec(sql, params)).await })
        {
            Ok(Ok(rows)) => Ok(rows),
            Ok(Err(error)) => {
                crate::refusal::saw(&error);
                Err(STORAGE)
            }
            Err(_) => {
                crate::refusal::saw_class("timeout");
                self.conn.take();
                Err(STORAGE)
            }
        }
    }

    /// Send `COMMIT`. A server error answers that the transaction did not commit, so it is a plain
    /// failure. A lost connection or a timeout leaves the outcome unknown: the next attempt decides
    /// by the run's receipt.
    pub fn commit(&mut self) -> Result<()> {
        let Some(conn) = self.conn.as_mut() else {
            return Err(CommitError::OutcomeUnknown);
        };
        match self
            .runtime
            .block_on(async { tokio::time::timeout(IO, conn.query_drop("COMMIT")).await })
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error @ mysql_async::Error::Server(_))) => {
                crate::refusal::saw(&error);
                Err(STORAGE)
            }
            Ok(Err(_)) => {
                self.conn.take();
                Err(CommitError::OutcomeUnknown)
            }
            Err(_) => {
                self.conn.take();
                Err(CommitError::OutcomeUnknown)
            }
        }
    }

    pub fn table(&mut self, name: &str) -> Result<Option<String>> {
        let rows: Vec<(String, Option<String>)> = self.query(
            "SELECT TABLE_COMMENT, ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            (name,), IO,
        )?;
        match rows.as_slice() {
            [] => Ok(None),
            [(comment, Some(engine))] if engine == "InnoDB" => Ok(Some(comment.clone())),
            _ => Err(CommitError::InvalidPreparedOutput),
        }
    }
}

pub(crate) struct Control {
    pub db: Shared,
}

impl Control {
    /// Connect and make sure the control table exists. Nothing is ever dropped, and a table of that
    /// name which this destination did not make is refused. Creating the table is idempotent, so no
    /// lock is needed: the lease on the pointer row, not a session lock, keeps one writer.
    pub fn open(options: Opts) -> Result<Self> {
        let mut db = Session::connect(options)?;
        // Looked up first: `CREATE TABLE IF NOT EXISTS` demands the privilege to create even when
        // the table exists, and an account that may only write to it must still work.
        if db.table(OBJECTS)?.is_none() {
            db.text(
                &format!(
                    "CREATE TABLE IF NOT EXISTS {} (path VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL PRIMARY KEY, generation BIGINT UNSIGNED NOT NULL, bytes LONGBLOB NOT NULL, updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)) ENGINE=InnoDB COMMENT='{OBJECTS_COMMENT}'",
                    quote(OBJECTS)
                ),
                IO,
            )?;
        }
        if db.table(OBJECTS)?.as_deref() != Some(OBJECTS_COMMENT) {
            crate::refusal::note("control_table_not_owned");
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
        })
    }

    /// Connect to a control table that a run already made. Nothing is created: a database without the
    /// table is `None`, so the operator commands report an unknown pipeline instead of making a
    /// store. A table of that name which this destination did not make is refused.
    pub fn open_existing(options: Opts) -> Result<Option<Self>> {
        let mut db = Session::connect(options)?;
        match db.table(OBJECTS)? {
            None => Ok(None),
            Some(comment) if comment == OBJECTS_COMMENT => Ok(Some(Self {
                db: Arc::new(Mutex::new(db)),
            })),
            Some(_) => {
                crate::refusal::note("control_table_not_owned");
                Err(CommitError::InvalidPreparedOutput)
            }
        }
    }

    pub fn publisher(&self) -> Self {
        Self {
            db: self.db.clone(),
        }
    }

    pub fn execute(&self, sql: &str, timeout: Duration) -> Result<u64> {
        self.db.lock().map_err(|_| STORAGE)?.text(sql, timeout)
    }

    /// Lock the pointer row at the generation this run was leased, for the rest of the transaction.
    /// A second run that reached this point waits here and, once the first commits, finds the
    /// pointer moved and fails before it changes any data.
    pub fn fence(&self, path: &str, expected: u64, timeout: Duration) -> Result<()> {
        let rows: Vec<u64> = self.db.lock().map_err(|_| STORAGE)?.query(
            "SELECT generation FROM runnel_control_objects WHERE path = ? AND generation = ? FOR UPDATE",
            (path, expected), timeout,
        )?;
        if rows.as_slice() != [expected] {
            return Err(CommitError::FencedOwner);
        }
        Ok(())
    }
}

pub(crate) fn update_pointer(
    db: &mut Session,
    path: &str,
    generation: u64,
    bytes: Vec<u8>,
    timeout: Duration,
) -> Result<u64> {
    db.exec("UPDATE runnel_control_objects SET bytes = ?, generation = generation + 1 WHERE path = ? AND generation = ?",
        (bytes, path, generation), timeout)
}

impl CommitControlPort for Control {
    fn read(&mut self, path: &str, timeout: Duration) -> Result<Option<VersionedObject>> {
        let rows: Vec<(u64, Vec<u8>)> = self.db.lock().map_err(|_| STORAGE)?.query(
            "SELECT generation, bytes FROM runnel_control_objects WHERE path = ?",
            (path,),
            timeout,
        )?;
        Ok(rows
            .into_iter()
            .next()
            .map(|(generation, bytes)| VersionedObject { bytes, generation }))
    }

    fn create_immutable(&mut self, path: &str, bytes: Vec<u8>, timeout: Duration) -> Result<u64> {
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        // Idempotent for the same bytes, so the retry of a write whose answer was lost finds its own
        // record. A record that exists with other bytes is never replaced.
        db.exec(
            "INSERT INTO runnel_control_objects (path, generation, bytes) VALUES (?, 1, ?) ON DUPLICATE KEY UPDATE generation = generation",
            (path, bytes.as_slice()),
            timeout,
        )?;
        let stored: Vec<(u64, Vec<u8>)> = db.query(
            "SELECT generation, bytes FROM runnel_control_objects WHERE path = ?",
            (path,),
            timeout,
        )?;
        match stored.as_slice() {
            [(generation, existing)] if existing == &bytes => Ok(*generation),
            _ => Err(CommitError::ConcurrentModification),
        }
    }

    // `collects_objects` keeps its default: listing serves a tool's own records, and collecting
    // control objects by age is not turned on for this store here.
    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>> {
        // The collation of `path` is binary, so the comparison of the prefix is exact.
        let rows: Vec<(String, u64, i64, u64)> = self.db.lock().map_err(|_| STORAGE)?.query(
            "SELECT path, generation, CAST(UNIX_TIMESTAMP(updated_at) * 1000000 AS SIGNED), LENGTH(bytes) FROM runnel_control_objects WHERE LEFT(path, CHAR_LENGTH(?)) = ? ORDER BY path LIMIT ?",
            (prefix, prefix, max_objects.saturating_add(1) as u64),
            timeout,
        )?;
        if rows.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        rows.into_iter()
            .map(|(path, generation, micros, bytes)| {
                Ok(ListedObject {
                    path,
                    generation,
                    updated_at: chrono::DateTime::from_timestamp_micros(micros).ok_or(STORAGE)?,
                    bytes,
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
        let deleted = self.db.lock().map_err(|_| STORAGE)?.exec(
            "DELETE FROM runnel_control_objects WHERE path = ? AND generation = ?",
            (path, generation),
            timeout,
        )?;
        Ok(deleted == 1)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult> {
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        match expected {
            Some(expected) if expected < u64::MAX => {
                let affected = update_pointer(&mut db, path, expected, bytes, timeout)?;
                Ok(if affected == 1 {
                    CasResult::Written {
                        generation: expected + 1,
                    }
                } else {
                    CasResult::Conflict
                })
            }
            Some(_) => Err(CommitError::InvalidPointer),
            None => {
                // One statement decides: of two writers racing to create the object exactly one
                // inserts a row, the other changes nothing and loses.
                let inserted = db.exec(
                    "INSERT INTO runnel_control_objects (path, generation, bytes) VALUES (?, 1, ?) ON DUPLICATE KEY UPDATE generation = generation",
                    (path, bytes),
                    timeout,
                )?;
                Ok(if inserted == 1 {
                    CasResult::Written { generation: 1 }
                } else {
                    CasResult::Conflict
                })
            }
        }
    }
}
