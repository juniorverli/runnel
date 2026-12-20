//! The PostgreSQL connection of a run, and the control store that keeps the commit pointer.
//!
//! One session carries everything a run does: the control reads and compare-and-swaps, the
//! `COPY` of each page into a session-local staging table, and the publication transaction. The
//! control store keeps the pointer, the run index and the terminal records as rows of
//! `runnel_control_objects`, with the same generation rule every control store has: a write
//! names the generation it read, and PostgreSQL's row lock lets exactly one of two writers
//! change it.
use super::config::{CONTROL_TABLE, DestinationConfig};
use super::sql::{qualified, quote_ident};
use postgres::config::SslMode;
use postgres::{Client, Config, GenericClient};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, VersionedObject,
};
use runnel_core::postgres_contract::PostgresSslMode;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Everything needed to open the session again after the server dropped it. It holds the
/// password, so it is never printed: it has no `Debug`.
pub(crate) struct Connector {
    options: Config,
    tls: bool,
}

impl Connector {
    pub(crate) fn new(config: &DestinationConfig, password: &str) -> Self {
        let mut options = Config::new();
        options
            .host(&config.host)
            .port(config.port)
            .dbname(&config.database)
            .user(&config.username)
            .password(password)
            .application_name(runnel_core::product::NAME)
            .connect_timeout(Duration::from_secs(config.connect_timeout_seconds));
        let timeout_ms = config.statement_timeout_seconds.saturating_mul(1000);
        // UTC makes a `timestamptz` read back in one zone; the timeouts bound every statement and
        // every wait for a lock, so a stuck peer cannot hold a run past its lease.
        options.options(&format!(
            "-c statement_timeout={timeout_ms}ms -c lock_timeout={timeout_ms}ms -c TimeZone=UTC -c client_min_messages=warning"
        ));
        Self {
            options,
            tls: config.ssl_mode != PostgresSslMode::Disable,
        }
    }

    fn connect(&self) -> Result<Client, ()> {
        let mut options = self.options.clone();
        let mode = if self.tls {
            // The rustls connector validates the chain and the host name; `Require` forces TLS.
            SslMode::Require
        } else {
            SslMode::Disable
        };
        crate::connect::connect_client(&mut options, mode, None).map_err(|_| ())
    }
}

/// The connection and how many times it was opened. A session-local staging table lives only as
/// long as one connection, so a staged run compares the epoch before it uses its tables.
pub(crate) struct Session {
    connector: Connector,
    client: Option<Client>,
    pub(crate) epoch: u64,
}

pub(crate) type SharedSession = Arc<Mutex<Session>>;

impl Session {
    fn open(connector: Connector) -> Result<Self, ()> {
        let client = connector.connect()?;
        Ok(Self {
            connector,
            client: Some(client),
            epoch: 1,
        })
    }

    /// The live connection, opened again first when the server closed it.
    pub(crate) fn client(&mut self) -> Result<&mut Client, CommitError> {
        if !self
            .client
            .as_ref()
            .is_some_and(|client| !client.is_closed())
        {
            self.client = None;
            let client = self
                .connector
                .connect()
                .map_err(|_| CommitError::StoreFailure)?;
            self.client = Some(client);
            self.epoch += 1;
        }
        self.client.as_mut().ok_or(CommitError::StoreFailure)
    }
}

pub(crate) fn lock(session: &SharedSession) -> Result<MutexGuard<'_, Session>, CommitError> {
    session.lock().map_err(|_| CommitError::StoreFailure)
}

/// Whether an error says the connection or the server went away, as opposed to the server
/// answering with an error: only then is the fate of the statement unknown.
pub(crate) fn connection_lost(error: &postgres::Error) -> bool {
    error.as_db_error().is_none()
}

fn generation_from(value: i64) -> Result<u64, CommitError> {
    u64::try_from(value).map_err(|_| CommitError::StoreFailure)
}

pub(crate) fn read_object<C: GenericClient>(
    client: &mut C,
    objects: &str,
    path: &str,
) -> Result<Option<VersionedObject>, CommitError> {
    let row = client
        .query_opt(
            format!("SELECT generation, bytes FROM {objects} WHERE path = $1").as_str(),
            &[&path],
        )
        .map_err(|_| CommitError::StoreFailure)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let generation: i64 = row.get(0);
    let bytes: Vec<u8> = row.get(1);
    Ok(Some(VersionedObject {
        bytes,
        generation: generation_from(generation)?,
    }))
}

/// Create an immutable object. Writing the same bytes again is a no-op that answers the same
/// generation; other bytes under an existing path are refused. The conflict is resolved by the
/// statement itself, so inside a transaction a repeated write does not abort it.
pub(crate) fn create_object<C: GenericClient>(
    client: &mut C,
    objects: &str,
    path: &str,
    bytes: &[u8],
) -> Result<u64, CommitError> {
    let inserted = client
        .execute(
            format!(
                "INSERT INTO {objects} (path, generation, bytes) VALUES ($1, 1, $2) ON CONFLICT (path) DO NOTHING"
            )
            .as_str(),
            &[&path, &bytes],
        )
        .map_err(|_| CommitError::StoreFailure)?;
    if inserted == 1 {
        return Ok(1);
    }
    match read_object(client, objects, path)? {
        Some(existing) if existing.bytes == bytes => Ok(existing.generation),
        _ => Err(CommitError::StoreFailure),
    }
}

/// The compare-and-swap of one object: a single statement whose condition PostgreSQL checks under
/// the row lock. A second writer that read the same generation finds the row changed and writes
/// nothing.
pub(crate) fn swap_object<C: GenericClient>(
    client: &mut C,
    objects: &str,
    path: &str,
    expected: Option<u64>,
    bytes: &[u8],
) -> Result<CasResult, postgres::Error> {
    match expected {
        None => {
            let written = client.execute(
                format!(
                    "INSERT INTO {objects} (path, generation, bytes) VALUES ($1, 1, $2) ON CONFLICT (path) DO NOTHING"
                )
                .as_str(),
                &[&path, &bytes],
            )?;
            Ok(if written == 1 {
                CasResult::Written { generation: 1 }
            } else {
                CasResult::Conflict
            })
        }
        Some(generation) => {
            let (Some(next), Ok(observed)) = (
                generation
                    .checked_add(1)
                    .and_then(|next| i64::try_from(next).ok()),
                i64::try_from(generation),
            ) else {
                return Ok(CasResult::Conflict);
            };
            let written = client.execute(
                format!(
                    "UPDATE {objects} SET generation = $3, bytes = $2, updated_at = now() WHERE path = $1 AND generation = $4"
                )
                .as_str(),
                &[&path, &bytes, &next, &observed],
            )?;
            Ok(if written == 1 {
                CasResult::Written {
                    generation: generation + 1,
                }
            } else {
                CasResult::Conflict
            })
        }
    }
}

/// Read an exact immutable generation after checking its size and digest, refusing more than
/// `max_bytes` before the bytes are fetched.
pub(crate) fn read_output_object<C: GenericClient>(
    client: &mut C,
    objects: &str,
    object: &ObjectRef,
    max_bytes: usize,
) -> Result<Vec<u8>, CommitError> {
    let row = client
        .query_opt(
            format!(
                "SELECT generation, octet_length(bytes)::bigint FROM {objects} WHERE path = $1"
            )
            .as_str(),
            &[&object.path],
        )
        .map_err(|_| CommitError::StoreFailure)?
        .ok_or(CommitError::StoreFailure)?;
    let generation = generation_from(row.get::<_, i64>(0))?;
    let size = usize::try_from(row.get::<_, i64>(1)).map_err(|_| CommitError::StoreFailure)?;
    if generation != object.generation || size as u64 != object.bytes || size > max_bytes {
        return Err(CommitError::ManifestIntegrity);
    }
    let row = client
        .query_one(
            format!("SELECT bytes FROM {objects} WHERE path = $1").as_str(),
            &[&object.path],
        )
        .map_err(|_| CommitError::StoreFailure)?;
    let bytes: Vec<u8> = row.get(0);
    if bytes.len() != size || runnel_core::digest::sha256_hex(&bytes) != object.sha256 {
        return Err(CommitError::ManifestIntegrity);
    }
    Ok(bytes)
}

/// The control store and the owner of the run's session.
pub struct PgControlStore {
    session: SharedSession,
    objects: String,
}

/// Why a store could not be opened: a code with no value in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenError {
    /// The server could not be reached, refused the credentials, or refused TLS.
    Connect,
    /// The control table could not be created or checked in the target schema.
    ControlTable,
}

impl PgControlStore {
    /// Connect with `password` and make sure the target schema and the control table exist. The
    /// table is created under an advisory lock that serializes only this DDL; the lease never
    /// depends on it. An existing schema or table is used as it is, and nothing is ever dropped.
    pub fn connect(config: &DestinationConfig, password: &str) -> Result<Self, OpenError> {
        let mut session =
            Session::open(Connector::new(config, password)).map_err(|_| OpenError::Connect)?;
        let objects = qualified(&config.target_schema, CONTROL_TABLE);
        let client = session.client().map_err(|_| OpenError::Connect)?;
        ensure_control_table(client, &config.target_schema, &objects)
            .map_err(|_| OpenError::ControlTable)?;
        Ok(Self {
            session: Arc::new(Mutex::new(session)),
            objects,
        })
    }

    /// Connect with `password` to a control table that a run already made. Nothing is created:
    /// without the schema or the table the result is `None`, so the operator commands report an
    /// unknown pipeline and never make a store.
    pub fn open_existing(
        config: &DestinationConfig,
        password: &str,
    ) -> Result<Option<Self>, OpenError> {
        let mut session =
            Session::open(Connector::new(config, password)).map_err(|_| OpenError::Connect)?;
        let objects = qualified(&config.target_schema, CONTROL_TABLE);
        let client = session.client().map_err(|_| OpenError::Connect)?;
        let exists: bool = client
            .query_one("SELECT to_regclass($1::text) IS NOT NULL", &[&objects])
            .map_err(|_| OpenError::ControlTable)?
            .get(0);
        Ok(exists.then(|| Self {
            session: Arc::new(Mutex::new(session)),
            objects,
        }))
    }

    /// The rows of a stream's table by the UTC day of its cursor column inside `[from, to)`, and
    /// the rows of the whole table, for `repair plan`. A table that does not exist counts as empty.
    pub fn repair_table_counts(
        &self,
        config: &DestinationConfig,
        stream: &str,
        cursor_field: &str,
        from: chrono::DateTime<chrono::Utc>,
        to: chrono::DateTime<chrono::Utc>,
        key_only: bool,
    ) -> Result<runnel_core::destinations::RepairTableCounts, &'static str> {
        let table = config
            .table_name(stream)
            .map_err(|_| "destination_invalid")?;
        let kind = config
            .columns()
            .map_err(|_| "destination_invalid")?
            .into_iter()
            .find(|column| column.name == cursor_field)
            .map(|column| column.kind);
        let target = qualified(&config.target_schema, &table);
        // A repair that compares keys needs the total only: a cursor column that cannot be grouped
        // by day gives the total and no days.
        let query = match kind {
            Some(kind) => {
                match super::sql::repair_count_by_day_sql(&target, cursor_field, kind, from, to) {
                    Ok(query) => Some(query),
                    Err(_) if key_only => None,
                    Err(code) => return Err(code),
                }
            }
            None if key_only => None,
            None => return Err("repair_cursor_column_unsupported"),
        };
        let mut guard = lock(&self.session).map_err(|_| "storage_failed")?;
        let client = guard.client().map_err(|_| "storage_failed")?;
        let mut counts = runnel_core::destinations::RepairTableCounts::default();
        let exists: bool = client
            .query_one("SELECT to_regclass($1::text) IS NOT NULL", &[&target])
            .map_err(|_| "storage_failed")?
            .get(0);
        if !exists {
            return Ok(counts);
        }
        let total: i64 = client
            .query_one(format!("SELECT COUNT(*) FROM {target}").as_str(), &[])
            .map_err(|_| "storage_failed")?
            .get(0);
        counts.total_rows = u64::try_from(total).map_err(|_| "storage_failed")?;
        let Some(query) = query else {
            counts.daily_unavailable = true;
            return Ok(counts);
        };
        for row in client
            .query(query.as_str(), &[])
            .map_err(|_| "storage_failed")?
        {
            let day: String = row.get(0);
            let day = chrono::NaiveDate::parse_from_str(&day, "%Y-%m-%d")
                .map_err(|_| "storage_failed")?;
            let count: i64 = row.get(1);
            counts
                .days
                .insert(day, u64::try_from(count).map_err(|_| "storage_failed")?);
        }
        Ok(counts)
    }

    /// Renames the columns of one migration step in the table of each of `streams`, in one
    /// transaction (a failure leaves every table as it was). A table that has the new names is
    /// left as it is; one that has both the old and the new name is refused. A table that does not
    /// exist is reported and left. With `dry_run` nothing is changed.
    pub fn rename_contract_columns(
        &self,
        config: &DestinationConfig,
        streams: &[String],
        renames: &[(&str, &str)],
        dry_run: bool,
    ) -> Result<Vec<runnel_core::destinations::TableRename>, &'static str> {
        let mut guard = lock(&self.session).map_err(|_| "storage_failed")?;
        let client = guard.client().map_err(|_| "storage_failed")?;
        let mut transaction = client.transaction().map_err(|_| "storage_failed")?;
        let mut report = Vec::with_capacity(streams.len());
        for stream in streams {
            let table = config
                .table_name(stream)
                .map_err(|_| "destination_invalid")?;
            let target = qualified(&config.target_schema, &table);
            let exists: bool = transaction
                .query_one("SELECT to_regclass($1::text) IS NOT NULL", &[&target])
                .map_err(|_| "storage_failed")?
                .get(0);
            if !exists {
                report.push(runnel_core::destinations::TableRename {
                    stream: stream.clone(),
                    table: target,
                    renamed: Vec::new(),
                    missing: true,
                });
                continue;
            }
            let columns: Vec<String> = transaction
                .query(
                    "SELECT column_name::text FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2",
                    &[&config.target_schema, &table],
                )
                .map_err(|_| "storage_failed")?
                .iter()
                .map(|row| row.get(0))
                .collect();
            let mut renamed = Vec::new();
            for (from, to) in renames {
                let has_old = columns.iter().any(|column| column == from);
                let has_new = columns.iter().any(|column| column == to);
                if has_old && has_new {
                    return Err("migrate_columns_conflict");
                }
                if has_old {
                    if !dry_run {
                        transaction
                            .batch_execute(&format!(
                                "ALTER TABLE {target} RENAME COLUMN {} TO {}",
                                quote_ident(from),
                                quote_ident(to)
                            ))
                            .map_err(|_| "storage_failed")?;
                    }
                    renamed.push(((*from).to_owned(), (*to).to_owned()));
                }
            }
            report.push(runnel_core::destinations::TableRename {
                stream: stream.clone(),
                table: target,
                renamed,
                missing: false,
            });
        }
        if dry_run {
            transaction.rollback().map_err(|_| "storage_failed")?;
        } else {
            transaction.commit().map_err(|_| "storage_failed")?;
        }
        Ok(report)
    }

    pub(crate) fn session(&self) -> SharedSession {
        Arc::clone(&self.session)
    }
}

fn ensure_control_table(
    client: &mut Client,
    schema: &str,
    objects: &str,
) -> Result<(), postgres::Error> {
    let mut transaction = client.transaction()?;
    transaction.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        &[&format!("runnel:ddl:{schema}")],
    )?;
    let schema_exists = transaction
        .query_opt("SELECT 1 FROM pg_namespace WHERE nspname = $1", &[&schema])?
        .is_some();
    if !schema_exists {
        transaction.batch_execute(&format!("CREATE SCHEMA {}", quote_ident(schema)))?;
    }
    // Looked up first: `CREATE TABLE IF NOT EXISTS` checks the privilege to create before it
    // checks existence, and a user who may only write to an existing table must still work.
    let table_exists: bool = transaction
        .query_one("SELECT to_regclass($1::text) IS NOT NULL", &[&objects])?
        .get(0);
    if !table_exists {
        transaction.batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {objects} (path text PRIMARY KEY, generation bigint NOT NULL, bytes bytea NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())"
        ))?;
    }
    transaction.commit()
}

impl CommitControlPort for PgControlStore {
    fn read(
        &mut self,
        path: &str,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let mut session = lock(&self.session)?;
        read_object(session.client()?, &self.objects, path)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        let mut session = lock(&self.session)?;
        create_object(session.client()?, &self.objects, path, &bytes)
            .map_err(|_| CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut session = lock(&self.session)?;
        swap_object(
            session.client()?,
            &self.objects,
            path,
            expected_generation,
            &bytes,
        )
        .map_err(|error| {
            // A lost connection after the statement was sent leaves the write possibly landed.
            if connection_lost(&error) {
                CommitError::OutcomeUnknown
            } else {
                CommitError::StoreFailure
            }
        })
    }

    // `collects_objects` keeps its default: listing serves a tool's own records, and collecting
    // control objects by age is not turned on for this store here.
    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        let mut session = lock(&self.session)?;
        let limit = i64::try_from(max_objects.saturating_add(1)).unwrap_or(i64::MAX);
        let rows = session
            .client()?
            .query(
                &format!(
                    "SELECT path, generation, updated_at, octet_length(bytes)::bigint FROM {} WHERE starts_with(path, $1) ORDER BY path LIMIT $2",
                    self.objects
                ),
                &[&prefix, &limit],
            )
            .map_err(|_| CommitError::StoreFailure)?;
        if rows.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        rows.iter()
            .map(|row| {
                let generation: i64 = row.get(1);
                let bytes: i64 = row.get(3);
                Ok(ListedObject {
                    path: row.get(0),
                    generation: u64::try_from(generation).map_err(|_| CommitError::StoreFailure)?,
                    updated_at: row.get(2),
                    bytes: u64::try_from(bytes).map_err(|_| CommitError::StoreFailure)?,
                })
            })
            .collect()
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        _timeout: Duration,
    ) -> Result<bool, CommitError> {
        let mut session = lock(&self.session)?;
        let generation = i64::try_from(generation).map_err(|_| CommitError::StoreFailure)?;
        let deleted = session
            .client()?
            .execute(
                &format!(
                    "DELETE FROM {} WHERE path = $1 AND generation = $2",
                    self.objects
                ),
                &[&path, &generation],
            )
            .map_err(|_| CommitError::StoreFailure)?;
        Ok(deleted == 1)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.read_output(object, usize::MAX, timeout).map(|_| ())
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let mut session = lock(&self.session)?;
        read_output_object(session.client()?, &self.objects, object, max_bytes)
    }
}

/// The control port of the publication transaction: the same reads and compare-and-swaps, on the
/// open transaction. The pointer written through it becomes visible only with the rows.
pub(crate) struct TransactionControl<'a, 'c> {
    pub(crate) transaction: &'a mut postgres::Transaction<'c>,
    pub(crate) objects: &'a str,
}

impl CommitControlPort for TransactionControl<'_, '_> {
    fn read(
        &mut self,
        path: &str,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        read_object(self.transaction, self.objects, path)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        create_object(self.transaction, self.objects, path, &bytes)
            .map_err(|_| CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        swap_object(
            self.transaction,
            self.objects,
            path,
            expected_generation,
            &bytes,
        )
        .map_err(|_| CommitError::StoreFailure)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        read_output_object(self.transaction, self.objects, object, max_bytes)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.read_output(object, usize::MAX, timeout).map(|_| ())
    }
}
