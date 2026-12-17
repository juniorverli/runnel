//! Bounded synchronous bridge to the TDS client and versioned control objects.
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, VersionedObject};
use std::time::{Duration, Instant};
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Row, ToSql};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

use crate::{DestinationConfig, quote};

pub(crate) const CONTROL_TABLE: &str = "runnel_control_objects";
pub(crate) const OWNERS_TABLE: &str = "runnel_table_owners";
pub(crate) const TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) type Tds = Client<Compat<TcpStream>>;

pub(crate) struct Session {
    runtime: tokio::runtime::Runtime,
    client: Option<Tds>,
    connector: Connector,
    deadline: Option<Instant>,
}

#[derive(Clone)]
pub(crate) struct Connector {
    config: Config,
    host: String,
    port: u16,
    plaintext: bool,
}

/// A connection or statement the server refused or lost: noted, and a store failure.
fn failed<E: std::error::Error + 'static>(error: E) -> CommitError {
    crate::refusal::saw(&error);
    crate::refusal::note("database_failed");
    CommitError::StoreFailure
}

impl Connector {
    pub(crate) fn new(settings: &DestinationConfig, credential: &str) -> Self {
        let mut config = Config::new();
        config.host(&settings.host);
        config.port(settings.port);
        config.database(&settings.database);
        config.encryption(if settings.plaintext {
            EncryptionLevel::NotSupported
        } else {
            EncryptionLevel::On
        });
        config.authentication(match &settings.username {
            Some(user) => AuthMethod::sql_server(user, credential),
            None => AuthMethod::aad_token(credential),
        });
        Self {
            config,
            host: settings.host.clone(),
            port: settings.port,
            plaintext: settings.plaintext,
        }
    }

    async fn connect(&self) -> Result<Tds, CommitError> {
        // Check the connected peer before transmitting the login. A DNS override of
        // localhost must never turn the plaintext exception into a remote login.
        let socket = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(failed)?;
        if self.plaintext && !socket.peer_addr().is_ok_and(|peer| peer.ip().is_loopback()) {
            crate::refusal::note("database_failed");
            return Err(CommitError::StoreFailure);
        }
        Client::connect(self.config.clone(), socket.compat_write())
            .await
            .map_err(failed)
    }
}

impl Session {
    pub(crate) fn new(connector: Connector) -> Result<Self, CommitError> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| CommitError::StoreFailure)?;
        Ok(Self {
            runtime,
            client: None,
            connector,
            deadline: None,
        })
    }

    pub(crate) fn deadline(&mut self, timeout: Duration) {
        self.deadline = Instant::now().checked_add(timeout);
    }

    /// Forget the deadline of the publication, so the session can serve the next window.
    pub(crate) fn clear_deadline(&mut self) {
        self.deadline = None;
    }

    pub(crate) fn remaining(&self, timeout: Duration) -> Result<Duration, CommitError> {
        let remaining = self.deadline.map_or(timeout, |deadline| {
            timeout.min(deadline.saturating_duration_since(Instant::now()))
        });
        if remaining.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        Ok(remaining)
    }

    pub(crate) fn connected(&mut self, timeout: Duration) -> Result<(), CommitError> {
        if self.client.is_none() {
            let time = self.remaining(timeout)?;
            self.client = Some(
                self.runtime
                    .block_on(async { tokio::time::timeout(time, self.connector.connect()).await })
                    .map_err(|_| {
                        crate::refusal::saw_class("timeout");
                        crate::refusal::note("database_failed");
                        CommitError::StoreFailure
                    })??,
            );
        }
        Ok(())
    }

    pub(crate) fn disconnect(&mut self) {
        self.client.take();
    }

    pub(crate) fn query(
        &mut self,
        sql: &str,
        values: &[&dyn ToSql],
        timeout: Duration,
    ) -> Result<Option<Row>, CommitError> {
        let started = Instant::now();
        self.connected(timeout)?;
        let time = self.remaining(timeout.saturating_sub(started.elapsed()))?;
        let client = self.client.as_mut().ok_or(CommitError::StoreFailure)?;
        let result = self.runtime.block_on(async {
            tokio::time::timeout(time, async {
                client.query(sql, values).await?.into_row().await
            })
            .await
        });
        crate::refusal::saw_outcome(&result);
        match result {
            Ok(Ok(row)) => Ok(row),
            _ => {
                crate::refusal::note("database_failed");
                self.disconnect();
                Err(CommitError::StoreFailure)
            }
        }
    }

    pub(crate) fn batch(&mut self, sql: &str, timeout: Duration) -> Result<(), CommitError> {
        let started = Instant::now();
        self.connected(timeout)?;
        let time = self.remaining(timeout.saturating_sub(started.elapsed()))?;
        let client = self.client.as_mut().ok_or(CommitError::StoreFailure)?;
        let result = self.runtime.block_on(async {
            tokio::time::timeout(time, async {
                client.simple_query(sql).await?.into_results().await
            })
            .await
        });
        crate::refusal::saw_outcome(&result);
        match result {
            Ok(Ok(_)) => Ok(()),
            _ => {
                crate::refusal::note("database_failed");
                self.disconnect();
                Err(CommitError::StoreFailure)
            }
        }
    }

    pub(crate) fn existing(&mut self) -> Result<(&tokio::runtime::Runtime, &mut Tds), CommitError> {
        Ok((
            &self.runtime,
            self.client.as_mut().ok_or(CommitError::StoreFailure)?,
        ))
    }
}

pub(crate) struct Control {
    pub(crate) session: Session,
    table: String,
    locked: bool,
}

impl Control {
    pub(crate) fn new(session: Session, schema: &str, locked: bool) -> Result<Self, CommitError> {
        let table = format!("{}.[{CONTROL_TABLE}]", quote(schema)?);
        Ok(Self {
            session,
            table,
            locked,
        })
    }

    /// Use a control table that a run already made. Nothing is created: without the schema or the
    /// table the result is `None`, so the operator commands report an unknown pipeline and never
    /// make a store.
    pub(crate) fn open_existing(
        session: Session,
        schema: &str,
    ) -> Result<Option<Self>, CommitError> {
        let mut control = Self::new(session, schema, false)?;
        let table = control.table.clone();
        let found: Option<i32> = control
            .session
            .query(
                "SELECT CASE WHEN OBJECT_ID(@P1, 'U') IS NULL THEN 0 ELSE 1 END",
                &[&table],
                TIMEOUT,
            )?
            .map(|row| row.try_get(0).map_err(|_| CommitError::StoreFailure))
            .transpose()?
            .flatten();
        Ok((found == Some(1)).then_some(control))
    }

    pub(crate) fn initialize(&mut self, schema: &str) -> Result<(), CommitError> {
        let quoted = quote(schema)?;
        let schema_ddl = format!("CREATE SCHEMA {quoted}");
        let owners = format!("{quoted}.[{OWNERS_TABLE}]");
        self.session.query(
            &format!(
                "SET XACT_ABORT ON; BEGIN TRANSACTION;
             DECLARE @lock int;
             EXEC @lock = sys.sp_getapplock @Resource = N'runnel-control-tables-v1',
                 @LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = 8000;
             IF @lock < 0 THROW 51000, 'Control initialization lock unavailable.', 1;
             IF SCHEMA_ID(@P1) IS NULL EXEC(@P2);
             IF OBJECT_ID(@P3, 'U') IS NULL CREATE TABLE {} (
                 [path] binary(32) PRIMARY KEY,
                 [generation] bigint NOT NULL, [bytes] varbinary(max) NOT NULL
             );
             IF OBJECT_ID(@P4, 'U') IS NULL CREATE TABLE {owners} (
                 [object_id] int PRIMARY KEY, [owner] nvarchar(128) NOT NULL,
                 [layout] nvarchar(max) NOT NULL
             );
             COMMIT TRANSACTION;",
                self.table
            ),
            &[&schema, &schema_ddl, &self.table, &owners],
            TIMEOUT,
        )?;
        Ok(())
    }
}

fn path_key(path: &str) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    Sha256::digest(path.as_bytes()).to_vec()
}

impl CommitControlPort for Control {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let hint = if self.locked {
            "UPDLOCK, HOLDLOCK"
        } else {
            "READCOMMITTEDLOCK"
        };
        self.session
            .query(
                &format!(
                    "SELECT [generation], [bytes] FROM {} WITH ({hint}) WHERE [path] = @P1",
                    self.table
                ),
                &[&path_key(path)],
                timeout,
            )?
            .map(|row| {
                let generation: i64 = row
                    .try_get(0)
                    .map_err(|_| CommitError::StoreFailure)?
                    .ok_or(CommitError::StoreFailure)?;
                let bytes: &[u8] = row
                    .try_get(1)
                    .map_err(|_| CommitError::StoreFailure)?
                    .ok_or(CommitError::StoreFailure)?;
                Ok(VersionedObject {
                    generation: generation as u64,
                    bytes: bytes.to_vec(),
                })
            })
            .transpose()
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.compare_and_swap(path, None, bytes.clone(), timeout)? {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => self
                .read(path, timeout)?
                .filter(|current| current.bytes == bytes)
                .map(|current| current.generation)
                .ok_or(CommitError::ConcurrentModification),
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let table = &self.table;
        let key = path_key(path);
        let result = match expected {
            Some(expected) => {
                let expected = i64::try_from(expected).map_err(|_| CommitError::StoreFailure)?;
                self.session.query(
                    &format!(
                        "UPDATE {table} SET [generation] = [generation] + 1, [bytes] = @P2
                     OUTPUT inserted.[generation] WHERE [path] = @P1 AND [generation] = @P3"
                    ),
                    &[&key, &bytes, &expected],
                    timeout,
                )
            }
            None => self.session.query(
                &format!(
                "INSERT INTO {table} ([path], [generation], [bytes]) OUTPUT inserted.[generation]
                 SELECT @P1, 1, @P2 WHERE NOT EXISTS (
                     SELECT 1 FROM {table} WITH (UPDLOCK, HOLDLOCK) WHERE [path] = @P1
                 )"
            ),
                &[&key, &bytes],
                timeout,
            ),
        }
        .map_err(|error| {
            if self.locked {
                error
            } else {
                CommitError::OutcomeUnknown
            }
        })?;
        match result {
            Some(row) => {
                let generation: i64 = row
                    .try_get(0)
                    .map_err(|_| CommitError::StoreFailure)?
                    .ok_or(CommitError::StoreFailure)?;
                Ok(CasResult::Written {
                    generation: generation as u64,
                })
            }
            None => Ok(CasResult::Conflict),
        }
    }
}
