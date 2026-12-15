//! The Databricks SQL Statement Execution API: submit a statement, poll it, and cancel it.
//! Every statement runs on the configured warehouse with inline JSON results.

use std::{
    io::Read,
    time::{Duration, Instant},
};

use reqwest::blocking::{Client, Response};
use runnel_core::destinations::signals;
use runnel_core::execution::CancellationPort;
use runnel_http::{HardenedOptions, hardened_blocking_client};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::auth::Auth;
use crate::control::DESTINATION_TYPE;
use crate::planner::MAX_STATEMENT_BYTES;

const STATEMENTS: &str = "api/2.0/sql/statements";
/// The most response body the client reads. A result that does not fit is refused.
const RESPONSE_LIMIT: u64 = 8 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Time between two polls of a running statement.
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Why a SQL step failed. Each variant has one stable code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlError {
    /// The credentials or the token exchange were refused.
    Authentication,
    /// A response is not in the shape this destination reads.
    InvalidResponse,
    /// The service refused the request: bad statement, missing grant, unknown warehouse.
    Rejected,
    /// The statement ended in an error. It did not apply.
    Failed,
    /// The outcome is not known: a transport failure, a timeout, or an unreadable status.
    Unknown,
    /// The run was cancelled, or its deadline passed, before the step could finish.
    Stopped,
    /// A table is not a managed Delta table with catalog-managed commits.
    CatalogManagedRequired,
    /// An existing table does not match the record schema.
    SchemaMismatch,
    /// An append's outcome is unknown. It is not submitted again without a check.
    AppendAmbiguous,
    /// A separate-mode step's outcome is unknown.
    SeparatePending,
    /// The control row does not hold this attempt.
    ControlConflict,
    /// The plan cannot be expressed as statements: a name, a path, or a size is refused.
    InvalidPlan,
}

impl SqlError {
    /// The stable code of this error, as it appears in run outcomes.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Authentication => "RNL-DATABRICKS-AUTH",
            Self::InvalidResponse => "RNL-DATABRICKS-RESPONSE",
            Self::Rejected => "RNL-DATABRICKS-REJECTED",
            Self::Failed => "RNL-DATABRICKS-STATEMENT-FAILED",
            Self::Unknown => "RNL-DATABRICKS-OUTCOME-UNKNOWN",
            Self::Stopped => "RNL-DATABRICKS-STOPPED",
            Self::CatalogManagedRequired => "RNL-DATABRICKS-CATALOG-MANAGED-REQUIRED",
            Self::SchemaMismatch => "RNL-DATABRICKS-SCHEMA-MISMATCH",
            Self::AppendAmbiguous => "RNL-DATABRICKS-APPEND-OUTCOME-UNKNOWN",
            Self::SeparatePending => "RNL-DATABRICKS-SEPARATE-OUTCOME-UNKNOWN",
            Self::ControlConflict => "RNL-DATABRICKS-CONTROL-CONFLICT",
            Self::InvalidPlan => "RNL-DATABRICKS-PLAN",
        }
    }
}

impl SqlError {
    /// The closed class of this error, for the events and counters of a call whose answer the
    /// destination ignores. The text of the service never leaves with it.
    pub(crate) fn reason(self) -> runnel_core::destinations::signals::Reason {
        use runnel_core::destinations::signals::Reason;
        match self {
            Self::Authentication => Reason::Unauthenticated,
            Self::Rejected | Self::Failed | Self::InvalidPlan => Reason::Rejected,
            Self::Unknown | Self::AppendAmbiguous | Self::SeparatePending => Reason::Transport,
            Self::Stopped => Reason::Cancelled,
            Self::ControlConflict => Reason::Precondition,
            Self::InvalidResponse | Self::CatalogManagedRequired | Self::SchemaMismatch => {
                Reason::Other
            }
        }
    }
}

/// A named statement parameter. The value never enters the statement text.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct Parameter {
    name: String,
    value: String,
    #[serde(rename = "type")]
    kind: &'static str,
}

impl Parameter {
    pub(crate) fn string(name: &str, value: &str) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            kind: "STRING",
        }
    }

    pub(crate) fn number(name: &str, value: u64) -> Self {
        Self {
            name: name.into(),
            value: value.to_string(),
            kind: "BIGINT",
        }
    }
}

/// A statement as the service reports it.
#[derive(Deserialize)]
pub(crate) struct Statement {
    pub statement_id: String,
    status: Status,
    result: Option<Rows>,
    manifest: Option<Manifest>,
}

#[derive(Deserialize)]
struct Status {
    state: PollState,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum PollState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Canceled,
    Closed,
}

#[derive(Deserialize)]
struct Rows {
    data_array: Option<Vec<Vec<Option<String>>>>,
}

#[derive(Deserialize)]
struct Manifest {
    #[serde(default)]
    truncated: bool,
    #[serde(default)]
    total_chunk_count: u32,
    schema: Option<ResultSchema>,
}

#[derive(Deserialize)]
struct ResultSchema {
    columns: Vec<ResultColumn>,
}

#[derive(Deserialize)]
struct ResultColumn {
    name: String,
    position: usize,
}

impl Statement {
    /// The position of a result column, by name, when the service reports the schema.
    pub(crate) fn column_position(&self, name: &str) -> Option<usize> {
        self.manifest
            .as_ref()?
            .schema
            .as_ref()?
            .columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
            .map(|column| column.position)
    }

    /// The rows of a result that arrived in one inline chunk. A chunked result is refused.
    pub(crate) fn rows(self) -> Result<Vec<Vec<Option<String>>>, SqlError> {
        if self
            .manifest
            .is_some_and(|manifest| manifest.truncated || manifest.total_chunk_count > 1)
        {
            return Err(SqlError::InvalidResponse);
        }
        Ok(self
            .result
            .and_then(|rows| rows.data_array)
            .unwrap_or_default())
    }
}

/// One SQL client: a warehouse on one workspace, with one credential source.
pub struct SqlApi {
    client: Client,
    host: url::Url,
    warehouse: String,
    auth: Auth,
}

impl SqlApi {
    /// Build a client. Plain HTTP is allowed only with `https_only` off and a loopback host, which
    /// is what the offline tests use.
    pub(crate) fn new(
        host: url::Url,
        warehouse: String,
        auth: Auth,
        https_only: bool,
    ) -> Result<Self, SqlError> {
        let loopback = host
            .host_str()
            .is_some_and(|name| matches!(name, "127.0.0.1" | "[::1]"));
        if !https_only && !loopback {
            return Err(SqlError::InvalidPlan);
        }
        let mut options = HardenedOptions::https();
        options.https_only = https_only;
        options.never_retry = true;
        options.connect_timeout = Some(CONNECT_TIMEOUT);
        let client = hardened_blocking_client(&options).map_err(|_| SqlError::InvalidPlan)?;
        Ok(Self {
            client,
            host,
            warehouse,
            auth,
        })
    }

    /// Submit a statement without waiting for it. The wait is zero, so the response returns at once.
    pub(crate) fn submit(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        tag: Option<&str>,
        timeout: Duration,
    ) -> Result<Statement, SqlError> {
        if sql.len() > MAX_STATEMENT_BYTES {
            return Err(SqlError::InvalidPlan);
        }
        let mut body = json!({
            "warehouse_id": self.warehouse,
            "statement": sql,
            "parameters": parameters,
            "wait_timeout": "0s",
            "on_wait_timeout": "CONTINUE",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        });
        if let Some(tag) = tag {
            body["query_tags"] = json!([{"key": "runnel_operation", "value": tag}]);
        }
        self.request(reqwest::Method::POST, STATEMENTS, Some(body), timeout)
    }

    /// Run a statement and wait for its rows.
    pub(crate) fn execute(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        end: Instant,
        cancel: &dyn CancellationPort,
    ) -> Result<Vec<Vec<Option<String>>>, SqlError> {
        self.execute_result(sql, parameters, end, cancel)?.rows()
    }

    /// Run a statement and wait for it, returning the whole statement.
    pub(crate) fn execute_result(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
        end: Instant,
        cancel: &dyn CancellationPort,
    ) -> Result<Statement, SqlError> {
        if cancel.is_cancelled() {
            return Err(SqlError::Stopped);
        }
        let statement = self.submit(sql, parameters, None, remaining(end)?)?;
        let id = statement.statement_id.clone();
        self.wait(&id, Some(statement), end, cancel)
    }

    /// Check that the warehouse answers.
    pub fn check(&mut self, timeout: Duration) -> Result<(), SqlError> {
        self.execute("SELECT 1", &[], Instant::now() + timeout, &NeverCancel)?;
        Ok(())
    }

    /// Poll a statement until it succeeds or fails. At the deadline, or on cancellation, the
    /// statement is cancelled and the outcome is reported as unknown.
    pub(crate) fn wait(
        &mut self,
        id: &str,
        mut statement: Option<Statement>,
        end: Instant,
        cancel: &dyn CancellationPort,
    ) -> Result<Statement, SqlError> {
        if id.is_empty()
            || id.len() > 128
            || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(SqlError::InvalidResponse);
        }
        let path = format!("{STATEMENTS}/{id}");
        loop {
            if let Some(value) = statement.take() {
                if value.statement_id != id {
                    return Err(SqlError::Unknown);
                }
                match value.status.state {
                    PollState::Succeeded => return Ok(value),
                    PollState::Failed | PollState::Canceled => return Err(SqlError::Failed),
                    PollState::Closed => return Err(SqlError::Unknown),
                    PollState::Pending | PollState::Running => {}
                }
            }
            if cancel.is_cancelled() || Instant::now() >= end {
                let cancelled: Result<Value, SqlError> = self.request(
                    reqwest::Method::POST,
                    &format!("{path}/cancel"),
                    None,
                    Duration::from_secs(2),
                );
                if let Err(error) = cancelled {
                    signals::swallowed(DESTINATION_TYPE, "cancel_statement", error.reason());
                }
                return Err(SqlError::Unknown);
            }
            std::thread::sleep(remaining(end)?.min(POLL_INTERVAL));
            match self.request(reqwest::Method::GET, &path, None, remaining(end)?) {
                Ok(value) => statement = Some(value),
                Err(SqlError::Unknown | SqlError::InvalidResponse) => {}
                Err(_) => return Err(SqlError::Unknown),
            }
        }
    }

    fn request<T: DeserializeOwned>(
        &mut self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
        timeout: Duration,
    ) -> Result<T, SqlError> {
        let start = Instant::now();
        let endpoint = self.host.join(path).map_err(|_| SqlError::InvalidPlan)?;
        let bearer = self.auth.bearer(&self.client, &self.host, timeout)?;
        let timeout = timeout
            .checked_sub(start.elapsed())
            .filter(|left| !left.is_zero())
            .ok_or(SqlError::Stopped)?;
        let mut request = self
            .client
            .request(method, endpoint)
            .timeout(timeout)
            .bearer_auth(bearer);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().map_err(|_| SqlError::Unknown)?;
        let status = response.status();
        if !status.is_success() {
            return Err(match status.as_u16() {
                401 => SqlError::Authentication,
                400 | 403 | 404 | 409 | 422 => SqlError::Rejected,
                _ => SqlError::Unknown,
            });
        }
        read_json(response, RESPONSE_LIMIT)
    }
}

/// The time left before `end`, or `Stopped` when it has passed.
pub(crate) fn remaining(end: Instant) -> Result<Duration, SqlError> {
    end.checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or(SqlError::Stopped)
}

/// Read a response body of at most `cap` bytes as JSON.
pub(crate) fn read_json<T: DeserializeOwned>(response: Response, cap: u64) -> Result<T, SqlError> {
    let mut body = Vec::new();
    response
        .take(cap + 1)
        .read_to_end(&mut body)
        .map_err(|_| SqlError::InvalidResponse)?;
    if body.len() as u64 > cap {
        return Err(SqlError::InvalidResponse);
    }
    serde_json::from_slice(&body).map_err(|_| SqlError::InvalidResponse)
}

struct NeverCancel;

impl CancellationPort for NeverCancel {
    fn is_cancelled(&self) -> bool {
        false
    }
}
