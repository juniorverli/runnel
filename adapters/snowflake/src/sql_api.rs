//! Snowflake SQL API v2 client:
//! - `POST /api/v2/statements` with `requestId` (UUID) and `retry=true` on idempotent retries.
//! - Asynchronous statement polling via `GET /api/v2/statements/{statementHandle}`.
//! - Pure-Rust HTTPS through the shared hardened client (no Snowflake driver, no C library).

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::auth::{AuthError, SnowflakeAuth, auth_headers};
use crate::planner::BindParam;

/// HTTP method for the Snowflake SQL API port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlApiMethod {
    Get,
    Post,
}

/// Raw HTTP response from the Snowflake SQL API port.
#[derive(Debug, Clone)]
pub struct SqlApiHttpResponse {
    pub status: u16,
    pub body: String,
}

/// Port for executing HTTP requests against the Snowflake SQL API.
pub trait SnowflakeHttpPort {
    fn send(
        &mut self,
        method: SqlApiMethod,
        url: &str,
        headers: &[(String, String)],
        body: Option<&str>,
    ) -> Result<SqlApiHttpResponse, SqlApiError>;
}

/// HTTP client backed by `reqwest` with `rustls`. [`ReqwestSnowflakeHttp::hardened`] is the one a
/// run uses; the `Default` client accepts plain HTTP and exists for loopback test servers.
pub struct ReqwestSnowflakeHttp {
    client: reqwest::blocking::Client,
}

impl ReqwestSnowflakeHttp {
    /// The client of a run: HTTPS only, no redirect followed, no proxy read from the environment,
    /// no automatic resend, and the process egress policy applied to the resolved address.
    pub fn hardened() -> Result<Self, SqlApiError> {
        let options = runnel_http::HardenedOptions {
            connect_timeout: Some(Duration::from_secs(10)),
            never_retry: true,
            egress: Some(runnel_http::current_egress_policy(Vec::new())),
            ..runnel_http::HardenedOptions::https()
        };
        let client = runnel_http::hardened_blocking_builder(&options)
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| SqlApiError::Transport("client unavailable".to_owned()))?;
        Ok(Self { client })
    }
}

impl Default for ReqwestSnowflakeHttp {
    fn default() -> Self {
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap_or_else(|_| reqwest::blocking::Client::new());
        Self { client }
    }
}

impl SnowflakeHttpPort for ReqwestSnowflakeHttp {
    fn send(
        &mut self,
        method: SqlApiMethod,
        url: &str,
        headers: &[(String, String)],
        body: Option<&str>,
    ) -> Result<SqlApiHttpResponse, SqlApiError> {
        let mut req = match method {
            SqlApiMethod::Get => self.client.get(url),
            SqlApiMethod::Post => self.client.post(url),
        };
        for (k, v) in headers {
            req = req.header(k.as_str(), v.as_str());
        }
        if let Some(b) = body {
            req = req.body(b.to_owned());
        }
        let resp = req
            .send()
            .map_err(|e| SqlApiError::Transport(e.to_string()))?;
        let status = resp.status().as_u16();
        let text = resp
            .text()
            .map_err(|e| SqlApiError::Transport(e.to_string()))?;
        Ok(SqlApiHttpResponse { status, body: text })
    }
}

/// Request payload for `POST /api/v2/statements`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatementRequest<'a> {
    pub statement: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warehouse: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<BTreeMap<&'static str, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bindings: Option<BTreeMap<String, ApiBinding<'a>>>,
}

/// A single bind variable entry in the SQL API v2 `bindings` map.
#[derive(Debug, Clone, Serialize)]
pub struct ApiBinding<'a> {
    #[serde(rename = "type")]
    pub type_name: &'a str,
    pub value: &'a str,
}

/// Response payload from `POST /api/v2/statements` or `GET /api/v2/statements/{handle}`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatementResponse {
    pub code: Option<String>,
    pub message: Option<String>,
    pub statement_handle: Option<String>,
    pub statement_status_url: Option<String>,
    pub data: Option<Vec<Vec<Option<String>>>>,
    pub result_set_meta_data: Option<ResultSetMetaData>,
}

/// The part of the result description this client reads: how many partitions the rows span.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultSetMetaData {
    #[serde(default)]
    pub partition_info: Vec<serde_json::Value>,
}

/// Polling state machine outcome for a submitted statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollState {
    Succeeded(Option<Vec<Vec<Option<String>>>>),
    Pending { handle: String },
    RetryableError { status: u16, message: String },
    PermanentError { status: u16, message: String },
}

/// Errors from the Snowflake SQL API v2 client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlApiError {
    Auth(AuthError),
    Transport(String),
    InvalidResponse(String),
    ExecutionFailed { status: u16, message: String },
    PollTimeout { handle: String },
}

impl From<AuthError> for SqlApiError {
    fn from(e: AuthError) -> Self {
        Self::Auth(e)
    }
}

impl std::fmt::Display for SqlApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auth(e) => write!(f, "Snowflake auth error: {e}"),
            Self::Transport(msg) => write!(f, "Snowflake HTTP transport error: {msg}"),
            Self::InvalidResponse(msg) => write!(f, "invalid Snowflake SQL API response: {msg}"),
            Self::ExecutionFailed { status, message } => {
                write!(f, "Snowflake SQL API error ({status}): {message}")
            }
            Self::PollTimeout { handle } => {
                write!(f, "Snowflake statement {handle} timed out while polling")
            }
        }
    }
}

impl std::error::Error for SqlApiError {}

/// The closed class of a failed call, for the events and counters of a destination that goes on
/// without the answer. The text of the error never leaves with it.
pub(crate) fn reason(error: &SqlApiError) -> runnel_core::destinations::signals::Reason {
    use runnel_core::destinations::signals::Reason;
    match error {
        SqlApiError::Auth(_) => Reason::Unauthenticated,
        SqlApiError::Transport(_) => Reason::Transport,
        SqlApiError::InvalidResponse(_) => Reason::Other,
        SqlApiError::ExecutionFailed { status, .. } => Reason::of_status(*status),
        SqlApiError::PollTimeout { .. } => Reason::Timeout,
    }
}

/// Classify an HTTP response from `/api/v2/statements` into a [`PollState`].
pub fn classify_response(resp: &SqlApiHttpResponse) -> Result<PollState, SqlApiError> {
    let parsed: Option<StatementResponse> = serde_json::from_str(&resp.body).ok();
    let msg = parsed
        .as_ref()
        .and_then(|p| p.message.clone())
        .unwrap_or_else(|| resp.body.clone());

    match resp.status {
        200 => {
            // Only the first partition of a result is in the response. This client reads small
            // results, so a result that spans more is refused instead of being read in part.
            if parsed
                .as_ref()
                .and_then(|p| p.result_set_meta_data.as_ref())
                .is_some_and(|meta| meta.partition_info.len() > 1)
            {
                return Err(SqlApiError::InvalidResponse(
                    "result spans several partitions".to_owned(),
                ));
            }
            let data = parsed.and_then(|p| p.data);
            Ok(PollState::Succeeded(data))
        }
        202 => {
            let handle = parsed.and_then(|p| p.statement_handle).ok_or_else(|| {
                SqlApiError::InvalidResponse("202 missing statementHandle".to_owned())
            })?;
            Ok(PollState::Pending { handle })
        }
        408 | 429 | 500 | 502 | 503 | 504 => Ok(PollState::RetryableError {
            status: resp.status,
            message: msg,
        }),
        status => Ok(PollState::PermanentError {
            status,
            message: msg,
        }),
    }
}

/// Client configuration for the Snowflake SQL API v2.
#[derive(Debug, Clone)]
pub struct SqlApiConfig {
    /// Base URL, e.g. `https://<account>.snowflakecomputing.com` (or `http://127.0.0.1:<port>` in tests).
    pub base_url: String,
    pub database: String,
    pub schema: String,
    pub warehouse: Option<String>,
    pub role: Option<String>,
    pub auth: SnowflakeAuth,
    pub poll_interval: Duration,
    pub max_polls: usize,
}

/// Submit a statement (or multi-statement block) with an explicit `request_id` and poll until completion.
#[allow(clippy::too_many_arguments)]
pub fn execute_statement(
    http: &mut dyn SnowflakeHttpPort,
    cfg: &SqlApiConfig,
    sql: &str,
    statement_count: usize,
    bindings: Option<&BTreeMap<String, BindParam>>,
    request_id: &str,
    is_retry: bool,
    now_secs: i64,
) -> Result<Option<Vec<Vec<Option<String>>>>, SqlApiError> {
    let (auth_val, token_type) = auth_headers(&cfg.auth, now_secs)?;
    let mut headers = vec![
        ("Authorization".to_owned(), auth_val),
        ("Content-Type".to_owned(), "application/json".to_owned()),
        ("Accept".to_owned(), "application/json".to_owned()),
        (
            "User-Agent".to_owned(),
            format!("{}-snowflake/0.1", runnel_core::product::NAME),
        ),
    ];
    if let Some(tt) = token_type {
        headers.push((
            "X-Snowflake-Authorization-Token-Type".to_owned(),
            tt.to_owned(),
        ));
    }

    let mut params = BTreeMap::new();
    params.insert("MULTI_STATEMENT_COUNT", statement_count.to_string());

    let api_bindings = bindings.map(|b| {
        b.iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    ApiBinding {
                        type_name: v.type_name,
                        value: v.value.as_str(),
                    },
                )
            })
            .collect()
    });

    let payload = StatementRequest {
        statement: sql,
        timeout: Some(300),
        database: Some(&cfg.database),
        schema: Some(&cfg.schema),
        warehouse: cfg.warehouse.as_deref(),
        role: cfg.role.as_deref(),
        parameters: Some(params),
        bindings: api_bindings,
    };
    let body_json =
        serde_json::to_string(&payload).map_err(|e| SqlApiError::InvalidResponse(e.to_string()))?;

    let base = cfg.base_url.trim_end_matches('/');
    let mut url = format!("{base}/api/v2/statements?async=true&requestId={request_id}");
    if is_retry {
        url.push_str("&retry=true");
    }

    let resp = http.send(SqlApiMethod::Post, &url, &headers, Some(&body_json))?;
    let mut state = classify_response(&resp)?;

    for _ in 0..cfg.max_polls {
        match state {
            PollState::Succeeded(data) => return Ok(data),
            PollState::Pending { handle } => {
                if !cfg.poll_interval.is_zero() {
                    std::thread::sleep(cfg.poll_interval);
                }
                let poll_url = format!("{base}/api/v2/statements/{handle}");
                let poll_resp = http.send(SqlApiMethod::Get, &poll_url, &headers, None)?;
                state = classify_response(&poll_resp)?;
            }
            PollState::RetryableError { status, message }
            | PollState::PermanentError { status, message } => {
                return Err(SqlApiError::ExecutionFailed { status, message });
            }
        }
    }

    match state {
        PollState::Pending { handle } => Err(SqlApiError::PollTimeout { handle }),
        PollState::Succeeded(data) => Ok(data),
        PollState::RetryableError { status, message }
        | PollState::PermanentError { status, message } => {
            Err(SqlApiError::ExecutionFailed { status, message })
        }
    }
}
