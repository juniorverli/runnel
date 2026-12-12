//! Amazon Redshift Data API HTTPS client with AWS Signature Version 4 signing.
//!
//! Supports `ExecuteStatement`, `BatchExecuteStatement`, `DescribeStatement`,
//! `GetStatementResult`, and `CancelStatement` for both provisioned clusters
//! and Redshift Serverless workgroups.

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_s3_client::credentials::{CredentialsProvider, S3Credentials};
use runnel_s3_client::sigv4::{SigV4Input, sha256_hex, sign_request};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const REDSHIFT_DATA_SERVICE: &str = "redshift-data";

/// Target Redshift compute resource: provisioned cluster or Serverless workgroup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RedshiftTarget {
    Provisioned {
        cluster_identifier: String,
        database: String,
        db_user: Option<String>,
        secret_arn: Option<String>,
    },
    Serverless {
        workgroup_name: String,
        database: String,
        secret_arn: Option<String>,
    },
}

/// Configuration for the Redshift Data API client.
#[derive(Debug, Clone)]
pub struct DataApiConfig {
    pub region: String,
    pub target: RedshiftTarget,
    /// Optional endpoint override (e.g., `http://127.0.0.1:PORT` for loopback tests).
    pub endpoint_override: Option<String>,
    pub poll_interval: Duration,
    pub poll_timeout: Duration,
}

/// Named parameter for `ExecuteStatement` (not supported by `BatchExecuteStatement`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlParameter {
    pub name: String,
    pub value: String,
}

/// HTTP response from the Redshift Data API.
#[derive(Debug, Clone)]
pub struct DataApiHttpResponse {
    pub status: u16,
    pub body: String,
}

/// HTTP method for Data API calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataApiMethod {
    Post,
}

/// Port trait for sending signed HTTP requests to the Redshift Data API.
pub trait RedshiftHttpPort {
    fn send(
        &mut self,
        method: DataApiMethod,
        url: &str,
        headers: &BTreeMap<String, String>,
        body: &str,
    ) -> Result<DataApiHttpResponse, String>;
}

/// Production `reqwest::blocking` implementation of [`RedshiftHttpPort`].
pub struct ReqwestRedshiftHttp {
    client: reqwest::blocking::Client,
}

impl ReqwestRedshiftHttp {
    pub fn new(timeout: Duration) -> Result<Self, DataApiError> {
        let client = reqwest::blocking::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| DataApiError::Transport(e.to_string()))?;
        Ok(Self { client })
    }
}

impl RedshiftHttpPort for ReqwestRedshiftHttp {
    fn send(
        &mut self,
        _method: DataApiMethod,
        url: &str,
        headers: &BTreeMap<String, String>,
        body: &str,
    ) -> Result<DataApiHttpResponse, String> {
        let mut req = self.client.post(url).body(body.to_owned());
        for (k, v) in headers {
            req = req.header(k.as_str(), v.as_str());
        }
        let resp = req.send().map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let text = resp.text().map_err(|e| e.to_string())?;
        Ok(DataApiHttpResponse { status, body: text })
    }
}

/// Polling state for a Redshift Data API statement execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollState {
    Pending,
    Finished,
    Aborted,
    Failed(String),
}

/// Errors returned by the Redshift Data API client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataApiError {
    Transport(String),
    Credentials(String),
    Rejected { status: u16, message: String },
    ExecutionFailed { status: u16, message: String },
    Aborted,
    Timeout,
    InvalidResponse(String),
}

impl std::fmt::Display for DataApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(msg) => write!(f, "Redshift Data API transport error: {msg}"),
            Self::Credentials(msg) => write!(f, "AWS credentials error: {msg}"),
            Self::Rejected { status, message } => {
                write!(f, "Redshift Data API rejected ({status}): {message}")
            }
            Self::ExecutionFailed { status, message } => {
                write!(
                    f,
                    "Redshift Data API execution failed ({status}): {message}"
                )
            }
            Self::Aborted => write!(f, "Redshift Data API statement was aborted"),
            Self::Timeout => write!(f, "Redshift Data API statement polling timed out"),
            Self::InvalidResponse(msg) => write!(f, "Invalid Redshift Data API response: {msg}"),
        }
    }
}

impl std::error::Error for DataApiError {}

/// Sign a Redshift Data API POST request using [`runnel_s3_client::sigv4::sign_request`].
pub fn sign_data_api_request(
    action: &str,
    endpoint_url: &str,
    region: &str,
    body: &str,
    creds: &S3Credentials,
    now_secs: i64,
) -> Result<BTreeMap<String, String>, DataApiError> {
    let parsed = url::Url::parse(endpoint_url)
        .map_err(|e| DataApiError::InvalidResponse(format!("invalid endpoint URL: {e}")))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| DataApiError::InvalidResponse("endpoint URL missing host".to_owned()))?;
    let host_header = match parsed.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_owned(),
    };

    let dt: DateTime<Utc> = DateTime::from_timestamp(now_secs, 0).unwrap_or_else(Utc::now);
    let amz_date = dt.format("%Y%m%dT%H%M%SZ").to_string();
    let payload_hash = sha256_hex(body.as_bytes());

    let mut headers = BTreeMap::new();
    headers.insert(
        "content-type".to_owned(),
        "application/x-amz-json-1.1".to_owned(),
    );
    headers.insert("host".to_owned(), host_header);
    headers.insert("x-amz-date".to_owned(), amz_date.clone());
    headers.insert("x-amz-target".to_owned(), format!("RedshiftData.{action}"));
    if let Some(token) = &creds.session_token {
        headers.insert("x-amz-security-token".to_owned(), token.clone());
    }

    let auth = sign_request(&SigV4Input {
        method: "POST",
        canonical_uri: "/",
        query_params: &[],
        headers: &headers,
        payload_hash: &payload_hash,
        amz_date: &amz_date,
        region,
        service: REDSHIFT_DATA_SERVICE,
        access_key_id: &creds.access_key_id,
        secret_access_key: &creds.secret_access_key,
    });
    headers.insert("authorization".to_owned(), auth);
    Ok(headers)
}

fn endpoint_for(cfg: &DataApiConfig) -> String {
    cfg.endpoint_override
        .clone()
        .unwrap_or_else(|| format!("https://redshift-data.{}.amazonaws.com/", cfg.region))
}

fn target_fields(target: &RedshiftTarget, map: &mut serde_json::Map<String, Value>) {
    match target {
        RedshiftTarget::Provisioned {
            cluster_identifier,
            database,
            db_user,
            secret_arn,
        } => {
            map.insert(
                "ClusterIdentifier".to_owned(),
                Value::String(cluster_identifier.clone()),
            );
            map.insert("Database".to_owned(), Value::String(database.clone()));
            if let Some(u) = db_user {
                map.insert("DbUser".to_owned(), Value::String(u.clone()));
            }
            if let Some(s) = secret_arn {
                map.insert("SecretArn".to_owned(), Value::String(s.clone()));
            }
        }
        RedshiftTarget::Serverless {
            workgroup_name,
            database,
            secret_arn,
        } => {
            map.insert(
                "WorkgroupName".to_owned(),
                Value::String(workgroup_name.clone()),
            );
            map.insert("Database".to_owned(), Value::String(database.clone()));
            if let Some(s) = secret_arn {
                map.insert("SecretArn".to_owned(), Value::String(s.clone()));
            }
        }
    }
}

/// Classify a `DescribeStatement` JSON response into [`PollState`].
pub fn classify_response(resp: &DataApiHttpResponse) -> Result<PollState, DataApiError> {
    if resp.status >= 500 || resp.status == 429 {
        return Err(DataApiError::ExecutionFailed {
            status: resp.status,
            message: resp.body.clone(),
        });
    }
    if resp.status >= 400 {
        return Err(DataApiError::Rejected {
            status: resp.status,
            message: resp.body.clone(),
        });
    }
    let val: Value = serde_json::from_str(&resp.body)
        .map_err(|e| DataApiError::InvalidResponse(e.to_string()))?;
    let status_str = val
        .get("Status")
        .and_then(Value::as_str)
        .ok_or_else(|| DataApiError::InvalidResponse("missing Status field".to_owned()))?;
    match status_str {
        "SUBMITTED" | "PICKED" | "STARTED" => Ok(PollState::Pending),
        "FINISHED" => Ok(PollState::Finished),
        "ABORTED" => Ok(PollState::Aborted),
        "FAILED" => {
            let err = val
                .get("Error")
                .and_then(Value::as_str)
                .unwrap_or("unknown Redshift error")
                .to_owned();
            Ok(PollState::Failed(err))
        }
        other => Err(DataApiError::InvalidResponse(format!(
            "unexpected statement status: {other}"
        ))),
    }
}

fn post_action(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    action: &str,
    payload: &Value,
    now_secs: i64,
) -> Result<DataApiHttpResponse, DataApiError> {
    let creds = creds_provider
        .credentials()
        .map_err(DataApiError::Credentials)?;
    let url = endpoint_for(cfg);
    let body =
        serde_json::to_string(payload).map_err(|e| DataApiError::InvalidResponse(e.to_string()))?;
    let headers = sign_data_api_request(action, &url, &cfg.region, &body, &creds, now_secs)?;
    let resp = http
        .send(DataApiMethod::Post, &url, &headers, &body)
        .map_err(DataApiError::Transport)?;
    if resp.status >= 500 || resp.status == 429 {
        return Err(DataApiError::ExecutionFailed {
            status: resp.status,
            message: resp.body,
        });
    }
    if resp.status >= 400 {
        return Err(DataApiError::Rejected {
            status: resp.status,
            message: resp.body,
        });
    }
    Ok(resp)
}

/// Submit `ExecuteStatement` and poll `DescribeStatement` until completion.
pub fn execute_statement(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    sql: &str,
    parameters: &[SqlParameter],
    client_token: &str,
    now_secs: i64,
) -> Result<String, DataApiError> {
    let mut map = serde_json::Map::new();
    target_fields(&cfg.target, &mut map);
    map.insert("Sql".to_owned(), Value::String(sql.to_owned()));
    map.insert(
        "ClientToken".to_owned(),
        Value::String(client_token.to_owned()),
    );
    if !parameters.is_empty() {
        let params: Vec<Value> = parameters
            .iter()
            .map(|p| json!({ "name": p.name, "value": p.value }))
            .collect();
        map.insert("Parameters".to_owned(), Value::Array(params));
    }

    let resp = post_action(
        http,
        cfg,
        creds_provider,
        "ExecuteStatement",
        &Value::Object(map),
        now_secs,
    )?;
    let val: Value = serde_json::from_str(&resp.body)
        .map_err(|e| DataApiError::InvalidResponse(e.to_string()))?;
    let id = val
        .get("Id")
        .and_then(Value::as_str)
        .ok_or_else(|| DataApiError::InvalidResponse("missing Id in ExecuteStatement".to_owned()))?
        .to_owned();
    wait_for_statement(http, cfg, creds_provider, &id, now_secs)?;
    Ok(id)
}

/// Submit `BatchExecuteStatement` (runs all SQL statements in one transaction) and poll until completion.
pub fn batch_execute_statement(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    sqls: &[String],
    client_token: &str,
    now_secs: i64,
) -> Result<String, DataApiError> {
    let id = submit_batch(http, cfg, creds_provider, sqls, client_token, now_secs)?;
    wait_for_statement(http, cfg, creds_provider, &id, now_secs)?;
    Ok(id)
}

/// Submit `BatchExecuteStatement` and return the statement id, without waiting for the batch.
///
/// A caller that must know what became of a batch whose poll timed out needs the id: with it,
/// [`describe_statement`] and [`cancel_statement`] ask the service itself.
pub fn submit_batch(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    sqls: &[String],
    client_token: &str,
    now_secs: i64,
) -> Result<String, DataApiError> {
    let mut map = serde_json::Map::new();
    target_fields(&cfg.target, &mut map);
    map.insert(
        "Sqls".to_owned(),
        Value::Array(sqls.iter().cloned().map(Value::String).collect()),
    );
    map.insert(
        "ClientToken".to_owned(),
        Value::String(client_token.to_owned()),
    );

    let resp = post_action(
        http,
        cfg,
        creds_provider,
        "BatchExecuteStatement",
        &Value::Object(map),
        now_secs,
    )?;
    let val: Value = serde_json::from_str(&resp.body)
        .map_err(|e| DataApiError::InvalidResponse(e.to_string()))?;
    Ok(val
        .get("Id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            DataApiError::InvalidResponse("missing Id in BatchExecuteStatement".to_owned())
        })?
        .to_owned())
}

/// Call `DescribeStatement` once for `statement_id`.
pub fn describe_statement(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    statement_id: &str,
    now_secs: i64,
) -> Result<PollState, DataApiError> {
    let resp = post_action(
        http,
        cfg,
        creds_provider,
        "DescribeStatement",
        &json!({ "Id": statement_id }),
        now_secs,
    )?;
    classify_response(&resp)
}

/// Call `GetStatementResult` for a finished statement.
pub fn get_statement_result(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    statement_id: &str,
    now_secs: i64,
) -> Result<Value, DataApiError> {
    let resp = post_action(
        http,
        cfg,
        creds_provider,
        "GetStatementResult",
        &json!({ "Id": statement_id }),
        now_secs,
    )?;
    serde_json::from_str(&resp.body).map_err(|e| DataApiError::InvalidResponse(e.to_string()))
}

/// Call `CancelStatement` for a running statement.
pub fn cancel_statement(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    statement_id: &str,
    now_secs: i64,
) -> Result<(), DataApiError> {
    post_action(
        http,
        cfg,
        creds_provider,
        "CancelStatement",
        &json!({ "Id": statement_id }),
        now_secs,
    )?;
    Ok(())
}

/// Poll `DescribeStatement` until the statement ends, or until the poll timeout of `cfg`.
///
/// # Errors
/// `Timeout`, a transport failure or a server error leave the outcome of the statement unknown.
pub fn wait_for_statement(
    http: &mut dyn RedshiftHttpPort,
    cfg: &DataApiConfig,
    creds_provider: &dyn CredentialsProvider,
    statement_id: &str,
    now_secs: i64,
) -> Result<(), DataApiError> {
    let start = std::time::Instant::now();
    loop {
        // Each request is signed with the time it is sent: a statement that runs for minutes
        // must not be polled with a signature of the minute it was submitted.
        let now = now_secs.saturating_add(i64::try_from(start.elapsed().as_secs()).unwrap_or(0));
        match describe_statement(http, cfg, creds_provider, statement_id, now)? {
            PollState::Finished => return Ok(()),
            PollState::Aborted => return Err(DataApiError::Aborted),
            PollState::Failed(msg) => {
                return Err(DataApiError::ExecutionFailed {
                    status: 200,
                    message: msg,
                });
            }
            PollState::Pending => {
                if start.elapsed() >= cfg.poll_timeout {
                    return Err(DataApiError::Timeout);
                }
                if !cfg.poll_interval.is_zero() {
                    std::thread::sleep(cfg.poll_interval);
                }
            }
        }
    }
}
