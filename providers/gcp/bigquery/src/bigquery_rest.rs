//! The BigQuery REST client: the HTTP port, table, row, and job requests, and
//! provider job reconciliation.
use crate::bigquery_publication::supervise_control_timeout;
use chrono::{DateTime, Utc};
use runnel_core::commit::CommitControlPort;
use runnel_gcp_auth::{
    BigQueryAccessToken, BigQueryAuthError, GoogleAdcTokenProvider, GoogleTokenPort,
};
use runnel_http::{HardenedOptions, hardened_blocking_client};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::time::Duration;

mod schema;
#[cfg(test)]
use schema::{SchemaRelation, relate};
use schema::{TableAdmission, ensure_table_definition, fields, table_admission};

pub(crate) const BIGQUERY_API_ROOT: &str = "https://bigquery.googleapis.com/bigquery/v2";
const MAX_BIGQUERY_BODY_BYTES: usize = 10 * 1024 * 1024;
const MAX_BIGQUERY_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_BIGQUERY_ROWS_PER_REQUEST: usize = 10_000;
/// The closed step a repeated request is said at: a read, a delete, or the insert of staged rows.
fn retry_step(method: BigQueryHttpMethod, url: &str) -> &'static str {
    match method {
        BigQueryHttpMethod::Get => "read",
        BigQueryHttpMethod::Delete => "delete",
        BigQueryHttpMethod::Post if url.ends_with("/insertAll") => "insert_rows",
        BigQueryHttpMethod::Post | BigQueryHttpMethod::Patch => "request",
    }
}

/// Attempts of a retriable BigQuery request, and the first wait between two of them (doubling).
const BIGQUERY_ATTEMPTS: u32 = 3;
const BIGQUERY_BACKOFF: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BigQueryHttpMethod {
    Get,
    Post,
    Delete,
    Patch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BigQueryHttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BigQueryApiError {
    Deadline,
    LeaseExpired,
    Credentials,
    Transport,
    HttpStatus,
    InvalidRequest,
    InvalidResponse,
    JobFailed,
    RowRejected,
    ControlStore,
    TableSchemaMismatch,
    /// An existing table lacks this pipeline's ownership label.
    TableNotOwned,
    /// BigQuery denied the read-only ownership-metadata preflight.
    TableMetadataPermissionDenied,
    /// A committed stream points at a table other than its derived target.
    TableAdoptionRequired,
    Cancelled,
    EmptyOverwriteRejected,
}

impl BigQueryApiError {
    /// The closed class of this error, for the events and counters of a call whose answer the
    /// destination ignores or repeats. The text of the service never leaves with it.
    pub(crate) fn reason(self) -> runnel_core::destinations::signals::Reason {
        use runnel_core::destinations::signals::Reason;
        match self {
            Self::Deadline | Self::LeaseExpired => Reason::Timeout,
            Self::Credentials => Reason::Unauthenticated,
            Self::TableMetadataPermissionDenied => Reason::Forbidden,
            Self::Transport => Reason::Transport,
            Self::ControlStore => Reason::Storage,
            Self::Cancelled => Reason::Cancelled,
            Self::InvalidRequest
            | Self::InvalidResponse
            | Self::JobFailed
            | Self::RowRejected
            | Self::TableSchemaMismatch
            | Self::TableNotOwned
            | Self::TableAdoptionRequired
            | Self::EmptyOverwriteRejected => Reason::Rejected,
            Self::HttpStatus => Reason::Other,
        }
    }

    /// Stable operator diagnostic for failures that need operator action.
    pub fn diagnostic_code(self) -> Option<&'static str> {
        match self {
            Self::TableNotOwned => Some(crate::bigquery_planner::TABLE_NOT_OWNED_CODE),
            Self::TableMetadataPermissionDenied => {
                Some("RNL-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED")
            }
            Self::TableAdoptionRequired => {
                Some(crate::bigquery_planner::TABLE_ADOPTION_REQUIRED_CODE)
            }
            Self::EmptyOverwriteRejected => Some("empty_overwrite_rejected"),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BigQueryJobRecoveryState {
    NotFound,
    /// The job ID holds the recovery placeholder, so the real query was never
    /// accepted under it and can no longer be.
    Claimed,
    Running,
    Succeeded,
    Failed,
}

/// Outcome of burning a job ID with the recovery placeholder job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BigQueryJobClaim {
    /// The placeholder now owns the ID; a late real submission is a duplicate.
    Claimed,
    /// A job with this ID already exists and must be reconciled.
    AlreadyExists,
}

/// Injectable HTTP boundary. Tests can assert the exact endpoint and payload
/// without ADC, HTTP access, or a Google Cloud project.
pub trait BigQueryHttpPort {
    fn send(
        &mut self,
        method: BigQueryHttpMethod,
        url: &str,
        token: &BigQueryAccessToken,
        body: Option<Vec<u8>>,
        timeout: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError>;
}

#[derive(Default)]
pub struct ReqwestBigQueryHttp {
    client: Option<reqwest::blocking::Client>,
}

impl BigQueryHttpPort for ReqwestBigQueryHttp {
    fn send(
        &mut self,
        method: BigQueryHttpMethod,
        url: &str,
        token: &BigQueryAccessToken,
        body: Option<Vec<u8>>,
        timeout: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError> {
        use std::io::Read;
        if timeout.is_zero()
            || body
                .as_ref()
                .is_some_and(|body| body.len() > MAX_BIGQUERY_BODY_BYTES)
        {
            return Err(if timeout.is_zero() {
                BigQueryApiError::Deadline
            } else {
                BigQueryApiError::InvalidRequest
            });
        }
        if self.client.is_none() {
            self.client = Some(
                hardened_blocking_client(&HardenedOptions::https())
                    .map_err(|_| BigQueryApiError::Transport)?,
            );
        }
        let client = self
            .client
            .as_ref()
            .ok_or(BigQueryApiError::Transport)?
            .clone();
        let mut request = match method {
            BigQueryHttpMethod::Get => client.get(url),
            BigQueryHttpMethod::Post => client.post(url),
            BigQueryHttpMethod::Delete => client.delete(url),
            BigQueryHttpMethod::Patch => client.patch(url),
        }
        .timeout(timeout)
        .bearer_auth(token.expose_to_authorization_header());
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        let mut response = request.send().map_err(|error| {
            if error.is_timeout() {
                BigQueryApiError::Deadline
            } else {
                BigQueryApiError::Transport
            }
        })?;
        let status = response.status().as_u16();
        let mut bytes = Vec::new();
        response
            .by_ref()
            .take((MAX_BIGQUERY_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| BigQueryApiError::Transport)?;
        if bytes.len() > MAX_BIGQUERY_RESPONSE_BYTES {
            return Err(BigQueryApiError::InvalidResponse);
        }
        Ok(BigQueryHttpResponse {
            status,
            body: bytes,
        })
    }
}

pub struct BigQueryRestClient<H = ReqwestBigQueryHttp, A = GoogleAdcTokenProvider> {
    pub(crate) http: H,
    auth: A,
}

impl Default for BigQueryRestClient<ReqwestBigQueryHttp, GoogleAdcTokenProvider> {
    fn default() -> Self {
        Self {
            http: ReqwestBigQueryHttp::default(),
            auth: GoogleAdcTokenProvider::default(),
        }
    }
}

impl<H, A> BigQueryRestClient<H, A> {
    pub fn new(http: H, auth: A) -> Self {
        Self { http, auth }
    }

    /// Ask BigQuery to validate the metadata query and its read permissions
    /// without running it. This is used before staging rows or creating tables.
    pub fn dry_run_query(
        &mut self,
        project: &str,
        location: &str,
        query: &str,
        timeout: Duration,
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let project = resource_component(project, true)?;
        let location = resource_component(location, true)?;
        if query.trim().is_empty() || timeout.is_zero() {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let body = serde_json::json!({
            "query": query,
            "useLegacySql": false,
            "dryRun": true,
            "location": location,
        });
        let url = format!("{BIGQUERY_API_ROOT}/projects/{project}/queries");
        let response = self.send_request(BigQueryHttpMethod::Post, url, Some(body), timeout)?;
        if response.status == 403 {
            return Err(BigQueryApiError::TableMetadataPermissionDenied);
        }
        if !(200..300).contains(&response.status) {
            return Err(BigQueryApiError::HttpStatus);
        }
        let response: Value = serde_json::from_slice(&response.body)
            .map_err(|_| BigQueryApiError::InvalidResponse)?;
        if response.is_object() {
            Ok(())
        } else {
            Err(BigQueryApiError::InvalidResponse)
        }
    }

    pub(crate) fn request(
        &mut self,
        method: BigQueryHttpMethod,
        url: String,
        body: Option<Value>,
        timeout: Duration,
        allow_not_found: bool,
    ) -> Result<Value, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        // A read, a delete, or a row insert (its insert IDs make a repeat idempotent) is retried
        // on a rate limit, a server error or a transport failure, within its timeout.
        // A PATCH is never repeated by the transport: its caller reads the table back instead.
        let retriable = match method {
            BigQueryHttpMethod::Get | BigQueryHttpMethod::Delete => true,
            BigQueryHttpMethod::Post => url.ends_with("/insertAll"),
            BigQueryHttpMethod::Patch => false,
        };
        let started = std::time::Instant::now();
        let mut attempt = 0;
        let response = loop {
            attempt += 1;
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?;
            let result = self.send_request(method, url.clone(), body.clone(), remaining);
            let transient = match &result {
                Ok(response) => matches!(response.status, 429 | 500 | 502 | 503 | 504),
                Err(error) => *error == BigQueryApiError::Transport,
            };
            if !(retriable && transient && attempt < BIGQUERY_ATTEMPTS) {
                break result?;
            }
            let backoff = BIGQUERY_BACKOFF * 2u32.pow(attempt - 1);
            if started.elapsed() + backoff >= timeout {
                break result?;
            }
            // Said before the wait: the class of the answer that earned the repeat, and which
            // attempt of how many it was. Never the URL, the body or the table.
            runnel_core::destinations::signals::retry(
                crate::bigquery_control::BIGQUERY_DESTINATION_TYPE,
                retry_step(method, &url),
                match &result {
                    Ok(response) => {
                        runnel_core::destinations::signals::Reason::of_status(response.status)
                    }
                    Err(error) => error.reason(),
                },
                (attempt, BIGQUERY_ATTEMPTS),
            );
            std::thread::sleep(backoff);
        };
        if allow_not_found && response.status == 404 {
            return Ok(Value::Null);
        }
        if !(200..300).contains(&response.status) {
            return Err(BigQueryApiError::HttpStatus);
        }
        if response.body.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&response.body).map_err(|_| BigQueryApiError::InvalidResponse)
    }

    fn send_request(
        &mut self,
        method: BigQueryHttpMethod,
        url: String,
        body: Option<Value>,
        timeout: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let started = std::time::Instant::now();
        let token = self
            .auth
            .access_token(timeout)
            .map_err(|error| match error {
                BigQueryAuthError::Deadline => BigQueryApiError::Deadline,
                BigQueryAuthError::Credentials => BigQueryApiError::Credentials,
            })?;
        let body = body.map(|body| bounded_json(&body)).transpose()?;
        let remaining = timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(BigQueryApiError::Deadline)?;
        self.http.send(method, &url, &token, body, remaining)
    }

    pub fn create_table(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
        definition: Value,
        timeout: Duration,
    ) -> Result<Value, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let project = resource_component(project, true)?;
        let dataset = resource_component(dataset, false)?;
        let table = resource_component(table, true)?;
        if definition
            .get("schema")
            .and_then(|schema| schema.get("fields"))
            .is_none()
        {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let mut body = serde_json::json!({
            "tableReference": {"projectId": project, "datasetId": dataset, "tableId": table},
            "schema": definition["schema"],
            "timePartitioning": definition.get("timePartitioning").cloned(),
            "clustering": definition.get("clustering").cloned()
        });
        if let Some(expiration_time) = definition.get("expirationTime") {
            body["expirationTime"] = expiration_time.clone();
        }
        if let Some(labels) = definition.get("labels") {
            body["labels"] = labels.clone();
        }
        let url = format!("{BIGQUERY_API_ROOT}/projects/{project}/datasets/{dataset}/tables");
        self.request(BigQueryHttpMethod::Post, url, Some(body), timeout, false)
    }

    /// Ensure a table exists with the requested schema.
    /// Ambiguous table-create responses are reconciled with `tables.get`;
    /// existing tables are never reused with a different schema. With
    /// `allow_additive`, an existing table may take the optional columns the
    /// core proved additive (see `reconcile_existing_table`). With
    /// `owner_label`, a new table is created with that pipeline label and an
    /// existing table without it is refused before any data is written.
    #[allow(clippy::too_many_arguments)]
    pub fn ensure_table(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
        mut definition: Value,
        owner_label: Option<&str>,
        allow_additive: bool,
        timeout: Duration,
    ) -> Result<Value, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        if definition
            .get("schema")
            .and_then(|schema| schema.get("fields"))
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty)
            || definition.get("labels").is_some()
        {
            return Err(BigQueryApiError::InvalidRequest);
        }
        if let Some(label) = owner_label {
            if label.is_empty()
                || label.len() > 63
                || !label
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(BigQueryApiError::InvalidRequest);
            }
            definition["labels"] =
                serde_json::json!({ crate::bigquery_planner::PIPELINE_LABEL_KEY: label });
        }
        let started = std::time::Instant::now();
        if let Some(existing) = self.get_table(project, dataset, table, timeout)? {
            return self.reconcile_existing_table(
                (project, dataset, table),
                existing,
                (&definition, owner_label, allow_additive),
                (started, timeout),
            );
        }
        match self.create_table(project, dataset, table, definition.clone(), timeout) {
            Ok(created) => ensure_table_definition(&created, &definition, owner_label),
            Err(
                original_error @ (BigQueryApiError::HttpStatus
                | BigQueryApiError::Transport
                | BigQueryApiError::Deadline),
            ) => {
                let remaining = timeout
                    .checked_sub(started.elapsed())
                    .filter(|remaining| !remaining.is_zero())
                    .ok_or(original_error)?;
                match self.get_table(project, dataset, table, remaining) {
                    Ok(Some(existing)) => {
                        ensure_table_definition(&existing, &definition, owner_label)
                    }
                    Ok(None) | Err(_) => Err(original_error),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Admit an existing table. A table that differs only by optional columns after its own
    /// (see `SchemaRelation::AdditiveTail`) is refused unless `allow_additive` is set. Then
    /// the desired schema is PATCHed once, never retried by the transport, and the table is
    /// read back: only a table that now matches the desired schema is admitted.
    fn reconcile_existing_table(
        &mut self,
        (project, dataset, table): (&str, &str, &str),
        existing: Value,
        (desired, owner_label, allow_additive): (&Value, Option<&str>, bool),
        (started, timeout): (std::time::Instant, Duration),
    ) -> Result<Value, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let remaining = |started: std::time::Instant| {
            timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)
        };
        match table_admission(&existing, desired, owner_label)? {
            TableAdmission::Same => Ok(existing),
            TableAdmission::Additive(_) if !allow_additive => {
                Err(BigQueryApiError::TableSchemaMismatch)
            }
            TableAdmission::Additive(added) => {
                // The table's own columns go back as the API returned them, so their
                // descriptions and policy tags survive; the added columns follow them.
                let mut columns = existing
                    .get("schema")
                    .and_then(fields)
                    .cloned()
                    .unwrap_or_default();
                columns.extend(added);
                let url = table_url(project, dataset, table)?;
                let body = serde_json::json!({ "schema": { "fields": columns } });
                match self.request(
                    BigQueryHttpMethod::Patch,
                    url,
                    Some(body),
                    remaining(started)?,
                    false,
                ) {
                    Ok(_) => {}
                    // BigQuery refused the change: nothing was added.
                    Err(BigQueryApiError::HttpStatus) => {
                        return Err(BigQueryApiError::TableSchemaMismatch);
                    }
                    // The outcome is unknown: the read-back below decides.
                    Err(_) => {}
                }
                let patched = self
                    .get_table(project, dataset, table, remaining(started)?)?
                    .ok_or(BigQueryApiError::TableSchemaMismatch)?;
                ensure_table_definition(&patched, desired, owner_label)
            }
        }
    }

    pub fn get_table(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<Value>, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let url = table_url(project, dataset, table)?;
        self.request(BigQueryHttpMethod::Get, url, None, timeout, true)
            .map(|value| (!value.is_null()).then_some(value))
    }

    /// Write one bounded batch into an attempt-scoped staging table. This
    /// method rejects partial row errors and never permits unknown columns.
    pub fn insert_staged_rows(
        &mut self,
        project: &str,
        dataset: &str,
        staging_table: &str,
        rows: Vec<Value>,
        timeout: Duration,
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        if rows.is_empty() {
            return Ok(());
        }
        if rows.len() > MAX_BIGQUERY_ROWS_PER_REQUEST {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let project = resource_component(project, true)?;
        let dataset = resource_component(dataset, false)?;
        let table = resource_component(staging_table, true)?;
        let url = format!(
            "{BIGQUERY_API_ROOT}/projects/{project}/datasets/{dataset}/tables/{table}/insertAll"
        );
        let response = self.request(
            BigQueryHttpMethod::Post,
            url,
            Some(serde_json::json!({
                "skipInvalidRows": false,
                "ignoreUnknownValues": false,
                "rows": rows
            })),
            timeout,
            false,
        )?;
        if response
            .get("insertErrors")
            .and_then(Value::as_array)
            .is_some_and(|errors| !errors.is_empty())
        {
            return Err(BigQueryApiError::RowRejected);
        }
        Ok(())
    }

    /// Stage records with deterministic row ordinals and insert IDs. Rows are
    /// split into size-bounded insertAll requests, and retries of this method
    /// for the same attempt/ordinal address the same staging rows.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub fn insert_staged_records(
        &mut self,
        project: &str,
        dataset: &str,
        staging_table: &str,
        attempt_id: &str,
        first_ordinal: u64,
        records: &[Value],
        timeout: Duration,
    ) -> Result<usize, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        self.insert_staged_records_inner(
            project,
            dataset,
            staging_table,
            attempt_id,
            first_ordinal,
            records,
            timeout,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_staged_records_inner(
        &mut self,
        project: &str,
        dataset: &str,
        staging_table: &str,
        attempt_id: &str,
        first_ordinal: u64,
        records: &[Value],
        timeout: Duration,
        mut control: Option<(
            &mut dyn CommitControlPort,
            DateTime<Utc>,
            std::time::Instant,
        )>,
    ) -> Result<usize, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        if records.is_empty() {
            return Ok(0);
        }
        resource_component(attempt_id, true)?;
        let started = std::time::Instant::now();
        let empty_body_bytes = bounded_json(&serde_json::json!({
            "skipInvalidRows": false,
            "ignoreUnknownValues": false,
            "rows": []
        }))?
        .len();
        let mut batch = Vec::new();
        let mut encoded_entry_bytes = 0usize;
        let mut staged_count = 0usize;
        for (index, record) in records.iter().enumerate() {
            let ordinal = first_ordinal
                .checked_add(u64::try_from(index).map_err(|_| BigQueryApiError::InvalidRequest)?)
                .filter(|value| *value <= i64::MAX as u64)
                .ok_or(BigQueryApiError::InvalidRequest)?;
            let entry = staged_insert_entry(attempt_id, ordinal, record)?;
            let entry_bytes = bounded_json(&entry)?.len();
            let candidate_len = empty_body_bytes
                .checked_add(encoded_entry_bytes)
                .and_then(|bytes| bytes.checked_add(entry_bytes))
                .and_then(|bytes| bytes.checked_add(usize::from(!batch.is_empty())))
                .ok_or(BigQueryApiError::InvalidRequest)?;
            if !batch.is_empty()
                && (batch.len() >= MAX_BIGQUERY_ROWS_PER_REQUEST
                    || candidate_len > MAX_BIGQUERY_BODY_BYTES)
            {
                let mut remaining = timeout
                    .checked_sub(started.elapsed())
                    .filter(|remaining| !remaining.is_zero())
                    .ok_or(BigQueryApiError::Deadline)?;
                if let Some((store, base_now, run_started)) = control.as_mut() {
                    remaining =
                        supervise_control_timeout(*store, *base_now, *run_started, remaining)?;
                }
                staged_count += batch.len();
                self.insert_staged_rows(
                    project,
                    dataset,
                    staging_table,
                    std::mem::take(&mut batch),
                    remaining,
                )?;
                encoded_entry_bytes = 0;
            }
            let single_len = empty_body_bytes
                .checked_add(entry_bytes)
                .ok_or(BigQueryApiError::InvalidRequest)?;
            if single_len > MAX_BIGQUERY_BODY_BYTES {
                return Err(BigQueryApiError::InvalidRequest);
            }
            encoded_entry_bytes = encoded_entry_bytes
                .checked_add(entry_bytes)
                .and_then(|bytes| bytes.checked_add(usize::from(!batch.is_empty())))
                .ok_or(BigQueryApiError::InvalidRequest)?;
            batch.push(entry);
        }
        if !batch.is_empty() {
            let mut remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?;
            if let Some((store, base_now, run_started)) = control.as_mut() {
                remaining = supervise_control_timeout(*store, *base_now, *run_started, remaining)?;
            }
            staged_count += batch.len();
            self.insert_staged_rows(project, dataset, staging_table, batch, remaining)?;
        }
        Ok(staged_count)
    }

    pub fn submit_query(
        &mut self,
        project: &str,
        job_id: &str,
        location: &str,
        query: &str,
        timeout: Duration,
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let project = resource_component(project, true)?;
        let job_id = resource_component(job_id, true)?;
        let location = resource_component(location, true)?;
        if query.is_empty() {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let body = serde_json::json!({
            "jobReference": {"projectId": project, "jobId": job_id, "location": location},
            "configuration": {"query": {"query": query, "useLegacySql": false}}
        });
        let url = format!("{BIGQUERY_API_ROOT}/projects/{project}/jobs");
        let started = std::time::Instant::now();
        let response = match self.request(BigQueryHttpMethod::Post, url, Some(body), timeout, false)
        {
            Ok(response) => response,
            Err(
                original_error @ (BigQueryApiError::HttpStatus
                | BigQueryApiError::Transport
                | BigQueryApiError::Deadline),
            ) => {
                // A timeout or duplicate-job response can mean BigQuery already
                // accepted this stable job ID. Reconcile before asking callers
                // to retry the query under a new identity.
                let reconcile_timeout = timeout
                    .checked_sub(started.elapsed())
                    .filter(|remaining| !remaining.is_zero())
                    .ok_or(original_error)?;
                let existing = self.request(
                    BigQueryHttpMethod::Get,
                    format!(
                        "{BIGQUERY_API_ROOT}/projects/{project}/jobs/{job_id}?location={location}"
                    ),
                    None,
                    reconcile_timeout,
                    true,
                );
                match existing {
                    Ok(existing) if !existing.is_null() => {
                        let existing_job_id = existing
                            .pointer("/jobReference/jobId")
                            .and_then(Value::as_str);
                        let existing_query = existing
                            .pointer("/configuration/query/query")
                            .and_then(Value::as_str);
                        if existing_job_id != Some(job_id.as_str()) || existing_query != Some(query)
                        {
                            return Err(BigQueryApiError::InvalidResponse);
                        }
                        if let Some(error) = existing.pointer("/status/errorResult") {
                            return Err(job_failure(error));
                        }
                        existing
                    }
                    Ok(_) | Err(BigQueryApiError::HttpStatus) => return Err(original_error),
                    Err(_) => return Err(original_error),
                }
            }
            Err(error) => return Err(error),
        };
        if response
            .pointer("/jobReference/jobId")
            .and_then(Value::as_str)
            != Some(job_id.as_str())
        {
            return Err(BigQueryApiError::InvalidResponse);
        }
        Ok(())
    }

    /// Returns true when the query is done and rejects terminal job errors.
    pub fn poll_query(
        &mut self,
        project: &str,
        job_id: &str,
        location: &str,
        timeout: Duration,
    ) -> Result<bool, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let project = resource_component(project, true)?;
        let job_id = resource_component(job_id, true)?;
        let location = resource_component(location, true)?;
        let url =
            format!("{BIGQUERY_API_ROOT}/projects/{project}/jobs/{job_id}?location={location}");
        let response = self.request(BigQueryHttpMethod::Get, url, None, timeout, false)?;
        if let Some(error) = response.pointer("/status/errorResult") {
            return Err(job_failure(error));
        }
        Ok(response.pointer("/status/state").and_then(Value::as_str) == Some("DONE"))
    }

    /// Reconcile an immutable intent against the provider's stable job ID.
    /// Success is returned only when project, job ID, location, and query
    /// digest all match the durable intent.
    pub fn reconcile_query_intent(
        &mut self,
        project: &str,
        location: &str,
        intent: &crate::bigquery_control::BigQueryQueryIntent,
        timeout: Duration,
    ) -> Result<BigQueryJobRecoveryState, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let project = resource_component(project, true)?;
        let location = resource_component(location, true)?;
        let job_id = resource_component(&intent.job_id, true)?;
        let job = self.request(
            BigQueryHttpMethod::Get,
            format!("{BIGQUERY_API_ROOT}/projects/{project}/jobs/{job_id}?location={location}"),
            None,
            timeout,
            true,
        )?;
        if job.is_null() {
            return Ok(BigQueryJobRecoveryState::NotFound);
        }
        let job_reference = job
            .get("jobReference")
            .ok_or(BigQueryApiError::InvalidResponse)?;
        if job_reference.get("projectId").and_then(Value::as_str) != Some(project.as_str())
            || job_reference.get("jobId").and_then(Value::as_str) != Some(job_id.as_str())
            || job_reference
                .get("location")
                .and_then(Value::as_str)
                .is_some_and(|actual| actual != location)
        {
            return Err(BigQueryApiError::InvalidResponse);
        }
        let query = job
            .pointer("/configuration/query/query")
            .and_then(Value::as_str)
            .ok_or(BigQueryApiError::InvalidResponse)?;
        if query == crate::bigquery_planner::JOB_ID_CLAIM_SQL {
            // A recovery worker burned this ID; the real query was never
            // accepted under it, whatever the placeholder's own status.
            return Ok(BigQueryJobRecoveryState::Claimed);
        }
        let query_sha256 = hex::encode(Sha256::digest(query.as_bytes()));
        if query_sha256 != intent.query_sha256 {
            return Err(BigQueryApiError::InvalidResponse);
        }
        if job.pointer("/status/errorResult").is_some() {
            return Ok(BigQueryJobRecoveryState::Failed);
        }
        if job.pointer("/status/state").and_then(Value::as_str) == Some("DONE") {
            Ok(BigQueryJobRecoveryState::Succeeded)
        } else {
            Ok(BigQueryJobRecoveryState::Running)
        }
    }

    /// Burn `job_id` with the fixed no-op placeholder query before recovery
    /// records a not-found job as failed. BigQuery rejects a later
    /// `jobs.insert` with the same ID as a duplicate, so a delayed submission
    /// from a fenced worker cannot run the real query afterwards. A 409 means
    /// a job already holds the ID and must be reconciled. Any other outcome,
    /// including an ambiguous transport failure, is returned as an error so
    /// the caller keeps the run recoverable.
    pub fn claim_job_id(
        &mut self,
        project: &str,
        job_id: &str,
        location: &str,
        timeout: Duration,
    ) -> Result<BigQueryJobClaim, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let project = resource_component(project, true)?;
        let job_id = resource_component(job_id, true)?;
        let location = resource_component(location, true)?;
        let body = serde_json::json!({
            "jobReference": {"projectId": project, "jobId": job_id, "location": location},
            "configuration": {"query": {
                "query": crate::bigquery_planner::JOB_ID_CLAIM_SQL,
                "useLegacySql": false
            }}
        });
        let url = format!("{BIGQUERY_API_ROOT}/projects/{project}/jobs");
        let response = self.send_request(BigQueryHttpMethod::Post, url, Some(body), timeout)?;
        if response.status == 409 {
            return Ok(BigQueryJobClaim::AlreadyExists);
        }
        if !(200..300).contains(&response.status) {
            return Err(BigQueryApiError::HttpStatus);
        }
        let created: Value = serde_json::from_slice(&response.body)
            .map_err(|_| BigQueryApiError::InvalidResponse)?;
        if created
            .pointer("/jobReference/jobId")
            .and_then(Value::as_str)
            != Some(job_id.as_str())
        {
            return Err(BigQueryApiError::InvalidResponse);
        }
        Ok(BigQueryJobClaim::Claimed)
    }

    /// Wait for a submitted BigQuery job to reach a terminal successful state.
    /// The caller controls waiting so execution can inject a clock, cancellation
    /// policy, or deterministic test sleeper. This function never treats an
    /// accepted/running job as a completed destination write.
    #[cfg(test)]
    pub fn wait_query<F>(
        &mut self,
        project: &str,
        job_id: &str,
        location: &str,
        timeout: Duration,
        poll_interval: Duration,
        wait: F,
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
    {
        self.wait_query_with_cancellation(
            project,
            job_id,
            location,
            timeout,
            poll_interval,
            || false,
            wait,
        )
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub fn wait_query_with_cancellation<F, C>(
        &mut self,
        project: &str,
        job_id: &str,
        location: &str,
        timeout: Duration,
        poll_interval: Duration,
        is_cancelled: C,
        mut wait: F,
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
        C: Fn() -> bool,
    {
        if timeout.is_zero() || poll_interval.is_zero() {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let started = std::time::Instant::now();
        loop {
            if is_cancelled() {
                return Err(BigQueryApiError::Cancelled);
            }
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?;
            if self.poll_query(project, job_id, location, remaining)? {
                return Ok(());
            }
            if is_cancelled() {
                return Err(BigQueryApiError::Cancelled);
            }
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?;
            wait(poll_interval.min(remaining));
        }
    }

    pub fn delete_table(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let url = table_url(project, dataset, table)?;
        self.request(BigQueryHttpMethod::Delete, url, None, timeout, true)?;
        Ok(())
    }
}

/// Map a terminal job `errorResult`. The publication script's ownership
/// `ASSERT` fails with the stable not-owned code as its message, which keeps
/// that diagnostic instead of reporting a generic job failure.
pub(crate) fn job_failure(error_result: &Value) -> BigQueryApiError {
    if error_result
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(|message| message.contains(crate::bigquery_planner::TABLE_NOT_OWNED_CODE))
    {
        BigQueryApiError::TableNotOwned
    } else {
        BigQueryApiError::JobFailed
    }
}

pub(crate) fn bounded_json(value: &Value) -> Result<Vec<u8>, BigQueryApiError> {
    struct LimitedBuffer {
        bytes: Vec<u8>,
    }
    impl std::io::Write for LimitedBuffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.bytes.len().saturating_add(bytes.len()) > MAX_BIGQUERY_BODY_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "bounded BigQuery request body exceeded",
                ));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut buffer = LimitedBuffer { bytes: Vec::new() };
    serde_json::to_writer(&mut buffer, value).map_err(|_| BigQueryApiError::InvalidRequest)?;
    Ok(buffer.bytes)
}

pub(crate) fn staged_insert_entry(
    attempt_id: &str,
    ordinal: u64,
    record: &Value,
) -> Result<Value, BigQueryApiError> {
    let mut record = record
        .as_object()
        .cloned()
        .ok_or(BigQueryApiError::InvalidRequest)?;
    if record.contains_key(crate::bigquery_planner::ROW_ORDINAL_COLUMN) || ordinal > i64::MAX as u64
    {
        return Err(BigQueryApiError::InvalidRequest);
    }
    record.insert(
        crate::bigquery_planner::ROW_ORDINAL_COLUMN.into(),
        Value::Number((ordinal as i64).into()),
    );
    let mut digest = Sha256::new();
    digest.update(b"runnel-bigquery-insert-v1\0");
    digest.update((attempt_id.len() as u64).to_be_bytes());
    digest.update(attempt_id.as_bytes());
    digest.update(ordinal.to_be_bytes());
    Ok(serde_json::json!({
        "insertId": format!("rnl_{}", hex::encode(digest.finalize())),
        "json": Value::Object(record)
    }))
}

fn resource_component(value: &str, allow_hyphen: bool) -> Result<String, BigQueryApiError> {
    if value.is_empty()
        || value.len() > 1024
        || !value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'_' || (allow_hyphen && byte == b'-')
        })
    {
        return Err(BigQueryApiError::InvalidRequest);
    }
    Ok(value.to_owned())
}

fn table_url(project: &str, dataset: &str, table: &str) -> Result<String, BigQueryApiError> {
    let project = resource_component(project, true)?;
    let dataset = resource_component(dataset, false)?;
    let table = resource_component(table, true)?;
    Ok(format!(
        "{BIGQUERY_API_ROOT}/projects/{project}/datasets/{dataset}/tables/{table}"
    ))
}

#[cfg(test)]
#[path = "../tests/unit/bigquery_rest/tests.rs"]
mod tests;
