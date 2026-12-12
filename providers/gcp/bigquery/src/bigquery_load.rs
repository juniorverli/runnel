//! `staging_method: load_job`: a stream's rows reach its attempt-scoped staging table through
//! BigQuery load jobs, one per staged batch, from a newline-delimited JSON object the run
//! writes to its control bucket, instead of streaming inserts. The job ID is derived from the
//! run, the attempt, the staging table and the batch, so a retry finds the job it already
//! submitted instead of loading twice.
use crate::bigquery_publication::supervise_control_timeout;
use crate::bigquery_rest::{BIGQUERY_API_ROOT, job_failure, staged_insert_entry};
use crate::bigquery_stage::{StageBatch, StageIds};
use crate::{BigQueryApiError, BigQueryHttpMethod, BigQueryHttpPort, BigQueryRestClient};
use chrono::{DateTime, Utc};
use runnel_core::commit::CommitControlPort;
use runnel_gcp_auth::GoogleTokenPort;
use serde_json::Value;
use std::time::{Duration, Instant};

/// Where a load job reads its rows and writes them.
pub(crate) struct LoadTarget<'a> {
    /// The control bucket and the object path the rows are written to.
    pub(crate) bucket: &'a str,
    pub(crate) object: String,
    pub(crate) project: &'a str,
    pub(crate) dataset: &'a str,
    pub(crate) table: &'a str,
    pub(crate) location: &'a str,
    pub(crate) job_id: String,
}

/// The control-bucket object one batch of a stream's rows is staged in for its load job, under
/// the connection's staging namespace in the hidden area: `_runnel/staging/<connection>/...`.
pub(crate) fn load_object_path(ids: &StageIds, staging_table: &str, batch: u64) -> String {
    format!(
        "{}/{}/{}/{}/bigquery/{staging_table}.{batch:06}.ndjson",
        runnel_core::commit::hidden_area::staging_root(""),
        ids.connection_id,
        ids.run_id,
        ids.attempt_id
    )
}

/// How a staging step waits for a load job: the poll interval, the run's cancellation, and
/// the wait between polls.
pub(crate) type LoadPolling<'w> = (Duration, &'w dyn Fn() -> bool, &'w mut dyn FnMut(Duration));

impl<H, A> BigQueryRestClient<H, A>
where
    H: BigQueryHttpPort,
    A: GoogleTokenPort,
{
    /// Stage one batch of a stream's mapped rows into its attempt-scoped staging table
    /// (`staging`: project, dataset, table) by the destination's `staging_method`. The rows
    /// are the stream's `batch.first_ordinal`th onwards, so the same rows of a retried attempt
    /// address the same staging rows, insert IDs and load job.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stage_stream_rows(
        &mut self,
        store: &mut impl CommitControlPort,
        ids: &StageIds,
        base_now: DateTime<Utc>,
        run_started: Instant,
        config: &crate::bigquery_planner::DestinationConfig,
        staging: [&str; 3],
        batch: StageBatch,
        records: &[Value],
        timeout: Duration,
        (poll_interval, is_cancelled, wait): LoadPolling<'_>,
    ) -> Result<usize, BigQueryApiError> {
        let [project, dataset, table] = staging;
        match config.staging_method {
            crate::bigquery_planner::StagingMethod::InsertAll => self
                .insert_staged_records_with_control(
                    store,
                    base_now,
                    run_started,
                    project,
                    dataset,
                    table,
                    &ids.attempt_id,
                    batch.first_ordinal,
                    records,
                    timeout,
                ),
            crate::bigquery_planner::StagingMethod::LoadJob => {
                let target = LoadTarget {
                    bucket: &ids.control_scope,
                    object: load_object_path(ids, table, batch.index),
                    project,
                    dataset,
                    table,
                    location: &config.location,
                    job_id: crate::bigquery_planner::query_job_id(
                        &ids.run_id,
                        &ids.attempt_id,
                        &format!("load:{table}:{}", batch.index),
                    )
                    .map_err(|_| BigQueryApiError::InvalidRequest)?,
                };
                self.load_staged_records(
                    store,
                    base_now,
                    run_started,
                    &target,
                    &ids.attempt_id,
                    batch.first_ordinal,
                    records,
                    timeout,
                    poll_interval,
                    is_cancelled,
                    wait,
                )
            }
        }
    }

    /// Stage `records` (row ordinals from `first_ordinal`, as streaming inserts number them)
    /// into the target's staging table with one load job, waiting until it is done. Returns
    /// the rows loaded; a job that loads any other number is refused.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_staged_records(
        &mut self,
        store: &mut impl CommitControlPort,
        base_now: DateTime<Utc>,
        run_started: Instant,
        target: &LoadTarget<'_>,
        attempt_id: &str,
        first_ordinal: u64,
        records: &[Value],
        timeout: Duration,
        poll_interval: Duration,
        is_cancelled: &dyn Fn() -> bool,
        wait: &mut dyn FnMut(Duration),
    ) -> Result<usize, BigQueryApiError> {
        if records.is_empty() {
            return Ok(0);
        }
        let started = Instant::now();
        let remaining = |started: Instant| {
            timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)
        };
        let mut rows = Vec::new();
        for (ordinal, record) in records.iter().enumerate() {
            let ordinal = first_ordinal
                .checked_add(ordinal as u64)
                .ok_or(BigQueryApiError::InvalidRequest)?;
            let entry = staged_insert_entry(attempt_id, ordinal, record)?;
            serde_json::to_writer(&mut rows, &entry["json"])
                .map_err(|_| BigQueryApiError::InvalidRequest)?;
            rows.push(b'\n');
        }
        let bounded = supervise_control_timeout(store, base_now, run_started, remaining(started)?)?;
        // The rows of one attempt's stream are the same on a retry: an object already written
        // under this path must hold exactly them.
        if store
            .create_immutable(&target.object, rows.clone(), bounded)
            .is_err()
        {
            let bounded =
                supervise_control_timeout(store, base_now, run_started, remaining(started)?)?;
            match store.read(&target.object, bounded) {
                Ok(Some(existing)) if existing.bytes == rows => {}
                _ => return Err(BigQueryApiError::ControlStore),
            }
        }
        let source = format!("gs://{}/{}", target.bucket, target.object);
        let bounded = supervise_control_timeout(store, base_now, run_started, remaining(started)?)?;
        self.submit_load(target, &source, bounded)?;
        loop {
            if is_cancelled() {
                return Err(BigQueryApiError::Cancelled);
            }
            let bounded =
                supervise_control_timeout(store, base_now, run_started, remaining(started)?)?;
            if let Some(loaded) = self.loaded_rows(target, &source, bounded)? {
                return if loaded == records.len() as u64 {
                    Ok(records.len())
                } else {
                    Err(BigQueryApiError::RowRejected)
                };
            }
            if started.elapsed() + poll_interval >= timeout {
                return Err(BigQueryApiError::Deadline);
            }
            wait(poll_interval);
        }
    }

    /// Submit the load job, or find the one already submitted under its ID.
    fn submit_load(
        &mut self,
        target: &LoadTarget<'_>,
        source: &str,
        timeout: Duration,
    ) -> Result<(), BigQueryApiError> {
        let body = serde_json::json!({
            "jobReference": {
                "projectId": target.project,
                "jobId": target.job_id,
                "location": target.location,
            },
            "configuration": {"load": {
                "sourceUris": [source],
                "sourceFormat": "NEWLINE_DELIMITED_JSON",
                "destinationTable": {
                    "projectId": target.project,
                    "datasetId": target.dataset,
                    "tableId": target.table,
                },
                "writeDisposition": "WRITE_APPEND",
                "createDisposition": "CREATE_NEVER",
                "ignoreUnknownValues": false,
                "maxBadRecords": 0,
            }},
        });
        let url = format!("{BIGQUERY_API_ROOT}/projects/{}/jobs", target.project);
        let started = Instant::now();
        match self.request(BigQueryHttpMethod::Post, url, Some(body), timeout, false) {
            Ok(response)
                if response
                    .pointer("/jobReference/jobId")
                    .and_then(Value::as_str)
                    == Some(target.job_id.as_str()) =>
            {
                Ok(())
            }
            Ok(_) => Err(BigQueryApiError::InvalidResponse),
            // A duplicate (409), a lost response or a timeout can mean BigQuery already has the
            // job: find it before failing.
            Err(
                error @ (BigQueryApiError::HttpStatus
                | BigQueryApiError::Transport
                | BigQueryApiError::Deadline),
            ) => {
                let remaining = timeout
                    .checked_sub(started.elapsed())
                    .filter(|remaining| !remaining.is_zero())
                    .ok_or(error)?;
                match self.load_job(target, source, remaining) {
                    Ok(Some(_)) => Ok(()),
                    _ => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// The rows the load job loaded once it is done; `None` while it runs.
    fn loaded_rows(
        &mut self,
        target: &LoadTarget<'_>,
        source: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, BigQueryApiError> {
        let job = self
            .load_job(target, source, timeout)?
            .ok_or(BigQueryApiError::InvalidResponse)?;
        if let Some(error) = job.pointer("/status/errorResult") {
            return Err(job_failure(error));
        }
        if job.pointer("/status/state").and_then(Value::as_str) != Some("DONE") {
            return Ok(None);
        }
        job.pointer("/statistics/load/outputRows")
            .and_then(|rows| {
                rows.as_str()
                    .and_then(|rows| rows.parse().ok())
                    .or_else(|| rows.as_u64())
            })
            .map(Some)
            .ok_or(BigQueryApiError::InvalidResponse)
    }

    /// The load job under the target's ID, checked to be this load (same source and
    /// destination); `None` when BigQuery has no job under it.
    fn load_job(
        &mut self,
        target: &LoadTarget<'_>,
        source: &str,
        timeout: Duration,
    ) -> Result<Option<Value>, BigQueryApiError> {
        let url = format!(
            "{BIGQUERY_API_ROOT}/projects/{}/jobs/{}?location={}",
            target.project, target.job_id, target.location
        );
        let job = self.request(BigQueryHttpMethod::Get, url, None, timeout, true)?;
        if job.is_null() {
            return Ok(None);
        }
        let load = job
            .pointer("/configuration/load")
            .ok_or(BigQueryApiError::InvalidResponse)?;
        let destination = &load["destinationTable"];
        if load["sourceUris"] != serde_json::json!([source])
            || destination["projectId"] != target.project
            || destination["datasetId"] != target.dataset
            || destination["tableId"] != target.table
        {
            return Err(BigQueryApiError::InvalidResponse);
        }
        Ok(Some(job))
    }
}

#[cfg(test)]
#[path = "../tests/unit/bigquery_load/tests.rs"]
mod tests;
