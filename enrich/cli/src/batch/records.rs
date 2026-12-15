//! The records of batch mode, in the control area
//! `[<prefix>/]_runnel/control/enrich/<pipeline>/batch/`:
//!
//! - `state.json`: when the last job was submitted, when the open jobs were last polled and since
//!   when items have waited, so that a restart keeps the cadence;
//! - `jobs/<id>.json`: one job's record, written before the job is created and updated as it moves;
//! - `failures/<call_key>.json`: a call the job could not answer, with its error code;
//! - `input/<id>.jsonl`, `keys/<id>.json`, `output/<id>/`: the job's large objects ([`Blobs`]).

use runnel_core::destinations::DestinationStore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::blobs::Blobs;
use crate::store::ResultStore;

/// The most a job's keys object may take.
const MAX_KEYS_BYTES: usize = 64 << 20;

/// What the cadence needs to survive a restart.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchState {
    /// RFC 3339 times.
    pub last_submit_at: Option<String>,
    pub last_poll_at: Option<String>,
    pub waiting_since: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobPhase {
    /// The record is written; the job may or may not exist at the provider.
    Created,
    /// The provider holds the job and it has not finished.
    Open,
    /// The answers are collected.
    Succeeded,
    /// The job failed, expired or left no output.
    Failed,
}

/// What the calls of an operation cost in a job, at the block's prices.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OperationSpend {
    pub calls: u64,
    pub cost_usd: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobRecord {
    pub model: String,
    pub id: String,
    /// The fixed name of the provider's job.
    pub display_name: String,
    pub table: String,
    /// 1 for a first submission, 2 for the resubmission of a failed one.
    pub attempt: u32,
    pub phase: JobPhase,
    /// The provider's name of the job, once it exists.
    pub job_name: Option<String>,
    pub input_uri: String,
    pub output_prefix: String,
    pub calls: u64,
    /// The provider's response schema of each operation of the job, to check the answers.
    pub schemas: BTreeMap<String, Value>,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    /// What the job may cost at most, and its tokens: counted against the caps while it is open.
    pub estimated_usd: f64,
    pub estimated_tokens: u64,
    /// A failed job that was reported when the window failed: it no longer counts as an attempt.
    #[serde(default)]
    pub acknowledged: bool,
    /// What the collected answers cost, by operation.
    #[serde(default)]
    pub spend: BTreeMap<String, OperationSpend>,
    /// The spend is in the stats of a run.
    #[serde(default)]
    pub accounted: bool,
    /// The installation ledger's hold for this job: the handle `GlobalTokens::reserve_job` returned
    /// (the period folder the hold is in). `None` when the job was submitted without an
    /// installation total, or before holds existed.
    #[serde(default)]
    pub reservation: Option<String>,
}

/// One call of a job: where its answer is kept. An analysis call keeps one entry per unit, which the
/// record names in `units`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallRef {
    pub key: String,
    pub operation: String,
    pub result_id: String,
    #[serde(default)]
    pub units: Vec<UnitRef>,
}

/// One unit of an analysis call: its entry's key and what the entry holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitRef {
    pub name: String,
    pub key_operation: String,
    pub key_result_id: String,
    pub digest: String,
    pub stored_at: String,
    pub properties: serde_json::Map<String, Value>,
    pub required: Vec<String>,
}

impl UnitRef {
    /// The unit as the engine reads a pending unit.
    pub fn to_pending(&self) -> runnel_enrich::PendingUnit {
        runnel_enrich::PendingUnit {
            name: self.name.clone(),
            key: runnel_enrich::CacheKey {
                operation: self.key_operation.clone(),
                result_id: self.key_result_id.clone(),
            },
            digest: self.digest.clone(),
            stored_at: self.stored_at.clone(),
            properties: self.properties.clone(),
            required: self.required.clone(),
        }
    }

    /// The unit of a pending call, as a record keeps it.
    pub fn of(pending: &runnel_enrich::PendingUnit) -> Self {
        Self {
            name: pending.name.clone(),
            key_operation: pending.key.operation.clone(),
            key_result_id: pending.key.result_id.clone(),
            digest: pending.digest.clone(),
            stored_at: pending.stored_at.clone(),
            properties: pending.properties.clone(),
            required: pending.required.clone(),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Failure {
    code: String,
}

/// The records of one pipeline.
pub struct BatchStore {
    results: Arc<ResultStore<DestinationStore>>,
    blobs: Arc<dyn Blobs>,
    pipeline: String,
    /// `enrich/<pipeline>/batch`, as the engine names a path of the results store.
    area: String,
    /// The same area as an object name in the blobs.
    blob_area: String,
}

impl BatchStore {
    /// The records of `pipeline`, in the results store and in `blobs`. `hidden` is
    /// `[<prefix>/]_runnel`, where the destination keeps its control area.
    pub fn new(
        results: Arc<ResultStore<DestinationStore>>,
        blobs: Arc<dyn Blobs>,
        pipeline: &str,
        hidden: &str,
    ) -> Self {
        Self {
            results,
            blobs,
            pipeline: pipeline.to_owned(),
            area: format!("enrich/{pipeline}/batch"),
            blob_area: format!("{hidden}/control/enrich/{pipeline}/batch"),
        }
    }

    pub fn pipeline(&self) -> &str {
        &self.pipeline
    }

    pub fn blobs(&self) -> &dyn Blobs {
        self.blobs.as_ref()
    }

    pub fn input_name(&self, id: &str) -> String {
        format!("{}/input/{id}.jsonl", self.blob_area)
    }

    pub fn keys_name(&self, id: &str) -> String {
        format!("{}/keys/{id}.json", self.blob_area)
    }

    /// The folder the provider writes a job's output in, as a blob folder name.
    pub fn output_folder(&self, id: &str) -> String {
        format!("{}/output/{id}/", self.blob_area)
    }

    /// The state, with the generation to write it back at.
    ///
    /// # Errors
    /// The store's failure, or a state that does not read.
    pub fn state(&self) -> Result<(BatchState, Option<u64>), String> {
        read_state(&self.results, &self.pipeline)
    }

    /// Writes the state at `generation`; returns the state's new generation.
    ///
    /// # Errors
    /// The store's failure, or another writer.
    pub fn save_state(
        &self,
        state: &BatchState,
        generation: Option<u64>,
    ) -> Result<Option<u64>, String> {
        let path = format!("{}/state.json", self.area);
        self.swap(&path, generation, &json_of(state)).map(Some)
    }

    fn job_path(&self, id: &str) -> String {
        format!("{}/jobs/{id}.json", self.area)
    }

    fn swap(&self, path: &str, generation: Option<u64>, text: &str) -> Result<u64, String> {
        self.results
            .swap_object(path, generation, text)?
            .ok_or_else(|| "another writer changed a batch record".to_owned())
    }

    /// Every job record of the pipeline, with the generation of each, in id order.
    ///
    /// # Errors
    /// The store's failure, or a record that does not read.
    pub fn jobs(&self) -> Result<Vec<(JobRecord, u64)>, String> {
        jobs_in(&self.results, &self.pipeline)
    }

    /// Writes a new record and returns its generation. A record of that id that exists is an error.
    ///
    /// # Errors
    /// The store's failure.
    pub fn create_job(&self, record: &JobRecord) -> Result<u64, String> {
        let path = self.job_path(&record.id);
        self.swap(&path, None, &json_of(record))
    }

    /// Writes `record` over the one at `generation`.
    ///
    /// # Errors
    /// The store's failure, or another writer.
    pub fn update_job(&self, record: &JobRecord, generation: u64) -> Result<u64, String> {
        let path = self.job_path(&record.id);
        self.swap(&path, Some(generation), &json_of(record))
    }

    pub(crate) fn spent_in(
        &self,
        period: Option<runnel_enrich::Period>,
        at: chrono::NaiveDate,
    ) -> Result<(f64, u64), String> {
        crate::spend::spent_in(&self.results, &self.pipeline, period, at)
    }

    /// Records what the job cost, once. Returns the tokens this call recorded: zero when an earlier
    /// collection of the job already had.
    pub(crate) fn record_spend(&self, job: &JobRecord) -> Result<u64, String> {
        let day = chrono::DateTime::parse_from_rfc3339(&job.created_at)
            .map_err(|error| error.to_string())?
            .with_timezone(&chrono::Utc)
            .date_naive();
        let spend = job
            .spend
            .values()
            .fold(crate::spend::Spend::default(), |mut total, paid| {
                total.usd += paid.cost_usd;
                total.tokens = total
                    .tokens
                    .saturating_add(paid.input_tokens)
                    .saturating_add(paid.output_tokens);
                total
            });
        if (spend.tokens != 0 || spend.usd != 0.0)
            && crate::spend::record_batch(&self.results, &self.pipeline, day, &job.id, spend)?
        {
            return Ok(spend.tokens);
        }
        Ok(0)
    }

    /// Keeps the calls of job `id`.
    ///
    /// # Errors
    /// The store's failure.
    pub fn put_keys(&self, id: &str, calls: &[CallRef]) -> Result<(), String> {
        self.blobs
            .put(&self.keys_name(id), json_of(&calls).as_bytes())
    }

    /// The calls of job `id`.
    ///
    /// # Errors
    /// The store's failure, or keys that do not read.
    pub fn keys(&self, id: &str) -> Result<Vec<CallRef>, String> {
        let bytes = self
            .blobs
            .read(&self.keys_name(id), MAX_KEYS_BYTES)?
            .ok_or_else(|| format!("the keys of the batch job {id} are gone"))?;
        serde_json::from_slice(&bytes).map_err(|_| format!("the keys of {id} do not read"))
    }

    /// The call keys that held by the jobs in `ids`.
    ///
    /// # Errors
    /// The store's failure.
    pub fn held(&self, ids: &[&str]) -> Result<BTreeSet<String>, String> {
        let mut held = BTreeSet::new();
        for id in ids {
            held.extend(self.keys(id)?.into_iter().map(|call| call.key));
        }
        Ok(held)
    }

    /// The keys of the calls recorded as failed.
    ///
    /// # Errors
    /// The store's failure.
    pub fn failed_keys(&self) -> Result<BTreeSet<String>, String> {
        let prefix = format!("{}/failures/", self.area);
        Ok(self
            .results
            .list_objects(&prefix)?
            .into_iter()
            .filter_map(|path| {
                path.strip_prefix(&prefix)
                    .and_then(|name| name.strip_suffix(".json"))
                    .map(str::to_owned)
            })
            .collect())
    }

    /// The error code recorded for the call `key`, if it failed.
    ///
    /// # Errors
    /// The store's failure.
    pub fn failure(&self, key: &str) -> Result<Option<String>, String> {
        let path = format!("{}/failures/{key}.json", self.area);
        Ok(self
            .results
            .read_versioned(&path)?
            .and_then(|(text, _)| serde_json::from_str::<Failure>(&text).ok())
            .map(|failure| failure.code))
    }

    /// Records that the call `key` failed with `code`. A failure that is recorded stays.
    ///
    /// # Errors
    /// The store's failure.
    pub fn record_failure(&self, key: &str, code: &str) -> Result<(), String> {
        let path = format!("{}/failures/{key}.json", self.area);
        let text = json_of(&Failure {
            code: code.to_owned(),
        });
        // Create-only: a second writer of the same call holds the same failure.
        self.results.swap_object(&path, None, &text).map(|_| ())
    }
}

fn read_state(
    results: &ResultStore<DestinationStore>,
    pipeline: &str,
) -> Result<(BatchState, Option<u64>), String> {
    let path = format!("enrich/{pipeline}/batch/state.json");
    match results.read_versioned(&path)? {
        None => Ok((BatchState::default(), None)),
        Some((text, generation)) => Ok((
            serde_json::from_str(&text).map_err(|_| "the batch state does not read")?,
            Some(generation),
        )),
    }
}

/// The cadence state of `pipeline`'s batch mode in the control store `results`, read only.
///
/// # Errors
/// The store's failure, or a state that does not read.
pub fn state_in(
    results: &ResultStore<DestinationStore>,
    pipeline: &str,
) -> Result<BatchState, String> {
    read_state(results, pipeline).map(|(state, _)| state)
}

/// Every job record of `pipeline` in the control store `results`, with the generation of each, in id
/// order. Reads only: `runnel-enrich status` lists the jobs through it without opening the job files.
///
/// # Errors
/// The store's failure, or a record that does not read.
pub fn jobs_in(
    results: &ResultStore<DestinationStore>,
    pipeline: &str,
) -> Result<Vec<(JobRecord, u64)>, String> {
    let mut jobs = Vec::new();
    for path in results.list_objects(&format!("enrich/{pipeline}/batch/jobs/"))? {
        let Some((text, generation)) = results.read_versioned(&path)? else {
            continue;
        };
        let record = serde_json::from_str(&text)
            .map_err(|_| format!("the batch record {path} does not read"))?;
        jobs.push((record, generation));
    }
    Ok(jobs)
}

fn json_of<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_default()
}
