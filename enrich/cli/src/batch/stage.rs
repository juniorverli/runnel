//! The batch step of a window: collect what the open jobs answered, submit the calls that wait, and
//! say whether the window is ready to commit.
//!
//! The step is stateless between runs: everything it needs is in the control area ([`BatchStore`]),
//! so a run that ends `waiting_for_batch` and a run a day later see the same jobs.
//!
//! 1. A record written before its job was created (a crash between the two) is completed: the job
//!    is looked up by its fixed name and created only when the provider has none.
//! 2. When the poll interval has passed, each open job is asked for its state. A succeeded job's
//!    output is read; each line is matched to its call by key and its answer goes to the result
//!    cache under the key an online call would use. A failed or expired job is recorded, and its
//!    calls are submitted once more; a second failure fails the window.
//! 3. The calls the cache cannot answer and that no open job holds are submitted as one job, when
//!    the submit interval has passed, a job slot is free and `min_items` calls wait or the oldest
//!    has waited `max_wait_seconds`.
//! 4. A window with nothing left to ask is ready: the executor builds its rows from the cache.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::{DateTime, Utc};
use runnel_core::execution::{DeduplicationProgress, ExecutionError};
use runnel_enrich::{
    BatchConfig, CacheKey, CachedResult, ExecItem, Executor, GlobalError, ModelError,
    ModelErrorKind, PendingCall, ResultCache, StopReason,
};
use serde_json::Value;

use super::port::{BatchPort, JobHandle, JobSpec, JobState};
use super::records::{BatchState, BatchStore, CallRef, JobPhase, JobRecord, OperationSpend};
use crate::enrich::{refuse, stopped};

/// How many times the calls of a window are submitted before the window fails.
pub const MAX_ATTEMPTS: u32 = 2;
/// The most calls one job carries.
pub const MAX_CALLS_PER_JOB: usize = 50_000;

/// The most calls one job takes: [`MAX_CALLS_PER_JOB`], and `budget.max_calls_per_run` when the block
/// sets it. The calls past that wait for the next submission, so a job never passes the run cap.
fn job_limit(executor: &Executor) -> usize {
    executor
        .max_calls_per_run()
        .map_or(MAX_CALLS_PER_JOB, |cap| {
            usize::try_from(cap)
                .unwrap_or(usize::MAX)
                .min(MAX_CALLS_PER_JOB)
        })
}
/// The most one output file may take, in bytes.
const MAX_OUTPUT_FILE_BYTES: usize = 256 << 20;
/// The longest part of the pipeline id in a job's name.
const NAME_PIPELINE_CHARS: usize = 40;
/// The characters of the job id in a job's name.
const NAME_ID_CHARS: usize = 16;
/// The code of a call whose job succeeded without answering it.
const CODE_MISSING_ANSWER: &str = "invalid_output";

/// What a window has to wait for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Waiting {
    /// Jobs submitted and not collected.
    pub open_jobs: usize,
    /// Calls that no job holds yet.
    pub queued_calls: usize,
    /// The job this step submitted, if it did.
    pub submitted: Option<String>,
}

/// The spend of collected jobs that no run has counted yet: per operation, and the jobs.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Unaccounted {
    pub jobs: Vec<String>,
    pub operations: BTreeMap<String, OperationSpend>,
}

pub enum Step {
    /// Every call of the window is answered or recorded as failed.
    Ready(Unaccounted),
    Waiting(Waiting),
}

/// The batch step of one pipeline.
pub struct BatchStage {
    config: BatchConfig,
    store: Arc<BatchStore>,
    port: Mutex<Box<dyn BatchPort>>,
    cache: Arc<dyn ResultCache>,
    /// The installation's total, which collected jobs add their cost to.
    global: Option<Arc<dyn runnel_enrich::GlobalTokens>>,
    /// The token limit that refused a submission, for the caller to report as a limit stop.
    limit: Mutex<Option<runnel_enrich::LimitReached>>,
}

fn store_failed(detail: String) -> ExecutionError {
    eprintln!("enrich: the batch records failed: {detail}");
    refuse(
        "ENR-RESULT-CACHE-FAILED",
        "/enrich/batch",
        "The store that holds the batch records failed, so the run stopped: it never pays for a result it cannot keep.",
    )
}

fn seconds_since(then: &Option<String>, now: DateTime<Utc>) -> Option<i64> {
    let then = DateTime::parse_from_rfc3339(then.as_deref()?).ok()?;
    Some((now - then.with_timezone(&Utc)).num_seconds())
}

/// Whether `interval` seconds have passed since `last` (a time never seen is long ago).
fn due(last: &Option<String>, interval: u32, now: DateTime<Utc>) -> bool {
    seconds_since(last, now).is_none_or(|passed| passed >= i64::from(interval))
}

fn stamp(now: DateTime<Utc>) -> String {
    now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

impl BatchStage {
    pub fn new(
        config: BatchConfig,
        store: Arc<BatchStore>,
        port: Box<dyn BatchPort>,
        cache: Arc<dyn ResultCache>,
    ) -> Self {
        Self {
            config,
            store,
            port: Mutex::new(port),
            cache,
            global: None,
            limit: Mutex::new(None),
        }
    }

    /// The limit that refused the last submission, once: the run ends as a limit stop, not as a
    /// failure.
    pub fn take_limit(&self) -> Option<runnel_enrich::LimitReached> {
        self.limit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Adds the cost of every collected job to the installation's total.
    #[must_use]
    pub fn with_global(mut self, global: Option<Arc<dyn runnel_enrich::GlobalTokens>>) -> Self {
        self.global = global;
        self
    }

    pub fn store(&self) -> &Arc<BatchStore> {
        &self.store
    }

    fn port(&self) -> MutexGuard<'_, Box<dyn BatchPort>> {
        self.port.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The outcome of a failed provider call: `Ok` when waiting can fix it (the step goes on), the
    /// error that stops the run otherwise.
    fn port_failure(&self, what: &str, error: ModelError) -> Result<(), ExecutionError> {
        match error.kind {
            ModelErrorKind::Auth => Err(stopped(&StopReason::Auth)),
            _ if error.retryable() => {
                eprintln!("enrich: the batch job {what} failed ({error}); the next run asks again");
                Ok(())
            }
            _ => Err(refuse(
                "ENR-BATCH-SUBMIT-FAILED",
                "/enrich/model",
                "The provider refused a batch job call, so the run stopped and committed nothing.",
            )),
        }
    }

    /// One step of the window `items` of `table`. `progress` renews the run's lease between jobs.
    ///
    /// # Errors
    /// A stop of the run (credentials, store, cap, cancellation) or a window the batch cannot
    /// answer: a job that failed twice.
    pub fn advance(
        &self,
        table: &str,
        executor: &Executor,
        items: &[ExecItem],
        now: DateTime<Utc>,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Step, ExecutionError> {
        let (mut state, mut generation) = self.store.state().map_err(store_failed)?;
        let mut jobs = self.store.jobs().map_err(store_failed)?;
        let before = state.clone();

        for entry in &mut jobs {
            if entry.0.phase == JobPhase::Created {
                progress.checkpoint()?;
                self.attach(entry)?;
            }
        }
        if jobs.iter().any(|(job, _)| job.phase == JobPhase::Open)
            && due(&state.last_poll_at, self.config.poll_interval_seconds, now)
        {
            self.poll(&mut jobs, now, progress)?;
            state.last_poll_at = Some(stamp(now));
        }

        let pending = executor
            .pending_calls(items, self.cache.as_ref())
            .map_err(|error| stopped(&StopReason::Cache(error.0)))?;
        let failed = self.store.failed_keys().map_err(store_failed)?;
        let live: Vec<PendingCall> = pending
            .into_iter()
            .filter(|call| !failed.contains(&call.call_key()))
            .collect();
        let open_jobs = jobs
            .iter()
            .filter(|(job, _)| matches!(job.phase, JobPhase::Created | JobPhase::Open))
            .count();
        // Nothing is left to ask: whatever an open job still holds is not a call of this window.
        if live.is_empty() {
            self.save_state(&before, &state, &mut generation)?;
            return Ok(Step::Ready(unaccounted(&jobs, table)));
        }
        let held_ids: Vec<&str> = jobs
            .iter()
            .filter(|(job, _)| matches!(job.phase, JobPhase::Created | JobPhase::Open))
            .map(|(job, _)| job.id.as_str())
            .collect();
        let held = self.store.held(&held_ids).map_err(store_failed)?;
        let unheld: Vec<PendingCall> = live
            .into_iter()
            .filter(|call| !held.contains(&call.call_key()))
            .collect();

        let mut waiting = Waiting {
            open_jobs,
            queued_calls: unheld.len(),
            submitted: None,
        };
        if unheld.is_empty() {
            state.waiting_since = None;
        } else {
            let since = state
                .waiting_since
                .get_or_insert_with(|| stamp(now))
                .clone();
            let waited = seconds_since(&Some(since), now).unwrap_or(0);
            let enough = unheld.len() >= self.config.min_items as usize
                || waited >= i64::from(self.config.max_wait_seconds);
            let slot = open_jobs < self.config.max_open_jobs as usize;
            if slot
                && enough
                && due(
                    &state.last_submit_at,
                    self.config.submit_interval_seconds,
                    now,
                )
            {
                progress.checkpoint()?;
                // Vertex sets the model on the job, so each submission holds one model.
                let model = unheld[0].request.model.clone();
                let selected: Vec<_> = unheld
                    .into_iter()
                    .filter(|call| call.request.model == model)
                    .take(job_limit(executor))
                    .collect();
                let submitted = self.submit(table, executor, &selected, &jobs, now)?;
                if let Some(id) = submitted {
                    waiting.open_jobs += 1;
                    waiting.queued_calls -= selected.len();
                    waiting.submitted = Some(id);
                    state.last_submit_at = Some(stamp(now));
                    state.waiting_since = (waiting.queued_calls > 0).then(|| stamp(now));
                }
            }
        }
        self.save_state(&before, &state, &mut generation)?;
        Ok(Step::Waiting(waiting))
    }

    fn save_state(
        &self,
        before: &BatchState,
        state: &BatchState,
        generation: &mut Option<u64>,
    ) -> Result<(), ExecutionError> {
        if before == state && generation.is_some() {
            return Ok(());
        }
        *generation = self
            .store
            .save_state(state, *generation)
            .map_err(store_failed)?;
        Ok(())
    }

    /// Completes a record whose job may not exist: finds the job by its fixed name or creates it.
    fn attach(&self, entry: &mut (JobRecord, u64)) -> Result<(), ExecutionError> {
        let (record, generation) = entry;
        let spec = JobSpec {
            display_name: &record.display_name,
            model: &record.model,
            input_uri: &record.input_uri,
            output_prefix: &record.output_prefix,
        };
        let handle = {
            let mut port = self.port();
            match port.find(&record.display_name) {
                Ok(Some(handle)) => handle,
                Ok(None) => match port.create(&spec) {
                    Ok(handle) => handle,
                    Err(error) => return self.port_failure("create", error),
                },
                Err(error) => return self.port_failure("search", error),
            }
        };
        record.phase = JobPhase::Open;
        record.job_name = Some(handle.name);
        *generation = self
            .store
            .update_job(record, *generation)
            .map_err(store_failed)?;
        Ok(())
    }

    fn poll(
        &self,
        jobs: &mut [(JobRecord, u64)],
        now: DateTime<Utc>,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(), ExecutionError> {
        for index in 0..jobs.len() {
            if jobs[index].0.phase != JobPhase::Open {
                continue;
            }
            progress.checkpoint()?;
            let Some(name) = jobs[index].0.job_name.clone() else {
                continue;
            };
            let status = self.port().status(&JobHandle { name });
            let status = match status {
                Ok(status) => status,
                Err(error) => {
                    self.port_failure("status", error)?;
                    continue;
                }
            };
            match status.state {
                JobState::Running => {}
                JobState::Succeeded => {
                    let collected =
                        self.collect(&mut jobs[index], status.output_dir, now, progress)?;
                    if !collected {
                        self.fail_job(jobs, index, "output_missing", now)?;
                    }
                }
                JobState::Failed => self.fail_job(jobs, index, "failed", now)?,
                JobState::Expired => self.fail_job(jobs, index, "expired", now)?,
            }
        }
        Ok(())
    }

    /// Records the end of a job that left no answers. The first failure of a window's calls leaves
    /// them to be submitted again; the second fails the window and clears the record of both.
    fn fail_job(
        &self,
        jobs: &mut [(JobRecord, u64)],
        index: usize,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<(), ExecutionError> {
        {
            let entry = &mut jobs[index];
            entry.0.phase = JobPhase::Failed;
            entry.0.error = Some(reason.to_owned());
            entry.0.finished_at = Some(stamp(now));
            // A failed job left no usage that can be read: its hold is released at zero, and the
            // resubmission of its calls holds its own.
            self.settle_reservation(&entry.0, 0, 0)?;
            entry.1 = self
                .store
                .update_job(&entry.0, entry.1)
                .map_err(store_failed)?;
        }
        if jobs[index].0.attempt < MAX_ATTEMPTS {
            eprintln!(
                "enrich: the batch job {} {reason}; its calls are submitted once more",
                jobs[index].0.display_name
            );
            return Ok(());
        }
        let keys: BTreeSet<String> = self
            .store
            .held(&[jobs[index].0.id.as_str()])
            .map_err(store_failed)?;
        let name = jobs[index].0.display_name.clone();
        for (other, entry) in jobs.iter_mut().enumerate() {
            if entry.0.phase != JobPhase::Failed || entry.0.acknowledged {
                continue;
            }
            let shares = other == index
                || self
                    .store
                    .held(&[entry.0.id.as_str()])
                    .map_err(store_failed)?
                    .intersection(&keys)
                    .next()
                    .is_some();
            if shares {
                entry.0.acknowledged = true;
                entry.1 = self
                    .store
                    .update_job(&entry.0, entry.1)
                    .map_err(store_failed)?;
            }
        }
        eprintln!("enrich: the batch job {name} {reason} for the second time");
        Err(refuse(
            "ENR-BATCH-JOB-FAILED",
            "/enrich/batch",
            "A batch job failed, was submitted once more and failed again, so the window failed and committed nothing. The answers already collected are cached.",
        ))
    }

    /// Reads the output of a succeeded job into the result cache. `false` when the job left no
    /// output file.
    fn collect(
        &self,
        entry: &mut (JobRecord, u64),
        output_dir: Option<String>,
        now: DateTime<Utc>,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<bool, ExecutionError> {
        let blobs = self.store.blobs();
        let folder = output_dir
            .as_deref()
            .and_then(|dir| blobs.name_of(&format!("{}/", dir.trim_end_matches('/'))))
            .filter(|name| name.starts_with(&self.store.output_folder(&entry.0.id)));
        let Some(folder) = folder else {
            return Ok(false);
        };
        let files: Vec<String> = blobs
            .list(&format!("{}/", folder.trim_end_matches('/')))
            .map_err(store_failed)?
            .into_iter()
            .filter(|name| name.ends_with(".jsonl"))
            .collect();
        if files.is_empty() {
            return Ok(false);
        }
        let calls: BTreeMap<String, CallRef> = self
            .store
            .keys(&entry.0.id)
            .map_err(store_failed)?
            .into_iter()
            .map(|call| (call.key.clone(), call))
            .collect();
        let mut seen = BTreeSet::new();
        let mut spend: BTreeMap<String, OperationSpend> = BTreeMap::new();
        for file in files {
            progress.checkpoint()?;
            let bytes = blobs
                .read(&file, MAX_OUTPUT_FILE_BYTES)
                .map_err(store_failed)?
                .ok_or_else(|| store_failed(format!("the output file {file} is gone")))?;
            for line in String::from_utf8_lossy(&bytes).lines() {
                let Ok(line) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                let port = self.port();
                let Some(call) = port.line_key(&line).and_then(|key| calls.get(&key)) else {
                    continue;
                };
                let schema = entry
                    .0
                    .schemas
                    .get(&call.key)
                    .or_else(|| entry.0.schemas.get(&call.operation))
                    .cloned()
                    .unwrap_or_default();
                let answer = port.answer(&line, &schema);
                let charge = match &answer {
                    Ok(response) => Some(response.charge()),
                    Err(error) => error.charge,
                };
                if let Some(charge) = charge {
                    let paid = spend.entry(call.operation.clone()).or_default();
                    paid.calls += 1;
                    paid.cost_usd += charge.cost_usd;
                    paid.input_tokens += charge.usage.input_tokens;
                    paid.output_tokens += charge.usage.billed_output_tokens().unwrap_or(0);
                }
                match answer {
                    Ok(response) if !call.units.is_empty() => {
                        // An analysis answer is kept unit by unit, each under its own key.
                        let pending: Vec<runnel_enrich::PendingUnit> = call
                            .units
                            .iter()
                            .map(super::records::UnitRef::to_pending)
                            .collect();
                        match runnel_enrich::answer_entries(&pending, &response) {
                            Ok(entries) => {
                                for (key, entry) in entries {
                                    let held = self
                                        .cache
                                        .get(&key)
                                        .map_err(|error| stopped(&StopReason::Cache(error.0)))?;
                                    if held.is_none() {
                                        self.cache.put(&key, &entry).map_err(|error| {
                                            stopped(&StopReason::Cache(error.0))
                                        })?;
                                    }
                                }
                            }
                            Err(error) => self
                                .store
                                .record_failure(&call.key, error.code)
                                .map_err(store_failed)?,
                        }
                    }
                    Ok(response) => {
                        let key = CacheKey {
                            operation: call.operation.clone(),
                            result_id: call.result_id.clone(),
                        };
                        self.cache
                            .put(&key, &CachedResult::from_response(&response))
                            .map_err(|error| stopped(&StopReason::Cache(error.0)))?;
                    }
                    Err(error) => self
                        .store
                        .record_failure(&call.key, error.code())
                        .map_err(store_failed)?,
                }
                seen.insert(call.key.clone());
            }
        }
        // A call the job succeeded without answering is a call that failed.
        for key in calls.keys().filter(|key| !seen.contains(*key)) {
            self.store
                .record_failure(key, CODE_MISSING_ANSWER)
                .map_err(store_failed)?;
        }
        entry.0.phase = JobPhase::Succeeded;
        entry.0.finished_at = Some(stamp(now));
        entry.0.spend = spend;
        let recorded = self
            .store
            .record_spend(&entry.0)
            .map_err(|error| stopped(&StopReason::Spend(error)))?;
        let used = entry.0.spend.values().fold(0u64, |total, paid| {
            total
                .saturating_add(paid.input_tokens)
                .saturating_add(paid.output_tokens)
        });
        self.settle_reservation(&entry.0, used, recorded)?;
        entry.1 = self
            .store
            .update_job(&entry.0, entry.1)
            .map_err(store_failed)?;
        Ok(true)
    }

    /// Submits `calls` as one job. `Some(id)` when a job was recorded.
    fn submit(
        &self,
        table: &str,
        executor: &Executor,
        calls: &[PendingCall],
        jobs: &[(JobRecord, u64)],
        now: DateTime<Utc>,
    ) -> Result<Option<String>, ExecutionError> {
        let paid = if executor.has_token_limit() {
            self.store
                .spent_in(executor.period(), now.date_naive())
                .map_err(|error| stopped(&StopReason::Spend(error)))?
                .1
        } else {
            0
        };
        let prior_tokens = jobs
            .iter()
            .filter(|(job, _)| matches!(job.phase, JobPhase::Created | JobPhase::Open))
            .fold(paid, |tokens, (job, _)| {
                tokens.saturating_add(job.estimated_tokens)
            });
        if let Err(stop) = executor.check_budget(calls, prior_tokens) {
            if let StopReason::TokenLimit(reached) = &stop {
                *self
                    .limit
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(reached.clone());
                return Err(ExecutionError::Configuration);
            }
            return Err(stopped(&stop));
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let mut lines = String::new();
        let mut refs = Vec::with_capacity(calls.len());
        let mut schemas = BTreeMap::new();
        let (mut usd, mut tokens) = (0.0, 0u64);
        for call in calls {
            let key = call.call_key();
            match self.port().input_line(&call.request, &key) {
                Ok(line) => {
                    lines.push_str(&line);
                    lines.push('\n');
                }
                Err(error) => {
                    // A request the provider's format cannot carry fails here, once, for good.
                    self.store
                        .record_failure(&key, error.code())
                        .map_err(store_failed)?;
                    continue;
                }
            }
            // Each call keeps its own schema: the calls of one analysis have different ones.
            schemas
                .entry(key.clone())
                .or_insert_with(|| call.request.response_schema.clone());
            usd += call.estimated_usd;
            tokens = tokens.saturating_add(call.estimated_tokens());
            refs.push(CallRef {
                key,
                operation: call.cache_key.operation.clone(),
                result_id: call.cache_key.result_id.clone(),
                units: call.units.iter().map(super::records::UnitRef::of).collect(),
            });
        }
        if refs.is_empty() {
            return Ok(None);
        }
        let attempt = self.attempt_of(&refs, jobs)?;
        let display_name = display_name(self.store.pipeline(), &id);
        // The hold comes before anything is sent or written for the job: the total is read after
        // the hold is in, so two jobs cannot together pass the installation's limit.
        let reservation = self.hold(&id, tokens)?;
        let blobs = self.store.blobs();
        let input_name = self.store.input_name(&id);
        let files = blobs
            .put(&input_name, lines.as_bytes())
            .map_err(store_failed)
            .and_then(|()| self.store.put_keys(&id, &refs).map_err(store_failed));
        if let Err(error) = files {
            // Nothing was sent: the hold is taken back at once.
            self.release_hold(&id, reservation.as_deref());
            return Err(error);
        }
        let record = JobRecord {
            model: calls[0].request.model.clone(),
            id: id.clone(),
            display_name,
            table: table.to_owned(),
            attempt,
            phase: JobPhase::Created,
            job_name: None,
            input_uri: blobs.uri(&input_name),
            output_prefix: blobs.uri(&self.store.output_folder(&id)),
            calls: refs.len() as u64,
            schemas,
            created_at: stamp(now),
            finished_at: None,
            error: None,
            estimated_usd: usd,
            estimated_tokens: tokens,
            acknowledged: false,
            spend: BTreeMap::new(),
            accounted: false,
            reservation: reservation.clone(),
        };
        // The record, with every call key, is written before the job exists: a crash after the job
        // is created finds the job again by its fixed name.
        let generation = match self.store.create_job(&record).map_err(store_failed) {
            Ok(generation) => generation,
            Err(error) => {
                self.release_hold(&id, reservation.as_deref());
                return Err(error);
            }
        };
        let mut entry = (record, generation);
        self.attach(&mut entry)?;
        Ok(Some(id))
    }

    /// Holds `tokens` of the installation's total for the job `id`, before it is sent. `None` when
    /// the installation sets no total.
    ///
    /// # Errors
    /// A limit stop (the caller reports it through [`Self::take_limit`]) or an unreachable ledger.
    fn hold(&self, id: &str, tokens: u64) -> Result<Option<String>, ExecutionError> {
        let Some(global) = &self.global else {
            return Ok(None);
        };
        match global.reserve_job(id, tokens) {
            Ok(handle) => Ok(Some(handle)),
            Err(GlobalError::Over(reached)) => {
                *self
                    .limit
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(reached);
                Err(ExecutionError::Configuration)
            }
            Err(GlobalError::Unreachable(message)) => Err(stopped(&StopReason::Ledger(message))),
        }
    }

    /// Takes back the hold of a job that was never sent. A ledger that cannot be written leaves the
    /// hold counted, which is the safe side, and the failure is told on standard error.
    fn release_hold(&self, id: &str, handle: Option<&str>) {
        let (Some(global), Some(handle)) = (&self.global, handle) else {
            return;
        };
        if let Err(message) = global.settle_job(id, handle, 0) {
            eprintln!("enrich: the hold of the batch job {id} could not be released: {message}");
        }
    }

    /// Settles the hold of `record` at `used` tokens. A job without a hold (submitted before holds,
    /// or without an installation total) adds the usage it recorded this time (`recorded`, zero
    /// when an earlier collection recorded it) to the ledger, as before.
    fn settle_reservation(
        &self,
        record: &JobRecord,
        used: u64,
        recorded: u64,
    ) -> Result<(), ExecutionError> {
        let Some(global) = &self.global else {
            return Ok(());
        };
        let settled = match &record.reservation {
            Some(handle) => global.settle_job(&record.id, handle, used),
            None if recorded != 0 => global.record(recorded),
            None => Ok(()),
        };
        settled.map_err(|message| stopped(&StopReason::Ledger(message)))
    }

    /// The attempt a submission of `calls` is: one more than the failed, unreported jobs that held
    /// any of them.
    fn attempt_of(
        &self,
        calls: &[CallRef],
        jobs: &[(JobRecord, u64)],
    ) -> Result<u32, ExecutionError> {
        let wanted: BTreeSet<&str> = calls.iter().map(|call| call.key.as_str()).collect();
        let mut attempt = 0;
        for (job, _) in jobs {
            if job.phase != JobPhase::Failed || job.acknowledged {
                continue;
            }
            let held = self.store.held(&[job.id.as_str()]).map_err(store_failed)?;
            if held.iter().any(|key| wanted.contains(key.as_str())) {
                attempt = attempt.max(job.attempt);
            }
        }
        Ok(attempt + 1)
    }

    /// Marks the spend of `jobs` as counted by a run's stats.
    ///
    /// # Errors
    /// The store's failure.
    pub fn mark_accounted(&self, jobs: &[String]) -> Result<(), ExecutionError> {
        for (mut record, generation) in self.store.jobs().map_err(store_failed)? {
            if jobs.contains(&record.id) && !record.accounted {
                record.accounted = true;
                self.store
                    .update_job(&record, generation)
                    .map_err(store_failed)?;
            }
        }
        Ok(())
    }
}

fn unaccounted(jobs: &[(JobRecord, u64)], table: &str) -> Unaccounted {
    let mut out = Unaccounted::default();
    for (job, _) in jobs {
        if job.phase != JobPhase::Succeeded || job.accounted || job.table != table {
            continue;
        }
        out.jobs.push(job.id.clone());
        for (operation, spend) in &job.spend {
            let total = out.operations.entry(operation.clone()).or_default();
            total.calls += spend.calls;
            total.cost_usd += spend.cost_usd;
            total.input_tokens += spend.input_tokens;
            total.output_tokens += spend.output_tokens;
        }
    }
    out
}

/// The fixed name of a job at the provider: the pipeline and the job's id.
fn display_name(pipeline: &str, id: &str) -> String {
    let pipeline: String = pipeline
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .take(NAME_PIPELINE_CHARS)
        .collect();
    format!("enrich-{pipeline}-{}", &id[..NAME_ID_CHARS.min(id.len())])
}
