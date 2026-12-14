//! Several pipelines in one `runnel serve`: one loop per pipeline on its own cadence, one
//! admission for the whole process, and runs that never stop one another.
//!
//! - **Cadence.** Tick `k` of a pipeline is at the wall boundary `floor(now / cadence) × cadence`,
//!   plus the per-pipeline jitter of the interval loop. A tick that falls behind is dropped: the
//!   next run reads from the committed cursor. Its idempotency key is `interval:<tick>`, so two
//!   processes on one tick derive one run ID and the lease refuses the second.
//! - **Skip if running.** A pipeline never has two runs at once: a tick that finds its previous
//!   run going is skipped (`skipped_running`).
//! - **Admission.** A run takes a slot of the process and a slot of its class, or the tick is
//!   skipped (`skipped_busy`). Nothing waits, so no queue grows; class caps keep a long backfill
//!   from taking the slots of a frequent loop.
//! - **Isolation.** A run executes on a thread of its own inside `catch_unwind`: a failure or a
//!   panic is counted for its pipeline and the loop goes on.
//! - **Chains.** A pipeline that runs `after` another has no loop: each run of the other that
//!   commits a new generation (rows written, for a Runnel run; not idle, for a Runnel Transform run; never a
//!   reused run) asks for one run of it, under the key
//!   `after:<run ID>`. A request that finds it running, or no slot free, is held (`coalesced`):
//!   one follow-up per pipeline, the latest request's, starts when a run of the process ends.
//!   Its outcome is its own: a failed follow-up never changes the run that asked for it.
//! - **Backoff.** A failed run makes the timer of its pipeline wait one cadence, twice as long
//!   after each further failure in a row, up to the cap (`RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS`,
//!   300 seconds by default). A tick inside that wait is skipped (`skipped_backoff`), and a success
//!   ends it. A run refused because another process holds the pipeline's lease is a skip, not a
//!   failure.
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::interval::{FailureBackoffPolicy, backoff_for_streak, pipeline_jitter};
use super::log;

/// The longest a loop sleeps before it looks at the stop flag again.
const STOP_POLL_SLICE: Duration = Duration::from_millis(100);

/// The prefix of the idempotency key of a timed run.
const INTERVAL_KEY_PREFIX: &str = "interval:";

/// The prefix of the idempotency key of a run that follows a committed run of another pipeline.
const AFTER_KEY_PREFIX: &str = "after:";

/// Wall time as the loops see it: since the Unix epoch. Tests drive a virtual one.
pub(super) trait WallClock: Send + Sync {
    fn now(&self) -> Duration;

    /// Sleep until `now() >= at`; `false` when `stopping` was set first.
    fn sleep_until(&self, at: Duration, stopping: &AtomicBool) -> bool;
}

/// The system's wall clock.
pub(super) struct SystemWallClock;

impl WallClock for SystemWallClock {
    fn now(&self) -> Duration {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
    }

    fn sleep_until(&self, at: Duration, stopping: &AtomicBool) -> bool {
        loop {
            if stopping.load(Ordering::SeqCst) {
                return false;
            }
            let Some(left) = at.checked_sub(self.now()).filter(|left| !left.is_zero()) else {
                return true;
            };
            thread::sleep(left.min(STOP_POLL_SLICE));
        }
    }
}

/// The first tick boundary at or after `now`.
pub(super) fn next_tick(now: Duration, cadence: Duration) -> Duration {
    let cadence = cadence.as_secs().max(1);
    let boundary = Duration::from_secs(now.as_secs() / cadence * cadence);
    if boundary < now {
        boundary + Duration::from_secs(cadence)
    } else {
        boundary
    }
}

/// The idempotency key of the run of the tick at `tick`: `interval:<RFC 3339 UTC>`.
pub(super) fn interval_key(tick: Duration) -> String {
    let at = chrono::DateTime::<chrono::Utc>::from_timestamp(
        i64::try_from(tick.as_secs()).unwrap_or(i64::MAX),
        0,
    )
    .unwrap_or_default();
    format!(
        "{INTERVAL_KEY_PREFIX}{}",
        at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    )
}

/// Counts of one pipeline.
#[derive(Default)]
pub(super) struct Counts {
    pub(super) started: AtomicU64,
    pub(super) succeeded: AtomicU64,
    pub(super) failed: AtomicU64,
    pub(super) panicked: AtomicU64,
    pub(super) skipped_running: AtomicU64,
    pub(super) skipped_busy: AtomicU64,
    /// Ticks inside the failure backoff of the pipeline's timer.
    pub(super) skipped_backoff: AtomicU64,
    /// Requests of a chained pipeline held for later: it was running, or no slot was free.
    pub(super) coalesced: AtomicU64,
}

impl Counts {
    /// The counter of the refusals `skip` names.
    fn skip_counter(&self, skip: Skip) -> &AtomicU64 {
        match skip {
            Skip::Running => &self.skipped_running,
            Skip::Busy => &self.skipped_busy,
            Skip::Backoff => &self.skipped_backoff,
        }
    }

    fn value(&self) -> Value {
        let read = |counter: &AtomicU64| counter.load(Ordering::SeqCst);
        json!({
            "started": read(&self.started),
            "succeeded": read(&self.succeeded),
            "failed": read(&self.failed),
            "panicked": read(&self.panicked),
            "skipped_running": read(&self.skipped_running),
            "skipped_busy": read(&self.skipped_busy),
            "skipped_backoff": read(&self.skipped_backoff),
            "coalesced": read(&self.coalesced),
        })
    }
}

/// A run asked for by a committed run of the pipeline a chained one follows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct FollowUp {
    /// The idempotency key: `after:<run ID of the committed run>`.
    pub(super) key: String,
    /// The pipeline whose run committed.
    pub(super) after: String,
    /// When that run ended, on the host's wall clock.
    pub(super) committed_at: Duration,
}

/// One hosted pipeline.
pub(super) struct HostedPipeline {
    pub(super) id: String,
    pub(super) class: String,
    pub(super) cadence: Duration,
    /// Where the ticks fall within the cadence: the schedule's first firing after midnight UTC.
    pub(super) phase: Duration,
    pub(super) jitter: Duration,
    /// The pipeline whose committed runs start this one; it then has no loop.
    pub(super) after: Option<String>,
    /// A Runnel Transform pipeline: its result lists no output of its own, so a run that is not idle
    /// committed. A Runnel run committed when it wrote rows.
    pub(super) transform: bool,
    running: AtomicBool,
    /// The one follow-up held while this pipeline could not start.
    pending: Mutex<Option<FollowUp>>,
    /// The failure backoff of the timer after a failed run; `None` when a failure does not delay
    /// the next tick.
    failure_backoff: Option<FailureBackoffPolicy>,
    /// The failed runs in a row, and the time the timer waits until after the last of them.
    streak: Mutex<FailureStreak>,
    pub(super) counts: Counts,
}

impl HostedPipeline {
    pub(super) fn new(id: String, class: String, cadence: Duration) -> Self {
        let jitter = pipeline_jitter(&id, cadence.as_secs());
        Self {
            id,
            class,
            cadence,
            phase: Duration::ZERO,
            jitter,
            after: None,
            transform: false,
            running: AtomicBool::new(false),
            pending: Mutex::new(None),
            failure_backoff: None,
            streak: Mutex::new(FailureStreak::default()),
            counts: Counts::default(),
        }
    }

    /// A pipeline with no timer that runs after each committed run of `after`.
    pub(super) fn chained(id: String, class: String, after: String) -> Self {
        Self {
            after: Some(after),
            ..Self::new(id, class, Duration::ZERO)
        }
    }

    /// The same pipeline, run by Runnel Transform.
    pub(super) fn with_transform(self, transform: bool) -> Self {
        Self { transform, ..self }
    }

    /// The same pipeline with its ticks `phase` after each cadence boundary (less than the
    /// cadence).
    pub(super) fn with_phase(self, phase: Duration) -> Self {
        Self { phase, ..self }
    }

    /// The first tick of this pipeline at or after `now`.
    fn next_tick(&self, now: Duration) -> Duration {
        next_tick(now.saturating_sub(self.phase), self.cadence) + self.phase
    }

    /// Whether no run of this pipeline is going: the maintenance tick runs only then.
    pub(super) fn is_idle(&self) -> bool {
        !self.running.load(Ordering::SeqCst)
    }

    fn pending(&self) -> std::sync::MutexGuard<'_, Option<FollowUp>> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The same pipeline, whose timer waits after failed runs when `policy` is set.
    pub(super) fn with_failure_backoff(self, policy: Option<FailureBackoffPolicy>) -> Self {
        Self {
            failure_backoff: policy,
            ..self
        }
    }

    fn streak(&self) -> std::sync::MutexGuard<'_, FailureStreak> {
        self.streak.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the timer waits at `now` for the backoff after failed runs.
    fn waiting_after_failures(&self, now: Duration) -> bool {
        self.streak().wait_until.is_some_and(|until| now < until)
    }

    /// A run of this pipeline failed at `now`: the timer waits one cadence, twice as long after
    /// each further failure in a row, up to the policy's cap.
    fn record_failure(&self, now: Duration) {
        let Some(policy) = self.failure_backoff else {
            return;
        };
        let mut streak = self.streak();
        streak.failures = streak.failures.saturating_add(1);
        let wait = backoff_for_streak(self.cadence, streak.failures, policy.max_backoff);
        streak.wait_until = Some(now + wait);
    }

    /// A run of this pipeline succeeded: the streak of failures ends.
    fn record_success(&self) {
        *self.streak() = FailureStreak::default();
    }
}

/// The failed runs of a pipeline in a row, and the time its timer waits until after the last.
#[derive(Default)]
struct FailureStreak {
    failures: u32,
    wait_until: Option<Duration>,
}

/// Runs one pipeline once: the in-process runner in the service, a fake in the tests.
pub(super) trait HostedRunner: Send + Sync {
    /// The answer `POST /run` gives for this run: its status and JSON body.
    fn run(&self, pipeline: &HostedPipeline, idempotency_key: &str) -> (u16, Vec<u8>);
}

/// Counted slots: the process's, or one class's.
struct Slots {
    limit: u32,
    active: AtomicU32,
}

impl Slots {
    fn new(limit: u32) -> Arc<Self> {
        Arc::new(Self {
            limit,
            active: AtomicU32::new(0),
        })
    }

    fn try_take(&self) -> bool {
        self.active
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |active| {
                (active < self.limit).then_some(active + 1)
            })
            .is_ok()
    }

    fn give_back(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Why a tick or a request did not start a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Skip {
    /// The pipeline's previous run is still going.
    Running,
    /// Every slot of the process or of the pipeline's class is held.
    Busy,
    /// The timer of the pipeline waits after failed runs, and the wait is not over.
    Backoff,
}

impl Skip {
    fn reason(self) -> &'static str {
        match self {
            Self::Running => "skipped_running",
            Self::Busy => "skipped_busy",
            Self::Backoff => "skipped_backoff",
        }
    }
}

/// The right to run one pipeline once. Dropping it frees the pipeline, its class slot and its
/// process slot, and tells a stopping host one run fewer is going: on every exit, a panic included.
pub(super) struct Ticket {
    host: Arc<HostShared>,
    pipeline: Arc<HostedPipeline>,
    class: Arc<Slots>,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.pipeline.running.store(false, Ordering::SeqCst);
        self.class.give_back();
        self.host.global.give_back();
        let mut active = self
            .host
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *active -= 1;
        self.host.idle.notify_all();
    }
}

/// What every ticket and loop shares.
struct HostShared {
    global: Arc<Slots>,
    active: Mutex<usize>,
    idle: Condvar,
}

/// Observes what the host does, for the logs and the metrics.
pub(super) type HostEvents = dyn Fn(&HostedPipeline, &'static str) + Send + Sync;

/// The pipelines of one process and what runs them.
pub(super) struct Host {
    pipelines: Vec<Arc<HostedPipeline>>,
    classes: BTreeMap<String, Arc<Slots>>,
    shared: Arc<HostShared>,
    runner: Arc<dyn HostedRunner>,
    clock: Arc<dyn WallClock>,
    stopping: Arc<AtomicBool>,
    events: Box<HostEvents>,
    /// Held while a follow-up is asked for or started, so a request held just as the run that
    /// blocked it ends is still seen by that run's look at the held follow-ups.
    chain: Mutex<()>,
}

impl Host {
    pub(super) fn new(
        pipelines: Vec<HostedPipeline>,
        classes: &BTreeMap<String, u32>,
        max_concurrent_runs: u32,
        runner: Arc<dyn HostedRunner>,
        clock: Arc<dyn WallClock>,
        stopping: Arc<AtomicBool>,
    ) -> Self {
        Self {
            pipelines: pipelines.into_iter().map(Arc::new).collect(),
            classes: classes
                .iter()
                .map(|(name, cap)| (name.clone(), Slots::new(*cap)))
                .collect(),
            shared: Arc::new(HostShared {
                global: Slots::new(max_concurrent_runs),
                active: Mutex::new(0),
                idle: Condvar::new(),
            }),
            runner,
            clock,
            stopping,
            events: Box::new(|_, _| {}),
            chain: Mutex::new(()),
        }
    }

    /// The same host, telling `events` of every start, skip and outcome.
    pub(super) fn with_events(self, events: Box<HostEvents>) -> Self {
        Self { events, ..self }
    }

    pub(super) fn pipeline(&self, id: &str) -> Option<&Arc<HostedPipeline>> {
        self.pipelines.iter().find(|pipeline| pipeline.id == id)
    }

    /// Runs going now, timed or requested.
    #[cfg(test)]
    pub(super) fn active(&self) -> usize {
        *self
            .shared
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Take the right to run `pipeline` once, or say why not. A refusal is counted.
    pub(super) fn try_start(&self, pipeline: &Arc<HostedPipeline>) -> Result<Ticket, Skip> {
        let outcome = self.admit(pipeline);
        let counter = match outcome {
            Ok(_) => &pipeline.counts.started,
            Err(skip) => pipeline.counts.skip_counter(skip),
        };
        counter.fetch_add(1, Ordering::SeqCst);
        (self.events)(
            pipeline,
            match outcome {
                Ok(_) => "started",
                Err(skip) => skip.reason(),
            },
        );
        outcome
    }

    /// Take the right to run `pipeline` on a tick of its timer, or say why not. A tick inside the
    /// failure backoff of the pipeline is skipped first.
    fn try_tick(&self, pipeline: &Arc<HostedPipeline>) -> Result<Ticket, Skip> {
        if pipeline.waiting_after_failures(self.clock.now()) {
            pipeline
                .counts
                .skip_counter(Skip::Backoff)
                .fetch_add(1, Ordering::SeqCst);
            (self.events)(pipeline, Skip::Backoff.reason());
            return Err(Skip::Backoff);
        }
        self.try_start(pipeline)
    }

    fn admit(&self, pipeline: &Arc<HostedPipeline>) -> Result<Ticket, Skip> {
        let class = self
            .classes
            .get(&pipeline.class)
            .cloned()
            .ok_or(Skip::Busy)?;
        if pipeline
            .running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(Skip::Running);
        }
        // The class first: a tick of a full class never holds a process slot, even for an instant,
        // so it cannot make a tick of another class find the process full.
        if !class.try_take() {
            pipeline.running.store(false, Ordering::SeqCst);
            return Err(Skip::Busy);
        }
        if !self.shared.global.try_take() {
            class.give_back();
            pipeline.running.store(false, Ordering::SeqCst);
            return Err(Skip::Busy);
        }
        *self
            .shared
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner) += 1;
        Ok(Ticket {
            host: Arc::clone(&self.shared),
            pipeline: Arc::clone(pipeline),
            class,
        })
    }

    /// Run the ticket's pipeline under `idempotency_key` on this thread. A panic of the runner is
    /// caught and answered as a run that could not start; the outcome is counted either way. A run
    /// that committed asks for a run of each pipeline that follows it.
    pub(super) fn run(self: &Arc<Self>, ticket: Ticket, idempotency_key: &str) -> (u16, Vec<u8>) {
        self.run_from(ticket, idempotency_key, None)
    }

    fn run_from(
        self: &Arc<Self>,
        ticket: Ticket,
        idempotency_key: &str,
        follow_up: Option<FollowUp>,
    ) -> (u16, Vec<u8>) {
        let pipeline = Arc::clone(&ticket.pipeline);
        let runner = Arc::clone(&self.runner);
        let outcome = catch_unwind(AssertUnwindSafe(|| runner.run(&pipeline, idempotency_key)));
        let (answer, outcome) = match outcome {
            Ok((status, body)) => {
                let failed = status != 200
                    || serde_json::from_slice::<Value>(&body).is_ok_and(|value| {
                        matches!(value["status"].as_str(), Some("failed" | "cancelled"))
                    });
                let outcome = if failed { "failed" } else { "succeeded" };
                ((status, body), outcome)
            }
            Err(_) => (
                (500, br#"{"code":"runtime_unavailable"}"#.to_vec()),
                "panicked",
            ),
        };
        let counter = match outcome {
            "succeeded" => &pipeline.counts.succeeded,
            "failed" => &pipeline.counts.failed,
            _ => &pipeline.counts.panicked,
        };
        counter.fetch_add(1, Ordering::SeqCst);
        (self.events)(&pipeline, outcome);
        match outcome {
            "succeeded" => pipeline.record_success(),
            "failed" | "panicked" if !lease_held(answer.0, &answer.1) => {
                pipeline.record_failure(self.clock.now());
            }
            _ => {}
        }
        if let Some(follow_up) = &follow_up {
            log::emit(&after_finished_event(
                &pipeline.id,
                follow_up,
                outcome,
                self.clock.now().saturating_sub(follow_up.committed_at),
            ));
        }
        let committed = (outcome == "succeeded")
            .then(|| committed_run_id(answer.0, &answer.1, pipeline.transform))
            .flatten();
        // Counted before the ticket goes, so a host that sees no run going sees every count.
        drop(ticket);
        if let Some(run_id) = committed {
            self.follow(&pipeline, &run_id);
        }
        self.start_held();
        answer
    }

    /// Ask for one run of each pipeline that follows `upstream`, whose run `run_id` committed.
    fn follow(self: &Arc<Self>, upstream: &HostedPipeline, run_id: &str) {
        let committed_at = self.clock.now();
        for dependent in self
            .pipelines
            .iter()
            .filter(|pipeline| pipeline.after.as_deref() == Some(upstream.id.as_str()))
        {
            let _chain = self.chain.lock().unwrap_or_else(PoisonError::into_inner);
            if self.stopping.load(Ordering::SeqCst) {
                return;
            }
            *dependent.pending() = Some(FollowUp {
                key: after_key(run_id),
                after: upstream.id.clone(),
                committed_at,
            });
            if !self.start_pending(dependent) {
                dependent.counts.coalesced.fetch_add(1, Ordering::SeqCst);
                (self.events)(dependent, "coalesced");
                log::emit(&coalesced_event(&dependent.id, &upstream.id));
            }
        }
    }

    /// Start every held follow-up that can start now: a run just ended, so its pipeline and its
    /// slots may be free.
    fn start_held(self: &Arc<Self>) {
        let _chain = self.chain.lock().unwrap_or_else(PoisonError::into_inner);
        if self.stopping.load(Ordering::SeqCst) {
            return;
        }
        for pipeline in &self.pipelines {
            self.start_pending(pipeline);
        }
    }

    /// Start `pipeline`'s held follow-up, or keep holding it; `false` when one is still held.
    /// Called with the chain lock held.
    fn start_pending(self: &Arc<Self>, pipeline: &Arc<HostedPipeline>) -> bool {
        let Some(follow_up) = pipeline.pending().take() else {
            return true;
        };
        match self.admit(pipeline) {
            Ok(ticket) => {
                pipeline.counts.started.fetch_add(1, Ordering::SeqCst);
                (self.events)(pipeline, "started");
                let key = follow_up.key.clone();
                self.spawn_run(ticket, key, Some(follow_up));
                true
            }
            Err(_) => {
                *pipeline.pending() = Some(follow_up);
                false
            }
        }
    }

    /// Start one loop thread per pipeline that has its own timer. They end when the stop flag is
    /// set.
    pub(super) fn spawn_loops(self: &Arc<Self>) -> Vec<thread::JoinHandle<()>> {
        self.pipelines
            .iter()
            .enumerate()
            .filter(|(_, pipeline)| pipeline.after.is_none())
            .filter_map(|(index, pipeline)| {
                let host = Arc::clone(self);
                let pipeline = Arc::clone(pipeline);
                thread::Builder::new()
                    .name(format!("runnel-loop-{index}"))
                    .spawn(move || host.pipeline_loop(&pipeline))
                    .ok()
            })
            .collect()
    }

    fn pipeline_loop(self: &Arc<Self>, pipeline: &Arc<HostedPipeline>) {
        let mut tick = pipeline.next_tick(self.clock.now());
        loop {
            if !self
                .clock
                .sleep_until(tick + pipeline.jitter, &self.stopping)
                || self.stopping.load(Ordering::SeqCst)
            {
                return;
            }
            match self.try_tick(pipeline) {
                Ok(ticket) => self.spawn_run(ticket, interval_key(tick), None),
                Err(skip) => log::emit(&skipped_event(&pipeline.id, skip)),
            }
            tick += pipeline.cadence;
            let now = self.clock.now();
            if tick + pipeline.jitter < now {
                tick = pipeline.next_tick(now);
            }
        }
    }

    fn spawn_run(
        self: &Arc<Self>,
        ticket: Ticket,
        idempotency_key: String,
        follow_up: Option<FollowUp>,
    ) {
        let host = Arc::clone(self);
        let pipeline = Arc::clone(&ticket.pipeline);
        let slot = Arc::new(Mutex::new(Some(ticket)));
        let held = Arc::clone(&slot);
        let spawned = thread::Builder::new()
            .name("runnel-run".to_owned())
            .spawn(move || {
                let ticket = held.lock().unwrap_or_else(PoisonError::into_inner).take();
                if let Some(ticket) = ticket {
                    host.run_from(ticket, &idempotency_key, follow_up);
                }
            });
        if spawned.is_err() {
            // No thread: the run never started. Its ticket goes back here.
            pipeline.counts.failed.fetch_add(1, Ordering::SeqCst);
            drop(slot.lock().unwrap_or_else(PoisonError::into_inner).take());
        }
    }

    /// Wait until no run is going or `deadline` passes; the runs still going.
    pub(super) fn wait_for_runs(&self, deadline: Instant) -> usize {
        let mut active = self
            .shared
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while *active > 0 {
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            active = self
                .shared
                .idle
                .wait_timeout(active, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        *active
    }

    /// The counts of every pipeline, by pipeline ID.
    pub(super) fn counts(&self) -> Value {
        Value::Object(
            self.pipelines
                .iter()
                .map(|pipeline| (pipeline.id.clone(), pipeline.counts.value()))
                .collect(),
        )
    }
}

/// Whether an answer refuses a run because another process holds the pipeline's lease: the
/// control store's `pipeline_active`. Such a refusal is a skip, not a failure.
fn lease_held(status: u16, body: &[u8]) -> bool {
    status != 200
        && serde_json::from_slice::<Value>(body).is_ok_and(|value| {
            value["code"] == "pipeline_active" || value["error_code"] == "pipeline_active"
        })
}

/// The keys of a run result that list what the run wrote.
const OUTPUT_KEYS: [&str; 3] = ["outputs", "duckdb_outputs", "bigquery_outputs"];

/// The run ID of a run that committed a new generation: answered `200`, `succeeded`, neither idle
/// nor reused, and, for a Runnel run (`runnel-transform` false), with rows written: a run that read
/// nothing new leaves the view as it was. A Runnel Transform result lists no output of its own (each table is
/// committed by a run of its own), so a Runnel Transform run committed when it is not idle. A run ID that is
/// not a UUID is left out, and the follow-up gets a key of its own.
fn committed_run_id(status: u16, body: &[u8], transform: bool) -> Option<String> {
    if status != 200 {
        return None;
    }
    let value: Value = serde_json::from_slice(body).ok()?;
    let wrote = || {
        OUTPUT_KEYS.iter().any(|key| {
            value[key].as_array().is_some_and(|outputs| {
                outputs
                    .iter()
                    .any(|output| output["records"].as_u64() != Some(0))
            })
        })
    };
    let committed = value["status"] == "succeeded"
        && value["idle"] != true
        && value["reused"] != true
        && (transform || wrote());
    committed.then(|| {
        value["run_id"]
            .as_str()
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .map_or_else(String::new, |id| id.to_string())
    })
}

/// The idempotency key of the follow-up of the committed run `run_id`: two processes that saw one
/// commit derive one run ID, and the lease refuses the second.
pub(super) fn after_key(run_id: &str) -> String {
    if run_id.is_empty() {
        format!("{AFTER_KEY_PREFIX}{}", uuid::Uuid::new_v4())
    } else {
        format!("{AFTER_KEY_PREFIX}{run_id}")
    }
}

/// The event of a follow-up held for later.
fn coalesced_event(pipeline_id: &str, after: &str) -> Value {
    json!({
        "severity": "INFO",
        "message": "runnel_serve_after_coalesced",
        "pipeline_id": pipeline_id,
        "after": after,
    })
}

/// The event of a follow-up that ended: its outcome and the time from the commit that asked for it
/// to its end.
fn after_finished_event(
    pipeline_id: &str,
    follow_up: &FollowUp,
    outcome: &str,
    since_commit: Duration,
) -> Value {
    json!({
        "severity": "INFO",
        "message": "runnel_serve_after_finished",
        "pipeline_id": pipeline_id,
        "after": follow_up.after,
        "outcome": outcome,
        "since_commit_ms": u64::try_from(since_commit.as_millis()).unwrap_or(u64::MAX),
    })
}

/// The event of a tick that started no run.
pub(super) fn skipped_event(pipeline_id: &str, skip: Skip) -> Value {
    json!({
        "severity": "INFO",
        "message": "runnel_serve_interval_skipped",
        "pipeline_id": pipeline_id,
        "reason": skip.reason(),
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/multi_tests.rs"]
mod tests;
