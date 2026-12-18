//! Bounded, order-preserving task scheduling for independent source work.
use super::MemoryBudget;
use super::{ExecutionError, Result};
use crate::expression::{Context, Template};
use serde_json::{Map, Value};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(test)]
use std::{collections::VecDeque, thread};

pub(super) const MAX_RUN_CONCURRENCY: usize = 32;

/// The run counters a reservation settles against: borrowed for a call that settles before it
/// returns, shared for a streamed response that carries its grant while the body is read.
enum UsageRef<'a> {
    Borrowed(&'a RunUsage),
    Shared(Arc<RunUsage>),
}

impl std::ops::Deref for UsageRef<'_> {
    type Target = RunUsage;
    fn deref(&self) -> &RunUsage {
        match self {
            Self::Borrowed(usage) => usage,
            Self::Shared(usage) => usage,
        }
    }
}

/// A response grant is returned on every path that does not settle an answer.
pub(super) struct ResponseReservation<'a> {
    usage: UsageRef<'a>,
    amount: usize,
    unused: usize,
}

impl ResponseReservation<'_> {
    pub(super) fn amount(&self) -> usize {
        self.amount
    }

    pub(super) fn consume(mut self, bytes: usize) {
        debug_assert!(bytes <= self.amount);
        self.unused = self.amount.saturating_sub(bytes);
    }
}

impl Drop for ResponseReservation<'_> {
    fn drop(&mut self) {
        self.usage.release_response_capacity(self.unused);
        self.usage.settle_response_reservation();
    }
}

/// Wait only for temporary grants; real byte exhaustion remains a hard bound.
/// Control is polled before every attempt, including the attempt that succeeds.
pub(super) fn wait_for_response_capacity(
    usage: &RunUsage,
    amount: usize,
    limit: usize,
    before_attempt: impl FnMut() -> Result<()>,
) -> Result<ResponseReservation<'_>> {
    wait_for_reservation(UsageRef::Borrowed(usage), amount, limit, before_attempt)
}

/// As [`wait_for_response_capacity`], with a grant that can outlive the caller's borrow.
pub(super) fn wait_for_shared_response_capacity(
    usage: &Arc<RunUsage>,
    amount: usize,
    limit: usize,
    before_attempt: impl FnMut() -> Result<()>,
) -> Result<ResponseReservation<'static>> {
    wait_for_reservation(
        UsageRef::Shared(Arc::clone(usage)),
        amount,
        limit,
        before_attempt,
    )
}

fn wait_for_reservation(
    usage: UsageRef<'_>,
    amount: usize,
    limit: usize,
    mut before_attempt: impl FnMut() -> Result<()>,
) -> Result<ResponseReservation<'_>> {
    loop {
        before_attempt()?;
        if let Some(amount) = usage.reserve_response_capacity_or_wait(amount, limit)? {
            return Ok(ResponseReservation {
                usage,
                amount,
                unused: amount,
            });
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// Serializes stream tasks which share a `StreamGroup` resource.
pub(super) struct StreamGroupLock(Mutex<()>);

impl StreamGroupLock {
    pub(super) fn new() -> Self {
        Self(Mutex::new(()))
    }

    pub(super) fn run<T>(&self, work: impl FnOnce() -> T) -> T {
        self.run_with_attempt(|| {}, work)
    }

    fn run_with_attempt<T>(&self, before_lock: impl FnOnce(), work: impl FnOnce() -> T) -> T {
        before_lock();
        let _guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        work()
    }
}

/// A count that is a number or a template over non-secret configuration only.
/// Returns the value and whether it came from configuration.
fn resolve_count(
    value: &Value,
    config: &Map<String, Value>,
    secret_keys: &std::collections::BTreeSet<String>,
) -> Result<(usize, bool)> {
    let empty = Map::new();
    let context = Context {
        config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: chrono::DateTime::UNIX_EPOCH,
    };
    Ok(match value {
        Value::Number(number) => (
            number
                .as_u64()
                .and_then(|number| usize::try_from(number).ok())
                .ok_or(ExecutionError::Configuration)?,
            false,
        ),
        Value::String(expression) => {
            // The page grammar: a count may be a conditional with type tests, as manifests write.
            let template = Template::parse_record_value(expression)?;
            if !template.config_template_only() || template.reads_clock() {
                return Err(ExecutionError::Unsupported);
            }
            let keys = template.config_keys();
            if keys.iter().any(|key| secret_keys.contains(key)) {
                return Err(ExecutionError::Secret);
            }
            let none = Value::Null;
            let page = crate::expression::Page {
                response: &none,
                headers: &none,
                last_record: &none,
                record: &none,
                last_page_size: 0,
                last_page_token_value: None,
                page_size: None,
                parameters: &none,
            };
            let rendered = template.record_value(&context, &page)?;
            let value = rendered
                .as_u64()
                .or_else(|| rendered.as_str().and_then(|s| s.parse::<u64>().ok()))
                .and_then(|value| usize::try_from(value).ok())
                .ok_or(ExecutionError::Configuration)?;
            (value, !keys.is_empty())
        }
        _ => return Err(ExecutionError::Configuration),
    })
}

/// Resolve the root `max_concurrent_async_job_count`: the most asynchronous jobs
/// that may run at once. A stream runs one job at a time, so the run keeps its
/// stream concurrency at or below this count.
pub(crate) fn resolve_async_job_cap(
    value: &Value,
    config: &Map<String, Value>,
    secret_keys: &std::collections::BTreeSet<String>,
) -> Result<usize> {
    let (count, _) = resolve_count(value, config, secret_keys)?;
    if count == 0 || count > MAX_RUN_CONCURRENCY {
        return Err(ExecutionError::Configuration);
    }
    Ok(count)
}

/// Resolve the `ConcurrencyLevel` against non-secret pipeline config.
/// The hard Runnel cap applies even when the manifest declares a larger max.
pub(crate) fn resolve_concurrency_level(
    value: &Value,
    config: &Map<String, Value>,
    secret_keys: &std::collections::BTreeSet<String>,
) -> Result<usize> {
    let object = value.as_object().ok_or(ExecutionError::Configuration)?;
    if object.get("type").and_then(Value::as_str) != Some("ConcurrencyLevel")
        || object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "type" | "default_concurrency" | "max_concurrency" | "$parameters"
            )
        })
    {
        return Err(ExecutionError::Unsupported);
    }
    let default = object
        .get("default_concurrency")
        .ok_or(ExecutionError::Configuration)?;
    let (default, config_derived) = resolve_count(default, config, secret_keys)?;
    if default == 0 || default > MAX_RUN_CONCURRENCY {
        return Err(ExecutionError::Configuration);
    }
    let maximum = object
        .get("max_concurrency")
        .map(|value| {
            value
                .as_u64()
                .and_then(|number| usize::try_from(number).ok())
                .filter(|number| *number >= 1)
                // A ceiling above Runnel's own cap is one the run never reaches.
                .map(|number| number.min(MAX_RUN_CONCURRENCY))
                .ok_or(ExecutionError::Configuration)
        })
        .transpose()?;
    if config_derived && maximum.is_none() {
        return Err(ExecutionError::Configuration);
    }
    if maximum.is_some_and(|maximum| default > maximum) {
        return Err(ExecutionError::Configuration);
    }
    Ok(default)
}

/// Run-wide counters safe to share between execution workers. The local
/// `ExecutionReport` remains worker-owned and is merged by the coordinator.
#[derive(Default)]
pub(super) struct RunUsage {
    requests: AtomicUsize,
    response_bytes: AtomicUsize,
    /// Response reservations granted and not yet settled by their worker.
    response_reservations: AtomicUsize,
    /// Coordinates response grants, releases and settlement so a full reservation
    /// is distinguished from bytes that have already been consumed.
    response_capacity: Mutex<()>,
    pages: AtomicUsize,
    records: AtomicUsize,
    partitions: AtomicUsize,
    retries: AtomicUsize,
    /// What the last response that asked the client to wait (`Retry-After`) asked for, in
    /// milliseconds; zero when none. A streaming reconnect reads it once, so it waits as long as
    /// the server said instead of by its own backoff.
    server_wait_millis: AtomicU64,
    async_polls: AtomicUsize,
    sample_pages: AtomicUsize,
    /// Estimated heap bytes of the parent-stream rows held now, across every worker.
    parent_bytes: AtomicUsize,
    parent_refusals: AtomicUsize,
    /// A fan-out refused for having more partitions than `limits.max_partitions`, before any was
    /// read, and not yet told to the sink.
    fan_out_refusal: AtomicBool,
    /// The run's shared retained-memory budget: decoded batches, queued chunks and buffered
    /// documents, across every worker.
    memory: Arc<MemoryBudget>,
    /// What the run's file landing has started and stored, and its memory reservation.
    files: super::file_stage::FileRunState,
}

impl RunUsage {
    /// Counters for a run whose stages share a memory budget of `memory_bytes`.
    pub(super) fn with_memory(memory: Arc<MemoryBudget>) -> Self {
        Self {
            memory,
            ..Self::default()
        }
    }

    pub(super) fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub(super) fn files(&self) -> &super::file_stage::FileRunState {
        &self.files
    }

    fn reserve(counter: &AtomicUsize, amount: usize, limit: usize) -> Result<usize> {
        counter
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(amount).filter(|next| *next <= limit)
            })
            .map_err(|_| ExecutionError::Budget)
    }

    pub(super) fn reserve_request(&self, limit: usize) -> Result<()> {
        Self::reserve(&self.requests, 1, limit).map(|_| ())
    }

    /// Reserve response capacity before sending a request. Under contention,
    /// reserve the remaining capacity instead of allowing workers to each use
    /// the same observed remainder.
    #[cfg(test)]
    pub(super) fn reserve_response_capacity(&self, amount: usize, limit: usize) -> Result<usize> {
        self.reserve_response_capacity_or_wait(amount, limit)?
            .ok_or(ExecutionError::Budget)
    }

    /// Grant capacity, wait for an in-flight peer, or stop at the byte limit.
    /// The decision and the reservation share one lock with releases and settlement.
    pub(super) fn reserve_response_capacity_or_wait(
        &self,
        amount: usize,
        limit: usize,
    ) -> Result<Option<usize>> {
        let _capacity = self
            .response_capacity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let used = self.response_bytes.load(Ordering::Acquire);
        let capacity = amount.min(limit.saturating_sub(used));
        // A partial grant can truncate a response solely because a peer has not
        // returned unused bytes yet. Wait until the requested cap fits or peers
        // settle, then use the actual remaining run budget.
        if capacity < amount && self.response_reservations.load(Ordering::Acquire) > 0 {
            return Ok(None);
        }
        if capacity == 0 {
            return if self.response_reservations.load(Ordering::Acquire) > 0 {
                Ok(None)
            } else {
                Err(ExecutionError::Budget)
            };
        }
        self.response_bytes.fetch_add(capacity, Ordering::AcqRel);
        self.response_reservations.fetch_add(1, Ordering::AcqRel);
        Ok(Some(capacity))
    }

    /// A worker is done with its reservation, whether or not the request
    /// succeeded. Unused capacity is returned through `release_response_capacity`.
    pub(super) fn settle_response_reservation(&self) {
        let _capacity = self
            .response_capacity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ =
            self.response_reservations
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    count.checked_sub(1)
                });
    }

    pub(super) fn release_response_capacity(&self, amount: usize) {
        if amount > 0 {
            let _capacity = self
                .response_capacity
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let released =
                self.response_bytes
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                        used.checked_sub(amount)
                    });
            debug_assert!(
                released.is_ok(),
                "released response capacity was not reserved"
            );
        }
    }

    pub(super) fn reserve_pages(&self, amount: usize, limit: usize) -> Result<()> {
        Self::reserve(&self.pages, amount, limit).map(|_| ())
    }

    pub(super) fn reserve_records(&self, amount: usize, limit: usize) -> Result<()> {
        Self::reserve(&self.records, amount, limit).map(|_| ())
    }

    /// Charge `amount` estimated bytes of retained parent rows, or refuse at `limit`.
    pub(super) fn reserve_parent_bytes(&self, amount: usize, limit: usize) -> Result<()> {
        Self::reserve(&self.parent_bytes, amount, limit)
            .map(|_| ())
            .inspect_err(|_| {
                self.parent_refusals.fetch_add(1, Ordering::AcqRel);
            })
    }

    /// The parent-row reservations refused so far: a refusal the run's budget ends is the parent
    /// cache's, and it is told apart from the other limits by this count.
    pub(super) fn parent_refusals(&self) -> usize {
        self.parent_refusals.load(Ordering::Acquire)
    }

    /// Note a fan-out refused at the partition ceiling and give the budget error that ends it.
    pub(super) fn note_fan_out_refusal(&self) -> ExecutionError {
        self.fan_out_refusal.store(true, Ordering::Release);
        ExecutionError::Budget
    }

    /// Whether a fan-out was refused at the partition ceiling since this was last asked; the
    /// refusal is told once, by the stream whose fan-out it was.
    pub(super) fn take_fan_out_refusal(&self) -> bool {
        self.fan_out_refusal.swap(false, Ordering::AcqRel)
    }

    pub(super) fn release_parent_bytes(&self, amount: usize) {
        let released =
            self.parent_bytes
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                    held.checked_sub(amount)
                });
        debug_assert!(released.is_ok(), "released parent bytes were not reserved");
    }

    #[cfg(test)]
    pub(super) fn parent_bytes(&self) -> usize {
        self.parent_bytes.load(Ordering::Acquire)
    }

    pub(super) fn reserve_partition(&self, limit: usize) -> Result<()> {
        Self::reserve(&self.partitions, 1, limit).map(|_| ())
    }

    pub(super) fn reserve_retry(&self, limit: usize) -> Result<()> {
        Self::reserve(&self.retries, 1, limit).map(|_| ())
    }

    /// Keep the wait a response asked for, or forget the last one when `wait` is none.
    pub(super) fn note_server_wait(&self, wait: Option<std::time::Duration>) {
        let millis = wait.map_or(0, |wait| {
            u64::try_from(wait.as_millis()).unwrap_or(u64::MAX)
        });
        self.server_wait_millis.store(millis, Ordering::Release);
    }

    /// The wait the last response asked for, once: reading it forgets it.
    pub(super) fn take_server_wait(&self) -> Option<std::time::Duration> {
        let millis = self.server_wait_millis.swap(0, Ordering::AcqRel);
        (millis > 0).then(|| std::time::Duration::from_millis(millis))
    }

    pub(super) fn reserve_async_poll(&self, limit: usize) -> Result<()> {
        Self::reserve(&self.async_polls, 1, limit).map(|_| ())
    }

    pub(super) fn async_polls(&self) -> usize {
        self.async_polls.load(Ordering::Acquire)
    }

    pub(super) fn reserve_sample_pages(&self, amount: usize, limit: usize) -> bool {
        Self::reserve(&self.sample_pages, amount, limit).is_ok()
    }

    #[cfg(test)]
    pub(super) fn response_bytes(&self) -> usize {
        self.response_bytes.load(Ordering::Acquire)
    }

    pub(super) fn partitions(&self) -> usize {
        self.partitions.load(Ordering::Acquire)
    }

    pub(super) fn requests(&self) -> usize {
        self.requests.load(Ordering::Acquire)
    }

    pub(super) fn pages(&self) -> usize {
        self.pages.load(Ordering::Acquire)
    }

    pub(super) fn records(&self) -> usize {
        self.records.load(Ordering::Acquire)
    }
}

/// Catch a worker unwind without running the panic payload's destructor on the worker.
pub(super) fn catch_worker_panic<R>(worker: impl FnOnce() -> R) -> Option<R> {
    match catch_unwind(AssertUnwindSafe(worker)) {
        Ok(result) => Some(result),
        Err(payload) => {
            // A custom payload can panic again when dropped, bypassing failure notification.
            std::mem::forget(payload);
            None
        }
    }
}

/// Run independent tasks with a fixed worker bound and return results in input
/// order. On failure, no queued work is started; already-running tasks are
/// joined so callers can safely discard their buffered effects.
#[cfg(test)]
pub(super) fn map_bounded<T, R, F>(tasks: Vec<T>, concurrency: usize, worker: F) -> Result<Vec<R>>
where
    T: Send,
    R: Send,
    F: Fn(T) -> Result<R> + Sync,
{
    map_bounded_cancellable(tasks, concurrency, |task, _| worker(task))
}

/// Bounded ordered scheduling that exposes the pool's failure-cancellation
/// token to active workers so they can stop at their next safe checkpoint.
#[cfg(test)]
pub(super) fn map_bounded_cancellable<T, R, F>(
    tasks: Vec<T>,
    concurrency: usize,
    worker: F,
) -> Result<Vec<R>>
where
    T: Send,
    R: Send,
    F: Fn(T, &AtomicBool) -> Result<R> + Sync,
{
    if concurrency == 0 {
        return Err(ExecutionError::Configuration);
    }
    if tasks.is_empty() {
        return Ok(Vec::new());
    }

    let task_count = tasks.len();
    let queue = Mutex::new(tasks.into_iter().enumerate().collect::<VecDeque<_>>());
    let cancelled = AtomicBool::new(false);
    let first_error = Mutex::new(None::<ExecutionError>);
    let results = Mutex::new((0..task_count).map(|_| None).collect::<Vec<_>>());
    let worker_count = concurrency.min(task_count);

    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            handles.push(scope.spawn(|| {
                loop {
                    let task = {
                        let mut queue = queue
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if cancelled.load(Ordering::Acquire) {
                            None
                        } else {
                            queue.pop_front()
                        }
                    };
                    let Some((index, task)) = task else {
                        break;
                    };
                    let result = catch_worker_panic(|| worker(task, &cancelled))
                        .unwrap_or(Err(ExecutionError::Concurrency));
                    if result.is_err() {
                        let mut first_error = first_error
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if first_error.is_none() {
                            *first_error = result.as_ref().err().cloned();
                        }
                        cancelled.store(true, Ordering::Release);
                    }
                    results
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)[index] = Some(result);
                }
            }));
        }
        for handle in handles {
            if handle.join().is_err() {
                let mut first_error = first_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if first_error.is_none() {
                    *first_error = Some(ExecutionError::Concurrency);
                }
                cancelled.store(true, Ordering::Release);
            }
        }
    });

    if let Some(error) = first_error
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        return Err(error);
    }

    let mut ordered = Vec::with_capacity(task_count);
    let results = results
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for result in results {
        match result {
            Some(Ok(value)) => ordered.push(value),
            Some(Err(error)) => return Err(error),
            None => return Err(ExecutionError::Cancelled),
        }
    }
    Ok(ordered)
}

#[cfg(test)]
#[path = "../../tests/unit/execution/concurrency/tests.rs"]
mod tests;
