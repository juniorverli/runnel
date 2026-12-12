//! One retained-memory budget shared by every stage of a run.
//!
//! The figures here are an estimate of retained heap (see
//! [`retained_value_bytes`](super::limits::retained_value_bytes)), never process RSS: allocator
//! overhead, stacks, TLS and native libraries come on top. The budget does not make a manifest
//! fit an instance; it makes the stages that hold decoded data agree on how much of it may exist
//! at once, and it fails or waits before a stage allocates rather than after.
//!
//! # Admission and lock order
//!
//! * A stage that holds nothing may [`acquire`](MemoryBudget::acquire): it waits (polling run
//!   control) until its bytes fit. A request larger than the whole budget fails at once.
//! * A stage that already holds permits never waits for more: it flushes what it holds
//!   downstream first, which releases them, and only then waits. Ordered queue sends are an
//!   exception: later workers wait while the consumer drains the head, and the head may wait
//!   only when its own queue has a chunk the consumer can drain.
//! * The reader the run is blocked on (the head of the ordered delivery) uses
//!   [`acquire_forced`](MemoryBudget::acquire_forced). A single allowance shared by all forced
//!   admissions permits limited progress beyond the normal bound. If the allowance is full,
//!   admission fails rather than waiting while the caller holds other memory.
//! * A stage whose size is unknown until it has been built (a decoded JSON document) charges as
//!   it builds with [`MemoryPermit::try_grow`], which fails instead of waiting: it would be
//!   holding a partial permit. A stage building one record that already holds its working set
//!   grows with [`MemoryPermit::grow_forced`] instead: bounded by the record cap and the same
//!   aggregate allowance, failing rather than waiting when that allowance is exhausted.
//! * What a parse holds only while one step of it runs (the keys of an object it skips, held to
//!   detect a repeated one) is charged the same way, in steps with
//!   [`MemoryPermit::try_grow_stepped`], and returned when the step ends: a skipped object too
//!   wide for the budget fails with a budget error instead of growing without bound.
//! * The budget's own mutex is a leaf lock. It is never held across run control, I/O, a sink
//!   call or another lock, and a permit is released by dropping it, on every path.
use super::{ExecutionError, Result};
use std::{
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

/// Default bound on the estimated retained bytes a run holds across all stages.
pub const DEFAULT_MEMORY_BYTES: usize = 256 * 1024 * 1024;
/// Default most records one batch handed to the sink holds.
pub const DEFAULT_BATCH_RECORDS: usize = 1_000;
/// Default most estimated bytes one batch handed to the sink holds.
pub const DEFAULT_BATCH_BYTES: usize = 1024 * 1024;
/// Default most estimated bytes one record may retain: a page's response limit. A record's
/// estimate is its text times the expansion of the decoded tree (about 2x to 4x for ordinary
/// records, and an order of magnitude for one made of many tiny nested objects), so a record
/// that is most of a response may be refused as indivisible: raise `record_bytes` with the
/// budget if such records are real.
pub const DEFAULT_RECORD_BYTES: usize = 8 * 1024 * 1024;
/// Default most body bytes a streamed page reads ahead of its first delivered record (see
/// `ExecutionPlan::set_body_prefetch_bytes`).
pub const DEFAULT_BODY_PREFETCH_BYTES: usize = 4 * 1024 * 1024;
/// Default most estimated heap bytes the parent-stream rows a run holds at once may take, across
/// its workers (see `runner::parent_rows`). A run's default is this or its memory budget, whichever
/// is smaller, so the parent rows always fit inside the budget the run is given.
pub const DEFAULT_PARENT_CACHE_BYTES: usize = 512 * 1024 * 1024;

const MIN_MEMORY_BYTES: usize = 4 * 1024 * 1024;
const MAX_MEMORY_BYTES: usize = 64 * 1024 * 1024 * 1024;
const MAX_BATCH_RECORDS: usize = 100_000;
const CONTROL_POLL: Duration = Duration::from_millis(10);

/// The resources a run may retain at once. A fixed default applies when a caller sets none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceLimits {
    /// Estimated retained bytes across decoded batches, queued chunks, buffered documents and
    /// derived partitions.
    pub memory_bytes: usize,
    /// Most records one batch handed to the sink holds.
    pub batch_records: usize,
    /// A batch is handed to the sink once it holds this many estimated bytes. A batch holds
    /// at least one record, so it may pass this by one record.
    pub batch_bytes: usize,
    /// Most estimated bytes one record may retain. A larger record is indivisible and is
    /// refused: the page fails explicitly, and the record is never delivered.
    pub record_bytes: usize,
    /// Most estimated heap bytes the parent-stream rows held at once may take, across every
    /// worker of a run. A parent row past it is refused; a window that needs more is split by the
    /// runner when it can be (see `runner::parent_rows`). It must fit inside `memory_bytes`.
    pub parent_cache_bytes: usize,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            memory_bytes: DEFAULT_MEMORY_BYTES,
            batch_records: DEFAULT_BATCH_RECORDS,
            batch_bytes: DEFAULT_BATCH_BYTES,
            record_bytes: DEFAULT_RECORD_BYTES,
            parent_cache_bytes: DEFAULT_PARENT_CACHE_BYTES.min(DEFAULT_MEMORY_BYTES),
        }
    }
}

impl ResourceLimits {
    /// Refuse a combination no run could use: the budget must hold several batches and records
    /// at once so readers can overlap with delivery.
    pub fn validate(&self) -> Result<()> {
        if self.invalid().is_some() {
            return Err(ExecutionError::Configuration);
        }
        Ok(())
    }

    /// The first thing wrong with these limits, if any: the one setting an operator changes.
    pub fn invalid(&self) -> Option<InvalidResources> {
        if !(MIN_MEMORY_BYTES..=MAX_MEMORY_BYTES).contains(&self.memory_bytes) {
            Some(InvalidResources::MemoryBytes)
        } else if self.batch_records == 0 || self.batch_records > MAX_BATCH_RECORDS {
            Some(InvalidResources::BatchRecords)
        } else if self.batch_bytes == 0 {
            Some(InvalidResources::BatchBytes)
        } else if self.record_bytes == 0 {
            Some(InvalidResources::RecordBytes)
        } else if self.batch_bytes.saturating_add(self.record_bytes) > self.memory_bytes / 8 {
            Some(InvalidResources::BatchAndRecord {
                memory_bytes: self.memory_bytes,
                batch_bytes: self.batch_bytes,
                record_bytes: self.record_bytes,
            })
        } else if self.parent_cache_bytes == 0 || self.parent_cache_bytes > self.memory_bytes {
            Some(InvalidResources::ParentCacheBytes {
                memory_bytes: self.memory_bytes,
            })
        } else {
            None
        }
    }

    /// What the reader the run is blocked on may always count on: workers further down the
    /// ordered delivery leave this much free (see [`MemoryBudget::acquire_leaving`]).
    pub(crate) fn head_reserve(&self) -> usize {
        2 * (self.batch_bytes + self.record_bytes)
    }
}

/// Why [`ResourceLimits::validate`] refuses a combination of limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidResources {
    /// `--memory-limit-bytes` is outside 4 MiB to 64 GiB.
    MemoryBytes,
    /// `resources.batch_records` is 0 or over 100000.
    BatchRecords,
    /// `resources.batch_bytes` is 0.
    BatchBytes,
    /// `resources.record_bytes` is 0.
    RecordBytes,
    /// A batch plus a record is over one eighth of the memory budget.
    BatchAndRecord {
        memory_bytes: usize,
        batch_bytes: usize,
        record_bytes: usize,
    },
    /// `resources.parent_cache_bytes` is 0 or over the memory budget.
    ParentCacheBytes { memory_bytes: usize },
}

impl InvalidResources {
    /// The sentence a refused start says: the setting and the figure that fixes it.
    pub fn message(self) -> String {
        match self {
            Self::MemoryBytes => format!(
                "--memory-limit-bytes must be from {MIN_MEMORY_BYTES} to {MAX_MEMORY_BYTES} bytes"
            ),
            Self::BatchRecords => {
                format!("resources.batch_records must be from 1 to {MAX_BATCH_RECORDS}")
            }
            Self::BatchBytes => "resources.batch_bytes must be at least 1".to_owned(),
            Self::RecordBytes => "resources.record_bytes must be at least 1".to_owned(),
            Self::ParentCacheBytes { memory_bytes } => format!(
                "resources.parent_cache_bytes must be from 1 to the memory budget {memory_bytes}: lower \
                 resources.parent_cache_bytes, or raise --memory-limit-bytes to hold it"
            ),
            Self::BatchAndRecord {
                memory_bytes,
                batch_bytes,
                record_bytes,
            } => {
                let together = batch_bytes.saturating_add(record_bytes);
                format!(
                    "resources.batch_bytes {batch_bytes} plus resources.record_bytes {record_bytes} is {together} bytes, \
                     over one eighth of the memory budget {memory_bytes}: lower resources.record_bytes to at most {} \
                     (or resources.batch_bytes), or raise --memory-limit-bytes to at least {}",
                    (memory_bytes / 8).saturating_sub(batch_bytes),
                    together.saturating_mul(8),
                )
            }
        }
    }
}

/// What the run knew when the destination's buffer could not be reserved at the start.
/// Estimated bytes, never process memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmissionRefusal {
    /// The run's retained-memory budget (`--memory-limit-bytes`).
    pub memory_limit_bytes: usize,
    /// The most the destination's writers may retain; reserved whole before the first request.
    pub destination_buffer_bytes: usize,
    /// What stays free for the reader the run is blocked on: 2 x (`resources.batch_bytes` + `resources.record_bytes`).
    pub head_reserve_bytes: usize,
    pub batch_bytes: usize,
    pub record_bytes: usize,
}

impl AdmissionRefusal {
    /// The memory budget at which this reservation is admitted.
    pub fn required_memory_bytes(&self) -> usize {
        self.destination_buffer_bytes
            .saturating_add(self.head_reserve_bytes)
    }

    /// What an operator changes: the sentence names the setting to lower and the one to raise.
    pub fn remedy(&self) -> String {
        format!(
            "The destination buffer {} plus the {} kept free for the reader (2 x (resources.batch_bytes + \
             resources.record_bytes)) is over the memory budget {}: raise --memory-limit-bytes to at least {}, \
             or lower resources.record_bytes and resources.batch_bytes",
            self.destination_buffer_bytes,
            self.head_reserve_bytes,
            self.memory_limit_bytes,
            self.required_memory_bytes(),
        )
    }
}

/// What the budget observed. Estimated bytes, not RSS. A record written by a build with fewer
/// counters reads back with the missing ones at zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct MemoryMetrics {
    pub limit_bytes: usize,
    pub peak_bytes: usize,
    /// Admissions that had to wait for other stages to release memory.
    pub waits: usize,
    pub wait_micros: u64,
    /// Admissions past the limit that keep the head of the ordered delivery moving.
    pub forced_admissions: usize,
    /// Requests refused because they could not fit (a document or record over the budget). A
    /// buffered page refused while its tree was being built counts here: it stopped before the
    /// allocation peak, and no record of it reached the sink.
    pub rejections: usize,
    /// Pages read incrementally, never held whole.
    pub streamed_pages: usize,
    /// Streamed response attempts whose enabled read-ahead could not reserve memory.
    #[serde(skip_serializing_if = "is_zero")]
    pub skipped_read_ahead: usize,
    /// Of the streamed pages, those read out of one ordinary JSON document: the selected
    /// records were handed on as they were parsed and the rest of the document was only
    /// validated.
    pub selected_pages: usize,
    /// Pages whose response was decoded whole (the budgeted fallback).
    pub buffered_pages: usize,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

#[derive(Default)]
struct State {
    used: usize,
    peak: usize,
    waits: usize,
    wait_micros: u64,
    forced: usize,
    rejections: usize,
    streamed_pages: usize,
    skipped_read_ahead: usize,
    selected_pages: usize,
    buffered_pages: usize,
}

pub struct MemoryBudget {
    limit: usize,
    state: Mutex<State>,
    released: Condvar,
}

impl Default for MemoryBudget {
    fn default() -> Self {
        Self::new_unshared(DEFAULT_MEMORY_BYTES)
    }
}

/// Bytes held against a [`MemoryBudget`]; returned when dropped.
#[must_use = "a permit holds memory until it is dropped"]
pub struct MemoryPermit {
    budget: Arc<MemoryBudget>,
    bytes: usize,
}

impl MemoryBudget {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self::new_unshared(limit))
    }

    fn new_unshared(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::new(State::default()),
            released: Condvar::new(),
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// A zero-byte permit for incremental accounting. Its later growth still requires admission.
    pub(crate) fn empty_permit(self: &Arc<Self>) -> MemoryPermit {
        MemoryPermit {
            budget: Arc::clone(self),
            bytes: 0,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn take(self: &Arc<Self>, state: &mut State, bytes: usize) -> MemoryPermit {
        state.used += bytes;
        state.peak = state.peak.max(state.used);
        MemoryPermit {
            budget: Arc::clone(self),
            bytes,
        }
    }

    /// Admit `bytes` now, or `None` when they do not fit.
    pub fn try_acquire(self: &Arc<Self>, bytes: usize) -> Option<MemoryPermit> {
        self.try_acquire_leaving(bytes, 0)
    }

    /// Admit `bytes` now while `leave` bytes stay free afterwards, or `None`. A request that
    /// could never fit, even with the budget empty, fails instead.
    pub fn try_acquire_leaving(
        self: &Arc<Self>,
        bytes: usize,
        leave: usize,
    ) -> Option<MemoryPermit> {
        let mut state = self.lock();
        (state.used.checked_add(bytes)?.checked_add(leave)? <= self.limit)
            .then(|| self.take(&mut state, bytes))
    }

    /// Whether `bytes` could ever be admitted with `leave` kept free.
    pub fn can_ever_fit(&self, bytes: usize, leave: usize) -> bool {
        bytes.saturating_add(leave) <= self.limit
    }

    /// Wait up to `timeout` for a stage to release memory, for a caller that polls its own run
    /// control between waits and counts the wait as pressure. Spurious returns are fine.
    pub fn pause(&self, timeout: Duration) {
        let started = Instant::now();
        let state = self.lock();
        drop(
            self.released
                .wait_timeout(state, timeout)
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let mut state = self.lock();
        state.waits += 1;
        state.wait_micros = state
            .wait_micros
            .saturating_add(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }

    pub fn note_rejection(&self) {
        self.lock().rejections += 1;
    }

    /// Admit `bytes` or fail with a budget error, retaining nothing.
    pub fn reserve_or_fail(self: &Arc<Self>, bytes: usize) -> Result<MemoryPermit> {
        let mut state = self.lock();
        if state.used.saturating_add(bytes) > self.limit {
            state.rejections += 1;
            return Err(ExecutionError::Budget);
        }
        Ok(self.take(&mut state, bytes))
    }

    /// Wait until `bytes` fit, polling `control` (cancellation, deadline, lease) between waits.
    /// For a caller that holds no other permit. A request over the whole budget is refused.
    pub fn acquire(
        self: &Arc<Self>,
        bytes: usize,
        control: &mut dyn FnMut() -> Result<()>,
    ) -> Result<MemoryPermit> {
        self.acquire_leaving(bytes, 0, control)
    }

    /// As [`acquire`](Self::acquire), but admit only while `leave` bytes stay free afterwards.
    /// A worker whose output is delivered after another's uses it so the one the run is
    /// blocked on can always get its own memory.
    pub fn acquire_leaving(
        self: &Arc<Self>,
        bytes: usize,
        leave: usize,
        control: &mut dyn FnMut() -> Result<()>,
    ) -> Result<MemoryPermit> {
        self.acquire_inner(bytes, leave, control, None)
    }

    /// As [`acquire`](Self::acquire), for a stage of an ordered delivery: while `is_head`
    /// says this stage is the one the delivery is blocked on, it can use the shared forced
    /// allowance. Every other stage waits for room.
    #[cfg(test)]
    pub fn acquire_ordered(
        self: &Arc<Self>,
        bytes: usize,
        control: &mut dyn FnMut() -> Result<()>,
        is_head: &dyn Fn() -> bool,
    ) -> Result<MemoryPermit> {
        self.acquire_inner(bytes, 0, control, Some(is_head))
    }

    fn acquire_inner(
        self: &Arc<Self>,
        bytes: usize,
        leave: usize,
        control: &mut dyn FnMut() -> Result<()>,
        is_head: Option<&dyn Fn() -> bool>,
    ) -> Result<MemoryPermit> {
        let mut waited_since = None;
        loop {
            // Control runs before the lock is taken, never under it.
            control()?;
            if is_head.is_some_and(|head| head()) {
                return self.acquire_forced(bytes);
            }
            let mut state = self.lock();
            if bytes.saturating_add(leave) > self.limit {
                state.rejections += 1;
                return Err(ExecutionError::Budget);
            }
            if state.used + bytes + leave <= self.limit {
                if let Some(since) = waited_since {
                    state.waits += 1;
                    state.wait_micros = state.wait_micros.saturating_add(
                        u64::try_from(Instant::now().duration_since(since).as_micros())
                            .unwrap_or(u64::MAX),
                    );
                }
                return Ok(self.take(&mut state, bytes));
            }
            waited_since.get_or_insert_with(Instant::now);
            // A release wakes the wait; otherwise control is polled again after the interval.
            drop(
                self.released
                    .wait_timeout(state, CONTROL_POLL)
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
        }
    }

    /// The aggregate forced-admission allowance for this budget. Existing resource validation
    /// caps batch plus record at one eighth of the budget; the ordered head reserve is twice
    /// that amount. This is an estimated-memory allowance, not a codec or process-RSS bound.
    pub fn forced_allowance(&self) -> usize {
        self.limit / 4
    }

    /// Admit `bytes` without waiting, using the single allowance shared by all callers when
    /// necessary. Refuse immediately when it is full: waiting while a batch is held can deadlock
    /// the ordered consumer.
    pub fn acquire_forced(self: &Arc<Self>, bytes: usize) -> Result<MemoryPermit> {
        let mut state = self.lock();
        let next = state.used.checked_add(bytes);
        if bytes > self.limit
            || next.is_none_or(|next| next > self.limit.saturating_add(self.forced_allowance()))
        {
            state.rejections += 1;
            return Err(ExecutionError::Budget);
        }
        if next.is_some_and(|next| next > self.limit) {
            state.forced += 1;
        }
        Ok(self.take(&mut state, bytes))
    }

    pub fn note_page(&self, streamed: bool) {
        let mut state = self.lock();
        if streamed {
            state.streamed_pages += 1;
        } else {
            state.buffered_pages += 1;
        }
    }

    /// Note that the streamed page just counted was selected out of an ordinary JSON document.
    pub fn note_selected_page(&self) {
        self.lock().selected_pages += 1;
    }

    pub(super) fn note_skipped_read_ahead(&self) {
        self.lock().skipped_read_ahead += 1;
    }

    pub fn used(&self) -> usize {
        self.lock().used
    }

    pub fn metrics(&self) -> MemoryMetrics {
        let state = self.lock();
        MemoryMetrics {
            limit_bytes: self.limit,
            peak_bytes: state.peak,
            waits: state.waits,
            wait_micros: state.wait_micros,
            forced_admissions: state.forced,
            rejections: state.rejections,
            streamed_pages: state.streamed_pages,
            skipped_read_ahead: state.skipped_read_ahead,
            selected_pages: state.selected_pages,
            buffered_pages: state.buffered_pages,
        }
    }
}

impl super::ExecutionPlan {
    /// Admit the destination's entire declared retained-buffer cap before external effects.
    /// A refused admission holds nothing: never wait while a caller might already hold a sink
    /// permit or input batch. Unmeasured codec and client scratch remain outside this estimate.
    pub(super) fn admit_destination_memory(
        &self,
        sink: &mut dyn super::RecordSink,
        cancellation: Option<&dyn super::CancellationPort>,
    ) -> Result<(Arc<MemoryBudget>, Option<MemoryPermit>)> {
        self.resources.validate()?;
        if cancellation.is_some_and(|cancel| cancel.is_cancelled()) {
            return Err(ExecutionError::Cancelled);
        }
        let memory = self
            .shared_memory
            .clone()
            .unwrap_or_else(|| MemoryBudget::new(self.resources.memory_bytes));
        let bytes = sink.destination_buffer_metrics().limit_bytes;
        let leave = if bytes == 0 {
            0
        } else {
            self.resources.head_reserve()
        };
        let Some(permit) = memory.try_acquire_leaving(bytes, leave) else {
            memory.note_rejection();
            // The outcome code is `execution_failed` whatever stopped the run: tell the sink
            // which reservation it was, so a process can name the setting.
            sink.admission_refused(&super::AdmissionRefusal {
                memory_limit_bytes: memory.limit(),
                destination_buffer_bytes: bytes,
                head_reserve_bytes: leave,
                batch_bytes: self.resources.batch_bytes,
                record_bytes: self.resources.record_bytes,
            });
            return Err(ExecutionError::Budget);
        };
        let returned = sink.retain_destination_reservation(permit);
        Ok((memory, returned))
    }
}

impl MemoryPermit {
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Charge `extra` more bytes, failing (and keeping what is held) when they do not fit.
    pub fn try_grow(&mut self, extra: usize) -> Result<()> {
        let mut state = self.budget.lock();
        if state.used.saturating_add(extra) > self.budget.limit {
            state.rejections += 1;
            return Err(ExecutionError::Budget);
        }
        state.used += extra;
        state.peak = state.peak.max(state.used);
        self.bytes += extra;
        Ok(())
    }

    /// Charge at least `needed` more bytes, and `step` when they fit, failing (and keeping what
    /// is held) when `needed` do not. For a stage whose charge moves up and down in small
    /// amounts: it asks for room in steps, so the budget's lock is taken once per step.
    pub fn try_grow_stepped(&mut self, needed: usize, step: usize) -> Result<()> {
        let mut state = self.budget.lock();
        let extra = if state.used.saturating_add(step.max(needed)) <= self.budget.limit {
            step.max(needed)
        } else if state.used.saturating_add(needed) <= self.budget.limit {
            needed
        } else {
            state.rejections += 1;
            return Err(ExecutionError::Budget);
        };
        state.used += extra;
        state.peak = state.peak.max(state.used);
        self.bytes += extra;
        Ok(())
    }

    /// Charge `extra` without waiting, using the budget's single shared forced allowance. A
    /// refusal retains the existing permit so its owner can unwind and release it safely.
    pub fn grow_forced(&mut self, extra: usize) -> Result<()> {
        let mut state = self.budget.lock();
        let next = state.used.checked_add(extra);
        if self
            .bytes
            .checked_add(extra)
            .is_none_or(|size| size > self.budget.limit)
            || next.is_none_or(|next| {
                next > self
                    .budget
                    .limit
                    .saturating_add(self.budget.forced_allowance())
            })
        {
            state.rejections += 1;
            return Err(ExecutionError::Budget);
        }
        if next.is_some_and(|next| next > self.budget.limit) {
            state.forced += 1;
        }
        state.used += extra;
        state.peak = state.peak.max(state.used);
        self.bytes += extra;
        Ok(())
    }

    /// Return all but `bytes` of what is held.
    pub fn shrink_to(&mut self, bytes: usize) {
        if bytes >= self.bytes {
            return;
        }
        let released = self.bytes - bytes;
        self.bytes = bytes;
        self.budget.release(released);
    }

    /// Move `other`'s bytes into this permit; both must come from one budget.
    pub fn absorb(&mut self, mut other: Self) {
        debug_assert!(Arc::ptr_eq(&self.budget, &other.budget));
        self.bytes += std::mem::take(&mut other.bytes);
    }
}

impl MemoryBudget {
    fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        {
            let mut state = self.lock();
            state.used = state.used.saturating_sub(bytes);
        }
        self.released.notify_all();
    }
}

impl Drop for MemoryPermit {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/memory/tests.rs"]
mod tests;
