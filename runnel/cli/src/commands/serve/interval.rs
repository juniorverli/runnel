//! Sub-minute / sub-schedule interval loop inside a scheduled `runnel serve` request.
//!
//! When a Connection configures `interval_seconds`, a scheduled `POST /run` loops across start
//! offsets `request_start + jitter + k * interval`, skips a start when its previous run still holds
//! a run slot, stops on deadline or SIGTERM, and answers with every started run's summary and the
//! skipped count.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::{RunRunner, RunSlots, ServeArgs, log, valid_idempotency_key};

/// Maximum HTTP attempt deadline for a scheduled request before stopping new interval starts
/// (Cloud Scheduler's max attempt deadline is 1800 seconds).
const DEFAULT_REQUEST_DEADLINE: Duration = Duration::from_secs(1800);

/// Maximum sleep slice before re-checking the `stopping` shutdown flag on the real clock.
const STOP_POLL_SLICE: Duration = Duration::from_millis(50);

/// Maximum deterministic jitter bound (5 seconds, further bounded by `interval / 4`).
const MAX_JITTER_MS: u64 = 5_000;

/// Exponential failure-streak backoff policy between interval starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FailureBackoffPolicy {
    pub max_backoff: Duration,
}

impl FailureBackoffPolicy {
    pub(super) fn new(max_backoff: Duration) -> Self {
        Self {
            max_backoff: max_backoff.min(Duration::from_secs(3_600)),
        }
    }
}

/// The longest wait after failed runs when `RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS` is unset.
const DEFAULT_FAILURE_BACKOFF_MAX: Duration = Duration::from_secs(300);

impl Default for FailureBackoffPolicy {
    fn default() -> Self {
        Self::new(DEFAULT_FAILURE_BACKOFF_MAX)
    }
}

/// The failure backoff that `RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS` sets, or the default one.
pub(super) fn failure_backoff_from_env() -> Option<FailureBackoffPolicy> {
    failure_backoff_from_setting(
        std::env::var("RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS")
            .ok()
            .as_deref(),
    )
}

/// A whole number of seconds is the longest wait, capped at 3600. `0` turns the backoff off; unset
/// or not a whole number keeps the default.
fn failure_backoff_from_setting(raw: Option<&str>) -> Option<FailureBackoffPolicy> {
    match raw.and_then(|raw| raw.trim().parse::<u64>().ok()) {
        Some(0) => None,
        Some(secs) => Some(FailureBackoffPolicy::new(Duration::from_secs(secs))),
        None => Some(FailureBackoffPolicy::default()),
    }
}

/// Computes `min(max_backoff, interval * 2^(streak - 1))` for `streak >= 1`.
pub(super) fn backoff_for_streak(
    interval: Duration,
    streak: u32,
    max_backoff: Duration,
) -> Duration {
    if streak == 0 || max_backoff.is_zero() {
        return Duration::ZERO;
    }
    let factor = 1u32.checked_shl((streak - 1).min(16)).unwrap_or(u32::MAX);
    interval.saturating_mul(factor).min(max_backoff)
}

/// Validated interval policy attached to `serve` for a connection with `interval_seconds`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct IntervalPolicy {
    pub connection_id: String,
    pub interval_seconds: u64,
    pub period_seconds: u64,
    pub request_deadline: Duration,
    pub failure_backoff: Option<FailureBackoffPolicy>,
}

impl IntervalPolicy {
    pub(super) fn new(connection_id: String, interval_seconds: u64, period_seconds: u64) -> Self {
        Self {
            connection_id,
            interval_seconds,
            period_seconds,
            request_deadline: DEFAULT_REQUEST_DEADLINE,
            failure_backoff: None,
        }
    }

    /// The same policy with the failure backoff `policy` sets, or none.
    pub(super) fn with_failure_backoff(mut self, policy: Option<FailureBackoffPolicy>) -> Self {
        self.failure_backoff = policy;
        self
    }

    pub(super) fn max_starts(&self) -> u64 {
        self.period_seconds / self.interval_seconds
    }
}

/// Time source and wait hooks used by the interval loop so tests can drive time deterministically.
pub(super) trait ServeClock: Send + Sync {
    /// Elapsed time from this clock's epoch.
    fn elapsed(&self) -> Duration;

    /// Sleep until `elapsed() >= deadline` or `stopping` becomes true. Returns `false` if stopped
    /// before `deadline` was reached.
    fn sleep_until(&self, deadline: Duration, stopping: &AtomicBool) -> bool;

    fn on_run_started(&self) {}

    fn on_run_finished(&self) {}

    fn on_tick_handled(&self) {}
}

/// Wall-clock implementation backed by `std::time::Instant`.
pub(super) struct SystemServeClock {
    origin: Instant,
}

impl SystemServeClock {
    pub(super) fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl ServeClock for SystemServeClock {
    fn elapsed(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep_until(&self, deadline: Duration, stopping: &AtomicBool) -> bool {
        loop {
            if stopping.load(Ordering::SeqCst) {
                return false;
            }
            let now = self.elapsed();
            let Some(remaining) = deadline.checked_sub(now) else {
                return true;
            };
            if remaining.is_zero() {
                return true;
            }
            thread::sleep(remaining.min(STOP_POLL_SLICE));
        }
    }
}

/// Deterministic per-connection start offset: `hash(connection_id) mod min(5 s, interval / 4)`.
pub(super) fn connection_jitter(connection_id: &str, interval_seconds: u64) -> Duration {
    let cap_ms = MAX_JITTER_MS.min(interval_seconds.saturating_mul(1_000) / 4);
    if cap_ms <= 1 {
        return Duration::ZERO;
    }
    let digest = runnel_core::digest::sha256_hex(connection_id.as_bytes());
    let sample = u64::from_str_radix(&digest[..16], 16).unwrap_or(0);
    Duration::from_millis(sample % cap_ms)
}

/// Process-scoped event emitted when a scheduled interval start is skipped.
pub(super) fn interval_skipped_event(connection_id: &str, start_index: u64) -> Value {
    json!({
        "severity": "INFO",
        "message": "runnel_serve_interval_skipped",
        "connection_id": connection_id,
        "start_index": start_index,
    })
}

fn emit_interval_skipped(
    connection_id: &str,
    start_index: u64,
    on_event: Option<&(dyn Fn(&Value) + Send + Sync)>,
) {
    let event = interval_skipped_event(connection_id, start_index);
    log::emit(&event);
    if let Some(observer) = on_event {
        observer(&event);
    }
}

/// Process-scoped warning emitted when an interval start is skipped due to failure-streak backoff.
pub(super) fn interval_backoff_skipped_event(
    connection_id: &str,
    start_index: u64,
    failure_streak: u32,
    backoff_seconds: u64,
) -> Value {
    json!({
        "severity": "WARNING",
        "message": "runnel_serve_backoff_skipped",
        "connection_id": connection_id,
        "start_index": start_index,
        "failure_streak": failure_streak,
        "backoff_seconds": backoff_seconds,
    })
}

fn emit_interval_backoff_skipped(
    connection_id: &str,
    start_index: u64,
    failure_streak: u32,
    backoff_seconds: u64,
    on_event: Option<&(dyn Fn(&Value) + Send + Sync)>,
) {
    let event =
        interval_backoff_skipped_event(connection_id, start_index, failure_streak, backoff_seconds);
    log::emit(&event);
    if let Some(observer) = on_event {
        observer(&event);
    }
}

struct LoopRunState {
    in_flight: bool,
    outcomes: Vec<(u64, (u16, Vec<u8>))>,
    consecutive_failures: u32,
    backoff_until: Option<Duration>,
}

/// Ensures `in_flight` clears and `clock.on_run_finished()` fires after `slot` is dropped, even on
/// unwind.
struct RunFinishGuard<'a> {
    clock: &'a dyn ServeClock,
    state: &'a Mutex<LoopRunState>,
    interval: Duration,
    failure_backoff: Option<FailureBackoffPolicy>,
    outcome: Option<(u64, (u16, Vec<u8>))>,
}

impl Drop for RunFinishGuard<'_> {
    fn drop(&mut self) {
        {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((start_index, (status, body))) = self.outcome.take() {
                if let Some(policy) = self.failure_backoff {
                    let interpreted = interpret_run_outcome(status, &body);
                    if !interpreted.skipped {
                        if interpreted.failed {
                            guard.consecutive_failures =
                                guard.consecutive_failures.saturating_add(1);
                            let delay = backoff_for_streak(
                                self.interval,
                                guard.consecutive_failures,
                                policy.max_backoff,
                            );
                            guard.backoff_until = Some(self.clock.elapsed() + delay);
                        } else {
                            guard.consecutive_failures = 0;
                            guard.backoff_until = None;
                        }
                    }
                }
                guard.outcomes.push((start_index, (status, body)));
            }
            guard.in_flight = false;
        }
        self.clock.on_run_finished();
    }
}

struct InterpretedRun {
    skipped: bool,
    failed: bool,
    entry: Value,
}

fn interpret_run_outcome(status: u16, body: &[u8]) -> InterpretedRun {
    let value = serde_json::from_slice::<Value>(body).unwrap_or(Value::Null);
    let code = value
        .get("code")
        .and_then(Value::as_str)
        .or_else(|| value.get("error_code").and_then(Value::as_str));
    if status != 200 && matches!(code, Some("connection_active")) {
        return InterpretedRun {
            skipped: true,
            failed: false,
            entry: Value::Null,
        };
    }
    let status_text = value.get("status").and_then(Value::as_str);
    let failed = status != 200 || matches!(status_text, Some("failed" | "cancelled"));
    let run_status = status_text.unwrap_or(if failed { "failed" } else { "succeeded" });
    let run_id = value.get("run_id").cloned().unwrap_or(Value::Null);
    let idle = value.get("idle").and_then(Value::as_bool).unwrap_or(false);
    let reused = value
        .get("reused")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    InterpretedRun {
        skipped: false,
        failed,
        entry: json!({
            "run_id": run_id,
            "status": run_status,
            "idle": idle,
            "reused": reused,
        }),
    }
}

/// Run the interval loop for a validated scheduled `POST /run` request and return `(status, body)`.
///
/// Guarantees every acquired `RunSlot` is dropped before returning.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_interval_loop(
    policy: &IntervalPolicy,
    base_idempotency_key: &str,
    args: &ServeArgs,
    slots: &RunSlots,
    runner: &Arc<RunRunner>,
    stopping: &AtomicBool,
    clock: &dyn ServeClock,
    on_event: Option<&(dyn Fn(&Value) + Send + Sync)>,
) -> (u16, Vec<u8>) {
    let jitter = connection_jitter(&policy.connection_id, policy.interval_seconds);
    let request_start = clock.elapsed();
    let max_starts = policy.max_starts();
    let state = Arc::new(Mutex::new(LoopRunState {
        in_flight: false,
        outcomes: Vec::new(),
        consecutive_failures: 0,
        backoff_until: None,
    }));
    let mut skipped: u64 = 0;
    let mut any_started = false;

    let busy_at_start = thread::scope(|scope| {
        for start_index in 0..max_starts {
            if stopping.load(Ordering::SeqCst) {
                break;
            }
            let offset =
                jitter + Duration::from_secs(start_index.saturating_mul(policy.interval_seconds));
            if offset > policy.request_deadline {
                break;
            }
            if !clock.sleep_until(request_start + offset, stopping)
                || stopping.load(Ordering::SeqCst)
            {
                break;
            }

            {
                let guard = state.lock().unwrap_or_else(PoisonError::into_inner);
                if guard.in_flight {
                    drop(guard);
                    skipped += 1;
                    emit_interval_skipped(&policy.connection_id, start_index, on_event);
                    clock.on_tick_handled();
                    continue;
                }
                if let Some(backoff_policy) = policy.failure_backoff
                    && let Some(until) = guard.backoff_until
                    && clock.elapsed() < until
                {
                    let streak = guard.consecutive_failures;
                    let backoff_secs = backoff_for_streak(
                        Duration::from_secs(policy.interval_seconds),
                        streak,
                        backoff_policy.max_backoff,
                    )
                    .as_secs();
                    drop(guard);
                    skipped += 1;
                    emit_interval_backoff_skipped(
                        &policy.connection_id,
                        start_index,
                        streak,
                        backoff_secs,
                        on_event,
                    );
                    clock.on_tick_handled();
                    continue;
                }
            }

            let Some(slot) = slots.try_acquire() else {
                if !any_started && skipped == 0 {
                    return true;
                }
                skipped += 1;
                emit_interval_skipped(&policy.connection_id, start_index, on_event);
                clock.on_tick_handled();
                continue;
            };

            let run_number = u32::try_from(start_index + 1).expect("max_starts <= 60 fits in u32");
            let idempotency_key = runnel_runtime::invocation::chained_idempotency_key(
                base_idempotency_key,
                run_number,
            );
            if !valid_idempotency_key(&idempotency_key) {
                drop(slot);
                skipped += 1;
                emit_interval_skipped(&policy.connection_id, start_index, on_event);
                clock.on_tick_handled();
                continue;
            }

            {
                let mut guard = state.lock().unwrap_or_else(PoisonError::into_inner);
                guard.in_flight = true;
            }
            any_started = true;
            clock.on_run_started();

            let state_ref = Arc::clone(&state);
            let runner_ref = Arc::clone(runner);
            let interval_duration = Duration::from_secs(policy.interval_seconds);
            let failure_backoff = policy.failure_backoff;
            #[cfg(feature = "otel")]
            let trace_context = opentelemetry::Context::current();
            scope.spawn(move || {
                #[cfg(feature = "otel")]
                let _trace_context = trace_context.attach();
                let mut finish_guard = RunFinishGuard {
                    clock,
                    state: &state_ref,
                    interval: interval_duration,
                    failure_backoff,
                    outcome: None,
                };
                let outcome = runner_ref(&idempotency_key, args);
                // Drop the service run slot before reporting completion so a caller receiving the
                // answer or checking slot availability after finish never sees a held slot.
                drop(slot);
                finish_guard.outcome = Some((start_index, outcome));
            });

            clock.on_tick_handled();
        }
        false
    });

    if busy_at_start {
        return (503, br#"{"code":"service_busy"}"#.to_vec());
    }

    let mut raw_outcomes = {
        let mut guard = state.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut guard.outcomes)
    };
    raw_outcomes.sort_by_key(|(start_index, _)| *start_index);

    let mut runs = Vec::new();
    let mut any_failed = false;
    for (_, (status, body)) in raw_outcomes {
        let interpreted = interpret_run_outcome(status, &body);
        if interpreted.skipped {
            skipped += 1;
        } else {
            if interpreted.failed {
                any_failed = true;
            }
            runs.push(interpreted.entry);
        }
    }

    let answer_status = if any_failed { 502 } else { 200 };
    let body = serde_json::to_vec(&json!({
        "runs": runs,
        "skipped": skipped,
    }))
    .unwrap_or_else(|_| br#"{"code":"execution_failed"}"#.to_vec());
    (answer_status, body)
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/interval_tests.rs"]
mod tests;
