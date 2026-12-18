//! What the exporters say about themselves: failed exports, and the log records and spans their
//! queues dropped.
//!
//! The line on stderr comes first (`runnel_telemetry_exporter_failed`, written without being
//! exported, since the exporter that failed would only fail again). The same numbers are
//! observable counters, read from atomics when the metric reader collects, so the export path
//! never calls into the metric SDK. No error text of a collector, no endpoint and no header is
//! kept: the exporter's error is reduced to a closed reason before it is counted.
use opentelemetry::{KeyValue, metrics::Meter};
use opentelemetry_sdk::error::OTelSdkError;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The signals an exporter carries. The names are the `signal` label and field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Signal {
    Traces,
    Metrics,
    Logs,
}

impl Signal {
    pub(super) const ALL: [Self; 3] = [Self::Traces, Self::Metrics, Self::Logs];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Traces => "traces",
            Self::Metrics => "metrics",
            Self::Logs => "logs",
        }
    }
}

/// Why an export failed, reduced from the exporter's error to a closed set. The text of the
/// error is never read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FailureReason {
    Timeout,
    AlreadyShutdown,
    Other,
}

impl FailureReason {
    pub(super) const ALL: [Self; 3] = [Self::Timeout, Self::AlreadyShutdown, Self::Other];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::AlreadyShutdown => "already_shutdown",
            Self::Other => "other",
        }
    }

    pub(super) fn of(error: &OTelSdkError) -> Self {
        if matches!(error, OTelSdkError::Timeout(_)) {
            Self::Timeout
        } else if matches!(error, OTelSdkError::AlreadyShutdown) {
            Self::AlreadyShutdown
        } else {
            Self::Other
        }
    }
}

/// The reason of the line that reports records or spans a queue dropped.
const QUEUE_DROPPED: &str = "queue_dropped";

/// The shortest time between two lines of one kind for one signal. The failures in between are
/// counted and named in the next line as `suppressed`.
pub(super) const LINE_INTERVAL: Duration = Duration::from_secs(60);

/// The SDK's defaults for the batch queue and the batch it exports, the same for logs and spans,
/// used when the standard variables do not name them.
const QUEUE_SIZE_DEFAULT: u64 = 2_048;
const EXPORT_BATCH_SIZE_DEFAULT: u64 = 512;

/// How many items a batch pipeline can hold without having dropped one: the queue and the batch
/// the worker is filling. `queue` and `batch` name the standard variables that size them.
fn allowance_of(read: impl Fn(&str) -> Option<String>, queue: &str, batch: &str) -> u64 {
    let size = |key: &str, default: u64| {
        read(key)
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(default)
    };
    size(queue, QUEUE_SIZE_DEFAULT).saturating_add(size(batch, EXPORT_BATCH_SIZE_DEFAULT))
}

/// How many records the log pipeline can hold without having dropped one. Records beyond it,
/// offered and never delivered, were dropped.
pub(super) fn queue_allowance(read: impl Fn(&str) -> Option<String>) -> u64 {
    allowance_of(
        read,
        "OTEL_BLRP_MAX_QUEUE_SIZE",
        "OTEL_BLRP_MAX_EXPORT_BATCH_SIZE",
    )
}

/// How many spans the trace pipeline can hold without having dropped one. Spans beyond it, ended
/// and never delivered, were dropped.
pub(super) fn span_queue_allowance(read: impl Fn(&str) -> Option<String>) -> u64 {
    allowance_of(
        read,
        "OTEL_BSP_MAX_QUEUE_SIZE",
        "OTEL_BSP_MAX_EXPORT_BATCH_SIZE",
    )
}

/// The count of a collection, as the counters hold it.
pub(super) fn count(length: usize) -> u64 {
    u64::try_from(length).unwrap_or(u64::MAX)
}

/// Admits the first line and then one line for each [`LINE_INTERVAL`].
#[derive(Default)]
struct Limiter {
    last: Option<Duration>,
    suppressed: u64,
}

impl Limiter {
    /// The number of lines suppressed since the last admitted one, when `now` admits a line.
    fn admit(&mut self, now: Duration) -> Option<u64> {
        match self.last {
            Some(last) if now.saturating_sub(last) < LINE_INTERVAL => {
                self.suppressed = self.suppressed.saturating_add(1);
                None
            }
            _ => {
                self.last = Some(now);
                Some(std::mem::take(&mut self.suppressed))
            }
        }
    }
}

const FAILURE_LINE: usize = 0;
const DROP_LINE: usize = 1;

pub(super) struct Health {
    started: Instant,
    /// Failed exports, by signal and reason.
    failures: [[AtomicU64; 3]; 3],
    /// Items (spans or log records) in the batches of failed exports, by signal.
    items_lost: [AtomicU64; 3],
    /// Log records handed to the logger, and log records handed to the exporter.
    offered_logs: AtomicU64,
    delivered_logs: AtomicU64,
    /// The records the log queue is known to have dropped (a lower bound until the queue is
    /// drained, exact after), and how many of them a line has reported.
    dropped_logs: AtomicU64,
    reported_dropped_logs: AtomicU64,
    allowance: u64,
    /// The same for the spans: spans that ended, spans handed to the exporter, the spans the queue
    /// is known to have dropped, and how many of them a line has reported.
    pub(super) offered_spans: AtomicU64,
    pub(super) delivered_spans: AtomicU64,
    dropped_spans: AtomicU64,
    reported_dropped_spans: AtomicU64,
    span_allowance: u64,
    /// One limiter for each signal and kind of line.
    limiters: Mutex<[Limiter; 6]>,
}

impl Health {
    /// A health whose two queues hold `allowance` items each (the tests').
    #[cfg(test)]
    pub(super) fn new(allowance: u64) -> Self {
        Self::with_allowances(allowance, allowance)
    }

    /// A health whose log queue and span queue hold the given numbers of items.
    pub(super) fn with_allowances(allowance: u64, span_allowance: u64) -> Self {
        Self {
            started: Instant::now(),
            failures: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            items_lost: std::array::from_fn(|_| AtomicU64::new(0)),
            offered_logs: AtomicU64::new(0),
            delivered_logs: AtomicU64::new(0),
            dropped_logs: AtomicU64::new(0),
            reported_dropped_logs: AtomicU64::new(0),
            allowance,
            offered_spans: AtomicU64::new(0),
            delivered_spans: AtomicU64::new(0),
            dropped_spans: AtomicU64::new(0),
            reported_dropped_spans: AtomicU64::new(0),
            span_allowance,
            limiters: Mutex::new(Default::default()),
        }
    }

    pub(super) fn failure_count(&self, signal: Signal, reason: FailureReason) -> u64 {
        self.failures[signal as usize][reason as usize].load(Ordering::Relaxed)
    }

    fn failures_of(&self, signal: Signal) -> u64 {
        FailureReason::ALL
            .iter()
            .map(|reason| self.failure_count(signal, *reason))
            .sum()
    }

    pub(super) fn items_lost(&self, signal: Signal) -> u64 {
        self.items_lost[signal as usize].load(Ordering::Relaxed)
    }

    /// Only the log and the trace pipelines have a queue the exporter can account for.
    pub(super) fn dropped(&self, signal: Signal) -> u64 {
        match signal {
            Signal::Logs => self.dropped_logs.load(Ordering::Relaxed),
            Signal::Traces => self.dropped_spans.load(Ordering::Relaxed),
            Signal::Metrics => 0,
        }
    }

    fn admit(&self, signal: Signal, kind: usize, now: Duration) -> Option<u64> {
        self.limiters.lock().unwrap_or_else(PoisonError::into_inner)[signal as usize * 2 + kind]
            .admit(now)
    }

    /// The line for `signal`: the totals since the process started, and `reason` for what made
    /// this line.
    fn line(&self, signal: Signal, reason: &'static str, suppressed: u64) -> Value {
        json!({
            "severity": "WARNING",
            "message": "runnel_telemetry_exporter_failed",
            "signal": signal.name(),
            "reason": reason,
            "failures": self.failures_of(signal),
            "items_lost": self.items_lost(signal),
            "dropped": self.dropped(signal),
            "suppressed": suppressed,
        })
    }

    /// Counts one failed export of `lost` items. The line to write when the limiter admits one.
    pub(super) fn failure(
        &self,
        signal: Signal,
        reason: FailureReason,
        lost: u64,
        now: Duration,
    ) -> Option<Value> {
        self.failures[signal as usize][reason as usize].fetch_add(1, Ordering::Relaxed);
        self.items_lost[signal as usize].fetch_add(lost, Ordering::Relaxed);
        let suppressed = self.admit(signal, FAILURE_LINE, now)?;
        Some(self.line(signal, reason.name(), suppressed))
    }

    /// Counts a failed export and writes the line when one is due. The error is reduced to its
    /// closed reason; its text goes nowhere.
    pub(super) fn report_failure(&self, signal: Signal, error: &OTelSdkError, lost: u64) {
        let reason = FailureReason::of(error);
        if let Some(line) = self.failure(signal, reason, lost, self.started.elapsed()) {
            crate::log::emit_relayed(&line);
        }
    }

    /// A log record handed to the logger.
    pub(super) fn offered_log(&self) {
        self.offered_logs.fetch_add(1, Ordering::Relaxed);
    }

    /// Records the log queue lost. `drained` says the queue is empty, so every record offered and
    /// not delivered was dropped; otherwise the records the queue can hold are not counted. The
    /// line to write when the count rose and the limiter admits one.
    pub(super) fn queue_drop(&self, drained: bool, now: Duration) -> Option<Value> {
        self.drops(Signal::Logs, drained, now)
    }

    /// As [`Self::queue_drop`], for the spans the trace queue lost.
    pub(super) fn span_queue_drop(&self, drained: bool, now: Duration) -> Option<Value> {
        self.drops(Signal::Traces, drained, now)
    }

    fn drops(&self, signal: Signal, drained: bool, now: Duration) -> Option<Value> {
        let (offered, delivered, dropped_total, reported, allowance) = match signal {
            Signal::Traces => (
                &self.offered_spans,
                &self.delivered_spans,
                &self.dropped_spans,
                &self.reported_dropped_spans,
                self.span_allowance,
            ),
            Signal::Logs | Signal::Metrics => (
                &self.offered_logs,
                &self.delivered_logs,
                &self.dropped_logs,
                &self.reported_dropped_logs,
                self.allowance,
            ),
        };
        let unaccounted = offered
            .load(Ordering::Relaxed)
            .saturating_sub(delivered.load(Ordering::Relaxed));
        let floor = if drained {
            unaccounted
        } else {
            unaccounted.saturating_sub(allowance)
        };
        dropped_total.fetch_max(floor, Ordering::Relaxed);
        let dropped = dropped_total.load(Ordering::Relaxed);
        if dropped <= reported.load(Ordering::Relaxed) {
            return None;
        }
        let suppressed = self.admit(signal, DROP_LINE, now)?;
        reported.store(dropped, Ordering::Relaxed);
        Some(self.line(signal, QUEUE_DROPPED, suppressed))
    }

    fn report_queue(&self, drained: bool) {
        if let Some(line) = self.queue_drop(drained, self.started.elapsed()) {
            crate::log::emit_relayed(&line);
        }
    }

    fn report_span_queue(&self, drained: bool) {
        if let Some(line) = self.span_queue_drop(drained, self.started.elapsed()) {
            crate::log::emit_relayed(&line);
        }
    }

    /// A span that ended and was handed to the span queue.
    pub(super) fn offered_span(&self) {
        self.offered_spans.fetch_add(1, Ordering::Relaxed);
    }

    /// `count` spans reached the exporter, whether or not the export succeeds.
    pub(super) fn delivered_spans(&self, count: u64) {
        self.delivered_spans.fetch_add(count, Ordering::Relaxed);
        self.report_span_queue(false);
    }

    /// The trace pipeline shut down and finished its queue: what ended and was never delivered
    /// was dropped.
    pub(super) fn report_drained_spans(&self) {
        self.report_span_queue(true);
    }

    /// `count` log records reached the exporter, whether or not the export succeeds.
    pub(super) fn delivered_logs(&self, count: u64) {
        self.delivered_logs.fetch_add(count, Ordering::Relaxed);
        self.report_queue(false);
    }

    /// The log pipeline shut down and finished its queue: what was offered and never delivered
    /// was dropped.
    pub(super) fn report_drained(&self) {
        self.report_queue(true);
    }
}

static GLOBAL: LazyLock<Arc<Health>> = LazyLock::new(|| {
    Arc::new(Health::with_allowances(
        queue_allowance(|key| std::env::var(key).ok()),
        span_queue_allowance(|key| std::env::var(key).ok()),
    ))
});

/// The health of this process's exporters.
pub(super) fn global() -> &'static Arc<Health> {
    &GLOBAL
}

/// Registers the counters of `health` on `meter`. Each one reads its atomics when the metric
/// reader collects; a series with nothing to report is not observed.
pub(super) fn register(meter: &Meter, health: &Arc<Health>) {
    let failures = Arc::clone(health);
    let _ = meter
        .u64_observable_counter("runnel.telemetry.export.failures")
        .with_description("Exports an exporter reported as failed, by signal and closed reason.")
        .with_unit("{export}")
        .with_callback(move |observer| {
            for signal in Signal::ALL {
                for reason in FailureReason::ALL {
                    let value = failures.failure_count(signal, reason);
                    if value > 0 {
                        observer.observe(
                            value,
                            &[
                                KeyValue::new("signal", signal.name()),
                                KeyValue::new("reason", reason.name()),
                            ],
                        );
                    }
                }
            }
        })
        .build();
    let lost = Arc::clone(health);
    let _ = meter
        .u64_observable_counter("runnel.telemetry.export.items_lost")
        .with_description("Spans and log records in the batches of failed exports, by signal.")
        .with_unit("{item}")
        .with_callback(move |observer| {
            for signal in Signal::ALL {
                let value = lost.items_lost(signal);
                if value > 0 {
                    observer.observe(value, &[KeyValue::new("signal", signal.name())]);
                }
            }
        })
        .build();
    let dropped = Arc::clone(health);
    let _ = meter
        .u64_observable_counter("runnel.telemetry.queue.dropped")
        .with_description(
            "Log records and spans the export queue dropped when it was full, by signal (a lower bound until the queue drains).",
        )
        .with_unit("{item}")
        .with_callback(move |observer| {
            for signal in [Signal::Logs, Signal::Traces] {
                let value = dropped.dropped(signal);
                if value > 0 {
                    observer.observe(value, &[KeyValue::new("signal", signal.name())]);
                }
            }
        })
        .build();
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/health.rs"]
mod tests;
