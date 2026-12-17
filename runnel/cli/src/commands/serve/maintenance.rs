//! The maintenance tick of `runnel serve`: every `maintenance.interval_seconds` the service runs one
//! maintenance pass over its pipeline's storage (see `runnel_core::maintenance` for the block and
//! `runnel_gcs::maintenance` for what a pass does).
//!
//! The tick starts one interval plus the per-pipeline jitter after the service starts, never at
//! once, so a fleet that restarts together does not list its buckets together. It is skipped while
//! a run of this service holds a run slot, and the collectors protect the runs of other instances
//! by age and by the pointer's active attempt. The pass has its own time budget and stops at the
//! next storage call when the service is told to stop.
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use runnel_core::maintenance::MaintenanceConfig;
use serde_json::{Value, json};

use super::interval::{ServeClock, pipeline_jitter};
use super::{RunSlots, log};
use crate::commands::telemetry;

#[cfg(feature = "gcs")]
#[path = "maintenance/gcs.rs"]
pub(super) mod gcs;

/// What one pass did, as the events and the instruments report it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct PassSummary {
    pub listed: u64,
    pub deleted: u64,
    pub deleted_bytes: u64,
    pub errors: u64,
    /// The budget ran out or the service was told to stop before every collector finished.
    pub stopped: bool,
    pub duration: Duration,
    /// One entry per collector that applies to the pipeline, in the order they run.
    pub collectors: Vec<telemetry::CollectorSummary>,
}

/// What ended a pass early or failed it, as `stopped_by` of the pass event names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StoppedBy {
    /// Every collector finished and none failed.
    None,
    /// The pass budget ran out.
    TimeBudget,
    /// A listing or deletion cap was reached.
    ObjectLimit,
    /// The service was told to stop.
    Cancelled,
    /// A collector failed for another reason.
    Error,
}

impl StoppedBy {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::TimeBudget => "time_budget",
            Self::ObjectLimit => "object_limit",
            Self::Cancelled => "cancelled",
            Self::Error => "error",
        }
    }
}

impl PassSummary {
    /// Whether any collector failed.
    pub(super) fn failed(&self) -> bool {
        self.collectors
            .iter()
            .any(|collector| collector.outcome == "failed")
    }

    /// What ended the pass: a cap first, then the shutdown signal, then the time budget, then any
    /// other failure.
    pub(super) fn stopped_by(&self) -> StoppedBy {
        let has = |wanted: &[&str]| {
            self.collectors.iter().any(|collector| {
                collector
                    .reason
                    .is_some_and(|reason| wanted.contains(&reason))
            })
        };
        if has(&["gc_object_limit_exceeded"]) {
            StoppedBy::ObjectLimit
        } else if has(&["cancelled"]) {
            StoppedBy::Cancelled
        } else if has(&["budget_exhausted", "history_deadline_exceeded"]) || self.stopped {
            StoppedBy::TimeBudget
        } else if self.failed() {
            StoppedBy::Error
        } else {
            StoppedBy::None
        }
    }

    /// Whether the pass ran to its end and nothing failed.
    pub(super) fn succeeded(&self) -> bool {
        !self.stopped && self.errors == 0 && !self.failed()
    }
}

/// Whether the runs a maintenance tick must not overlap are all finished: the service's run slots,
/// or one hosted pipeline.
pub(super) trait RunActivity: Send + Sync {
    fn is_idle(&self) -> bool;
}

impl RunActivity for RunSlots {
    fn is_idle(&self) -> bool {
        RunSlots::is_idle(self)
    }
}

/// One maintenance pass over the pipeline's storage.
pub(super) trait MaintenancePass: Send + Sync {
    /// Run every collector once within `config.time_budget`, ending early when `stopping` is set.
    fn run(&self, config: &MaintenanceConfig, stopping: &AtomicBool) -> PassSummary;
}

/// What one tick did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TickOutcome {
    Ran(PassSummary),
    /// A run of this service was active, so the pass did not start.
    SkippedRunActive,
}

/// The pipeline's maintenance settings.
#[derive(Clone, Debug)]
pub(super) struct MaintenancePolicy {
    pub pipeline_id: String,
    pub config: MaintenanceConfig,
}

/// Consecutive skipped ticks from which the skipped event is a `WARNING` instead of `INFO`.
const SKIP_WARNING_FROM: u64 = 3;

/// How many ticks in a row were skipped because a run held a slot. A pass that runs resets it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct SkipStreak(u64);

impl SkipStreak {
    /// Count one more skipped tick and return the streak including it.
    pub(super) fn skip(&mut self) -> u64 {
        self.0 = self.0.saturating_add(1);
        self.0
    }

    /// A pass ran: return the ticks skipped since the previous pass and start counting again.
    pub(super) fn reset(&mut self) -> u64 {
        std::mem::take(&mut self.0)
    }
}

/// The event of a pass that ended. A pass with errors, a failed collector or one that stopped
/// early is a `WARNING`. `collectors` lists each collector with its outcome, its `duration_ms` and,
/// when it failed, stopped or did not start, its `reason`; `stopped_by` says what ended the pass.
/// `skipped_since_last_pass` is how many ticks were skipped since the previous pass ran, so a gap
/// shows on the next pass.
pub(super) fn pass_event(
    pipeline_id: &str,
    summary: &PassSummary,
    skipped_since_last_pass: u64,
) -> Value {
    let severity = if summary.errors > 0 || summary.stopped || summary.failed() {
        "WARNING"
    } else {
        "INFO"
    };
    let collectors: Vec<Value> = summary.collectors.iter().map(collector_value).collect();
    json!({
        "severity": severity,
        "message": "runnel_maintenance_pass",
        "pipeline_id": pipeline_id,
        "objects_listed": summary.listed,
        "objects_deleted": summary.deleted,
        "bytes_deleted": summary.deleted_bytes,
        "errors": summary.errors,
        "stopped": summary.stopped,
        "stopped_by": summary.stopped_by().as_str(),
        "collectors": collectors,
        "skipped_since_last_pass": skipped_since_last_pass,
        "duration_ms": u64::try_from(summary.duration.as_millis()).unwrap_or(u64::MAX),
    })
}

/// One collector of a pass as the event carries it. `reason` is absent when the collector
/// finished cleanly.
fn collector_value(collector: &telemetry::CollectorSummary) -> Value {
    let mut value = json!({
        "collector": collector.collector,
        "outcome": collector.outcome,
        "listed": collector.listed,
        "deleted": collector.deleted,
        "duration_ms": u64::try_from(collector.elapsed.as_millis()).unwrap_or(u64::MAX),
    });
    if let Some(reason) = collector.reason {
        value["reason"] = json!(reason);
    }
    value
}

/// The event of a maintenance tick thread that panicked. The pass in progress is lost and no
/// later tick runs until the service restarts.
pub(super) fn ended_event(pipeline_id: &str, reason: &'static str) -> Value {
    let severity = if reason == "panic" { "ERROR" } else { "INFO" };
    json!({
        "severity": severity,
        "message": "runnel_maintenance_ended",
        "pipeline_id": pipeline_id,
        "reason": reason,
    })
}

/// The event of a tick skipped because a run was active. It is `INFO` for the first and second
/// skip in a row and `WARNING` from the third, because a maintenance pass that keeps being
/// skipped means the storage is no longer collected. `consecutive_skips` counts this skip.
pub(super) fn skipped_event(
    pipeline_id: &str,
    consecutive_skips: u64,
    interval_seconds: u64,
) -> Value {
    let severity = if consecutive_skips >= SKIP_WARNING_FROM {
        "WARNING"
    } else {
        "INFO"
    };
    json!({
        "severity": severity,
        "message": "runnel_maintenance_skipped",
        "pipeline_id": pipeline_id,
        "reason": "run_active",
        "consecutive_skips": consecutive_skips,
        "interval_seconds": interval_seconds,
    })
}

/// Run one tick: skip it while a run holds a slot, otherwise run the pass.
pub(super) fn run_tick(
    policy: &MaintenancePolicy,
    slots: &dyn RunActivity,
    pass: &dyn MaintenancePass,
    stopping: &AtomicBool,
) -> TickOutcome {
    if !slots.is_idle() {
        return TickOutcome::SkippedRunActive;
    }
    TickOutcome::Ran(pass.run(&policy.config, stopping))
}

/// Log one tick and record it in the instruments. `streak` counts the skipped ticks in a row
/// across calls: a skip raises it and a pass resets it.
pub(super) fn report_tick(
    pipeline_id: &str,
    interval: Duration,
    outcome: &TickOutcome,
    metrics: &telemetry::Telemetry,
    streak: &mut SkipStreak,
) {
    match outcome {
        TickOutcome::SkippedRunActive => {
            let consecutive = streak.skip();
            log::emit(&skipped_event(pipeline_id, consecutive, interval.as_secs()));
            metrics.record_maintenance(&telemetry::MaintenanceSummary {
                pipeline_id,
                outcome: "skipped",
                listed: 0,
                deleted: 0,
                deleted_bytes: 0,
                errors: 0,
                duration: Duration::ZERO,
            });
        }
        TickOutcome::Ran(summary) => {
            log::emit(&pass_event(pipeline_id, summary, streak.reset()));
            let outcome = if summary.stopped {
                "stopped"
            } else {
                "completed"
            };
            metrics.record_maintenance(&telemetry::MaintenanceSummary {
                pipeline_id,
                outcome,
                listed: summary.listed,
                deleted: summary.deleted,
                deleted_bytes: summary.deleted_bytes,
                errors: summary.errors,
                duration: summary.duration,
            });
            metrics.record_maintenance_collectors(&telemetry::MaintenanceCollectors {
                pipeline_id,
                collectors: &summary.collectors,
                succeeded: summary.succeeded(),
            });
            metrics.record_maintenance_spans(&telemetry::MaintenanceSpans {
                pipeline_id,
                outcome,
                stopped_by: summary.stopped_by().as_str(),
                failed: summary.failed(),
                finished: SystemTime::now(),
                duration: summary.duration,
                collectors: &summary.collectors,
            });
        }
    }
}

/// Run the tick loop until `stopping` is set, and report how the thread ended: the `shutdown`
/// drain, or a `panic` of a tick body, which stops ticking until the service restarts. A panic
/// emits `runnel_maintenance_ended` at `ERROR` and counts `runnel.maintenance.ended`; a normal
/// drain counts `shutdown` and logs nothing.
pub(super) fn run_supervised(
    policy: &MaintenancePolicy,
    metrics: &telemetry::Telemetry,
    body: impl FnOnce(),
) {
    let reason = match catch_unwind(AssertUnwindSafe(body)) {
        Ok(()) => "shutdown",
        Err(_) => "panic",
    };
    if reason == "panic" {
        log::emit(&ended_event(&policy.pipeline_id, reason));
    }
    metrics.record_maintenance_ended(&policy.pipeline_id, reason);
}

/// Tick until `stopping` is set. The first tick is one interval plus the pipeline's jitter after
/// the clock's epoch; the next ones follow at the interval, counted from the start of the previous
/// due time, and a pass that outlasts its interval makes the next tick due one interval after the
/// pass ended. `on_tick` sees every outcome.
pub(super) fn run_loop(
    policy: &MaintenancePolicy,
    slots: &dyn RunActivity,
    pass: &dyn MaintenancePass,
    clock: &dyn ServeClock,
    stopping: &AtomicBool,
    on_tick: &mut dyn FnMut(&TickOutcome),
) {
    let interval = policy.config.interval;
    let jitter = pipeline_jitter(&policy.pipeline_id, interval.as_secs());
    let mut due = clock.elapsed() + interval + jitter;
    loop {
        if stopping.load(Ordering::SeqCst) || !clock.sleep_until(due, stopping) {
            return;
        }
        if stopping.load(Ordering::SeqCst) {
            return;
        }
        let outcome = run_tick(policy, slots, pass, stopping);
        on_tick(&outcome);
        due += interval;
        let now = clock.elapsed();
        if due <= now {
            due = now + interval;
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/maintenance_tests.rs"]
mod tests;
