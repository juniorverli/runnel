//! The maintenance tick of `runnel serve`: every `maintenance.interval_seconds` the service runs one
//! maintenance pass over its connection's storage (see `runnel_core::maintenance` for the block and
//! `runnel_gcs::maintenance` for what a pass does).
//!
//! The tick starts one interval plus the per-connection jitter after the service starts, never at
//! once, so a fleet that restarts together does not list its buckets together. It is skipped while
//! a run of this service holds a run slot, and the collectors protect the runs of other instances
//! by age and by the pointer's active attempt. The pass has its own time budget and stops at the
//! next storage call when the service is told to stop.
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use runnel_core::maintenance::MaintenanceConfig;
use serde_json::{Value, json};

use super::interval::{ServeClock, connection_jitter};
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
}

/// Whether the runs a maintenance tick must not overlap are all finished: the service's run slots,
/// or one hosted connection.
pub(super) trait RunActivity: Send + Sync {
    fn is_idle(&self) -> bool;
}

impl RunActivity for RunSlots {
    fn is_idle(&self) -> bool {
        RunSlots::is_idle(self)
    }
}

/// One maintenance pass over the connection's storage.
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

/// The connection's maintenance settings.
#[derive(Clone, Debug)]
pub(super) struct MaintenancePolicy {
    pub connection_id: String,
    pub config: MaintenanceConfig,
}

/// The event of a pass that ended. A pass with errors or one that stopped early is a `WARNING`.
pub(super) fn pass_event(connection_id: &str, summary: &PassSummary) -> Value {
    let severity = if summary.errors > 0 || summary.stopped {
        "WARNING"
    } else {
        "INFO"
    };
    json!({
        "severity": severity,
        "message": "runnel_maintenance_pass",
        "connection_id": connection_id,
        "objects_listed": summary.listed,
        "objects_deleted": summary.deleted,
        "bytes_deleted": summary.deleted_bytes,
        "errors": summary.errors,
        "stopped": summary.stopped,
        "duration_ms": u64::try_from(summary.duration.as_millis()).unwrap_or(u64::MAX),
    })
}

/// The event of a tick skipped because a run was active.
pub(super) fn skipped_event(connection_id: &str) -> Value {
    json!({
        "severity": "INFO",
        "message": "runnel_maintenance_skipped",
        "connection_id": connection_id,
        "reason": "run_active",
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

/// Log one tick and record it in the instruments.
pub(super) fn report_tick(
    connection_id: &str,
    outcome: &TickOutcome,
    metrics: &telemetry::Telemetry,
) {
    match outcome {
        TickOutcome::SkippedRunActive => {
            log::emit(&skipped_event(connection_id));
            metrics.record_maintenance(&telemetry::MaintenanceSummary {
                connection_id,
                outcome: "skipped",
                listed: 0,
                deleted: 0,
                deleted_bytes: 0,
                errors: 0,
                duration: Duration::ZERO,
            });
        }
        TickOutcome::Ran(summary) => {
            log::emit(&pass_event(connection_id, summary));
            metrics.record_maintenance(&telemetry::MaintenanceSummary {
                connection_id,
                outcome: if summary.stopped {
                    "stopped"
                } else {
                    "completed"
                },
                listed: summary.listed,
                deleted: summary.deleted,
                deleted_bytes: summary.deleted_bytes,
                errors: summary.errors,
                duration: summary.duration,
            });
        }
    }
}

/// Tick until `stopping` is set. The first tick is one interval plus the connection's jitter after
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
    let jitter = connection_jitter(&policy.connection_id, interval.as_secs());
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
