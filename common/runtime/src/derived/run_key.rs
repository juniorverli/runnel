//! Selection and recovery of deterministic derived output run keys.

use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CommitControlPort, LeasePolicy, PriorRun, RunManifest, TerminalStatus, ended_by_expiry,
    prior_terminal,
};
use runnel_core::execution::ExecutionError;

use super::output::output_run_id;

/// The most failed runs of one window and output the key counter walks past before it gives up.
const MAX_FAILED_RUNS: u32 = 100;

/// What the store says about an output run key.
pub(super) enum Key {
    /// Nothing ran under it, or recovery ended its instance: run it.
    Free(String),
    /// It succeeded: the window is committed for this output.
    Done(Box<RunManifest>),
}

/// The first key of `window` for `connection_id` that has not failed: the output's runs of this
/// window that ended in a failure, or cancellation, are final for their key, so the run moves on
/// to the next `n`. A succeeded run is returned, to be replayed, not run again. A live lease of another
/// instance is taken over only past the tolerated clock skew, as the core's own run entry takes it over.
pub(super) fn probe_key(
    control: &mut impl CommitControlPort,
    now: &dyn Fn() -> DateTime<Utc>,
    lease: LeasePolicy,
    connection_id: &str,
    window: &str,
    definition: &str,
) -> Result<Key, ExecutionError> {
    for n in 0..=MAX_FAILED_RUNS {
        let run_id = output_run_id(connection_id, window, definition, n);
        let expired_before = lease.expired_before(now());
        match prior_terminal(control, connection_id, &run_id, expired_before)
            .map_err(|_| ExecutionError::Sink)?
        {
            None => return Ok(Key::Free(run_id)),
            Some(PriorRun::Terminal(manifest)) if manifest.status == TerminalStatus::Succeeded => {
                return Ok(Key::Done(manifest));
            }
            // The instance was killed; the core runs the same key again as a new attempt.
            Some(PriorRun::Terminal(manifest)) if ended_by_expiry(&manifest) => {
                return Ok(Key::Free(run_id));
            }
            Some(PriorRun::Terminal(_)) => {}
            Some(PriorRun::Active) => return Err(ExecutionError::Lease),
            Some(_) => return Err(ExecutionError::Sink),
        }
    }
    Err(ExecutionError::Sink)
}

#[cfg(all(test, feature = "gcs"))]
#[path = "../../tests/unit/derived/run_key/tests.rs"]
mod tests;
