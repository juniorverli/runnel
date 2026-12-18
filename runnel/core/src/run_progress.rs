//! Whether a run that succeeded moved anything.
//!
//! A run ends `succeeded` when its source answered and its destination committed, even when it
//! advanced no cursor and wrote no record. For a stream that has caught up that is the normal
//! outcome of a short-interval run. For a stream whose window the run cannot finish (a stepped
//! cursor whose window is larger than the deadline allows) or whose parent never closes its
//! window, it repeats on every run and nothing says so. This module names the difference.
//!
//! - A run makes **progress** when it wrote a record, or advanced the cursor of any incremental
//!   stream, or has no incremental stream to advance. Otherwise `progress` is `false`, for the run
//!   and for each of its incremental streams.
//! - A stream that made no progress has a [`Reason`]: `caught_up` (the source had nothing new, the
//!   normal idle run), `stepped_window` (its cursor is stepped and still lags the run's clock by
//!   more than one step) or `parent_window` (it reads a parent whose cursor is stepped). Only the
//!   last two warn: [`RunProgress::warns`], the diagnostic [`CODE`], the event
//!   `runnel_run_no_progress` and the counter `runnel.run.no_progress`.
//! - A full-refresh stream that read no row is **empty**, a distinct field of the result
//!   ([`RunProgress::empty`]), never "no progress".
//!
//! The run's commit path assesses the run before it publishes ([`note`]); `runnel run` takes the
//! assessment once the run has ended ([`take`]) and reports it only for a run that succeeded.
//! A commit also stores the assessment in the run record (`run_progress`), so `runnel inspect`,
//! `runnel status` and a stored outcome returned for the same key show it later. A run that stores
//! no record (an idle run, by design) leaves none; a record written before the field has none, and
//! that means unknown, not `false`.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::cell::RefCell;

/// The diagnostic of a run that succeeded without progress, for a stream that is not caught up.
pub const CODE: &str = "RNL-RUN-NO-PROGRESS";

/// Why a stream made no progress in a run, as a closed name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// The source had nothing new since the stream's cursor: the normal idle run. Never warns.
    CaughtUp,
    /// The stream's cursor is stepped and lags the run's clock by more than one step, yet the run
    /// read no window to its end: the window may be larger than the run can finish.
    SteppedWindow,
    /// The stream reads a parent whose cursor is stepped, and the parent's window did not close.
    ParentWindow,
}

impl Reason {
    /// The closed name of the reason, as it appears in the result and in the event.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CaughtUp => "caught_up",
            Self::SteppedWindow => "stepped_window",
            Self::ParentWindow => "parent_window",
        }
    }

    /// Whether this reason is a warning: the stream could have moved and did not.
    pub fn warns(self) -> bool {
        !matches!(self, Self::CaughtUp)
    }

    /// What to do about it, for the result and for `runnel explain`'s companion text.
    pub fn hint(self) -> &'static str {
        match self {
            Self::CaughtUp => "The source had nothing new since the stream's cursor.",
            Self::SteppedWindow => {
                "The stream's window may be larger than the run can finish: shorten its incremental `step` or raise the run's deadline."
            }
            Self::ParentWindow => {
                "The parent stream's window did not close, so the child read nothing: shorten the parent's incremental `step` or raise the run's deadline."
            }
        }
    }
}

/// What the run did for one incremental stream that made no progress.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamProgress {
    /// The stream's name, as the pipeline selects it.
    pub stream: String,
    /// Always `false`: a stream that progressed is not listed.
    pub progress: bool,
    /// Whether the run moved the stream's cursor. Always `false` for a listed stream.
    pub cursor_advanced: bool,
    pub reason: Reason,
}

/// The assessment of one run. A run record that commits stores it as `run_progress`: a record
/// without the field was written before it existed, and its progress is unknown, never `false`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunProgress {
    /// `false` when the run wrote no record and advanced no cursor of its incremental streams
    /// (and has at least one).
    pub progress: bool,
    /// Every incremental stream of a run without progress, in selection order; empty otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub streams: Vec<StreamProgress>,
    /// The full-refresh streams that read no row, when the run wrote no record at all.
    #[serde(
        default,
        rename = "empty_streams",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub empty: Vec<String>,
}

/// What the commit path knows of one selected stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFacts {
    pub name: String,
    pub incremental: bool,
    /// The observed cursor differs from the committed one.
    pub cursor_advanced: bool,
    /// What to say if the stream made no progress.
    pub reason: Reason,
}

/// Assess a run that wrote `records` records, from the facts of its selected streams.
pub fn assess(records: u64, facts: &[StreamFacts]) -> RunProgress {
    let incremental: Vec<&StreamFacts> = facts.iter().filter(|stream| stream.incremental).collect();
    let advanced = incremental.iter().any(|stream| stream.cursor_advanced);
    let progress = incremental.is_empty() || advanced || records > 0;
    let streams = if progress {
        Vec::new()
    } else {
        incremental
            .iter()
            .map(|stream| StreamProgress {
                stream: stream.name.clone(),
                progress: false,
                cursor_advanced: false,
                reason: stream.reason,
            })
            .collect()
    };
    let empty = if records == 0 {
        facts
            .iter()
            .filter(|stream| !stream.incremental)
            .map(|stream| stream.name.clone())
            .collect()
    } else {
        Vec::new()
    };
    RunProgress {
        progress,
        streams,
        empty,
    }
}

impl RunProgress {
    /// The streams the run warns about: no progress, and not merely caught up.
    pub fn stalled(&self) -> Vec<&StreamProgress> {
        self.streams
            .iter()
            .filter(|stream| stream.reason.warns())
            .collect()
    }

    /// Whether the run warns: it made no progress and some stream could have moved.
    pub fn warns(&self) -> bool {
        !self.progress && !self.stalled().is_empty()
    }

    /// The warning of the result, with the registry's hint: the code, a message, the stalled
    /// streams and what to do about each. `None` when the run does not warn.
    pub fn warning(&self) -> Option<Value> {
        if !self.warns() {
            return None;
        }
        let stalled = self.stalled();
        let names = stalled
            .iter()
            .map(|stream| stream.stream.as_str())
            .collect::<Vec<_>>();
        Some(crate::diagnostic_registry::with_hint(json!({
            "code": CODE,
            "message": format!(
                "The run succeeded but advanced no cursor and wrote no record: {}.",
                names.join(", ")
            ),
            "streams": names,
        })))
    }

    /// Add the assessment to the `--json` result of a run that succeeded: `progress: false`, a
    /// line for each incremental stream with its reason and hint, the warning when there is one,
    /// and the full-refresh streams that were empty. A run with progress adds only what was empty.
    pub fn mark_result(&self, value: &mut Value) {
        if !self.progress {
            value["progress"] = Value::Bool(false);
            value["progress_streams"] = Value::Array(
                self.streams
                    .iter()
                    .map(|stream| {
                        let mut line = serde_json::to_value(stream).unwrap_or(Value::Null);
                        line["hint"] = Value::String(stream.reason.hint().to_owned());
                        line
                    })
                    .collect(),
            );
            if let Some(warning) = self.warning() {
                value["warning"] = warning;
            }
        }
        if !self.empty.is_empty() {
            value["empty_streams"] = json!(self.empty);
        }
    }

    /// The lines of a text result for a run without progress: the warning and each stream's hint.
    pub fn lines(&self) -> Vec<String> {
        let Some(warning) = self.warning() else {
            return Vec::new();
        };
        let mut lines = vec![format!(
            "Warning ({CODE}): {}",
            warning["message"].as_str().unwrap_or_default()
        )];
        lines.extend(
            self.stalled()
                .iter()
                .map(|stream| format!("  {}: {}", stream.stream, stream.reason.hint())),
        );
        lines
    }
}

thread_local! {
    static LAST: RefCell<Option<RunProgress>> = const { RefCell::new(None) };
}

/// Note the assessment of the run this thread is executing, for [`take`].
pub fn note(progress: RunProgress) {
    LAST.with(|last| *last.borrow_mut() = Some(progress));
}

/// The assessment of the last run of this thread since the last take, taken. `runnel run` takes
/// it before each run, to drop a stale one, and after it, to report it.
pub fn take() -> Option<RunProgress> {
    LAST.with(|last| last.borrow_mut().take())
}

#[cfg(test)]
#[path = "../tests/unit/run_progress/tests.rs"]
mod tests;
