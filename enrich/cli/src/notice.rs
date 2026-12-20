//! The log lines of the enrich commands: what a stop, a refusal, a warning or a ledger entry used to
//! print as free text after `enrich:`.
//!
//! Every line is one structured event printed by the shared emitter, so it carries the closed
//! fields as top-level keys with the names of the OTLP attributes (`reason`, `code`, `step`,
//! `component`, `pipeline_id`, `run_id`) and is exported when telemetry is on. A field holds a
//! closed token or a registered `ENR-*` code, never a prompt, a model answer, a path, a key or the
//! text of an error: the text of a failure stays out of every line.
//!
//! A stop may also say what it concerns, as extra fields of the same line: `pointer` (the JSON
//! pointer of the pipeline value, as the diagnostic names it), `column` (a column the pipeline or
//! the input names), and the counts `count`, `limit` and `needed`. They are names the pipeline
//! document declares and numbers, never a row value, a prompt, a key or the text of an error; a
//! value that is not a plain printable token is dropped, not shortened.
//!
//! | Event | Severity | Meaning |
//! | --- | --- | --- |
//! | `runnel_enrich_stopped` | `ERROR`; `WARNING` for `token_limit` and `cancelled` | the command stopped or refused |
//! | `runnel_enrich_warning` | `WARNING` | the work went on, with something that needs a look |
//! | `runnel_enrich_ledger_entry` | `INFO` | the token ledger entry of a run, which `ledger release` takes |

use std::sync::{Mutex, MutexGuard, PoisonError};

use runnel_enrich::StopReason;
use runnel_runtime::log;
use serde_json::{Value, json};

#[cfg(test)]
#[path = "../tests/unit/notice.rs"]
mod tests;

/// The component every line of this module names.
const COMPONENT: &str = "enrich";

/// Why a command or a stage stopped. A closed set: the engine's stops by their names, and the stops
/// that only the command has. It is the `reason` of the `runnel_enrich_stopped` line and the
/// `stop_reason` label of the run's counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stop(&'static str);

impl Stop {
    /// The model workers panicked.
    pub(crate) const WORKER_PANIC: Stop = Stop("worker_panic");
    /// A refusal with a registered `ENR-*` code; the code says which.
    pub(crate) const REFUSED: Stop = Stop("refused");
    /// The input of the stage could not be read or estimated.
    pub(crate) const INPUT_FAILED: Stop = Stop("input_failed");
    /// The batch records or a batch job failed.
    pub(crate) const BATCH_FAILED: Stop = Stop("batch_failed");
    /// The command could not start.
    pub(crate) const NOT_STARTED: Stop = Stop("not_started");
    /// The result cache failed.
    pub(crate) const CACHE_FAILED: Stop = Stop("cache_failed");
    /// The run reached a token total: the engine's `token_limit`, reported where the total is read.
    pub(crate) const TOKEN_LIMIT: Stop = Stop("token_limit");

    /// The stop of the executor.
    pub(crate) fn of(reason: &StopReason) -> Self {
        Stop(reason.name())
    }

    pub(crate) const fn name(self) -> &'static str {
        self.0
    }

    /// A run that reached a token total or was cancelled did what it was asked to do.
    fn severity(self) -> &'static str {
        match self.0 {
            "token_limit" | "cancelled" => "WARNING",
            _ => "ERROR",
        }
    }
}

/// What the work that needs a look was. A closed set: the `reason` of the `runnel_enrich_warning`
/// line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Warning {
    /// The run committed, but its stats were not recorded.
    StatsNotRecorded,
    /// A batch job call failed in a way that waiting can fix; the next run asks again.
    BatchCallRetried,
    /// A batch job failed once; its calls are submitted once more.
    BatchJobResubmitted,
    /// The hold of a batch job could not be released, which leaves it counted.
    HoldNotReleased,
    /// A taxonomy drift check could not be made.
    DriftCheckFailed,
    /// A classification drifted and a version was drafted.
    TaxonomyDrifted,
    /// The `taxonomy.proposed` domain event was not sent.
    ProposedEventNotSent,
}

impl Warning {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::StatsNotRecorded => "stats_not_recorded",
            Self::BatchCallRetried => "batch_call_retried",
            Self::BatchJobResubmitted => "batch_job_resubmitted",
            Self::HoldNotReleased => "hold_not_released",
            Self::DriftCheckFailed => "drift_check_failed",
            Self::TaxonomyDrifted => "taxonomy_drifted",
            Self::ProposedEventNotSent => "proposed_event_not_sent",
        }
    }
}

/// What a stop concerns: the fields a stop line carries beside its code. Each is optional, and a
/// text that is not a plain printable token of bounded length is left out.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Concern {
    pointer: Option<String>,
    column: Option<String>,
    count: Option<u64>,
    limit: Option<u64>,
    needed: Option<u64>,
}

/// The longest pointer a line carries, in bytes.
const POINTER_MAX_BYTES: usize = 256;
/// The longest column name a line carries, in bytes.
const COLUMN_MAX_BYTES: usize = 128;

/// `text` when it is 1 to `max` printable ASCII characters with no space.
fn plain(text: &str, max: usize) -> Option<String> {
    (!text.is_empty() && text.len() <= max && text.bytes().all(|byte| byte.is_ascii_graphic()))
        .then(|| text.to_owned())
}

impl Concern {
    /// The JSON pointer of the pipeline value the stop is about, as the Pipeline document holds it
    /// (`/enrich/<stage>/model`); only a pointer (it starts with `/`).
    #[must_use]
    pub(crate) fn pointer(mut self, pointer: &str) -> Self {
        self.pointer = plain(pointer, POINTER_MAX_BYTES).filter(|text| text.starts_with('/'));
        self
    }

    /// The column the stop is about.
    #[must_use]
    pub(crate) fn column(mut self, column: &str) -> Self {
        self.column = plain(column, COLUMN_MAX_BYTES);
        self
    }

    /// What was counted and the limit it passed or reached.
    #[must_use]
    pub(crate) fn counts(mut self, count: u64, limit: u64) -> Self {
        self.count = Some(count);
        self.limit = Some(limit);
        self
    }

    /// The limit alone, when the count is not known.
    #[must_use]
    pub(crate) fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// What the refused step needed in the unit of the limit.
    #[must_use]
    pub(crate) fn needed(mut self, needed: u64) -> Self {
        self.needed = Some(needed);
        self
    }

    fn add_to(&self, event: &mut Value) {
        if let Some(pointer) = &self.pointer {
            event["pointer"] = json!(pointer);
        }
        if let Some(column) = &self.column {
            event["column"] = json!(column);
        }
        if let Some(count) = self.count {
            event["count"] = json!(count);
        }
        if let Some(limit) = self.limit {
            event["limit"] = json!(limit);
        }
        if let Some(needed) = self.needed {
            event["needed"] = json!(needed);
        }
    }
}

/// The pipeline and the run the lines of this process belong to, and the first stop.
struct Scope {
    pipeline_id: Option<String>,
    run_id: Option<String>,
    stop: Option<Stop>,
}

impl Scope {
    fn of(pipeline_id: &str, run_id: Option<&str>) -> Self {
        Scope {
            pipeline_id: Some(pipeline_id.to_owned()),
            run_id: run_id.map(str::to_owned),
            stop: None,
        }
    }

    /// Keeps the first stop: it is the cause, and what follows it is its effect.
    fn note(&mut self, stop: Stop) {
        self.stop.get_or_insert(stop);
    }
}

static SCOPE: Mutex<Scope> = Mutex::new(Scope {
    pipeline_id: None,
    run_id: None,
    stop: None,
});

fn scope() -> MutexGuard<'static, Scope> {
    SCOPE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Names the pipeline and, when it has one, the run that the following lines belong to, and forgets
/// the stop of an earlier run. A command calls it once, after it has loaded its pipeline.
pub(crate) fn begin(pipeline_id: &str, run_id: Option<&str>) {
    *scope() = Scope::of(pipeline_id, run_id);
}

/// The first stop this process reported, for the run's counter.
pub(crate) fn first_stop() -> Option<Stop> {
    scope().stop
}

/// A registered code and nothing else: a free text can never pass as a code. A refusal of the stage
/// carries an `ENR-*` code of its own, or the `RNL-*` code of a document the stage reads (the
/// exclusion list, for one), which Runnel registers.
fn registered(code: &str) -> Option<&str> {
    (["ENR-", runnel_core::product::diagnostic::PREFIX]
        .iter()
        .any(|prefix| code.starts_with(prefix))
        && code.len() <= 64
        && code
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'-'))
    .then_some(code)
}

fn with_scope(event: &mut Value, scope: &Scope) {
    if let Some(pipeline_id) = &scope.pipeline_id {
        event["pipeline_id"] = json!(pipeline_id);
    }
    if let Some(run_id) = &scope.run_id {
        event["run_id"] = json!(run_id);
    }
}

fn stopped_event(
    stop: Stop,
    code: Option<&str>,
    step: Option<&'static str>,
    scope: &Scope,
) -> Value {
    let mut event = json!({
        "severity": stop.severity(),
        "message": "runnel_enrich_stopped",
        "component": COMPONENT,
        "reason": stop.name(),
    });
    if let Some(code) = code.and_then(registered) {
        event["code"] = json!(code);
    }
    if let Some(step) = step {
        event["step"] = json!(step);
    }
    with_scope(&mut event, scope);
    event
}

fn warning_event(warning: Warning, step: Option<&'static str>, scope: &Scope) -> Value {
    let mut event = json!({
        "severity": "WARNING",
        "message": "runnel_enrich_warning",
        "component": COMPONENT,
        "reason": warning.name(),
    });
    if let Some(step) = step {
        event["step"] = json!(step);
    }
    with_scope(&mut event, scope);
    event
}

fn ledger_entry_event(entry: &str, scope: &Scope) -> Value {
    let mut event = json!({
        "severity": "INFO",
        "message": "runnel_enrich_ledger_entry",
        "component": COMPONENT,
        "ledger_entry": entry,
    });
    with_scope(&mut event, scope);
    event
}

/// The one place this module prints.
fn print(event: &Value) {
    log::emit(event);
}

/// Reports that the command or the stage stopped, and remembers the first stop of the process.
/// `code` is the registered `ENR-*` code of the refusal, when it has one; `step` names where it
/// happened, as a closed token.
pub(crate) fn stopped(stop: Stop, code: Option<&str>, step: Option<&'static str>) {
    stopped_about(stop, code, step, &Concern::default());
}

/// [`stopped`] with what the stop concerns, as fields of the same line.
pub(crate) fn stopped_about(
    stop: Stop,
    code: Option<&str>,
    step: Option<&'static str>,
    concern: &Concern,
) {
    let event = {
        let mut scope = scope();
        scope.note(stop);
        let mut event = stopped_event(stop, code, step, &scope);
        concern.add_to(&mut event);
        event
    };
    print(&event);
}

/// Reports work that went on and needs a look. `step` names where, as a closed token.
pub(crate) fn warning(warning: Warning, step: Option<&'static str>) {
    let event = warning_event(warning, step, &scope());
    print(&event);
}

/// Reports the ledger entry of this run: the name `runnel-enrich ledger release --entry` takes if the
/// run dies with reservations held. The entry is a random identifier of the run, not a secret.
pub(crate) fn ledger_entry(entry: &str) {
    let event = ledger_entry_event(entry, &scope());
    print(&event);
}
