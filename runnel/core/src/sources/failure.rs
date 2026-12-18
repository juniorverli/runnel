//! Where a run that reads committed or listed objects stopped: the component (a source family, or a
//! tool's own finish step), the step inside it, and the error's registered code.
//!
//! A failed run's terminal outcome keeps one closed code (`execution_failed` for most errors), which
//! names no step. A component that knows its step notes it here, on the thread that runs it, and the
//! tool that started the run takes the note when the run ends and prints it beside the outcome. The
//! first note of a run wins: a source whose page the sink refused stops after the sink noted why.
//! Nothing here holds a value: the step is a closed label, and the code is the error's variant name
//! or its registered diagnostic code, never a record, path, URL or provider text. A raw-file landing
//! refusal adds its closed reason label and the key of its object below the stream directory (the
//! name the pipeline's own filename template gave it), and the key only when it is short printable
//! ASCII. A record the mapper refused adds where it stopped: the stream's name, the field's JSON
//! pointer and the record's ordinal in its stream, never the value.

use std::cell::RefCell;

use crate::destinations::signals::Reason;
use crate::execution::ExecutionError;

/// One noted failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepFailure {
    /// The component that stopped: a source family's adapter ID, or a tool's own stage.
    pub component: &'static str,
    /// The step inside the component, a closed label.
    pub step: &'static str,
    /// The error's code; see [`failure_code`].
    pub code: String,
    /// The closed label of the rule or the destination answer a raw-file landing refusal names
    /// (`sink_deadline`, `sink_storage`, `sink_client`, ...). `None` for every other failure.
    pub reason: Option<&'static str>,
    /// The key of the object that refusal names, below its stream directory. Held only when it is
    /// forwardable (see [`is_forwardable_file_key`]); `None` otherwise.
    pub file_key: Option<String>,
    /// The class of the store's answer (`rate_limited`, `server`, `timeout`, ...) when a raw-file
    /// landing refusal came from a sink that could tell; see [`crate::file_download::StorageClass`].
    /// `None` for every other failure.
    pub storage_class: Option<&'static str>,
    /// How many file workers of the page ended in an error, when a raw-file landing stopped the
    /// run: the note keeps the first error, this counts them all. `0` for every other failure.
    pub worker_errors: u32,
    /// Where the mapper refused a record; see [`note_record`]. `None` for every other failure.
    pub record: Option<RecordLocation>,
}

/// Where a record the mapper refused sits, with no value: the stream's name, the JSON pointer of
/// the field the refusal names (schema property names and array indices; empty when the whole
/// record is refused), and the record's zero-based ordinal in its stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordLocation {
    pub stream: String,
    pub field: String,
    pub ordinal: usize,
}

impl std::fmt::Display for StepFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Failure: {} step={} code={}",
            self.component, self.step, self.code
        )?;
        if let Some(record) = &self.record {
            write!(f, " stream={}", record.stream)?;
            if !record.field.is_empty() {
                write!(f, " field={}", record.field)?;
            }
            write!(f, " record={}", record.ordinal)?;
        }
        Ok(())
    }
}

thread_local! {
    static NOTED: RefCell<Option<StepFailure>> = const { RefCell::new(None) };
    static CURRENT_STEP: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
    /// What the file workers of the page that stopped the run said, until the failure is noted.
    static LANDING: std::cell::Cell<(Option<&'static str>, u32)> = const { std::cell::Cell::new((None, 0)) };
}

/// Keeps what a page's file workers said about their failure, for the note of the landing refusal
/// that stops the run: the class of the first worker's error and how many workers failed.
pub fn note_landing_workers(storage_class: Option<&'static str>, worker_errors: u32) {
    LANDING.with(|landing| landing.set((storage_class, worker_errors)));
}

/// Updates the active step on this thread for [`with_step`] callers that span submodules.
pub fn set_step(step: &'static str) {
    CURRENT_STEP.with(|current| current.set(step));
}

/// The code of `error` with no value in it: its registered diagnostic code
/// (`RNL-EXECUTION-SINK`). An HTTP failure keeps only its class.
pub fn failure_code(error: &ExecutionError) -> String {
    error.code().to_owned()
}

/// The code of a commit-protocol `error` with no value, path, or provider text.
pub fn commit_failure_code(error: &crate::commit::CommitError) -> String {
    error.code().to_owned()
}

/// Notes that `component` stopped at `step` with `code`, unless the run already noted a failure.
pub fn note_code(component: &'static str, step: &'static str, code: impl Into<String>) {
    note(component, step, code.into(), None, None, (None, 0));
}

/// Notes that `component` stopped at `step` with `code`, and the closed `reason` class of the
/// refusal (see [`super::failure_class::DATABASE_CLASSES`]), unless the run already noted a
/// failure. The terminal event carries the class as `reason`.
pub fn note_code_reason(
    component: &'static str,
    step: &'static str,
    code: impl Into<String>,
    reason: &'static str,
) {
    note(component, step, code.into(), Some(reason), None, (None, 0));
}

/// The closed reason of an HTTP answer with `status` that is not a success: the label of one of
/// [`Reason`], never the answer's text.
#[must_use]
pub const fn answer_reason(status: u16) -> &'static str {
    Reason::of_status(status).as_str()
}

/// The closed reason of an error the HTTP port returned instead of an answer, or `None` for a
/// cancellation, which the run reports under its own code.
#[must_use]
pub fn port_error_reason(error: &ExecutionError) -> Option<&'static str> {
    match error {
        ExecutionError::Cancelled => None,
        ExecutionError::Deadline => Some("timeout"),
        _ => Some("transport"),
    }
}

/// Notes that destination `component` stopped at `step` for the closed `reason` class, unless the
/// run already noted a failure. A `reason` that is not the label of a [`Reason`] is noted as
/// `other`, so nothing but a closed label reaches the run's terminal event. The code is the
/// registered execution code of the class (`RNL-EXECUTION-RESPONSE`, `RNL-EXECUTION-SECRET`, and
/// `RNL-EXECUTION-SINK` for the rest); it holds no value, path or provider text.
pub fn note_reason(component: &'static str, step: &'static str, reason: &'static str) {
    let reason = Reason::of_label(reason).unwrap_or(Reason::Other);
    let code = match reason {
        Reason::ResponseInvalid => ExecutionError::Response.code(),
        Reason::SecretUnavailable => ExecutionError::Secret.code(),
        _ => ExecutionError::Sink.code(),
    };
    note(
        component,
        step,
        code.to_owned(),
        Some(reason.as_str()),
        None,
        (None, 0),
    );
}

fn note(
    component: &'static str,
    step: &'static str,
    code: String,
    reason: Option<&'static str>,
    file_key: Option<String>,
    (storage_class, worker_errors): (Option<&'static str>, u32),
) {
    NOTED.with(|noted| {
        let mut noted = noted.borrow_mut();
        if noted.is_none() {
            *noted = Some(StepFailure {
                component,
                step,
                code,
                reason,
                file_key,
                storage_class,
                worker_errors,
                record: None,
            });
        }
    });
}

/// Adds where `error` refused a record to the failure this run noted for it: the name of the
/// stream, the pointer of the field and the record's ordinal. Nothing is added when `error` is not
/// a mapping refusal, when nothing was noted, when the note names another failure, or when the
/// stream's name or the pointer is not short printable ASCII (see [`is_forwardable_file_key`]);
/// a pointer that is not is left out and the rest is kept. `stream` is the name of the stream the
/// refusal's stream index selects.
pub fn note_record(stream: &str, error: &ExecutionError) {
    let ExecutionError::Mapping(mapping) = error.primary_error() else {
        return;
    };
    if !is_forwardable_file_key(stream) {
        return;
    }
    let field = Some(mapping.path())
        .filter(|path| is_forwardable_file_key(path))
        .unwrap_or_default();
    NOTED.with(|noted| {
        if let Some(failure) = noted.borrow_mut().as_mut()
            && failure.code == mapping.code()
            && failure.record.is_none()
        {
            failure.record = Some(RecordLocation {
                stream: stream.to_owned(),
                field: field.to_owned(),
                ordinal: mapping.record_index(),
            });
        }
    });
}

/// Notes that `component` stopped at `step` with `error`, unless the run already noted a failure.
/// A raw-file landing refusal also notes its closed reason and the key of its object, the way the
/// step is noted, so the run's terminal event can say which call failed and for which file.
pub fn note_failure(component: &'static str, step: &'static str, error: &ExecutionError) {
    let (reason, file_key, workers) = match error.primary_error() {
        ExecutionError::FileLanding(fault) => (
            Some(fault.reason).filter(|reason| is_safe_token(reason)),
            fault
                .key
                .as_deref()
                .filter(|key| is_forwardable_file_key(key))
                .map(str::to_owned),
            LANDING.with(std::cell::Cell::get),
        ),
        _ => (None, None, (None, 0)),
    };
    note(
        component,
        step,
        failure_code(error),
        reason,
        file_key,
        workers,
    );
}

/// Notes that `component` stopped at `step` with commit `error`, unless the run already noted a
/// failure.
pub fn note_commit_failure(
    component: &'static str,
    step: &'static str,
    error: &crate::commit::CommitError,
) {
    note_code(component, step, commit_failure_code(error));
}

/// The failure this thread noted since the last take, taken. A tool takes it before a run starts,
/// so a note never outlives its run, and again when the run ends.
pub fn take_failure() -> Option<StepFailure> {
    LANDING.with(|landing| landing.set((None, 0)));
    NOTED.with(|noted| noted.borrow_mut().take())
}

/// Fallback when a run failed without a component noting its step.
pub fn unrecorded(error_code: Option<&str>) -> StepFailure {
    StepFailure {
        component: "run",
        step: "unrecorded",
        code: error_code.unwrap_or("execution_failed").to_owned(),
        reason: None,
        file_key: None,
        storage_class: None,
        worker_errors: 0,
        record: None,
    }
}

/// Whether `token` is a safe closed identifier or code (`[A-Za-z0-9_-]`, 1..=128 bytes) suitable
/// for forwarding in structured logs without risking free text, URLs, or record values.
pub fn is_safe_token(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= 128
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// The longest file key a log event carries, in bytes.
pub const FILE_KEY_MAX_BYTES: usize = 256;

/// Whether `key`, the name of a landed object below its stream directory, may be forwarded in a
/// structured log: 1 to [`FILE_KEY_MAX_BYTES`] bytes, every byte printable ASCII (space to `~`), so
/// no control character, line break or non-ASCII text reaches a log.
pub fn is_forwardable_file_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= FILE_KEY_MAX_BYTES
        && key.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

/// Runs `body`, which tracks its current step in the cell it is given (or via [`set_step`]), and
/// notes the step it failed in. `first` is the step before `body` sets any.
pub fn with_step<T>(
    component: &'static str,
    first: &'static str,
    body: impl FnOnce(&std::cell::Cell<&'static str>) -> Result<T, ExecutionError>,
) -> Result<T, ExecutionError> {
    let previous = CURRENT_STEP.with(|current| current.replace(first));
    let step = std::cell::Cell::new(first);
    let result = body(&step);
    let active = CURRENT_STEP.with(|current| current.replace(previous));
    if let Err(error) = &result {
        let label = if step.get() != first {
            step.get()
        } else if !active.is_empty() {
            active
        } else {
            first
        };
        note_failure(component, label, error);
    }
    result
}

/// Runs `body`, tracking its current step and noting any [`crate::commit::CommitError`].
pub fn with_commit_step<T>(
    component: &'static str,
    first: &'static str,
    body: impl FnOnce(&std::cell::Cell<&'static str>) -> Result<T, crate::commit::CommitError>,
) -> Result<T, crate::commit::CommitError> {
    let step = std::cell::Cell::new(first);
    body(&step).inspect_err(|error| note_commit_failure(component, step.get(), error))
}

#[cfg(test)]
#[path = "../../tests/unit/sources/failure/tests.rs"]
mod tests;
