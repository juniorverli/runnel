//! Where a run that reads committed or listed objects stopped: the component (a source family, or a
//! tool's own finish step), the step inside it, and the error's registered code.
//!
//! A failed run's terminal outcome keeps one closed code (`execution_failed` for most errors), which
//! names no step. A component that knows its step notes it here, on the thread that runs it, and the
//! tool that started the run takes the note when the run ends and prints it beside the outcome. The
//! first note of a run wins: a source whose page the sink refused stops after the sink noted why.
//! Nothing here holds a value: the step is a closed label, and the code is the error's variant name
//! or its registered diagnostic code, never a record, path, URL or provider text.

use std::cell::RefCell;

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
}

impl std::fmt::Display for StepFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Failure: {} step={} code={}",
            self.component, self.step, self.code
        )
    }
}

thread_local! {
    static NOTED: RefCell<Option<StepFailure>> = const { RefCell::new(None) };
    static CURRENT_STEP: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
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
    NOTED.with(|noted| {
        let mut noted = noted.borrow_mut();
        if noted.is_none() {
            *noted = Some(StepFailure {
                component,
                step,
                code: code.into(),
            });
        }
    });
}

/// Notes that `component` stopped at `step` with `error`, unless the run already noted a failure.
pub fn note_failure(component: &'static str, step: &'static str, error: &ExecutionError) {
    note_code(component, step, failure_code(error));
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
    NOTED.with(|noted| noted.borrow_mut().take())
}

/// Fallback when a run failed without a component noting its step.
pub fn unrecorded(error_code: Option<&str>) -> StepFailure {
    StepFailure {
        component: "run",
        step: "unrecorded",
        code: error_code.unwrap_or("execution_failed").to_owned(),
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
