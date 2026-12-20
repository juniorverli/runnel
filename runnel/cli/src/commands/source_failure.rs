//! Preserve runtime causes until a source operation reaches its output boundary.
use runnel_core::execution::{ExecutionError, SourceHttpDiagnostic};

#[derive(Debug)]
pub(crate) enum SourceOperationError {
    Preflight(String),
    Validation(runnel_core::ValidationFailure),
    Runtime(ExecutionError),
}

impl SourceOperationError {
    pub(crate) fn http_error(&self) -> Option<&SourceHttpDiagnostic> {
        match self {
            Self::Runtime(error) => error.source_http_diagnostic(),
            Self::Preflight(_) => None,
            Self::Validation(failure) => failure.source_http_diagnostic(),
        }
    }

    pub(crate) fn code(&self) -> String {
        match self {
            Self::Runtime(error) => error.code().to_owned(),
            _ => {
                // The text is `CODE`, or `CODE: detail` when a cause carries context. The colon
                // separates the two and is not part of the code.
                let text = self.to_string();
                text.split_whitespace()
                    .next()
                    .map(|first| first.trim_end_matches(':'))
                    .filter(|code| !code.is_empty())
                    .unwrap_or("RNL-EXECUTION-UNKNOWN")
                    .to_owned()
            }
        }
    }

    /// The failure as a text error on standard error: its text, the registry action of its code
    /// under it, and the line that names `runnel explain`. The JSON forms do not carry these lines.
    pub(crate) fn stderr_text(&self) -> String {
        match self {
            Self::Validation(failure) => failure.stderr_text(),
            _ => runnel_core::diagnostic_stderr_text([(self.code().as_str(), self.to_string())]),
        }
    }

    pub(crate) fn json(&self, message_key: &str) -> serde_json::Value {
        let mut value = serde_json::json!({message_key: self.to_string()});
        if let Some(diagnostic) = self.http_error() {
            value["http_error"] = serde_json::json!(diagnostic);
        }
        value
    }

    pub(crate) fn structured_json(&self) -> serde_json::Value {
        let mut value = serde_json::json!({
            "code": self.code(),
            "message": self.to_string(),
        });
        if let Some(diagnostic) = self.http_error() {
            value["http_error"] = serde_json::json!(diagnostic);
        }
        runnel_core::diagnostic_registry::with_hint(value)
    }
}

impl From<String> for SourceOperationError {
    fn from(message: String) -> Self {
        Self::Preflight(message)
    }
}

impl From<&str> for SourceOperationError {
    fn from(message: &str) -> Self {
        Self::Preflight(message.to_owned())
    }
}

impl From<ExecutionError> for SourceOperationError {
    fn from(error: ExecutionError) -> Self {
        Self::Runtime(error)
    }
}

impl From<runnel_core::ValidationFailure> for SourceOperationError {
    fn from(failure: runnel_core::ValidationFailure) -> Self {
        Self::Validation(failure)
    }
}

impl std::fmt::Display for SourceOperationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Preflight(message) => formatter.write_str(message),
            Self::Runtime(error) => error.fmt(formatter),
            Self::Validation(failure) => failure.fmt(formatter),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/source_failure/tests.rs"]
mod tests;
