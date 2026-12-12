//! Safe, structured diagnostics every validation stage reports.

use serde::ser::SerializeStruct;

#[derive(Clone, Debug)]
pub struct Diagnostic {
    pub code: &'static str,
    pub document: &'static str,
    pub path: String,
    pub message: &'static str,
    pub http_error: Option<crate::execution::SourceHttpDiagnostic>,
}

impl serde::Serialize for Diagnostic {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let hint = crate::diagnostic_registry::hint(self.code);
        let fields = 4 + usize::from(self.http_error.is_some()) + usize::from(hint.is_some());
        let mut diagnostic = serializer.serialize_struct("Diagnostic", fields)?;
        diagnostic.serialize_field("code", self.code)?;
        diagnostic.serialize_field("document", self.document)?;
        diagnostic.serialize_field("path", &self.path)?;
        diagnostic.serialize_field("message", self.message)?;
        if let Some(error) = &self.http_error {
            diagnostic.serialize_field("http_error", error)?;
        }
        if let Some(hint) = hint {
            diagnostic.serialize_field("hint", hint)?;
        }
        diagnostic.end()
    }
}

impl Diagnostic {
    /// The diagnostic as one line of text: `<code> [<document>] <message> at <path>`. The path is
    /// a JSON Pointer (RFC 6901); the empty pointer is the whole document, and then the line ends
    /// at the message.
    pub fn line(&self) -> String {
        text_line(self.code, self.document, self.message, &self.path)
    }
}

/// A message built at run time, as the `&'static str` a [`Diagnostic`] carries.
///
/// The value check names the property, the rule and its bound in each message, which no literal can
/// hold. The texts are interned, so a load that fails the same way again adds nothing, and at most
/// [`MAX_DYNAMIC_MESSAGES`] distinct texts are kept for the life of the process; past that the
/// generic text of the rule is used.
pub fn dynamic_message(text: String, generic: &'static str) -> &'static str {
    use std::collections::BTreeSet;
    use std::sync::{Mutex, PoisonError};
    static POOL: Mutex<BTreeSet<&'static str>> = Mutex::new(BTreeSet::new());
    let mut pool = POOL.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(known) = pool.get(text.as_str()) {
        return known;
    }
    if pool.len() >= MAX_DYNAMIC_MESSAGES {
        return generic;
    }
    let leaked: &'static str = Box::leak(text.into_boxed_str());
    pool.insert(leaked);
    leaked
}

/// How many distinct run-time messages [`dynamic_message`] keeps.
pub const MAX_DYNAMIC_MESSAGES: usize = 4096;

/// The text line of a diagnostic whose parts are already strings; see [`Diagnostic::line`].
pub fn text_line(code: &str, document: &str, message: &str, path: &str) -> String {
    if path.is_empty() {
        format!("{code} [{document}] {message}")
    } else {
        format!("{code} [{document}] {message} at {path}")
    }
}

#[derive(Debug)]
pub struct ValidationFailure(pub Vec<Diagnostic>);

impl ValidationFailure {
    pub fn source_http_diagnostic(&self) -> Option<&crate::execution::SourceHttpDiagnostic> {
        self.0
            .iter()
            .find_map(|diagnostic| diagnostic.http_error.as_ref())
    }
}

impl std::fmt::Display for ValidationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for diagnostic in &self.0 {
            writeln!(f, "{}", diagnostic.line())?;
            if let Some(http_error) = &diagnostic.http_error {
                writeln!(f, "{http_error}")?;
            }
        }
        Ok(())
    }
}

impl std::error::Error for ValidationFailure {}

pub fn diagnostic(
    code: &'static str,
    document: &'static str,
    path: impl Into<String>,
    message: &'static str,
) -> Diagnostic {
    Diagnostic {
        code,
        document,
        path: path.into(),
        message,
        http_error: None,
    }
}
