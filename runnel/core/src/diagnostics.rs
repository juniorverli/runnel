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

/// The command that prints what a registered code means: the hint of a text error spells it.
pub const EXPLAIN_COMMAND: &str = "runnel explain";

/// The line that tells a reader of a text error how to read what a code means, for the end of the
/// error: `None` when none of `codes` is registered, because `explain` knows only registered codes.
/// One registered code is named in the line; several are named by the placeholder.
pub fn explain_line(codes: &[&str]) -> Option<String> {
    let mut registered: Vec<&str> = Vec::new();
    for code in codes.iter().copied() {
        if crate::diagnostic_registry::lookup(code).is_some() && !registered.contains(&code) {
            registered.push(code);
        }
    }
    match registered.as_slice() {
        [] => None,
        [code] => Some(format!(
            "Run `{EXPLAIN_COMMAND} {code}` for what this code means."
        )),
        _ => Some(format!(
            "Run `{EXPLAIN_COMMAND} <code>` for what a code above means."
        )),
    }
}

/// The lines a one-line text failure adds under the code it printed: the registry action of the
/// code when it has one, then [`explain_line`]. Nothing for a code that is not registered.
pub fn hint_lines(code: &str) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(action) = crate::diagnostic_registry::hint(code) {
        lines.push(format!("Action: {action}"));
    }
    lines.extend(explain_line(&[code]));
    lines
}

/// The text of diagnostics for standard error. Each item is a code and the text of its diagnostic as
/// it is printed (one or more lines). The text of an item is kept as it is, and the registry action
/// of its code follows it, indented, the first time the code appears. The last line is
/// [`explain_line`] over the codes. Standard output and every JSON form are not written from here.
pub fn stderr_text<'a>(rendered: impl IntoIterator<Item = (&'a str, String)>) -> String {
    let mut text = String::new();
    let mut codes: Vec<&str> = Vec::new();
    for (code, block) in rendered {
        text.push_str(&block);
        if !text.ends_with('\n') {
            text.push('\n');
        }
        if !codes.contains(&code) {
            codes.push(code);
            if let Some(action) = crate::diagnostic_registry::hint(code) {
                text.push_str("  Action: ");
                text.push_str(action);
                text.push('\n');
            }
        }
    }
    if let Some(line) = explain_line(&codes) {
        text.push_str(&line);
        text.push('\n');
    }
    text
}

/// [`stderr_text`] over a text of lines that are already rendered, as when only the text of a
/// failure reaches the printer. The first word of each line, without a trailing colon, is the code
/// of that line; a line that starts with anything else adds no action.
pub fn stderr_text_of_lines(text: &str) -> String {
    stderr_text(text.lines().map(|line| {
        let code = line
            .split_whitespace()
            .next()
            .map_or("", |word| word.trim_end_matches(':'));
        (code, format!("{line}\n"))
    }))
}

#[derive(Debug)]
pub struct ValidationFailure(pub Vec<Diagnostic>);

impl ValidationFailure {
    pub fn source_http_diagnostic(&self) -> Option<&crate::execution::SourceHttpDiagnostic> {
        self.0
            .iter()
            .find_map(|diagnostic| diagnostic.http_error.as_ref())
    }

    /// The failure as a text error on standard error: the text of [`std::fmt::Display`] with the
    /// registry action of each code under its first line, and the line that names `explain` at the
    /// end. The `Display` text itself, which JSON forms and messages also carry, does not change.
    pub fn stderr_text(&self) -> String {
        stderr_text(self.0.iter().map(|diagnostic| {
            let mut block = format!("{}\n", diagnostic.line());
            if let Some(http_error) = &diagnostic.http_error {
                block.push_str(&http_error.to_string());
                block.push('\n');
            }
            (diagnostic.code, block)
        }))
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
