//! The diagnostic of a Runnel Enrich check, and the registry of the `ENR-*` codes.
//!
//! The registry is `registry/diagnostics.tsv`: one row per code with `code`, `family`, `crate`,
//! `summary` and `action`, separated by tabs. `tests/diagnostic_registry.rs` keeps it in step with
//! the source in both directions.

use std::sync::OnceLock;

use serde::Serialize;
use serde::ser::SerializeStruct;

const HEADER: &str = "code\tfamily\tcrate\tsummary\taction";
const SOURCE: &str = include_str!("../registry/diagnostics.tsv");

/// One finding: a registered code, the document it is in (`connection` or `taxonomy`), the JSON
/// pointer of the value, a fixed message and, where it helps, a bounded line that names the value
/// that failed. The detail never holds a secret: the documents hold none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: &'static str,
    pub document: &'static str,
    pub path: String,
    pub message: &'static str,
    pub detail: Option<String>,
}

impl Serialize for Diagnostic {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let hint = lookup(self.code)
            .map(|entry| entry.action.as_str())
            .filter(|action| !action.is_empty());
        let fields = 4 + usize::from(self.detail.is_some()) + usize::from(hint.is_some());
        let mut diagnostic = serializer.serialize_struct("Diagnostic", fields)?;
        diagnostic.serialize_field("code", self.code)?;
        diagnostic.serialize_field("document", self.document)?;
        diagnostic.serialize_field("path", &self.path)?;
        diagnostic.serialize_field("message", self.message)?;
        if let Some(detail) = &self.detail {
            diagnostic.serialize_field("detail", detail)?;
        }
        if let Some(hint) = hint {
            diagnostic.serialize_field("hint", hint)?;
        }
        diagnostic.end()
    }
}

impl Diagnostic {
    pub fn new(
        code: &'static str,
        document: &'static str,
        path: impl Into<String>,
        message: &'static str,
    ) -> Self {
        Self {
            code,
            document,
            path: path.into(),
            message,
            detail: None,
        }
    }

    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(bounded(&detail.into()));
        self
    }
}

impl std::fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} [{}] {} at {}",
            self.code, self.document, self.message, self.path
        )?;
        if let Some(detail) = &self.detail {
            write!(f, " ({detail})")?;
        }
        Ok(())
    }
}

/// The longest `detail`, in bytes.
const MAX_DETAIL_BYTES: usize = 256;

/// `text` with control characters as spaces, cut at a character boundary.
fn bounded(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        let c = if c.is_control() { ' ' } else { c };
        if out.len() + c.len_utf8() > MAX_DETAIL_BYTES {
            break;
        }
        out.push(c);
    }
    out
}

/// One registered code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub code: String,
    pub family: String,
    pub krate: String,
    pub summary: String,
    pub action: String,
}

static REGISTRY: OnceLock<Vec<Entry>> = OnceLock::new();

/// Every registered code, sorted by code. A malformed row panics with its line.
pub fn registry() -> &'static [Entry] {
    REGISTRY.get_or_init(|| {
        let mut entries = Vec::new();
        for (index, line) in SOURCE.lines().enumerate() {
            if line.is_empty() || line.starts_with('#') || line == HEADER {
                continue;
            }
            let fields: Vec<&str> = line.split('\t').collect();
            assert!(
                fields.len() == 5,
                "diagnostics.tsv:{}: expected 5 tab-separated fields, found {}",
                index + 1,
                fields.len()
            );
            entries.push(Entry {
                code: fields[0].to_owned(),
                family: fields[1].to_owned(),
                krate: fields[2].to_owned(),
                summary: fields[3].to_owned(),
                action: fields[4].to_owned(),
            });
        }
        entries.sort_by(|a, b| a.code.cmp(&b.code));
        entries
    })
}

/// The row for `code`, if one is registered.
pub fn lookup(code: &str) -> Option<&'static Entry> {
    let entries = registry();
    entries
        .binary_search_by(|entry| entry.code.as_str().cmp(code))
        .ok()
        .map(|index| &entries[index])
}
