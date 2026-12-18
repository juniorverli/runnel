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

/// One finding: a registered code, the document it is in (`pipeline` or `taxonomy`), the JSON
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

/// What a message or a hint writes for the id of the stage whose key it names.
const STAGE_MARK: &str = "<stage>";

/// The keys of a stage, which are never a stage's id: a pointer `/enrich/<key>` is in no stage.
const STAGE_KEYS: [&str; 15] = [
    "stream",
    "input",
    "output",
    "skip",
    "only",
    "recency",
    "allow_input",
    "mode",
    "batch",
    "audio",
    "model",
    "rate",
    "budget",
    "limits",
    "outputs",
];

/// The id of the stage a pointer is in: the second segment of `/enrich/<stage>/...`.
pub fn stage_of_path(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("/enrich/")?;
    let id = rest.split('/').next().unwrap_or_default();
    let known = !id.is_empty()
        && !STAGE_KEYS.contains(&id)
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    known.then_some(id)
}

/// The most distinct messages [`Diagnostic::in_stage`] keeps for the life of the process.
const MAX_STAGE_MESSAGES: usize = 1024;

/// `text` with the stage mark replaced by `stage`, as the `&'static str` a [`Diagnostic`] carries.
/// The texts are interned, so a failure that repeats adds nothing; past the limit the text keeps its
/// mark.
fn named(text: &'static str, stage: &str) -> &'static str {
    use std::collections::BTreeSet;
    use std::sync::{Mutex, PoisonError};
    static POOL: Mutex<BTreeSet<&'static str>> = Mutex::new(BTreeSet::new());
    let filled = text.replace(STAGE_MARK, stage);
    let mut pool = POOL.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(known) = pool.get(filled.as_str()) {
        return known;
    }
    if pool.len() >= MAX_STAGE_MESSAGES {
        return text;
    }
    let leaked: &'static str = Box::leak(filled.into_boxed_str());
    pool.insert(leaked);
    leaked
}

impl Serialize for Diagnostic {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let hint = lookup(self.code)
            .map(|entry| entry.action.as_str())
            .filter(|action| !action.is_empty())
            .map(|action| match stage_of_path(&self.path) {
                Some(stage) => action.replace(STAGE_MARK, stage),
                None => action.to_owned(),
            });
        let fields = 4 + usize::from(self.detail.is_some()) + usize::from(hint.is_some());
        let mut diagnostic = serializer.serialize_struct("Diagnostic", fields)?;
        diagnostic.serialize_field("code", self.code)?;
        diagnostic.serialize_field("document", self.document)?;
        diagnostic.serialize_field("path", &self.path)?;
        diagnostic.serialize_field("message", self.message)?;
        if let Some(detail) = &self.detail {
            diagnostic.serialize_field("detail", detail)?;
        }
        if let Some(hint) = &hint {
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

    /// The diagnostic with the stage mark of its message and detail replaced by `stage`: a key the
    /// message names is then the one the person writes in the Pipeline document,
    /// `enrich.<stage>.model.pricing` and the like.
    #[must_use]
    pub fn in_stage(mut self, stage: &str) -> Self {
        if self.message.contains(STAGE_MARK) {
            self.message = named(self.message, stage);
        }
        if let Some(detail) = &self.detail {
            self.detail = Some(detail.replace(STAGE_MARK, stage));
        }
        self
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
