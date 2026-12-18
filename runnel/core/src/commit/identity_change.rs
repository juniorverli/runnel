//! What an edit of a manifest changed about a stream's stored cursor, said in the operator's words.
//!
//! A stored checkpoint carries the cursor meaning it was written under (see
//! `execution::cursor_meaning`). Comparing it with the current meaning answers three questions:
//! whether the stored value still means the same (the run resumes), whether only the format it is
//! written in changed (the run resumes when the new format reads the stored value), and, when it
//! does not, which part changed, so the refusal names it and the command that clears it.
//!
//! The notes below reach the tool that started the run on the thread that ran it, as the schema
//! drift notes do: a refusal is a diagnostic printed with the others, and the two events
//! (`runnel_stream_definition_changed`, `runnel_state_identity_migrated`) are written once the run
//! ends.
use super::CursorIdentity;
use crate::schema_drift::DriftDiagnostic;
use serde_json::Value;
use std::cell::RefCell;

/// The code a refusal carries.
const CODE: &str = "RNL-STATE-IDENTITY-MISMATCH";

/// The meaning with the format of the stored value left out.
fn without_format(meaning: &Value) -> Value {
    let mut meaning = meaning.clone();
    if let Some(cursor) = meaning
        .get_mut("cursor")
        .and_then(|cursor| cursor.as_object_mut())
    {
        cursor.remove("format");
    }
    meaning
}

/// Whether two meanings differ in the format of the stored value and in nothing else.
pub fn format_only(stored: &Value, current: &Value) -> bool {
    stored != current && without_format(stored) == without_format(current)
}

/// One part of the cursor meaning that changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    /// The name the operator reads: `cursor field`, `cursor kind`, `cursor value format`,
    /// `cursor scope`, `start_offset`, `partitions`, `stream`.
    pub part: &'static str,
    pub before: String,
    pub after: String,
}

fn text(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "none".to_owned(),
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    }
}

/// The partition scheme as a short sentence: the fields the partitions fill, and where they come
/// from. Never a partition value.
fn scheme(meaning: &Value) -> String {
    let Some(routers) = meaning.get("partitions").and_then(Value::as_array) else {
        return "none".to_owned();
    };
    routers
        .iter()
        .map(|router| {
            let source = router.get("router").and_then(Value::as_str).unwrap_or("?");
            let field = router.get("field").and_then(Value::as_str).unwrap_or("?");
            let mut line = format!("{field} ({source}");
            if let Some(key) = router.get("key").and_then(Value::as_str) {
                line.push_str(&format!(", key {key}"));
            }
            if let Some(parents) = router.get("parents").and_then(Value::as_array) {
                let names: Vec<&str> = parents.iter().filter_map(Value::as_str).collect();
                line.push_str(&format!(", from {}", names.join(" + ")));
            }
            if let Some(size) = router.get("group_size") {
                line.push_str(&format!(", groups of {size}"));
            }
            if router.get("incremental_dependency") == Some(&Value::Bool(true)) {
                line.push_str(", incremental_dependency");
            }
            line.push(')');
            line
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The parts of the stored meaning that the current one no longer matches, in a fixed order.
pub fn changes(stored: &Value, current: &Value) -> Vec<Change> {
    let mut found = Vec::new();
    let mut push = |part: &'static str, before: String, after: String| {
        if before != after {
            found.push(Change {
                part,
                before,
                after,
            });
        }
    };
    push(
        "stream",
        text(stored.get("stream")),
        text(current.get("stream")),
    );
    let (old, new) = (stored.get("cursor"), current.get("cursor"));
    let field = |cursor: Option<&Value>, name: &str| text(cursor.and_then(|c| c.get(name)));
    push("cursor kind", field(old, "kind"), field(new, "kind"));
    push("cursor field", field(old, "field"), field(new, "field"));
    push(
        "cursor value format",
        field(old, "format"),
        field(new, "format"),
    );
    push("cursor scope", field(old, "scope"), field(new, "scope"));
    push(
        "start_offset",
        field(old, "start_offset"),
        field(new, "start_offset"),
    );
    push("partitions", scheme(stored), scheme(current));
    found
}

/// What the operator does about a refusal, by the part that changed.
fn action(parts: &[Change]) -> String {
    let reset = "Run runnel state reset --pipeline <pipeline.yaml> --stream-key <stream> --confirm <stream> to start the stream again, or restore the earlier setting.";
    if parts
        .iter()
        .all(|change| change.part == "cursor value format")
    {
        return format!(
            "Add the stored format to the cursor's read_formats so the stored value still reads, or set start to the date to read from. {reset}"
        );
    }
    format!("Restore the earlier setting, or set start to the value to read from. {reset}")
}

/// Note that `stream` cannot resume from `stored`, for the tool that started the run, on this
/// thread: a diagnostic that names what changed. Nothing about a value is in it.
pub fn note_refusal(stream: &str, stored: &CursorIdentity, current: &CursorIdentity) {
    let parts = match (&stored.cursor_meaning, &current.cursor_meaning) {
        (Some(stored), Some(current)) => changes(stored, current),
        _ => Vec::new(),
    };
    let (message, field) = if parts.is_empty() {
        (
            format!(
                "Stream {stream}: its committed state was written for another cursor definition, so the run does not resume from it. The state does not record which part changed."
            ),
            "cursor".to_owned(),
        )
    } else {
        let listed = parts
            .iter()
            .map(|change| format!("{} ({} -> {})", change.part, change.before, change.after))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!(
                "Stream {stream}: the meaning of its stored cursor changed: {listed}. The stored value would now be read another way, so the run does not resume from it."
            ),
            parts[0].part.replace(' ', "_"),
        )
    };
    crate::schema_drift::note_diagnostic(DriftDiagnostic {
        code: CODE.to_owned(),
        class: "cursor_identity".to_owned(),
        stream: stream.to_owned(),
        field,
        old_type: None,
        new_type: None,
        outcome: "refused".to_owned(),
        message,
        action: action(&parts),
    });
}

/// A stream whose definition differs from the one its state was written under, and which went on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DefinitionChange {
    pub stream: String,
    pub previous_version: String,
    pub current_version: String,
    /// The first twelve hex digits of each manifest digest.
    pub previous_digest: String,
    pub current_digest: String,
    /// `unchanged` or `compatible`.
    pub cursor: &'static str,
}

thread_local! {
    static NOTED: RefCell<Noted> = const { RefCell::new(Noted { changed: Vec::new(), migrated: Vec::new() }) };
}

struct Noted {
    changed: Vec<DefinitionChange>,
    migrated: Vec<String>,
}

fn prefix(digest: &str) -> String {
    digest.chars().take(12).collect()
}

/// Note that `stream` goes on from state written under another definition of it.
pub fn note_changed(stream: &str, stored: &CursorIdentity, current: &CursorIdentity) {
    let cursor = if stored.cursor_definition_sha256 == current.cursor_definition_sha256 {
        "unchanged"
    } else {
        "compatible"
    };
    NOTED.with(|noted| {
        noted.borrow_mut().changed.push(DefinitionChange {
            stream: stream.to_owned(),
            previous_version: stored.manifest_version.clone(),
            current_version: current.manifest_version.clone(),
            previous_digest: prefix(&stored.manifest_sha256),
            current_digest: prefix(&current.manifest_sha256),
            cursor,
        });
    });
}

/// Note that `stream`'s state was written in the form of 0.1.5 and earlier and was accepted once.
pub fn note_migrated(stream: &str) {
    NOTED.with(|noted| noted.borrow_mut().migrated.push(stream.to_owned()));
}

/// The streams that went on from another definition since the last take, taken.
pub fn take_changed() -> Vec<DefinitionChange> {
    NOTED.with(|noted| std::mem::take(&mut noted.borrow_mut().changed))
}

/// The streams whose old-form state was accepted since the last take, taken.
pub fn take_migrated() -> Vec<String> {
    NOTED.with(|noted| std::mem::take(&mut noted.borrow_mut().migrated))
}

#[cfg(test)]
#[path = "../../tests/unit/commit/identity_change/tests.rs"]
mod tests;
