//! What an edit of a manifest changed about a stream's stored cursor, said in the operator's words.
//!
//! A stored checkpoint carries the cursor meaning it was written under (see
//! `execution::cursor_meaning`). Comparing it with the current meaning answers three questions:
//! whether the stored value still means the same (the run resumes), which part of the meaning
//! changed when it does not, and what the run did about it. A changed meaning never stops a
//! stream: when the stored value reads under the current cursor the stream continues from it, and
//! otherwise it starts again from its configured start. Either way the diagnostic names what
//! changed and what the operator can do, and no row already written is touched.
//!
//! The notes below reach the tool that started the run on the thread that ran it, as the schema
//! drift notes do: the warning is a diagnostic printed with the others, and the two events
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

/// What a run did about a stored cursor whose meaning changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorOutcome {
    /// The stored value reads under the current cursor: the stream goes on from it.
    Continued,
    /// The stored value does not read: the stream starts again from its configured start.
    Restarted,
    /// The stored cursor belongs to another source (`source_identity`): the run does not use it.
    Refused,
}

impl CursorOutcome {
    fn word(self) -> &'static str {
        match self {
            Self::Continued => "continued",
            Self::Restarted => "restarted",
            Self::Refused => "refused",
        }
    }
}

/// What the operator can do after the cursor of a stream changed, by what the run did. Every
/// command is written without a value.
fn action(outcome: CursorOutcome) -> String {
    let reset =
        "runnel state reset --pipeline <pipeline.yaml> --stream-key <stream> --confirm <stream>";
    match outcome {
        CursorOutcome::Continued => format!(
            "Records that lie before the stored position under the old setting and after it under the new one were not read under either. To cover that window, run runnel repair plan --pipeline <pipeline.yaml> --stream <stream> --from <instant> --to <instant> for the range just before the stored cursor, or set a lookback that covers it. To read the whole stream again, run {reset}. The cursor this one replaced stays in the stream's state until the next change of the cursor: runnel state show prints it as the previous cursor, and runnel state reset discards it. To go back, restore the earlier setting."
        ),
        CursorOutcome::Restarted => format!(
            "Nothing written was removed. To go back to the earlier setting, restore it. The cursor this one replaced stays in the stream's state until the next change of the cursor: runnel state show prints it as the previous cursor, and runnel state reset discards it. To clear the stream's state by hand, run {reset}. To read from another date, set start."
        ),
        CursorOutcome::Refused => format!(
            "Restore the earlier source_identity, or run {reset} to start the stream again."
        ),
    }
}

/// The names of the parts that changed, for the event: closed words, never a value.
fn part_names(parts: &[Change]) -> Vec<&'static str> {
    if parts.is_empty() {
        vec!["cursor"]
    } else {
        parts.iter().map(|change| change.part).collect()
    }
}

/// The parts of the cursor meaning that changed between the two identities, when both record one.
pub fn changed_parts(stored: &CursorIdentity, current: &CursorIdentity) -> Option<Vec<Change>> {
    match (&stored.cursor_meaning, &current.cursor_meaning) {
        (Some(stored), Some(current)) => Some(changes(stored, current)),
        _ => None,
    }
}

/// Note what a run did about the cursor of `stream`, whose meaning changed since `stored` was
/// written, for the tool that started the run, on this thread: a warning that names what changed
/// and what the run did, and, unless the run was refused, the definition-change event. Nothing
/// about a value is in it: the parts are field, kind and format names and a setting.
/// `restarted_partitions` counts the stored partition values that did not read and start again
/// while the others continue.
pub fn note_cursor_change(
    stream: &str,
    stored: &CursorIdentity,
    current: &CursorIdentity,
    outcome: CursorOutcome,
    restarted_partitions: usize,
) {
    let parts = changed_parts(stored, current).unwrap_or_default();
    let (what, field) = if parts.is_empty() {
        (
            "its committed state was written for another cursor definition, and the state does not record which part changed".to_owned(),
            "cursor".to_owned(),
        )
    } else {
        let listed = parts
            .iter()
            .map(|change| format!("{} ({} -> {})", change.part, change.before, change.after))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!("the meaning of its stored cursor changed: {listed}"),
            parts[0].part.replace(' ', "_"),
        )
    };
    let result = match outcome {
        CursorOutcome::Continued => {
            let mut text = "The stored value still reads under the new cursor, so the run continued from it. Nothing already written was changed.".to_owned();
            if restarted_partitions > 0 {
                text.push_str(&format!(
                    " {restarted_partitions} partition(s) whose stored value does not read start again from the configured start."
                ));
            }
            text
        }
        CursorOutcome::Restarted => "The stored value does not read under the new cursor, so the stream started again from its configured start. Rows already written stay as they are and may be written again.".to_owned(),
        CursorOutcome::Refused => "The stored cursor belongs to another source_identity, so the run does not resume from it.".to_owned(),
    };
    crate::schema_drift::note_diagnostic(DriftDiagnostic {
        code: CODE.to_owned(),
        class: "cursor_identity".to_owned(),
        stream: stream.to_owned(),
        field,
        old_type: parts.first().map(|change| change.before.clone()),
        new_type: parts.first().map(|change| change.after.clone()),
        outcome: outcome.word().to_owned(),
        message: format!("Stream {stream}: {what}. {result}"),
        action: action(outcome),
    });
    let cursor = match outcome {
        CursorOutcome::Continued => "changed_continued",
        CursorOutcome::Restarted => "changed_restarted",
        CursorOutcome::Refused => {
            #[cfg(feature = "otel")]
            crate::telemetry::definition_change("refused");
            return;
        }
    };
    push_changed(stream, stored, current, cursor, part_names(&parts));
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
    /// `unchanged`, `compatible` (only the value format changed and the new format reads the
    /// stored value), `changed_continued` (the cursor's meaning changed and the stored value
    /// reads) or `changed_restarted` (it changed and the stored value does not read).
    pub cursor: &'static str,
    /// What of the cursor's meaning changed, by the operator's names (`cursor field`,
    /// `cursor kind`, `cursor value format`, `cursor scope`, `start_offset`, `partitions`,
    /// `stream`, or `cursor` when the state does not record which part). Empty unless the cursor
    /// is `changed_continued` or `changed_restarted`.
    pub changed_parts: Vec<&'static str>,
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
    push_changed(stream, stored, current, cursor, Vec::new());
}

fn push_changed(
    stream: &str,
    stored: &CursorIdentity,
    current: &CursorIdentity,
    cursor: &'static str,
    changed_parts: Vec<&'static str>,
) {
    #[cfg(feature = "otel")]
    crate::telemetry::definition_change(cursor);
    NOTED.with(|noted| {
        noted.borrow_mut().changed.push(DefinitionChange {
            stream: stream.to_owned(),
            previous_version: stored.manifest_version.clone(),
            current_version: current.manifest_version.clone(),
            previous_digest: prefix(&stored.manifest_sha256),
            current_digest: prefix(&current.manifest_sha256),
            cursor,
            changed_parts,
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
