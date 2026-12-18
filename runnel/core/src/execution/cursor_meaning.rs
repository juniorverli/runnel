//! The meaning of a stream's stored cursor, the only thing a resume is decided by.
//!
//! A checkpoint's value is read again by the next run, so the next run must read it the way the
//! last one wrote it. This module builds, in one place, the canonical document of what the value
//! means; its digest is `CursorIdentity::cursor_definition_sha256` and the document itself is kept
//! with the checkpoint (`CursorIdentity::cursor_meaning`) so the warning can name what changed.
//!
//! The document is built from the settings a manifest author writes (the native `incremental`
//! and `partitions` settings), read from the compiled stream, never from the internal component
//! graph, so renaming or reshaping that graph never changes it. Keys are written sorted when
//! digested and defaults are filled in, so writing a default out changes nothing.
//!
//! ```json
//! {
//!   "version": 1,
//!   "stream": "<stream key>",
//!   "cursor": {
//!     "kind": "datetime | incrementing | sync_token",
//!     "field": "<record field, or the field a streaming position is read from>",
//!     "format": "<how a datetime value is written>",      // datetime only
//!     "start_offset": 0,                                   // incrementing only
//!     "scope": "partition | stream"                        // partitioned streams only
//!   },
//!   "partitions": [                                        // absent when the stream has none
//!     { "router": "list | parent | parent_group", "field": "...",
//!       "key": "...", "parents": ["<stream key>"],         // parent routers
//!       "incremental_dependency": false,                   // parent
//!       "group_size": 0, "deduplicate": false }            // parent_group
//!   ]
//! }
//! ```
//!
//! What is deliberately not in it: how the next window is requested (`start`, `end`, `step`,
//! `lookback`, `granularity`, `start_param`, `end_param`, `inject_into`), the formats the value
//! may also be read in (`read_formats`), the values of a partition list, and everything about
//! authentication, requests, pagination, retries, rate limits, schemas and the manifest version.
//! None of them changes what a stored value means, so none of them changes a resume. A change of
//! what is in it never blocks the stream either: the run continues from the stored value when it
//! still reads, and starts again from the configured start when it does not
//! (`ExecutionPlan::continue_from`).
use super::cursor::{CursorKind, Partition};
use super::{ExecutionPlan, Stream};
use serde_json::{Value, json};

/// The version of the document, so a later change of its shape can be told from an edit.
const VERSION: u32 = 1;

/// One router as a document. `with_values` adds what the output of a partition depends on and a
/// stored cursor does not: the values of a list and the fields a parent copies into the slice.
fn router(partition: &Partition, stream_keys: &[String], with_values: bool) -> Value {
    let parents = |indices: Vec<usize>| -> Vec<&str> {
        indices
            .into_iter()
            .filter_map(|index| stream_keys.get(index).map(String::as_str))
            .collect()
    };
    let mut document = match partition {
        Partition::List { field, .. } => json!({"router": "list", "field": field}),
        Partition::Parent {
            key,
            field,
            incremental_dependency,
            ..
        } => json!({
            "router": "parent",
            "field": field,
            "key": key,
            "parents": parents(partition.parent_indices()),
            "incremental_dependency": incremental_dependency,
        }),
        Partition::ParentGrouped {
            key,
            field,
            group_size,
            deduplicate,
            ..
        } => json!({
            "router": "parent_group",
            "field": field,
            "key": key,
            "parents": parents(partition.parent_indices()),
            "group_size": group_size,
            "deduplicate": deduplicate,
        }),
        Partition::Product(_) => Value::Null,
    };
    if with_values {
        match partition {
            Partition::List { values, .. } => document["values"] = json!(values),
            Partition::Parent { extras, .. } | Partition::ParentGrouped { extras, .. } => {
                document["extra_fields"] = json!(extras);
            }
            Partition::Product(_) => {}
        }
    }
    document
}

fn meaning_of(stream: &Stream, stream_key: &str, stream_keys: &[String]) -> Value {
    let partitions = stream.partition.as_ref().map(|partition| {
        partition
            .routers()
            .into_iter()
            .map(|single| router(single, stream_keys, false))
            .collect::<Vec<_>>()
    });
    let cursor = stream.cursor.as_ref().map(|cursor| {
        let mut cursor_meaning = serde_json::Map::new();
        let kind = match cursor.kind {
            CursorKind::Datetime => "datetime",
            CursorKind::Incrementing => "incrementing",
            CursorKind::SyncToken => "sync_token",
        };
        cursor_meaning.insert("kind".to_owned(), json!(kind));
        // A streaming stream has no record field: its cursor is the position each message
        // carries, and the field that position is read from is what the operator can change.
        let field = if cursor.field.is_empty() {
            stream
                .streaming
                .as_ref()
                .and_then(|streaming| streaming.position_field())
                .unwrap_or_default()
        } else {
            cursor.field.clone()
        };
        cursor_meaning.insert("field".to_owned(), json!(field));
        if cursor.kind == CursorKind::Datetime {
            cursor_meaning.insert("format".to_owned(), json!(cursor.format));
        }
        if cursor.kind == CursorKind::Incrementing {
            // A whole number in the range of a JSON integer; a larger one is kept as its digits.
            let offset = i64::try_from(cursor.start_offset).map_or_else(
                |_| json!(cursor.start_offset.to_string()),
                |offset| json!(offset),
            );
            cursor_meaning.insert("start_offset".to_owned(), offset);
        }
        if partitions.is_some() {
            let scope = if cursor.global { "stream" } else { "partition" };
            cursor_meaning.insert("scope".to_owned(), json!(scope));
        }
        Value::Object(cursor_meaning)
    });
    let mut meaning = json!({"version": VERSION, "stream": stream_key});
    if let Some(cursor) = cursor {
        meaning["cursor"] = cursor;
    }
    if let Some(partitions) = partitions {
        meaning["partitions"] = Value::Array(partitions);
    }
    meaning
}

impl ExecutionPlan {
    /// The canonical cursor meaning of the stream at `index` (see the module). `None` for a plan
    /// that reads a registered source family, which records its own cursor description.
    pub(crate) fn cursor_meaning_of(&self, index: usize) -> Option<Value> {
        if self.source_document_plan.is_some() {
            return None;
        }
        let stream_key = self.available_stream_keys.get(index)?;
        // A stream that switches between a full read and an incremental one keeps its state under
        // the incremental definition.
        let stream = match self.delegated_incremental.get(&index) {
            Some(delegation) => &*delegation.incremental,
            None => self.streams.get(index)?,
        };
        Some(meaning_of(stream, stream_key, &self.available_stream_keys))
    }

    /// What the run does with the stored `checkpoint` of the stream at `index`: the checkpoint it
    /// continues from (possibly with the identity of the current cursor), or `None` when the
    /// stream starts again from its configured start. A changed cursor never stops the stream:
    ///
    /// - the meaning is the same (or a state written in the form of 0.1.5 and earlier, accepted
    ///   once): the run continues, and an edit of the definition that left the cursor alone is
    ///   noted, so the run's output says what changed;
    /// - the meaning changed and the stored value reads under the current cursor: the run
    ///   continues from it and says which part changed;
    /// - the meaning changed and the stored value does not read (or the kind of the cursor
    ///   changed, `kind_changed`): the stream starts again, and the run says so;
    /// - per partition, the same: a stored partition value that reads continues, one that does not
    ///   starts again from the start, and neither blocks the other.
    ///
    /// Only a change of `source_identity` alone is refused: the stored cursor then belongs to
    /// another source. Nothing is written here: the commit adds rows and replaces the checkpoint,
    /// and never removes, hides or supersedes a row already written.
    pub(super) fn continue_from(
        &self,
        index: usize,
        stream_key: &str,
        mut checkpoint: crate::commit::CursorCheckpoint,
        current: &crate::commit::CursorIdentity,
        kind_changed: bool,
    ) -> Result<Option<crate::commit::CursorCheckpoint>, crate::commit::CommitError> {
        use crate::commit::identity_change::{self, CursorOutcome};
        let stored = checkpoint.identity.clone();
        if !kind_changed {
            if stored.cursor_definition_sha256 == current.cursor_definition_sha256 {
                if stored.manifest_sha256 != current.manifest_sha256
                    || stored.manifest_version != current.manifest_version
                {
                    identity_change::note_changed(stream_key, &stored, current);
                }
                return Ok(Some(checkpoint));
            }
            if current.accepts.as_deref() == Some(stored.cursor_definition_sha256.as_str()) {
                identity_change::note_migrated(stream_key);
                return Ok(Some(checkpoint));
            }
            // The meaning is the same and the digests differ: the label of the source changed.
            if identity_change::changed_parts(&stored, current)
                .is_some_and(|parts| parts.is_empty())
            {
                identity_change::note_cursor_change(
                    stream_key,
                    &stored,
                    current,
                    CursorOutcome::Refused,
                    0,
                );
                return Err(crate::commit::CommitError::CursorIdentityMismatch);
            }
        }
        let readable = if kind_changed {
            None
        } else {
            self.readable_stored_value(index, &checkpoint)
        };
        let Some((value, restarted_partitions)) = readable else {
            identity_change::note_cursor_change(
                stream_key,
                &stored,
                current,
                CursorOutcome::Restarted,
                0,
            );
            return Ok(None);
        };
        if restarted_partitions == 0 && stored.same_cursor(current) {
            // Only the format of the value changed, and the new format reads it.
            identity_change::note_changed(stream_key, &stored, current);
            return Ok(Some(checkpoint));
        }
        checkpoint.value = value;
        checkpoint.identity = current.clone();
        identity_change::note_cursor_change(
            stream_key,
            &stored,
            current,
            CursorOutcome::Continued,
            restarted_partitions,
        );
        Ok(Some(checkpoint))
    }

    /// What a destination that reads its committed cursor itself does with it: the checkpoint the
    /// run continues from, or `None` when the stream starts again from its configured start (see
    /// `continue_from`). The destination only ever appends, so a restart adds rows and removes
    /// none.
    pub fn adopt_committed_checkpoint(
        &self,
        index: usize,
        stream_key: &str,
        checkpoint: crate::commit::CursorCheckpoint,
    ) -> Result<Option<crate::commit::CursorCheckpoint>, crate::commit::CommitError> {
        let current = self
            .cursor_identity_of(index)
            .ok_or(crate::commit::CommitError::CursorIdentityMismatch)?;
        let kind_changed = Some(checkpoint.kind) != self.expected_cursor_kind(index);
        self.continue_from(index, stream_key, checkpoint, current, kind_changed)
    }

    /// The part of the stored value of the stream at `index` that reads under the current cursor,
    /// and how many stored partition values do not (they start again). `None` when none reads.
    fn readable_stored_value(
        &self,
        index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
    ) -> Option<(Value, usize)> {
        if checkpoint.schema_version != crate::commit::PARTITIONED_CURSOR_STATE_SCHEMA_VERSION {
            return self
                .stored_cursor_reads(index, &checkpoint.value)
                .then(|| (checkpoint.value.clone(), 0));
        }
        let states = checkpoint.value.as_object()?;
        let kept: serde_json::Map<String, Value> = states
            .iter()
            .filter(|(key, value)| {
                let mut one = serde_json::Map::new();
                one.insert((*key).clone(), (*value).clone());
                self.stored_cursor_reads(index, &Value::Object(one))
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        if kept.is_empty() {
            return None;
        }
        let dropped = states.len() - kept.len();
        Some((Value::Object(kept), dropped))
    }

    /// What gives the partitions of the stream at `index` their meaning for what is written: the
    /// partition routers (field, key, parent streams, `group_size`, `deduplicate`, the values of a
    /// list, the fields a parent copies into the slice) and the cursor scope. The output identity
    /// of a partition-scoped composition hashes this, and nothing else of the definition: not
    /// authentication, requests, pagination or retries.
    pub(super) fn partition_scope_of(&self, index: usize) -> Value {
        let stream = &self.streams[index];
        let routers = stream.partition.as_ref().map(|partition| {
            partition
                .routers()
                .into_iter()
                .map(|single| router(single, &self.available_stream_keys, true))
                .collect::<Vec<_>>()
        });
        let scope = match stream.cursor.as_ref() {
            Some(cursor) if cursor.global => "stream",
            _ => "partition",
        };
        json!({"routers": routers, "scope": scope})
    }

    /// Whether the stored cursor value of the stream at `index` reads under the current cursor:
    /// the check that lets a changed value format continue.
    pub(crate) fn stored_cursor_reads(&self, index: usize, value: &Value) -> bool {
        let states = std::collections::BTreeMap::from([(index, value.clone())]);
        self.validate_cursor_states(&states, chrono::Utc::now())
            .is_ok()
    }
}
