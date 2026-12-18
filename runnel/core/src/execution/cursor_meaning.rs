//! The meaning of a stream's stored cursor, the only thing a resume is blocked on.
//!
//! A checkpoint's value is read again by the next run, so the next run must read it the way the
//! last one wrote it. This module builds, in one place, the canonical document of what the value
//! means; its digest is `CursorIdentity::cursor_definition_sha256` and the document itself is kept
//! with the checkpoint (`CursorIdentity::cursor_meaning`) so a refusal can name what changed.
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
//!     "field": "<record field>",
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
//! None of them changes what a stored value means, so none of them blocks a resume.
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
        cursor_meaning.insert("field".to_owned(), json!(cursor.field));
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

    /// What continuing from `checkpoint` means for the stream at `index`, once the commit layer
    /// accepted its identity: a state written in the form of 0.1.5 and earlier is noted as
    /// accepted once; a changed value format must still read the stored value; and an edit of the
    /// definition that left the cursor alone is noted, so the run's output says what changed.
    pub(super) fn continue_from(
        &self,
        index: usize,
        stream_key: &str,
        checkpoint: &crate::commit::CursorCheckpoint,
        current: &crate::commit::CursorIdentity,
    ) -> Result<(), crate::commit::CommitError> {
        use crate::commit::identity_change;
        let stored = &checkpoint.identity;
        if stored.cursor_definition_sha256 != current.cursor_definition_sha256 {
            if current.accepts.as_deref() == Some(stored.cursor_definition_sha256.as_str()) {
                identity_change::note_migrated(stream_key);
                return Ok(());
            }
            if !self.stored_cursor_reads(index, &checkpoint.value) {
                identity_change::note_refusal(stream_key, stored, current);
                return Err(crate::commit::CommitError::CursorIdentityMismatch);
            }
        }
        if stored.manifest_sha256 != current.manifest_sha256
            || stored.cursor_definition_sha256 != current.cursor_definition_sha256
        {
            identity_change::note_changed(stream_key, stored, current);
        }
        Ok(())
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
