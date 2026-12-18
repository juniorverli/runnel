//! The progress of a parent window a child stream committed only in part.
//!
//! A child stream read once per record of an incremental parent (`incremental_dependency`) reads
//! the partitions of one parent window, then commits the window: the parent's cursor moves to the
//! end of the window, with the cursor of every partition. A run that must stop before the window
//! closes (its soft stop, its deadline, a `max_*` limit) commits the partitions it read in full
//! and leaves the parent's cursor where it was, so the next run reads the same window again and
//! has to know which of its partitions are done.
//!
//! The progress lives in the child's per-partition cursor state, under the reserved key
//! [`window_state_key`]: a digest like a partition key, never one. The partitions of a window are
//! read in the order the parent's rows give them and a run takes them in that order, so the ones
//! done are always the first `count` of the window. The state holds that count and a digest of
//! their keys, so it has the same small size for any number of partitions, and it holds the
//! window itself (where the parent's cursor stood and where the window ends). A later run skips
//! the first `count` partitions only when it reads the same window and the first `count` keys of
//! it digest to the stored value; any difference (a parent row that came or went) drops the
//! progress, and the window is read in full again: a partition read twice repeats its records
//! from its own cursor, and none is skipped.
//!
//! State written before this existed has no such key, and reads as a window with no progress.
use super::{ExecutionError, ExecutionPlan, Result};
use serde_json::{Map, Value};
use sha2::Digest;

/// The key, in a child's per-partition cursor state, holding the progress of a parent window the
/// run committed in part: a digest like a partition key, never one (a partition key digests a
/// partition object).
pub(super) fn window_state_key(stream_key: &str) -> String {
    hex::encode(sha2::Sha256::digest(
        format!("runnel-window-progress:{stream_key}").as_bytes(),
    ))
}

/// A running digest of partition keys, in the order the window yields them.
#[derive(Clone, Default)]
pub(super) struct PrefixDigest(sha2::Sha256);

impl PrefixDigest {
    /// Add the key of the next partition.
    pub(super) fn push(&mut self, key: &str) {
        self.0.update(key.as_bytes());
    }

    /// The digest of the keys added so far, in hex.
    pub(super) fn finish(&self) -> String {
        hex::encode(self.0.clone().finalize())
    }
}

/// How far the partitions of one parent window were read and committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct WindowProgress {
    /// The parent's cursor the window was read from (`None` when the child had none).
    pub(super) start: Option<Value>,
    /// The end of the window: its `end_time`.
    pub(super) end: Value,
    /// How many partitions, from the first, are done.
    pub(super) count: usize,
    /// The digest of their keys ([`PrefixDigest`]).
    pub(super) digest: String,
}

impl WindowProgress {
    /// The stored form.
    pub(super) fn encode(&self) -> Value {
        let mut stored = Map::new();
        stored.insert("start".into(), self.start.clone().unwrap_or(Value::Null));
        stored.insert("end".into(), self.end.clone());
        stored.insert("count".into(), Value::from(self.count));
        stored.insert("digest".into(), Value::String(self.digest.clone()));
        Value::Object(stored)
    }

    /// The progress a state holds; `None` when the value is not one this version wrote.
    pub(super) fn decode(value: &Value) -> Option<Self> {
        let stored = value.as_object()?;
        let start = match stored.get("start")? {
            Value::Null => None,
            other => Some(other.clone()),
        };
        let end = stored.get("end").filter(|end| !end.is_null())?.clone();
        let count = usize::try_from(stored.get("count")?.as_u64()?).ok()?;
        let digest = stored.get("digest")?.as_str()?.to_owned();
        let well_formed = digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit());
        (count > 0 && well_formed).then_some(Self {
            start,
            end,
            count,
            digest,
        })
    }

    /// Whether this progress is that of the window read from `start` up to `end`.
    pub(super) fn is_of(&self, start: Option<&Value>, end: &Value) -> bool {
        self.start.as_ref() == start && &self.end == end
    }
}

impl ExecutionPlan {
    /// Whether `key`, in the per-partition state of stream `index`, holds the progress of a
    /// parent window.
    pub(in crate::execution) fn is_window_state_key(&self, index: usize, key: &str) -> bool {
        self.available_stream_keys
            .get(index)
            .is_some_and(|stream_key| key == window_state_key(stream_key))
    }

    /// Check a stored window progress: a value under the window key that is not progress is a
    /// state this version cannot read.
    ///
    /// # Errors
    /// [`ExecutionError::Configuration`] when the value under the window key is not progress.
    pub(in crate::execution) fn check_window_progress(&self, value: &Value) -> Result<()> {
        WindowProgress::decode(value)
            .map(|_| ())
            .ok_or(ExecutionError::Configuration)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/window_progress/tests.rs"]
mod tests;
