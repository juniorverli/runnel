//! A parent window whose child partitions a run reads in part.
//!
//! A child stream read once per record of an incremental parent reads the partitions of one parent
//! window, then commits the window. A run that must stop before the window closes (its soft stop,
//! its deadline, a `max_*` limit) stops between two partitions, at a point where the sink holds
//! only partitions read in full, and commits them: the child's cursor keeps the parent's cursor
//! where it was and records how far the window got (see [`WindowProgress`]), so the next run reads
//! the rest of the window and never reads a committed partition again.
use super::super as execution;
use super::Runner;
use super::parent_rows::ParentRows;
use super::partitions::PartitionProduct;
use execution::cursor::partition_state_key;
use execution::window_progress::{PrefixDigest, WindowProgress, window_state_key};
use execution::{Clock, ExecutionError, HttpPort, RecordSink, Result, Stream};
use serde_json::{Map, Value};

/// How reading the partitions of one parent window ended.
pub(super) enum WindowPartitions {
    /// Every partition of the product was read.
    Complete,
    /// The run must stop: the first `done` partitions of the product were read in full, and the
    /// rest are left for the next run.
    Stopped { done: usize },
}

/// The partitions of a window an earlier run committed, and the digest of their keys.
#[derive(Clone, Default)]
pub(super) struct WindowCarry {
    /// How many partitions, from the first of the window, an earlier run committed.
    pub(super) count: usize,
    /// The digest of their keys.
    pub(super) digest: PrefixDigest,
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// The key of stream `index`'s window progress in its per-partition state.
    pub(in crate::execution) fn window_state_key_of(&self, index: usize) -> String {
        window_state_key(
            self.plan
                .available_stream_keys
                .get(index)
                .map_or("", String::as_str),
        )
    }

    /// The progress of a parent window the child committed in part, from its committed state.
    pub(super) fn committed_window_progress(&self, index: usize) -> Option<WindowProgress> {
        self.cursor_states
            .get(&index)
            .and_then(Value::as_object)
            .and_then(|states| states.get(&self.window_state_key_of(index)))
            .and_then(WindowProgress::decode)
    }

    /// Whether the run must stop reading the partitions of a window now: it has used its soft
    /// share of the deadline, the deadline itself, or the requests, pages or records its limits
    /// allow, so the next partition could not be read in full.
    pub(super) fn window_must_stop(&self) -> bool {
        (self.plan.soft_stop < 1.0 && self.soft_stop_reached())
            || self.remaining().is_err()
            || self.usage.requests() >= self.limits.requests
            || self.usage.pages() >= self.limits.pages
            || self.usage.records() >= self.limits.records
    }

    /// Read the partitions of one parent window, in order. A stream whose partitions are watched
    /// one by one (`partition_retry`) reads them all, as it always did. Any other stops between
    /// two partitions, once at least one is read, when [`Self::window_must_stop`] says so.
    pub(super) fn read_window_partitions(
        &mut self,
        child: &Stream,
        index: usize,
        product: &PartitionProduct,
        owed: &mut Option<crate::partition_retry::OwedLedger>,
        collected: &mut ParentRows,
    ) -> Result<WindowPartitions> {
        let reads = (false, false, false);
        if owed.is_some() {
            return if self.read_partitions(child, index, product, reads, None, owed, collected)? {
                Err(ExecutionError::Response)
            } else {
                Ok(WindowPartitions::Complete)
            };
        }
        let pool = self.partition_pool_size(child, index, reads, false);
        if pool > 1 && product.len() > 1 {
            let done = self.read_partitions_in_parallel(child, index, product, pool, true)?;
            return Ok(if done < product.len() {
                WindowPartitions::Stopped { done }
            } else {
                WindowPartitions::Complete
            });
        }
        for ordinal in 0..product.len() {
            if ordinal > 0 && self.window_must_stop() {
                return Ok(WindowPartitions::Stopped { done: ordinal });
            }
            let (stop, _) = self.read_partition(
                child,
                index,
                &product.partition(ordinal),
                reads,
                None,
                None,
                collected,
                false,
                false,
            )?;
            if stop {
                return Err(ExecutionError::Response);
            }
        }
        Ok(WindowPartitions::Complete)
    }

    /// Commit the partitions of a window the run read in full, and where the window stands: the
    /// child's cursor keeps the parent's cursor where it was and holds `progress`. The sink holds
    /// only the records of those partitions. Returns the state published when the control store
    /// published it.
    pub(super) fn checkpoint_partial_window(
        &mut self,
        index: usize,
        child: &Stream,
        parent_key: &str,
        progress: &WindowProgress,
    ) -> Result<Option<Value>> {
        let mut states = self
            .cursor_candidates
            .get(&index)
            .or_else(|| self.cursor_states.get(&index))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let window_key = self.window_state_key_of(index);
        states.insert(window_key.clone(), progress.encode());
        if let Some(cursor) = child.cursor.as_ref() {
            let owed_key = self.owed_state_key_of(index);
            let (fitted, evictions) = execution::cursor::fit_partition_states_keeping(
                states,
                self.resolved_partition_keys.get(&index),
                &[
                    Some(parent_key),
                    Some(owed_key.as_str()),
                    Some(window_key.as_str()),
                ],
                cursor,
            )
            .map_err(|error| error.into_execution_error(&mut *self.sink, index))?;
            states = fitted;
            self.report.record_partition_evictions(index, evictions);
        }
        self.cursor_candidates.insert(index, Value::Object(states));
        let candidate = self.cursor_candidates[&index].clone();
        Ok(self
            .publish_checkpoint(index, candidate.clone())?
            .then_some(candidate))
    }
}

/// The progress after a run read `done` more partitions of the product: the carried partitions
/// and these, digested in the order the window yields them.
pub(super) fn window_progress_after(
    carry: &WindowCarry,
    (start, end): (Option<&Value>, &Value),
    product: &PartitionProduct,
    done: usize,
) -> Result<WindowProgress> {
    let mut digest = carry.digest.clone();
    for ordinal in 0..done {
        digest.push(&partition_state_key(&product.partition(ordinal))?);
    }
    Ok(WindowProgress {
        start: start.cloned(),
        end: end.clone(),
        count: carry.count.saturating_add(done),
        digest: digest.finish(),
    })
}

/// The identity of one slice a parent's row gives, as the key of its partition (see
/// [`PartitionProduct::partition`]): the field and the value, with the row's parent slice.
pub(super) fn slice_partition_key(
    field: &str,
    slice: &(Value, Map<String, Value>),
) -> Result<String> {
    let mut partition = Map::new();
    partition.insert(field.to_owned(), slice.0.clone());
    if let Some(parent_slice) = slice.1.get(crate::expression::PARENT_SLICE) {
        partition.insert(crate::expression::PARENT_SLICE.into(), parent_slice.clone());
    }
    partition_state_key(&partition)
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/window_partial/tests.rs"]
mod tests;
