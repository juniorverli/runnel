//! A repair of a stream with partitions: every window is read through every partition the live run
//! would read for it, and committed once.
//!
//! The live run reads the partitions in the order its parents return them, and keeps one cursor
//! for each (or one for all of them, `partitions.resolve.scope: stream`). A repair cannot rely on
//! that order from one run to the next, so it reads the partitions in the order of their keys, the
//! digest the per-partition cursor state already uses. The unit of a repair is the window, not the
//! partition: a window's rows of all partitions are staged first and committed as one swap, so the
//! entry's position is one instant (`done_through`), a partition that appears between two runs is
//! read in every later window, and what replaces a window's period is deleted once, after every
//! partition of it is staged. The live cursors are never written: a repair moves its entry and
//! nothing else.
use super::super as execution;
use super::Runner;
use super::parent_rows::{ParentProjection, ParentRows};
use super::partitions::PartitionProduct;
use super::repair::RepairTargets;
use chrono::{DateTime, Utc};
use execution::cursor::{parse_cursor_datetime, partition_state_key};
use execution::{Clock, ExecutionError, HttpPort, RecordSink, RepairResolution, Result, Stream};
use serde_json::Value;

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Where the reads of the partition with key `key` end, or why it is not read.
    ///
    /// A partition whose cursor is kept apart is repaired only as far as its own live cursor, one
    /// granularity on: the live run reads everything after that, and a repair that read it too
    /// would write those rows twice; the rows dated at the cursor itself are read again, so that a
    /// window that replaces its period replaces them too. A partition the live run has not read yet
    /// is the live run's to read in full. With one shared cursor, or none, the range ends where the
    /// resolution judged it did.
    fn repair_partition_limit(
        &self,
        stream: &Stream,
        index: usize,
        resolution: &RepairResolution,
        key: &str,
    ) -> Option<DateTime<Utc>> {
        if !stream.partitioned_state() {
            return Some(resolution.to);
        }
        stream
            .cursor
            .as_ref()
            .zip(
                self.cursor_states
                    .get(&index)
                    .and_then(Value::as_object)
                    .and_then(|states| states.get(key)),
            )
            .and_then(|(cursor, value)| parse_cursor_datetime(cursor, value).ok())
            .map(|live| resolution.read_limit(live))
    }

    /// Read the range through every partition of `product`, one window after the other, and end
    /// the repair when the last window is committed. A run that stops between two windows ends
    /// there: the next run resumes at the first window the entry has not committed.
    ///
    /// Returns `true` when the sink stopped the read, which a repair never asks for.
    pub(super) fn read_repair_partitions(
        &mut self,
        stream: &Stream,
        index: usize,
        product: &PartitionProduct,
        projection: Option<&ParentProjection>,
        collected: &mut ParentRows,
    ) -> Result<bool> {
        let resolution = self
            .repair_of(index)
            .cloned()
            .ok_or(ExecutionError::Configuration)?;
        let mut keys = Vec::with_capacity(product.len());
        for ordinal in 0..product.len() {
            keys.push((partition_state_key(&product.partition(ordinal))?, ordinal));
        }
        keys.sort_unstable();
        keys.dedup_by(|later, earlier| later.0 == earlier.0);
        let mut order = Vec::with_capacity(keys.len());
        for (key, ordinal) in keys {
            match self.repair_partition_limit(stream, index, &resolution, &key) {
                None => {
                    #[cfg(feature = "otel")]
                    crate::telemetry::repair_partition("no_live_cursor");
                }
                Some(limit) if limit <= resolution.from => {
                    #[cfg(feature = "otel")]
                    crate::telemetry::repair_partition("before_range");
                }
                Some(limit) => order.push((ordinal, limit)),
            }
        }
        // The order is held for the whole read: it is charged to the run's memory.
        let _order_held = self.usage.memory().reserve_or_fail(
            order
                .len()
                .saturating_mul(std::mem::size_of::<(usize, DateTime<Utc>)>() + 64),
        )?;
        self.read_repair_windows(
            stream,
            index,
            &RepairTargets::Many(product, order),
            projection,
            collected,
        )
    }
}
