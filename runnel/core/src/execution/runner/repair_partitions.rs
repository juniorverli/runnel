//! A repair of a stream with partitions: the partitions in the order of their keys, each read
//! through the whole range, and where each one starts.
//!
//! The live run reads the partitions in the order its parents return them, and keeps one cursor
//! for each (or one for all of them, `partitions.resolve.scope: stream`). A repair cannot rely on
//! that order from one run to the next, so it reads the partitions the live run would read in the
//! order of their keys, the digest the per-partition cursor state already uses, and the entry
//! keeps one watermark: the partition the repair has reached and how far it is done. Every
//! partition that sorts before it is done; every one after it starts at the range's first window.
//! The live cursors are never written: a repair moves its entry and nothing else.
use super::super as execution;
use super::Runner;
use super::parent_rows::{ParentProjection, ParentRows};
use super::partitions::PartitionProduct;
use chrono::{DateTime, Utc};
use execution::cursor::{parse_cursor_datetime, partition_state_key};
use execution::{Clock, ExecutionError, HttpPort, RecordSink, RepairResolution, Result, Stream};
use serde_json::{Map, Value};

/// What a repair does with one partition of its stream.
pub(super) enum PartitionPlan {
    /// Read the windows from `begin` up to `limit`. `key` is the partition's key, `None` for a
    /// stream without partitions.
    Read {
        begin: DateTime<Utc>,
        limit: DateTime<Utc>,
        key: Option<String>,
    },
    /// An earlier run committed this partition through the whole range.
    Done,
    /// Nothing of this partition lies behind its live cursor inside the range, or the live run has
    /// not read the partition yet and will read the range itself. The reason is a closed name.
    Skip(&'static str),
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Where the repair of `partition` starts and ends, or why it reads nothing.
    ///
    /// A partition whose cursor is kept apart is repaired only behind its own live cursor: the
    /// live run reads everything from there on, and a repair that read it too would write those
    /// rows twice. A partition the live run has not read yet is the live run's to read in full.
    /// With one shared cursor, or none, the range ends where the resolution judged it did.
    pub(super) fn repair_partition_plan(
        &self,
        stream: &Stream,
        index: usize,
        resolution: &RepairResolution,
        partition: &Map<String, Value>,
    ) -> Result<PartitionPlan> {
        let counting = self.repair_source_count.is_some();
        let held = self
            .lease_supervisor
            .as_deref()
            .and_then(|supervisor| supervisor.repair_hold())
            .cloned();
        if held.is_none() && !counting {
            return Err(ExecutionError::Configuration);
        }
        if !resolution.partitioned {
            let begin = held
                .filter(|_| !counting)
                .map_or(resolution.from, |hold| hold.done_through);
            return Ok(PartitionPlan::Read {
                begin,
                limit: resolution.to,
                key: None,
            });
        }
        let key = partition_state_key(partition)?;
        let limit = if stream.partitioned_state() {
            let live = stream
                .cursor
                .as_ref()
                .zip(
                    self.cursor_states
                        .get(&index)
                        .and_then(Value::as_object)
                        .and_then(|states| states.get(&key)),
                )
                .and_then(|(cursor, value)| parse_cursor_datetime(cursor, value).ok());
            match live {
                Some(at) => at.min(resolution.to),
                None => return Ok(PartitionPlan::Skip("no_live_cursor")),
            }
        } else {
            resolution.to
        };
        let progress = held
            .filter(|_| !counting)
            .and_then(|hold| hold.partition_progress);
        let begin = match progress {
            Some(progress) if key < progress.partition => return Ok(PartitionPlan::Done),
            Some(progress) if key == progress.partition => progress.done_through,
            _ => resolution.from,
        };
        if begin >= limit {
            return Ok(PartitionPlan::Skip(if limit <= resolution.from {
                "before_range"
            } else {
                "done"
            }));
        }
        Ok(PartitionPlan::Read {
            begin,
            limit,
            key: Some(key),
        })
    }

    /// Read the range through every partition of `product`, in the order of their keys, and end the
    /// repair when the last is done. A run that stops between two windows ends here without
    /// finishing: the next run resumes at the partition and the window the entry holds.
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
        let mut order = Vec::with_capacity(product.len());
        for ordinal in 0..product.len() {
            order.push((partition_state_key(&product.partition(ordinal))?, ordinal));
        }
        order.sort_unstable();
        order.dedup_by(|later, earlier| later.0 == earlier.0);
        // The order is held for the whole read: it is charged to the run's memory.
        let _order_held = self.usage.memory().reserve_or_fail(
            order
                .len()
                .saturating_mul(std::mem::size_of::<(String, usize)>() + 64),
        )?;
        for (_, ordinal) in order {
            self.before_effect()?;
            let partition = product.partition(ordinal);
            let (stop, _) = self.read_partition(
                stream,
                index,
                &partition,
                (false, false, false),
                projection,
                None,
                collected,
                false,
                false,
            )?;
            if stop {
                return Err(ExecutionError::Configuration);
            }
            let stopped = self
                .report
                .repair
                .as_ref()
                .is_some_and(|report| report.stopped.is_some());
            let partial = self
                .repair_source_count
                .as_ref()
                .is_some_and(|count| count.partial);
            if stopped || partial {
                return Ok(false);
            }
        }
        if self.repair_source_count.is_none() {
            self.finish_repair(index, resolution.to)?;
        }
        Ok(false)
    }
}
