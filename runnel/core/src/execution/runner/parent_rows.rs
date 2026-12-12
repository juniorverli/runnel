//! The rows of a parent stream, read once for the children that partition by them.
//!
//! The rows a run holds at once are charged against one byte budget shared by every worker of the
//! run (`RunUsage::reserve_parent_bytes`), before each row is retained. The charge is an estimate
//! of retained heap ([`retained_value_bytes`](super::super::limits::retained_value_bytes)), not
//! process RSS, and not the response bytes read (`max_total_bytes`) or an output format's buffer.
//! A row is charged once: the cache and every child that reads it share one [`ParentRows`]
//! (`Arc`), whose charge is released when the last holder drops it. The partition values a child
//! derives from the rows are bounded separately by `max_partitions` and are not in the estimate.
use super::super::concurrency::RunUsage;
use super::super::limits::retained_value_bytes;
use super::super::{ExecutionPlan, Result};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Rows collected for, or shared by, the children of one parent stream. Dropping it returns its
/// charge to the run's budget.
pub(in crate::execution) struct ParentRows {
    rows: Vec<Value>,
    bytes: usize,
    limit: usize,
    usage: Arc<RunUsage>,
}

impl ParentRows {
    pub(super) fn new(usage: Arc<RunUsage>, limit: usize) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            limit,
            usage,
        }
    }

    /// Retain `row`, or fail with a budget error, retaining nothing, when it would take the run's
    /// parent rows past the budget.
    pub(super) fn push(&mut self, row: Value) -> Result<()> {
        let bytes = retained_value_bytes(&row);
        self.usage.reserve_parent_bytes(bytes, self.limit)?;
        self.bytes += bytes;
        self.rows.push(row);
        Ok(())
    }

    /// Drop the rows after the first `len`, returning their charge: a window the source split
    /// is read again as two halves, so what it gave before the split is not kept.
    pub(super) fn truncate(&mut self, len: usize) {
        if len >= self.rows.len() {
            return;
        }
        let released: usize = self
            .rows
            .drain(len..)
            .map(|row| retained_value_bytes(&row))
            .sum();
        self.bytes -= released;
        self.usage.release_parent_bytes(released);
    }

    pub(super) fn rows(&self) -> &[Value] {
        &self.rows
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Take the rows out and return their charge: for a read whose rows only the caller uses,
    /// briefly (a property fetcher, a schema sample).
    pub(super) fn into_rows(mut self) -> Vec<Value> {
        // The charge is released as `self` drops, after the rows are taken.
        std::mem::take(&mut self.rows)
    }
}

impl Drop for ParentRows {
    fn drop(&mut self) {
        self.usage.release_parent_bytes(self.bytes);
    }
}

/// The parent-row paths its children read, so rows are kept to those fields only. Every child
/// reads the partition key and the `extra_fields` paths of its router, and nothing else.
pub(super) struct ParentProjection {
    paths: Vec<Vec<String>>,
}

impl ParentProjection {
    fn new(mut paths: Vec<Vec<String>>) -> Self {
        paths.sort();
        paths.dedup();
        // A path under another kept path is already inside it.
        let all = paths.clone();
        paths.retain(|path| {
            !all.iter()
                .any(|other| other.len() < path.len() && path.starts_with(other))
        });
        Self { paths }
    }

    /// The row reduced to the kept paths, through objects only (as the children read them). A
    /// path the row lacks is absent, as it is for the children. A row that is no object stays
    /// whole.
    pub(super) fn apply(&self, row: &Value) -> Value {
        if !row.is_object() {
            return row.clone();
        }
        let mut kept = Map::new();
        for path in &self.paths {
            let found = path.iter().try_fold(row, |value, name| {
                value.as_object().and_then(|object| object.get(name))
            });
            let Some(found) = found else { continue };
            let Some((leaf, parents)) = path.split_last() else {
                continue;
            };
            let mut at = &mut kept;
            for name in parents {
                at = match at
                    .entry(name.clone())
                    .or_insert_with(|| Value::Object(Map::new()))
                {
                    Value::Object(next) => next,
                    // A shorter path would own it; `new` removed those.
                    _ => unreachable!("prefix paths are removed"),
                };
            }
            at.insert(leaf.clone(), found.clone());
        }
        Value::Object(kept)
    }
}

impl ExecutionPlan {
    /// The fields of `parent`'s rows that every stream partitioned by it reads, or `None` when
    /// some reader needs more than a key and `extra_fields` (a child read from the parent's own
    /// cursor, `incremental_dependency`, reads its cursor field). Streams are taken as declared,
    /// selected or not, so a reader is never missed.
    pub(super) fn parent_projection(&self, parent: usize) -> Option<ParentProjection> {
        use super::super::cursor::Partition;
        let mut paths = Vec::new();
        let delegated = self.delegated_incremental.values().map(|d| &*d.incremental);
        for stream in self.streams.iter().chain(delegated) {
            let Some(partition) = &stream.partition else {
                continue;
            };
            for router in partition.routers() {
                let (first, others, key, extras, incremental) = match router {
                    Partition::Parent {
                        index,
                        key,
                        others,
                        extras,
                        incremental_dependency,
                        ..
                    } => (*index, others, key, extras, *incremental_dependency),
                    Partition::ParentGrouped {
                        index,
                        key,
                        others,
                        extras,
                        ..
                    } => (*index, others, key, extras, false),
                    _ => continue,
                };
                let parents =
                    std::iter::once((first, key)).chain(others.iter().map(|(i, k)| (*i, k)));
                for (position, (index, key)) in parents.enumerate() {
                    if index != parent {
                        continue;
                    }
                    // An incremental child reads the parent's cursor field from each row it
                    // reads: the greatest of them is the floor it commits. That field is kept
                    // with the key; a parent with no cursor to read keeps its rows whole.
                    if incremental {
                        let cursor_field = self
                            .streams
                            .get(parent)
                            .and_then(|stream| stream.cursor.as_ref())?
                            .field
                            .clone();
                        paths.push(vec![cursor_field]);
                    }
                    paths.push(vec![key.clone()]);
                    paths.extend(extras.get(position).into_iter().flatten().cloned());
                }
            }
        }
        // A parent no stream reads keeps nothing it could need; keep it whole rather than guess.
        (!paths.is_empty()).then(|| ParentProjection::new(paths))
    }

    /// How many times each parent stream is asked for its rows while `indices` run: once per
    /// router position that names it, in each stream that runs or is read as a parent. A parent
    /// reached by several paths is counted for each path, so a count never falls short; the cache
    /// releases a parent's rows after its last counted read, or at the end of the run.
    ///
    /// The counts are path counts, computed in one pass over the parent graph in topological
    /// order (work proportional to its streams and router positions, however many paths a deep
    /// diamond has). They saturate rather than overflow: a saturated count is never reached by
    /// the reads, so its rows are kept until the end of the run, which is the safe side.
    pub(in crate::execution) fn parent_consumers(
        &self,
        indices: &[usize],
    ) -> BTreeMap<usize, usize> {
        path_counts(indices, |index| {
            let delegated = self
                .delegated_incremental
                .get(&index)
                .map(|d| &*d.incremental);
            self.streams
                .get(index)
                .into_iter()
                .chain(delegated)
                .filter_map(|stream| stream.partition.as_ref())
                .flat_map(|partition| partition.parent_indices())
                .collect()
        })
    }
}

/// For each stream, the number of paths that reach it from `roots` along the edges `parents_of`
/// names (one edge per router position), counted once per edge and root occurrence.
///
/// One pass in topological order, so the work is proportional to the streams and edges however
/// many paths a layered diamond has; counts saturate instead of overflowing. An edge that leads
/// back to a stream at or before its own position is a cycle (which never compiles): counted,
/// not followed.
fn path_counts(
    roots: &[usize],
    parents_of: impl Fn(usize) -> Vec<usize>,
) -> BTreeMap<usize, usize> {
    // Depth-first postorder from every root: a stream follows all of its parents.
    let mut started = BTreeSet::new();
    let mut postorder = Vec::new();
    for &root in roots {
        if !started.insert(root) {
            continue;
        }
        let mut stack = vec![(root, parents_of(root).into_iter())];
        while let Some((index, parents)) = stack.last_mut() {
            match parents.next() {
                Some(parent) => {
                    if started.insert(parent) {
                        stack.push((parent, parents_of(parent).into_iter()));
                    }
                }
                None => {
                    postorder.push(*index);
                    stack.pop();
                }
            }
        }
    }
    // Reversed, every stream comes before the parents it reads.
    let position: BTreeMap<usize, usize> = postorder
        .iter()
        .rev()
        .enumerate()
        .map(|(at, index)| (*index, at))
        .collect();
    let mut visits: BTreeMap<usize, usize> = BTreeMap::new();
    for &root in roots {
        let visit = visits.entry(root).or_default();
        *visit = visit.saturating_add(1);
    }
    let mut counts = BTreeMap::new();
    for &index in postorder.iter().rev() {
        let reads = visits.get(&index).copied().unwrap_or(0);
        for parent in parents_of(index) {
            let count = counts.entry(parent).or_insert(0usize);
            *count = count.saturating_add(reads);
            if position[&parent] > position[&index] {
                let visit = visits.entry(parent).or_default();
                *visit = visit.saturating_add(reads);
            }
        }
    }
    counts
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/parent_rows/tests.rs"]
mod tests;
