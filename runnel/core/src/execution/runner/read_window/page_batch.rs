//! Page context and retained original-record sidecars.
use super::execution;
use serde_json::Value;

/// A page's whole-response context as record templates see it. A page read incrementally has
/// none of it (its templates are judged not to read it) and passes `Null` and a zero count.
#[derive(Clone, Copy)]
pub(in super::super) struct PageView<'a> {
    pub(in super::super) json: &'a Value,
    pub(in super::super) headers: &'a Value,
    pub(in super::super) last_record: &'a Value,
    pub(in super::super) response_record_count: usize,
}

/// The values are dropped before their combined charge, including on early errors.
#[derive(Default)]
pub(in super::super) struct OriginalSidecar {
    pub(in super::super) values: Vec<Value>,
    pub(super) anchor: Option<execution::MemoryPermit>,
}

impl OriginalSidecar {
    pub(super) fn push(&mut self, value: Value, permit: execution::MemoryPermit) {
        if let Some(anchor) = &mut self.anchor {
            anchor.absorb(permit);
        } else {
            self.anchor = Some(permit);
        }
        self.values.push(value);
    }
}

/// Records judged and kept, with an optional aligned provenance sidecar.
/// Uncomposed and unpartitioned pages retain the historical Vec<Value> representation.
#[derive(Default)]
pub(in super::super) struct Batch {
    pub(in super::super) records: Vec<Value>,
    pub(in super::super) originals: OriginalSidecar,
    /// Records a split reset drops that the CDK's selector would still yield.
    pub(in super::super) dropped_after_reset: usize,
    /// Records a repair dropped for lying outside its range.
    pub(in super::super) outside_range: usize,
}
