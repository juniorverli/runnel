//! Run budgets and the execution mode they are validated against.
use super::{ExecutionError, Result};
use std::time::Duration;

const MAX_RUN_RETRIES: usize = 1_000;
/// The retries a run may make in all when its limits say nothing: twenty, so scattered
/// transient failures across a long run do not end it while one failing request still cannot
/// retry for ever ([`MAX_RETRIES_PER_REQUEST`]).
pub(crate) const DEFAULT_RUN_RETRIES: usize = 20;
/// The most one request retries, whatever its error handler's `max_retries` or the run's cap:
/// five.
pub(crate) const MAX_RETRIES_PER_REQUEST: usize = 5;
const MAX_RUN_RETRY_DELAY_SECONDS: u64 = 3_600;
/// The retry-wait budget of a run whose Pipeline sets no `limits.max_retry_delay_seconds`: 30 s.
pub(crate) const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Limits {
    pub requests: usize,
    pub pages: usize,
    pub records: usize,
    pub response_bytes: usize,
    pub total_bytes: usize,
    pub partitions: usize,
    pub retries: usize,
    pub retry_delay: Duration,
    pub elapsed: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            requests: 100,
            pages: 100,
            records: 100_000,
            response_bytes: 8 * 1024 * 1024,
            total_bytes: 64 * 1024 * 1024,
            partitions: 1000,
            retries: DEFAULT_RUN_RETRIES,
            retry_delay: DEFAULT_RETRY_DELAY,
            elapsed: Duration::from_secs(60),
        }
    }
}
/// The most an async job's report may hold, downloaded and once decoded (gzip/zip expanded),
/// when the run's `max_response_bytes` is smaller: a provider report (Ads, Bing) is one file,
/// often larger than a page. The run's `max_total_bytes` still bounds it.
pub(crate) const ASYNC_REPORT_BYTES: usize = 128 * 1024 * 1024;

/// The bytes the report of an async job may take in a run with `limits`, `used` bytes read.
pub(crate) fn async_report_bytes(limits: &Limits, used: usize) -> usize {
    ASYNC_REPORT_BYTES
        .max(limits.response_bytes)
        .min(limits.total_bytes.saturating_sub(used))
}

// # The retained-memory estimate
//
// One model prices a decoded JSON value, for the guarded parser (which charges it as the value is
// built) and for [`retained_value_bytes`] (which prices a value that exists). Both use the same
// functions, so a parse charges exactly what the finished value is estimated at.
//
// A value costs the slot it sits in (`VALUE_BYTES`, wherever that slot lives) plus what it owns:
//
// * string or number text: the allocator's chunk for its capacity (`allocated_bytes`);
// * array: the allocator's chunk for its buffer (`capacity * VALUE_BYTES`), which holds its
//   elements' slots;
// * object: the B-tree nodes of its `serde_json::Map<String, Value>` (`OBJECT_MAP`), which hold
//   its keys' and values' slots, plus the heap of each key.
//
// The figures are measured, not guessed: a counting allocator over `BTreeMap<String, Value>`
// shows 632 requested bytes for one leaf node holding up to 11 entries, and about 100.6 bytes
// per entry once a map outgrows it with sorted keys (the worst insertion order: nodes stay about
// half full; shuffled keys cost about 79). `BTreeShape::bytes` prices that worst order, so the
// estimate is an upper bound on what the maps request, with a small allowance for the chunk
// header the allocator adds. Tiny objects dominate: `{"x":0}` is 704 bytes of heap, which the
// previous per-entry figure (about 120 bytes) priced at a fifth.
//
// It remains an estimate of retained heap, not process RSS: stacks, thread-local caches,
// fragmentation, native libraries and a destination's own engine come on top.

/// The slot one JSON value occupies, in an array buffer, a map node, or a batch.
pub(crate) const VALUE_BYTES: usize = std::mem::size_of::<serde_json::Value>();

/// What the allocator takes for a request of `bytes`: glibc's 8-byte chunk header, 16-byte
/// granularity and 32-byte minimum chunk. Other allocators differ by a few bytes per allocation;
/// this is the stated allowance, not a promise of one allocator. Zero stays zero.
pub(crate) const fn allocated_bytes(bytes: usize) -> usize {
    if bytes == 0 {
        return 0;
    }
    let chunk = bytes.saturating_add(8 + 15) / 16 * 16;
    if chunk < 32 { 32 } else { chunk }
}

/// Entries one B-tree node holds at most (`std`'s `B = 6`).
const NODE_ENTRIES: usize = 11;
/// Entries per leaf, counting the separators its parents hold, when keys arrive sorted: the
/// worst order measured.
const SORTED_ENTRIES_PER_LEAF: usize = 7;
/// Leaves under one internal node in the same order.
const SORTED_LEAVES_PER_INTERNAL: usize = 10;

/// The nodes of a `BTreeMap` or `BTreeSet` of one entry type.
pub(crate) struct BTreeShape {
    leaf: usize,
    internal: usize,
}

impl BTreeShape {
    const fn new(entry: usize) -> Self {
        let leaf = 16 + NODE_ENTRIES * entry;
        Self {
            leaf,
            internal: leaf + (NODE_ENTRIES + 1) * std::mem::size_of::<usize>(),
        }
    }

    /// The bytes the nodes of a tree of `entries` entries take, not counting what the entries
    /// own. A tree of up to 11 entries is one leaf; beyond that, the worst measured packing.
    pub(crate) fn bytes(&self, entries: usize) -> usize {
        let leaf = allocated_bytes(self.leaf);
        if entries == 0 {
            return 0;
        }
        if entries <= NODE_ENTRIES {
            return leaf;
        }
        let leaves = entries.div_ceil(SORTED_ENTRIES_PER_LEAF);
        let internals = leaves.div_ceil(SORTED_LEAVES_PER_INTERNAL);
        leaves
            .saturating_mul(leaf)
            .saturating_add(internals.saturating_mul(allocated_bytes(self.internal)))
    }

    /// What growing the tree from `entries - 1` to `entries` entries adds.
    pub(crate) fn growth(&self, entries: usize) -> usize {
        self.bytes(entries)
            .saturating_sub(self.bytes(entries.saturating_sub(1)))
    }
}

/// The nodes of a decoded JSON object, `serde_json::Map<String, Value>`.
pub(crate) const OBJECT_MAP: BTreeShape =
    BTreeShape::new(std::mem::size_of::<String>() + VALUE_BYTES);

/// The nodes of the set of keys an object has been seen to hold, `BTreeSet<String>`: what a
/// parse spends to detect a repeated key in a part of the document it does not keep.
pub(crate) const KEY_SET: BTreeShape = BTreeShape::new(std::mem::size_of::<String>());

/// The heap a value owns itself, without its children and not counting the slot it sits in.
fn own_heap_bytes(value: &serde_json::Value) -> usize {
    use serde_json::Value;
    match value {
        Value::String(text) => allocated_bytes(text.capacity()),
        Value::Array(items) => allocated_bytes(items.capacity().saturating_mul(VALUE_BYTES)),
        Value::Object(fields) => fields
            .keys()
            .fold(OBJECT_MAP.bytes(fields.len()), |total, key| {
                total.saturating_add(allocated_bytes(key.capacity()))
            }),
        // `serde_json/arbitrary_precision` is enabled, so a number keeps its digits in a heap string.
        Value::Number(number) => number_text_bytes(number),
        Value::Null | Value::Bool(_) => 0,
    }
}

/// An estimate of the heap one JSON value retains, root slot included (see the notes above).
/// It is a retained-memory estimate used to bound parent rows, batches and decoded documents,
/// not process RSS, and not exact: allocator rounding and map-node packing are priced at their
/// worst measured order, and shared (`Arc`) rows are counted once by whoever charges them.
pub fn retained_value_bytes(value: &serde_json::Value) -> usize {
    use serde_json::Value;
    let mut total = VALUE_BYTES;
    let mut stack = vec![value];
    while let Some(value) = stack.pop() {
        total = total.saturating_add(own_heap_bytes(value));
        match value {
            Value::Array(items) => stack.extend(items),
            Value::Object(fields) => stack.extend(fields.values()),
            _ => {}
        }
    }
    total
}

/// The rows a sink that buffers a whole run holds until the run publishes them (a message topic,
/// a spreadsheet, a database load). Such a sink has no file buffer of its own to size, so its
/// declared reservation is what the run's source limits let it receive: the response bytes the
/// run may read in all ([`Limits::total_bytes`]), twice over, because a row held in its encoded
/// form (parsed, with its control columns and attributes) takes more room than the response
/// text it came from, and at most half the run's memory budget, the share the file writers take,
/// so the reservation and the room kept free for the reader always fit together. The budget
/// reserves that figure when the run starts, so concurrent runs of such destinations are
/// admitted against it. It is an estimate, not a measurement of
/// process memory, and the sink does not refuse rows past it.
#[derive(Clone, Copy, Debug, Default)]
pub struct BufferedRows {
    buffered: usize,
    limit: usize,
}

impl BufferedRows {
    /// How many times the run's response bytes the reservation covers.
    pub const ENCODING_FACTOR: usize = 2;

    /// The account of a run under `limits` and a run budget of `memory_bytes`.
    #[must_use]
    pub fn for_run(limits: &Limits, memory_bytes: usize) -> Self {
        Self {
            buffered: 0,
            limit: limits
                .total_bytes
                .saturating_mul(Self::ENCODING_FACTOR)
                .min(memory_bytes / 2),
        }
    }

    /// Count one buffered row, or message, given as a JSON value.
    pub fn hold(&mut self, row: &serde_json::Value) {
        self.hold_bytes(retained_value_bytes(row));
    }

    /// Count one buffered row given as its cells.
    pub fn hold_cells(&mut self, cells: &[serde_json::Value]) {
        let bytes = cells.iter().fold(0_usize, |total, cell| {
            total.saturating_add(retained_value_bytes(cell))
        });
        self.hold_bytes(bytes);
    }

    /// Count `bytes` of buffered rows.
    pub fn hold_bytes(&mut self, bytes: usize) {
        self.buffered = self.buffered.saturating_add(bytes);
    }

    /// What the sink reports: the bytes held, and the reservation the budget makes.
    #[must_use]
    pub fn metrics(&self) -> super::DestinationBufferMetrics {
        super::DestinationBufferMetrics {
            buffered_bytes: self.buffered,
            peak_buffered_bytes: self.buffered,
            limit_bytes: self.limit,
        }
    }
}

/// The bytes charged for a number's retained text, counted without allocating it.
pub(crate) fn number_text_bytes(number: &serde_json::Number) -> usize {
    use std::fmt::Write;
    struct Count(usize);
    impl Write for Count {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0 = self.0.saturating_add(text.len());
            Ok(())
        }
    }
    let mut count = Count(0);
    // Counting cannot fail.
    let _ = write!(count, "{number}");
    allocated_bytes(count.0)
}

/// The longest one request waits for its answer, so a server that stops answering cannot hold
/// the run to its deadline. Runnel's own bound: an HTTP client sets no read timeout by default.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

impl Limits {
    /// The most one request retries under an error handler that allows `handler_retries`: the
    /// smallest of that, the run's cap and [`MAX_RETRIES_PER_REQUEST`].
    pub(crate) fn request_retries(&self, handler_retries: usize) -> usize {
        self.retries
            .min(handler_retries)
            .min(MAX_RETRIES_PER_REQUEST)
    }

    /// The total retry wait a request may add to the run's, under an error handler that declares
    /// `declared` (`max_total_wait_seconds`). A Pipeline that sets `limits.max_retry_delay_seconds`
    /// to anything but the engine's own 30 s decides alone, whatever the manifest says. Otherwise
    /// the budget is the larger of that default and what the manifest declares, so a manifest can
    /// ask for more room, never less, and the run deadline still bounds every wait. A Pipeline
    /// value equal to the default reads as unset.
    pub(crate) fn wait_budget(&self, declared: Option<Duration>) -> Duration {
        match declared {
            Some(declared) if self.retry_delay == DEFAULT_RETRY_DELAY => declared
                .max(DEFAULT_RETRY_DELAY)
                .min(Duration::from_secs(MAX_RUN_RETRY_DELAY_SECONDS)),
            _ => self.retry_delay,
        }
    }

    /// The limits of a `runnel run` that neither its flags nor its pipeline set.
    pub fn run_default() -> Self {
        Self {
            requests: 100,
            pages: 100,
            records: 100_000,
            response_bytes: 8 * 1024 * 1024,
            total_bytes: 64 * 1024 * 1024,
            partitions: 1000,
            retries: DEFAULT_RUN_RETRIES,
            retry_delay: DEFAULT_RETRY_DELAY,
            elapsed: Duration::from_secs(600),
        }
    }

    pub(super) fn validate(&self, mode: Mode) -> Result<()> {
        if self.requests == 0
            || self.requests > 10_000
            || self.pages == 0
            || self.pages > 10_000
            || self.records > 1_000_000
            || self.response_bytes == 0
            || self.response_bytes > 32 * 1024 * 1024
            || self.total_bytes == 0
            || self.total_bytes > 16 * 1024 * 1024 * 1024
            || self.partitions == 0
            || self.partitions > 10_000
            || self.retries > MAX_RUN_RETRIES
            || self.retry_delay > Duration::from_secs(MAX_RUN_RETRY_DELAY_SECONDS)
            || self.elapsed.is_zero()
            || self.elapsed > Duration::from_secs(86_400)
            || matches!(mode, Mode::Sample { pages: 0 })
        {
            return Err(ExecutionError::Budget);
        }
        Ok(())
    }
}
#[derive(Clone, Copy)]
pub enum Mode {
    Extract,
    /// Read source-shaped records without applying Runnel destination mapping.
    Read,
    /// Resolve source stream schemas without extracting ordinary records.
    Discover,
    Sample {
        pages: usize,
    },
    Check,
}

/// The fields of a pipeline's `limits` block, each with the inclusive range it may take: within
/// the bounds [`Limits::validate`] enforces (a test holds them to it), at least one record, and at
/// least the 20 s a run needs to commit.
pub const PIPELINE_LIMIT_FIELDS: &[(&str, u64, u64)] = &[
    ("max_requests", 1, 10_000),
    ("max_pages", 1, 10_000),
    ("max_records", 1, 1_000_000),
    ("max_response_bytes", 1, 32 * 1024 * 1024),
    ("max_total_bytes", 1, 16 * 1024 * 1024 * 1024),
    ("max_partitions", 1, 10_000),
    ("max_retries", 0, MAX_RUN_RETRIES as u64),
    ("max_retry_delay_seconds", 0, MAX_RUN_RETRY_DELAY_SECONDS),
    ("deadline_seconds", 20, 86_400),
];

/// The run limits a pipeline sets in its `limits` block; one it leaves out keeps the run's
/// default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PipelineLimits {
    pub requests: Option<usize>,
    pub pages: Option<usize>,
    pub records: Option<usize>,
    pub response_bytes: Option<usize>,
    pub total_bytes: Option<usize>,
    pub partitions: Option<usize>,
    pub retries: Option<usize>,
    pub retry_delay_seconds: Option<u64>,
    pub deadline_seconds: Option<u64>,
}

impl PipelineLimits {
    /// Read a validated pipeline's `limits` block; a value outside its range is ignored here
    /// because validation already refused it.
    pub fn from_pipeline(pipeline: &serde_json::Value) -> Self {
        let read = |field: &str| -> Option<u64> {
            let (_, low, high) = PIPELINE_LIMIT_FIELDS
                .iter()
                .find(|(name, _, _)| *name == field)?;
            // Validation refuses a value out of range; one read before validation is dropped.
            pipeline
                .get("limits")?
                .get(field)?
                .as_u64()
                .filter(|value| (*low..=*high).contains(value))
        };
        let size = |field: &str| read(field).and_then(|value| usize::try_from(value).ok());
        Self {
            requests: size("max_requests"),
            pages: size("max_pages"),
            records: size("max_records"),
            response_bytes: size("max_response_bytes"),
            total_bytes: size("max_total_bytes"),
            partitions: size("max_partitions"),
            retries: size("max_retries"),
            retry_delay_seconds: read("max_retry_delay_seconds"),
            deadline_seconds: read("deadline_seconds"),
        }
    }
}

use crate::{Diagnostic, diagnostic};
use serde_json::Value;

/// The field of a pipeline's `limits` block that names the share of the run's deadline after
/// which the run opens no new request window (`soft_stop`). It is a fraction, not a whole number,
/// so it is not one of [`PIPELINE_LIMIT_FIELDS`].
pub const SOFT_STOP_FIELD: &str = "soft_stop";

/// The share of the deadline a pipeline that leaves `limits.soft_stop` out gets: 0.8.
pub const DEFAULT_SOFT_STOP: f64 = 0.8;

/// The inclusive range `limits.soft_stop` may take. 1 turns the soft stop off: the run opens
/// windows until its deadline, as it did before the field existed.
pub const SOFT_STOP_RANGE: (f64, f64) = (0.1, 1.0);

fn valid_soft_stop(fraction: f64) -> bool {
    fraction.is_finite() && (SOFT_STOP_RANGE.0..=SOFT_STOP_RANGE.1).contains(&fraction)
}

/// The share of the deadline after which a run of this pipeline opens no new window: its
/// `limits.soft_stop`, or [`DEFAULT_SOFT_STOP`] when it sets none (a value validation refused is
/// ignored here).
pub(crate) fn pipeline_soft_stop(pipeline: &Value) -> f64 {
    pipeline
        .get("limits")
        .and_then(|limits| limits.get(SOFT_STOP_FIELD))
        .and_then(Value::as_f64)
        .filter(|fraction| valid_soft_stop(*fraction))
        .unwrap_or(DEFAULT_SOFT_STOP)
}

/// A pipeline's `limits` block: known fields only, each a whole number in its range, and
/// `soft_stop` a fraction in its own.
pub(crate) fn validate_pipeline_limits(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(limits) = pipeline.get("limits") else {
        return;
    };
    let invalid = |path: String| {
        diagnostic(
            "RNL-PIPELINE-LIMITS-INVALID",
            "pipeline",
            path,
            "limits may set max_requests and max_pages (1 to 10000), max_records (1 to 1000000), max_response_bytes (up to 32 MiB), max_total_bytes (up to 16 GiB), max_partitions (1 to 10000), max_retries (0 to 1000), max_retry_delay_seconds (0 to 3600) and deadline_seconds (20 to 86400), each a whole number, and soft_stop (0.1 to 1), the share of the deadline after which a run opens no new window.",
        )
    };
    let Some(fields) = limits.as_object() else {
        errors.push(invalid("/limits".into()));
        return;
    };
    for (name, value) in fields {
        if name == SOFT_STOP_FIELD {
            if !value.as_f64().is_some_and(valid_soft_stop) {
                errors.push(invalid(format!(
                    "/limits/{}",
                    crate::mapping::json_pointer_escape(name)
                )));
            }
            continue;
        }
        let in_range = PIPELINE_LIMIT_FIELDS
            .iter()
            .find(|(field, _, _)| field == name)
            .is_some_and(|(_, low, high)| {
                value
                    .as_u64()
                    .is_some_and(|value| (*low..=*high).contains(&value))
            });
        if !in_range {
            errors.push(invalid(format!(
                "/limits/{}",
                crate::mapping::json_pointer_escape(name)
            )));
        }
    }
}

pub(crate) fn validate_pipeline_resources(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    let Some(resources) = pipeline.get("resources") else {
        return;
    };
    let invalid = |path: String| {
        diagnostic(
            "RNL-PIPELINE-LIMITS-INVALID",
            "pipeline",
            path,
            "resources accepts integer batch_records from 1 to 100000, and positive batch_bytes, record_bytes and parent_cache_bytes up to 64 GiB.",
        )
    };
    let Some(fields) = resources.as_object() else {
        errors.push(invalid("/resources".into()));
        return;
    };
    for (name, value) in fields {
        if name == "memory_limit_bytes" {
            errors.push(diagnostic(
                "RNL-PIPELINE-LIMITS-INVALID",
                "pipeline",
                "/resources/memory_limit_bytes",
                "resources.memory_limit_bytes is not accepted in the Pipeline document; pass --memory-limit-bytes on the command line instead.",
            ));
            continue;
        }
        let (minimum, maximum) = match name.as_str() {
            "batch_records" => (1, 100_000),
            "batch_bytes" | "record_bytes" | "parent_cache_bytes" => {
                (1, 64_u64 * 1024 * 1024 * 1024)
            }
            _ => (1, 0),
        };
        if !value
            .as_u64()
            .is_some_and(|number| (minimum..=maximum).contains(&number))
        {
            errors.push(invalid(format!(
                "/resources/{}",
                crate::mapping::json_pointer_escape(name)
            )));
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/limits/tests.rs"]
mod tests;
