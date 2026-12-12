//! Peak heap of a run as its input grows.
//!
//! This binary installs a counting global allocator that wraps `std::alloc::System` and tracks live
//! and peak heap bytes, as `dev/benchmarks/memory/tests/memory.rs` does for the extractor. A global
//! allocator affects its whole binary, so the measurement lives in this test binary and no other
//! sees it. The allocator counts requested bytes, not RSS.
//!
//! The workload is the one the audit measured: rows of about 365 bytes, one projection that keeps
//! every row and one aggregation into 50 groups.
//!
//! Scenarios run one at a time under `SERIAL`, and each resets the peak before its measured run. A
//! reported peak is the highest live heap during the run minus the live heap when it started.
//!
//! Run `cargo test -p runnel-transform --locked --test memory -- --nocapture` to print the measured numbers.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use runnel_transform::{Batches, Limits, Relation, TransformError};

// ---------------------------------------------------------------------------
// Named thresholds. If one trips, find what started to hold rows; never delete the assertion.
// ---------------------------------------------------------------------------

/// Rows in the small run. The large run has `SCALE` times as many.
const N: usize = 25_000;
/// Growth factor between the small and the large run: 100 thousand to 400 thousand rows in the
/// audit, a quarter of that here so that a debug build stays quick.
const SCALE: usize = 4;
/// Rows in one input batch.
const BATCH_ROWS: usize = 1_000;

/// A streaming run's peak may grow by at most this factor while its input grows `SCALE` times: the
/// acceptance of the finding (the peak at 400 thousand rows within 1.25 times the peak at 100
/// thousand), and the factor the extractor's streaming modes are held to.
const STREAMING_PEAK_RATIO: f64 = 1.25;
/// Absolute ceiling on a streaming run's peak heap above baseline. Measured: 5.9 to 6.2 MiB with
/// batches of `BATCH_ROWS` rows of about 365 bytes.
const STREAMING_PEAK_CEILING_BYTES: usize = 16 * 1024 * 1024;

/// A run that holds its input and its output grows by about `SCALE` while the input grows `SCALE`
/// times. The guard keeps the measurement honest: it must see that growth.
const BUFFERING_MIN_RATIO: f64 = 3.0;

const PROJECTION: &str = "SELECT id, upper(name) AS name_upper, updated_at, status, \
    amount * 2 AS amount_dobro, CAST(length(description) AS BIGINT) AS description_len \
    FROM items WHERE id IS NOT NULL";
const AGGREGATION: &str = "SELECT coalesce(category, 'sem-categoria') AS category, \
    CAST(count(*) AS BIGINT) AS itens, sum(amount) AS amount_total FROM items GROUP BY 1";

// ---------------------------------------------------------------------------
// Counting allocator
// ---------------------------------------------------------------------------

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);

struct CountingAllocator;

fn grew(bytes: usize) {
    let live = LIVE_BYTES.fetch_add(bytes, Ordering::Relaxed) + bytes;
    PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
}

fn shrank(bytes: usize) {
    LIVE_BYTES.fetch_sub(bytes, Ordering::Relaxed);
}

// Implementing `GlobalAlloc` requires `unsafe impl`. Every method delegates to `System` with the
// caller's arguments unchanged and only updates counters.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout contract is forwarded unchanged.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            grew(layout.size());
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's layout contract is forwarded unchanged.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            grew(layout.size());
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: `pointer` came from this allocator (hence `System`) with `layout`.
        unsafe { System.dealloc(pointer, layout) };
        shrank(layout.size());
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: `pointer` came from `System` with `layout`; arguments are unchanged.
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            if new_size >= layout.size() {
                grew(new_size - layout.size());
            } else {
                shrank(layout.size() - new_size);
            }
        }
        moved
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Starts a measurement window: the peak restarts at the current live heap, which is returned as
/// the window's baseline.
fn reset_peak() -> usize {
    let live = LIVE_BYTES.load(Ordering::Relaxed);
    PEAK_BYTES.store(live, Ordering::Relaxed);
    live
}

fn peak_since(baseline: usize) -> usize {
    PEAK_BYTES.load(Ordering::Relaxed).saturating_sub(baseline)
}

/// Serializes scenarios: the counters are process-wide.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

// ---------------------------------------------------------------------------
// Workload
// ---------------------------------------------------------------------------

fn items_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("category", DataType::Utf8, true),
        Field::new("status", DataType::Utf8, true),
        Field::new("updated_at", DataType::Utf8, true),
        Field::new("amount", DataType::Float64, true),
        Field::new("description", DataType::Utf8, true),
    ]))
}

/// The batch of rows `first..first + rows`. Every value is a function of the row number, so a batch
/// is the same whenever it is made. A row holds about 365 bytes.
fn items_batch(first: usize, rows: usize) -> RecordBatch {
    let ids = first..first + rows;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            ids.clone().map(|id| id as i64),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|id| format!("item number {id:010}")),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|id| format!("category-{:02}", id % 50)),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.clone()
                .map(|id| if id % 3 == 0 { "active" } else { "archived" }),
        )),
        Arc::new(StringArray::from_iter_values(ids.clone().map(|id| {
            format!("2026-01-{:02}T00:00:{:02}Z", id % 28 + 1, id % 60)
        }))),
        Arc::new(Float64Array::from_iter_values(
            ids.clone().map(|id| id as f64 / 4.0),
        )),
        Arc::new(StringArray::from_iter_values(
            ids.map(|id| format!("{id:010} {}", "d".repeat(260))),
        )),
    ];
    RecordBatch::try_new(items_schema(), columns).expect("the batch matches the schema")
}

fn limits() -> Limits {
    Limits {
        max_memory_bytes: 1 << 30,
        max_input_rows: 10_000_000,
        max_input_bytes: 1 << 30,
    }
}

/// `rows` rows made a batch at a time, when the query asks for them: nothing of the relation
/// exists before a scan and nothing is kept after it.
struct Generated {
    rows: usize,
}

impl Relation for Generated {
    fn schema(&self) -> SchemaRef {
        items_schema()
    }

    fn scan(&self) -> Batches {
        Box::new(
            (0..self.rows / BATCH_ROWS)
                .map(|index| Ok::<_, String>(items_batch(index * BATCH_ROWS, BATCH_ROWS))),
        )
    }
}

/// The peak heap of a streaming run over `rows` generated rows, whose sink counts each result
/// batch and drops it, and the rows `items_clean` received.
fn streaming_peak(rows: usize) -> usize {
    let baseline = reset_peak();
    let relation: Arc<dyn Relation> = Arc::new(Generated { rows });
    let inputs = BTreeMap::from([("items".to_owned(), relation)]);
    let mut received: BTreeMap<String, usize> = BTreeMap::new();
    runnel_transform::run_streaming(
        &inputs,
        &[
            ("items_clean", PROJECTION),
            ("items_por_categoria", AGGREGATION),
        ],
        &limits(),
        None,
        Arc::new(AtomicBool::new(false)),
        |name, batch| {
            *received.entry(name.to_owned()).or_default() += batch.num_rows();
            Ok::<(), TransformError>(())
        },
    )
    .expect("the run succeeds");
    assert_eq!(received["items_clean"], rows);
    assert_eq!(received["items_por_categoria"], 50);
    peak_since(baseline)
}

/// The finding: Runnel Transform held its whole input and each whole output, so its memory grew with the
/// number of rows. A streaming run reads and hands over a few batches at a time, so four times the
/// rows must not take more than `STREAMING_PEAK_RATIO` times the heap.
#[test]
fn a_streaming_run_does_not_grow_with_the_input() {
    let _serial = serial();
    let small = streaming_peak(N);
    let large = streaming_peak(N * SCALE);
    let ratio = large as f64 / small as f64;
    println!(
        "streaming: {N} rows peak {:.2} MiB, {} rows peak {:.2} MiB, ratio {ratio:.2}",
        mib(small),
        N * SCALE,
        mib(large),
    );
    assert!(
        ratio <= STREAMING_PEAK_RATIO,
        "the peak grew {ratio:.2} times while the input grew {SCALE} times"
    );
    assert!(
        large <= STREAMING_PEAK_CEILING_BYTES,
        "the peak is {:.2} MiB, over the ceiling of {:.2} MiB",
        mib(large),
        mib(STREAMING_PEAK_CEILING_BYTES),
    );
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

/// The peak heap of a run that holds its whole input as batches and collects each output.
fn held_peak(rows: usize) -> usize {
    let baseline = reset_peak();
    let batches: Vec<RecordBatch> = (0..rows / BATCH_ROWS)
        .map(|index| items_batch(index * BATCH_ROWS, BATCH_ROWS))
        .collect();
    let inputs = BTreeMap::from([("items".to_owned(), batches)]);
    let outputs = runnel_transform::run(
        &inputs,
        &[
            ("items_clean", PROJECTION),
            ("items_por_categoria", AGGREGATION),
        ],
        &limits(),
    )
    .expect("the run succeeds");
    let kept: usize = outputs["items_clean"]
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(kept, rows);
    peak_since(baseline)
}

/// The guard of the measurement: a run over held batches that collects its outputs grows with its
/// input, and the allocator sees it.
#[test]
fn a_run_that_holds_its_input_and_output_grows_with_the_input() {
    let _serial = serial();
    let small = held_peak(N);
    let large = held_peak(N * SCALE);
    let ratio = large as f64 / small as f64;
    println!(
        "held: {N} rows peak {:.2} MiB, {} rows peak {:.2} MiB, ratio {ratio:.2}",
        mib(small),
        N * SCALE,
        mib(large),
    );
    assert!(
        ratio >= BUFFERING_MIN_RATIO,
        "the buffering guard must see growth: ratio {ratio:.2}"
    );
}
