//! Peak heap of `runnel-transform run`, end to end, as its input grows.
//!
//! This binary installs a counting global allocator that wraps `std::alloc::System` and tracks live
//! and peak heap bytes, as `transform/engine/tests/memory.rs` does for the engine alone and
//! `dev/benchmarks/memory/tests/memory.rs` does for the extractor. A global allocator affects its
//! whole binary, so the measurement lives in this test binary and no other sees it. The allocator
//! counts requested bytes, not RSS.
//!
//! The workload is the one the audit measured: an origin view of rows of about 365 bytes, written
//! by the real object writer to a local directory, and a pipeline with two outputs, one
//! projection that keeps every row and one aggregation into 50 groups, written with
//! `append_deduped` to a second local directory. The measured call is `runnel-transform run --pipeline`
//! with no other flag and no environment variable: the command's own entry, its own stores, its
//! default limits. Both directories are on disk, so the heap holds no object of either.
//!
//! Scenarios run one at a time under `SERIAL`, and each resets the peak before its measured run. A
//! reported peak is the highest live heap during the run minus the live heap when it started.
//!
//! Run `cargo test -p runnel-transform-cli --locked --test memory -- --nocapture` to print the numbers.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::{self, LeasePolicy, TerminalStatus};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use runnel_local::LocalObjectStore;
use runnel_transform_cli::command::{self, ProcessStores, RunArgs};
use runnel_transform_cli::transform::run::NoSecrets;
use serde_json::{Value, json};

// ---------------------------------------------------------------------------
// Named thresholds. If one trips, find what started to hold rows; never delete the assertion.
// ---------------------------------------------------------------------------

/// Rows of one unit of input. A run reads a multiple of it, listed below.
const N: usize = 35_000;
/// The small group of runs, in units of `N`: 35 to 105 thousand rows.
const SMALL_TIMES: [usize; 3] = [1, 2, 3];
/// The large group, in units of `N`: 210 and 280 thousand rows, at least twice the rows of any
/// run of the small group (the audit's 100 thousand to 400 thousand rows, about a third of that
/// here so that a debug build stays quick). Only the largest sizes are in it: a run that holds its
/// rows peaks highest there, and each run costs time in proportion to its rows.
const LARGE_TIMES: [usize; 2] = [6, 8];
/// Rows the origin commits in one object: about what the extractor's 1 MiB parts held in the audit.
const OBJECT_ROWS: usize = 14_000;

/// The highest peak of the large group may exceed the highest peak of the small group by at most
/// this factor: the acceptance of the finding (the peak at 400 thousand rows within 1.25 times the
/// peak at 100 thousand), judged on groups of sizes and not on two runs, because the peak of this
/// run is not one number per size.
///
/// Measured in a release build: 37.4 MiB at 35 thousand rows and 36.3 MiB at 140 thousand (0.97),
/// and 39.7 MiB at 100 thousand and 34.0 MiB at 400 thousand (0.86). The peak does not grow, but it
/// moves in a band with how full the last sort buffer of the deduplicating merge is when the merge
/// starts, and the size at which it is fullest is not a size anyone chose: in a debug build on
/// Linux it is 36.6 MiB at 35 thousand rows, 50.5 at 70 thousand, 30.5 at 105 thousand, 46.0 at
/// 140 thousand, 44.7 at 210 thousand and 51.9 at 280 thousand. Two runs of 35 and 140 thousand
/// rows gave 1.26 on that band, over a limit that a run holding no row should never meet; the
/// groups give 51.9 / 50.5 = 1.03. A run that holds its rows peaks in proportion to them, and its
/// largest peak is about 8/3 times the largest of the small group, so the limit still fails it.
/// `print_the_peak_at_several_sizes` prints the shape at any sizes. Before the run streamed, the
/// same run with a spill directory given by hand took 108.6 MiB at 50 thousand rows and 362.0 MiB
/// at 200 thousand (3.33), and with default settings it failed at every size.
const PEAK_RATIO: f64 = 1.25;
/// Absolute ceiling on the run's peak heap above baseline, whatever the number of rows: well over
/// the band above (up to 52 MiB), and under the 64 MiB buffer of the deduplicating merge plus the
/// working set of the stage.
const PEAK_CEILING_BYTES: usize = 80 * 1024 * 1024;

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
// The origin: a committed view in a local directory
// ---------------------------------------------------------------------------

const ORIGIN_ID: &str = "memory-origin";
const DERIVED_ID: &str = "memory-derived";
const TIMEOUT: Duration = Duration::from_secs(30);

const WORDS: [&str; 10] = [
    "alfa", "bravo", "charlie", "delta", "eco", "foxtrote", "golfe", "hotel", "india", "julieta",
];

/// One row of the audit's load source (`fase-5/fixtures/carga.py`): 12 fields, about 365 bytes of
/// JSON, a pure function of `id`.
fn item(id: usize) -> Value {
    let i = id as u64;
    json!({
        "id": i,
        "name": format!("item-{i:09}"),
        "updated_at": format!("2026-{:02}-{:02}", i % 12 + 1, i % 28 + 1),
        "status": WORDS[id % 10],
        "amount": (i * 7919 % 1_000_003) as f64 / 100.0,
        "quantity": i % 97,
        "active": i.is_multiple_of(3),
        "category": format!("cat-{:02}", i % 50),
        "owner": format!("usuario-{:04}@exemplo.invalid", i % 1000),
        "reference": format!(
            "{:016x}{:08x}",
            i.wrapping_mul(2_654_435_761),
            i * 40_503 % (1 << 32)
        ),
        "description": (0..14).map(|k| WORDS[(id + k) % 10]).collect::<Vec<_>>().join(" "),
        "created_at": format!(
            "2025-{:02}-{:02}T{:02}:{:02}:00Z",
            i % 12 + 1, i % 28 + 1, i % 24, i % 60
        ),
    })
}

fn origin_schema() -> Value {
    json!({"type": "object", "properties": {
        "id": {"type": "integer"}, "name": {"type": "string"}, "updated_at": {"type": "string"},
        "status": {"type": "string"}, "amount": {"type": "number"},
        "quantity": {"type": "integer"}, "active": {"type": "boolean"},
        "category": {"type": "string"}, "owner": {"type": "string"},
        "reference": {"type": "string"}, "description": {"type": "string"},
        "created_at": {"type": "string"}
    }, "required": ["id", "name"]})
}

/// The origin's HTTP source: one endpoint that answers once with the rows of one object.
struct Http {
    body: Vec<u8>,
}

impl HttpPort for Http {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: std::mem::take(&mut self.body),
        })
    }
}

struct FixedTime;

impl Clock for FixedTime {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-10T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("the bounded fixture must not retry")
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(FixedTime))
    }
}

fn write(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// One scenario's directories: the origin's store, the derived project and its store.
struct World {
    dir: PathBuf,
}

impl World {
    fn new(name: &str) -> Self {
        Self::at(Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-memory-{name}")))
    }

    fn at(dir: PathBuf) -> Self {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self { dir }
    }

    fn raw(&self) -> PathBuf {
        self.dir.join("raw")
    }

    fn derived(&self) -> PathBuf {
        self.dir.join("derived")
    }

    /// The origin commits `rows` rows, `OBJECT_ROWS` in each object.
    fn publish_origin(&self, rows: usize) {
        command::register();
        let dir = self.dir.join("origin");
        let source = json!({
            "api_version": "runnel/v1",
            "kind": "manifest",
            "id": "origin-source",
            "version": "0.1.0",
            "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
            "base_url": "https://fixture.invalid/api/",
            "auth": {"type": "none"},
            "check": {"stream_names": ["items"]},
            "streams": [{
                "name": "items",
                "path": "items",
                "method": "GET",
                "records_path": ["records"],
                "schema": origin_schema(),
            }],
        });
        write(&dir.join("source.json"), &source.to_string());
        write(
            &dir.join("pipeline.json"),
            &json!({"id": ORIGIN_ID, "streams": [{"name": "items", "sync_mode": "full_refresh"}]})
                .to_string(),
        );
        write(
            &dir.join("destination.json"),
            &json!({
                "type": "local", "path": self.raw(), "format": "parquet",
                "write_mode": "append", "schema": origin_schema()
            })
            .to_string(),
        );
        let origin = fixture_pipeline::load(
            &dir.join("source.json"),
            &dir.join("pipeline.json"),
            &dir.join("destination.json"),
        )
        .unwrap_or_else(|error| panic!("origin admission failed: {error:?}"));
        let limits = Limits {
            requests: 8,
            pages: 8,
            records: OBJECT_ROWS,
            response_bytes: 32 << 20,
            total_bytes: 64 << 20,
            retries: 0,
            ..Limits::default()
        };
        for (object, first) in (0..rows).step_by(OBJECT_ROWS).enumerate() {
            let records: Vec<Value> = (first..rows.min(first + OBJECT_ROWS)).map(item).collect();
            let body = serde_json::to_vec(&json!({"records": records})).unwrap();
            let run_id = format!("origin-{object}");
            let mut control = LocalObjectStore::new(self.raw()).expect("the origin store opens");
            let objects = LocalObjectStore::new(self.raw()).expect("the origin store opens");
            let (manifest, _) = commit::run_object_with_ports(
                &origin,
                &run_id,
                "attempt",
                "worker",
                &limits,
                |destination| {
                    let selected = origin
                        .plan
                        .selected_stream_descriptors()
                        .iter()
                        .map(|stream| stream.source_index)
                        .collect::<Vec<_>>();
                    ConfiguredRecordSink::new_for_selection(
                        objects,
                        destination,
                        ORIGIN_ID.to_owned(),
                        run_id.clone(),
                        "attempt".into(),
                        BatchLimits {
                            records: OBJECT_ROWS,
                            bytes: 64 << 20,
                            upload_timeout: TIMEOUT,
                        },
                        &selected,
                    )
                },
                &mut control,
                &mut Http { body },
                &mut NoSecrets,
                &mut FixedTime,
                &NeverCancelled,
                LeasePolicy::new(
                    Duration::from_secs(30),
                    Duration::from_secs(5),
                    Duration::from_secs(1),
                    Duration::from_secs(300),
                    Duration::from_secs(10),
                )
                .unwrap(),
            )
            .expect("the origin run starts");
            assert_eq!(
                manifest.status,
                TerminalStatus::Succeeded,
                "the origin run {run_id} failed: {:?} at {:?}",
                manifest.safe_error_code,
                runnel_core::sources::failure::take_failure()
            );
        }
    }

    /// Writes the derived project: the view source, the pipeline with its two outputs, and the
    /// local destination.
    fn write_derived(&self) -> PathBuf {
        // The project directory is the `pipelines` folder of a bundle, beside its `manifests`.
        let dir = self.dir.join("project/pipelines");
        write(
            &dir.join("../manifests/origin/manifest.yaml"),
            &format!(
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: {ORIGIN_ID}\n  path: {}\n  format: parquet\nstreams:\n  - name: items\n",
                self.raw().display()
            ),
        );
        let pipeline = json!({
            "api_version": "runnel/v1", "kind": "pipeline", "id": DERIVED_ID,
            "source": {"manifest": "origin"},
            "destination": {
                "manifest": "local",
                "config": {"path": self.derived(), "format": "parquet"},
            },
            "streams": [{"name": "items", "sync_mode": "incremental"}],
            "transform": {(DERIVED_ID): {
                "inputs": [{"stream": "items"}],
                "outputs": {
                    "items_clean": {
                        "sql": "transform/items_clean.sql", "primary_key": ["id"],
                        "schema": {"type": "object", "properties": {
                            "id": {"type": "integer"}, "name_upper": {"type": "string"},
                            "updated_at": {"type": "string"}, "status": {"type": "string"},
                            "amount_dobro": {"type": "number"},
                            "description_len": {"type": "integer"}
                        }, "required": ["id"]}
                    },
                    "items_por_categoria": {
                        "sql": "transform/items_por_categoria.sql", "primary_key": ["category"],
                        "schema": {"type": "object", "properties": {
                            "category": {"type": "string"}, "itens": {"type": "integer"},
                            "amount_total": {"type": "number"}
                        }, "required": ["category"]}
                    }
                }
            }}
        });
        write(&dir.join("pipeline.json"), &pipeline.to_string());
        write(&dir.join("transform/items_clean.sql"), PROJECTION);
        write(&dir.join("transform/items_por_categoria.sql"), AGGREGATION);
        dir.join("pipeline.json")
    }

    /// The rows the committed view of an output table holds.
    fn output_rows(&self, table: &str) -> u64 {
        let mut store = LocalObjectStore::open_existing(self.derived()).expect("the derived store");
        let view = commit::resolve_stream_view(
            &mut store,
            &format!("{DERIVED_ID}--{table}"),
            &commit::stream_key(None, table),
            TIMEOUT,
        )
        .expect("the view resolves")
        .unwrap_or_else(|| panic!("{table} has no committed view"));
        view.objects.iter().map(|object| object.records).sum()
    }
}

// ---------------------------------------------------------------------------
// The measured run
// ---------------------------------------------------------------------------

#[derive(clap::Parser)]
struct Cli {
    #[command(flatten)]
    run: RunArgs,
}

/// `runnel-transform run --pipeline <file>`, with no other flag, through the command's own entry and
/// stores. Returns the exit code, what the command printed, and the peak heap above the baseline.
fn transform_run(pipeline: &Path) -> (u8, String, usize) {
    use clap::Parser;
    let cli = Cli::parse_from(["transform-run", "--pipeline", pipeline.to_str().unwrap()]);
    let mut console = command::Collect::default();
    let baseline = reset_peak();
    let code = command::execute(&cli.run, &ProcessStores, &NeverCancelled, &mut console);
    let peak = peak_since(baseline);
    (code, format!("{}{}", console.stdout, console.stderr), peak)
}

/// Publishes `rows` origin rows, runs the transform over them, checks both outputs, and returns
/// the run's peak heap.
fn measure(rows: usize) -> usize {
    let world = World::new(&rows.to_string());
    world.publish_origin(rows);
    let pipeline = world.write_derived();
    let (code, printed, peak) = transform_run(&pipeline);
    assert_eq!(code, 0, "{rows} rows: the run failed: {printed}");
    assert_eq!(world.output_rows("items_clean"), rows as u64);
    assert_eq!(world.output_rows("items_por_categoria"), 50);
    let _ = std::fs::remove_dir_all(&world.dir);
    peak
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

/// The peak of a run of `N * factor` rows, for each `factor` in `times`, as (rows, peak) pairs.
fn measure_group(times: &[usize]) -> Vec<(usize, usize)> {
    times
        .iter()
        .map(|factor| (N * factor, measure(N * factor)))
        .collect()
}

fn highest(group: &[(usize, usize)]) -> usize {
    group.iter().map(|(_, peak)| *peak).max().unwrap_or(0)
}

/// Every point of a group, to print with the verdict.
fn points(group: &[(usize, usize)]) -> String {
    group
        .iter()
        .map(|(rows, peak)| format!("{rows} rows {:.2} MiB", mib(*peak)))
        .collect::<Vec<_>>()
        .join("; ")
}

#[test]
fn a_run_with_default_settings_does_not_grow_with_its_input() {
    let _serial = serial();
    let small = measure_group(&SMALL_TIMES);
    let large = measure_group(&LARGE_TIMES);
    let (small_peak, large_peak) = (highest(&small), highest(&large));
    let ratio = large_peak as f64 / small_peak as f64;
    eprintln!(
        "runnel-transform run: small group {}; large group {}; highest {:.2} MiB and {:.2} MiB; ratio {ratio:.2}",
        points(&small),
        points(&large),
        mib(small_peak),
        mib(large_peak)
    );
    assert!(
        ratio <= PEAK_RATIO,
        "the highest peak of the large group is {ratio:.2} times the highest of the small group \
         (limit {PEAK_RATIO}): small group {}; large group {}",
        points(&small),
        points(&large)
    );
    let highest_of_all = small_peak.max(large_peak);
    assert!(
        highest_of_all <= PEAK_CEILING_BYTES,
        "the highest peak is {:.2} MiB, over the ceiling of {:.2} MiB: small group {}; large group {}",
        mib(highest_of_all),
        mib(PEAK_CEILING_BYTES),
        points(&small),
        points(&large)
    );
}

/// Not a test: prints the peak heap of the run at several sizes, to see its shape when a threshold
/// above trips. `RUNNEL_TRANSFORM_MEMORY_SIZES` names the sizes, in rows, separated by commas.
#[test]
#[ignore = "prints the peak heap at the sizes RUNNEL_TRANSFORM_MEMORY_SIZES names"]
fn print_the_peak_at_several_sizes() {
    let _serial = serial();
    let sizes = std::env::var("RUNNEL_TRANSFORM_MEMORY_SIZES").expect("the sizes");
    for rows in sizes.split(',') {
        let rows: usize = rows.trim().parse().expect("a number of rows");
        eprintln!(
            "runnel-transform run: {rows} rows peak {:.2} MiB",
            mib(measure(rows))
        );
    }
}

/// Not a test: writes the workload to a directory, for measuring the `runnel-transform` binary itself under
/// `/usr/bin/time -l` or a cgroup. `RUNNEL_TRANSFORM_MEMORY_FIXTURE_DIR` names an absolute directory, which
/// is replaced, and `RUNNEL_TRANSFORM_MEMORY_FIXTURE_ROWS` the rows of the origin. Then run
/// `runnel-transform run --pipeline <dir>/project/pipeline.json`.
#[test]
#[ignore = "writes a fixture for measuring the binary; needs RUNNEL_TRANSFORM_MEMORY_FIXTURE_DIR and RUNNEL_TRANSFORM_MEMORY_FIXTURE_ROWS"]
fn write_the_workload_for_measuring_the_binary() {
    let _serial = serial();
    let dir =
        PathBuf::from(std::env::var("RUNNEL_TRANSFORM_MEMORY_FIXTURE_DIR").expect("the directory"));
    assert!(dir.is_absolute(), "the directory must be absolute");
    let rows: usize = std::env::var("RUNNEL_TRANSFORM_MEMORY_FIXTURE_ROWS")
        .expect("the rows")
        .parse()
        .expect("a number of rows");
    let world = World::at(dir);
    world.publish_origin(rows);
    let pipeline = world.write_derived();
    eprintln!(
        "wrote {rows} origin rows; run: runnel-transform run --pipeline {}",
        pipeline.display()
    );
}
