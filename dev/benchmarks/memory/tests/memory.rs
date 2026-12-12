//! Offline peak-heap proof for every sync mode (AD-6).
//!
//! This binary installs a counting global allocator that wraps
//! `std::alloc::System` and tracks live and peak heap bytes. A global allocator
//! affects its whole binary, so the measurement lives in this package and no
//! other test binary sees it. The allocator counts requested bytes, not RSS, so
//! it excludes allocator fragmentation, thread stacks, and the binary itself;
//! `docs/operations/memory-sizing.md` adds headroom for those.
//!
//! Every scenario drives the real public path: `runnel_core::load_files`, then
//! `ExecutionPlan::execute_and_commit_selected_streams` with the production
//! `runnel_formats::ConfiguredRecordSink` and the CLI's batch limits. A
//! synthetic HTTP fake generates deterministic pages on demand, and an
//! in-memory object store keeps only the size and digest of each object staged
//! during a measured run (a real upload leaves the process once written). No
//! scenario touches the network or a cloud service.
//!
//! Scenarios run one at a time under `SERIAL`, and each resets the peak before
//! its measured run. A reported peak is the highest live heap during the run
//! minus the live heap when it started.
//!
//! Run `cargo test -p runnel-memory-benchmark --locked -- --nocapture` to print
//! the measured numbers.

#[path = "../../../test-fixtures/src/connection.rs"]
mod fixture_connection;

#[path = "../../../../runnel/core/tests/common/mod.rs"]
mod object_fixtures;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::io::{Read, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, ObjectRef, VersionedObject,
};
use runnel_core::execution::{
    Clock, CompletingRecordSink, DeduplicationInput, ExecutionError, HttpPort, HttpRequest,
    HttpResponse, HttpStreamResponse, InstanceLimits, Limits, Mode, NeverCancelled, ObjectPort,
    RecordSink, ResourceLimits, ResourceProfile, SecretPort, SecretValue,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

// ---------------------------------------------------------------------------
// Named, documented thresholds. If CI noise trips one, raise it and record the
// reason in docs/operations/memory-sizing.md; never delete the assertion.
// ---------------------------------------------------------------------------

/// Records in the small run. Streaming modes also run `SCALE` times as many.
/// 10,000 keeps each debug-build scenario manageable while the ratio catches
/// any streaming path that retains more than about 64 bytes per record.
const N: usize = 10_000;
/// Growth factor between the small and the large run.
const SCALE: usize = 4;
/// Records per synthetic HTTP page (one decoded page is the unit AD-6 bounds).
const PAGE_SIZE: usize = 1_000;

/// A streaming mode's peak may grow by at most this factor while its input
/// grows `SCALE` times. A path that buffers the run grows near `SCALE` (the
/// buffering guard measures 3.98x). Measured streaming growth is 1.003x; the
/// allocator count is deterministic, so the margin is for future small
/// per-run bookkeeping, not noise.
const STREAMING_PEAK_RATIO: f64 = 1.25;
/// Absolute ceiling on a streaming mode's peak heap above baseline. Measured:
/// 7.34 MiB (Avro) and 8.27 MiB (Parquet) at `PAGE_SIZE` records per page.
const STREAMING_PEAK_CEILING_BYTES: usize = 16 * 1024 * 1024;

/// Dedup modes buffer the run by design. Their peak is bounded against the
/// budget the runtime enforces on them: the serialized JSON bytes of every row
/// entering the merge (committed rows decoded from the prior view plus the
/// run's buffered rows), which `deduplicate_records` caps at
/// `Limits::total_bytes` and the dedup sink at `MAX_DEDUP_BUFFER_BYTES`. This is
/// the heap each budget byte may cost. Current measured maximum: 7.54
/// (`overwrite_deduped`, both formats); the runtime guard remains 16 to leave
/// room for schema and row-shape variation.
const DEDUP_HEAP_PER_BUDGET_BYTE: f64 = 16.0;
/// The buffer limit of a 1 GiB instance, which the N+N deduplicating merges run under: a row
/// carries its control columns and its whole record in `_runnel_data_json`, so the 2N rows of these
/// merges no longer fit the 64 MiB a 512 MiB instance gives.
const DEDUP_BUFFER_1_GIB: usize = 128 * 1024 * 1024;

/// Fixed overhead a dedup run may add on top of its per-byte cost: one HTTP
/// page, one writer batch, and control records (the streaming peak, doubled).
const DEDUP_FIXED_OVERHEAD_BYTES: usize = 16 * 1024 * 1024;

/// Batch limits `runnel run` passes to the GCS sink (runnel/cli).
const CLI_BATCH_RECORDS: usize = 1_000;
const CLI_BATCH_BYTES: usize = 8 * 1024 * 1024;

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

// Implementing `GlobalAlloc` requires `unsafe impl`. Every method delegates to
// `System` with the caller's arguments unchanged and only updates counters.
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

/// Start a measurement window: the peak restarts at the current live heap,
/// which is returned as the window's baseline.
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
// Fakes
// ---------------------------------------------------------------------------

struct StoredOutput {
    generation: u64,
    sha256: String,
    len: usize,
    /// Kept only while seeding a committed view that a later run reads back.
    bytes: Option<Arc<[u8]>>,
}

#[derive(Default)]
struct StoreState {
    outputs: HashMap<String, StoredOutput>,
    control: HashMap<String, VersionedObject>,
    next_generation: u64,
    retain_output_bytes: bool,
    maintenance_validation: Option<maintenance::OutputValidation>,
    alternating_validation: Option<gate_shapes::AlternatingValidation>,
    upload_delay: Duration,
    output_puts: usize,
    output_verifications: usize,
    output_reads: usize,
    control_reads: usize,
    control_creates: usize,
    control_cas: usize,
    control_bytes_read: usize,
    control_bytes_written: usize,
}

/// In-memory GCS stand-in for staged outputs and control records.
#[derive(Clone, Default)]
struct MemoryStore(Arc<Mutex<StoreState>>);

impl MemoryStore {
    fn retain_output_bytes(&self, retain: bool) {
        self.0.lock().unwrap().retain_output_bytes = retain;
    }

    /// Every object the connection's views hold: the inline ones and those in segments.
    fn view_objects(&self, connection_id: &str) -> Vec<ObjectRef> {
        let pointer = self.pointer(connection_id);
        pointer
            .streams
            .iter()
            .flat_map(|(stream, view)| {
                runnel_core::commit::view_objects(
                    &mut self.clone(),
                    connection_id,
                    stream,
                    view,
                    Duration::from_secs(30),
                )
                .expect("the published view reads")
            })
            .collect()
    }

    fn pointer(&self, connection_id: &str) -> CommitPointer {
        let state = self.0.lock().unwrap();
        let path = format!("connections/{connection_id}/commit-pointer.json");
        serde_json::from_slice(&state.control[&path].bytes).unwrap()
    }
}

impl ObjectPort for MemoryStore {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut state = self.0.lock().unwrap();
        state.output_puts += 1;
        if state.outputs.contains_key(path) {
            return Err(ExecutionError::Sink);
        }
        state.next_generation += 1;
        let generation = state.next_generation;
        if let Some(validation) = &mut state.maintenance_validation {
            validation.check(path, &data);
        }
        if let Some(validation) = &mut state.alternating_validation {
            validation.check(path, &data);
        }
        if !state.upload_delay.is_zero() {
            thread::sleep(state.upload_delay);
        }
        let output = StoredOutput {
            generation,
            sha256: runnel_core::digest::sha256_hex(&data),
            len: data.len(),
            bytes: state.retain_output_bytes.then(|| Arc::from(data)),
        };
        state.outputs.insert(path.to_owned(), output);
        Ok(generation)
    }
}

impl StoreState {
    fn output(&self, reference: &ObjectRef) -> Result<&StoredOutput, CommitError> {
        let output = self
            .outputs
            .get(&reference.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if output.generation != reference.generation
            || output.len as u64 != reference.bytes
            || output.sha256 != reference.sha256
            || output.bytes.as_ref().is_some_and(|bytes| {
                bytes.len() != output.len || runnel_core::digest::sha256_hex(bytes) != output.sha256
            })
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(output)
    }
}

impl CommitControlPort for MemoryStore {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        let mut state = self.0.lock().unwrap();
        state.control_reads += 1;
        let value = state.control.get(path).cloned();
        state.control_bytes_read += value.as_ref().map_or(0, |object| object.bytes.len());
        Ok(value)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        let mut state = self.0.lock().unwrap();
        state.control_creates += 1;
        state.control_bytes_written += bytes.len();
        if state.control.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        state.next_generation += 1;
        let generation = state.next_generation;
        state
            .control
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        let mut state = self.0.lock().unwrap();
        state.control_cas += 1;
        state.control_bytes_written += bytes.len();
        if state.control.get(path).map(|object| object.generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        state.next_generation += 1;
        let generation = state.next_generation;
        state
            .control
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(&mut self, reference: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        let mut state = self.0.lock().unwrap();
        state.output_verifications += 1;
        state.output(reference).map(|_| ())
    }

    fn read_output(
        &mut self,
        reference: &ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let mut state = self.0.lock().unwrap();
        state.output_reads += 1;
        let output = state.output(reference)?;
        if output.len > max_bytes {
            return Err(CommitError::InvalidPreparedOutput);
        }
        output
            .bytes
            .as_ref()
            .map(|bytes| bytes.to_vec())
            .ok_or(CommitError::StoreFailure)
    }
}

/// Deterministic rows: `count` rows whose ids run from `first_id`, except the
/// last `duplicates` rows, which repeat the ids of the first `duplicates` rows.
#[derive(Clone, Copy)]
struct Rows {
    first_id: usize,
    count: usize,
    duplicates: usize,
}

impl Rows {
    fn unique(count: usize) -> Self {
        Self::from(0, count)
    }

    fn from(first_id: usize, count: usize) -> Self {
        Self {
            first_id,
            count,
            duplicates: 0,
        }
    }

    fn id(&self, row: usize) -> usize {
        let fresh = self.count - self.duplicates;
        self.first_id + if row < fresh { row } else { row - fresh }
    }
}

/// Serves `rows` as pages of `PAGE_SIZE`, generated on demand.
struct SyntheticApi {
    rows: Rows,
    next_page: usize,
}

impl SyntheticApi {
    fn new(rows: Rows) -> Self {
        Self { rows, next_page: 0 }
    }
}

/// Page `page` of `rows` as a JSON body: `PAGE_SIZE` deterministic rows, the last page short.
fn synthetic_page(rows: Rows, page: usize) -> String {
    let start = (page * PAGE_SIZE).min(rows.count);
    let end = (start + PAGE_SIZE).min(rows.count);
    let mut body = String::with_capacity((end - start) * 400 + 16);
    body.push_str(r#"{"items":["#);
    for row in start..end {
        if row > start {
            body.push(',');
        }
        write_row(&mut body, rows, row);
    }
    body.push_str("]}");
    body
}

/// Row `row` of `rows` as one compact JSON object.
fn write_row(body: &mut String, rows: Rows, row: usize) {
    let id = rows.id(row);
    let day = 1 + row % 28;
    // `amount` stays integral: a fractional value in a declared
    // `number` property currently fails source validation with
    // `ExecutionError::Response` (found by this measurement, not changed here).
    write!(
        body,
        concat!(
            r#"{{"id":{id},"date":"2026-09-{day:02}","name":"customer-{id:08}","#,
            r#""email":"user-{id:08}@example.invalid","status":"{status}","#,
            r#""amount":{amount},"quantity":{quantity},"active":{active},"#,
            r#""city":"city-{city:03}","country":"country-{country:02}","#,
            r#""updated_at":"2026-09-{day:02}T12:{minute:02}:00Z","#,
            r#""notes":"row {row:08} synthetic note for the bounded-memory proof; "#,
            r#"deterministic, moderately wide, and never sent anywhere."}}"#
        ),
        id = id,
        day = day,
        status = ["active", "paused", "closed"][row % 3],
        amount = row % 10_000,
        quantity = row % 97,
        active = row.is_multiple_of(2),
        city = row % 500,
        country = row % 50,
        minute = row % 60,
        row = row,
    )
    .unwrap();
}

impl HttpPort for SyntheticApi {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://example.invalid/items"));
        let body = synthetic_page(self.rows, self.next_page);
        self.next_page += 1;
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: body.into_bytes(),
        })
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("the synthetic source has no authentication")
    }
}

/// When `MX_REAL_CLOCK=1` the harness clock runs from its fixed start instead of standing still,
/// so a run longer than the lease's renewal point exercises the renewal as a process does.
static CLOCK_START: std::sync::OnceLock<Option<std::time::Instant>> = std::sync::OnceLock::new();

fn running_clock_start() -> Option<std::time::Instant> {
    *CLOCK_START.get_or_init(|| {
        (std::env::var("MX_REAL_CLOCK").as_deref() == Ok("1")).then(std::time::Instant::now)
    })
}

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        let start = DateTime::parse_from_rfc3339("2026-10-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        match running_clock_start() {
            Some(began) => start + chrono::Duration::from_std(began.elapsed()).unwrap(),
            None => start,
        }
    }
    fn elapsed(&self) -> Duration {
        running_clock_start().map_or(Duration::ZERO, |began| began.elapsed())
    }
    fn sleep(&mut self, duration: Duration) {
        assert!(
            running_clock_start().is_some(),
            "the synthetic source never asks for a retry"
        );
        thread::sleep(duration);
    }
}

#[derive(Default)]
struct SinkCounters {
    records: usize,
    buffered_json_bytes: usize,
    committed_object_bytes: usize,
}

/// Counts what the dedup budgets count, then forwards to the real sink. It
/// sizes each record with an allocation-free writer, so it adds no heap.
struct MeteredSink<S> {
    inner: S,
    counters: Arc<Mutex<SinkCounters>>,
}

struct ByteCounter(usize);
impl std::io::Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<S: RecordSink> RecordSink for MeteredSink<S> {
    fn file_sinks(&self) -> Option<Arc<dyn runnel_core::execution::FileSinkProvider>> {
        self.inner.file_sinks()
    }
    fn admitted_run_memory(&self) -> Option<Arc<runnel_core::execution::MemoryBudget>> {
        self.inner.admitted_run_memory()
    }
    fn retain_destination_reservation(
        &mut self,
        permit: runnel_core::execution::MemoryPermit,
    ) -> Option<runnel_core::execution::MemoryPermit> {
        self.inner.retain_destination_reservation(permit)
    }

    fn destination_buffer_metrics(&self) -> runnel_core::execution::DestinationBufferMetrics {
        self.inner.destination_buffer_metrics()
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let started = std::time::Instant::now();
        let mut bytes = ByteCounter(0);
        for record in records {
            serde_json::to_writer(&mut bytes, record).map_err(|_| ExecutionError::Sink)?;
        }
        {
            let mut counters = self.counters.lock().unwrap();
            counters.records += records.len();
            counters.buffered_json_bytes += bytes.0;
        }
        METERING_MICROS.fetch_add(started.elapsed().as_micros() as usize, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let result = self.inner.page(stream_index, records);
        SINK_PAGE_MICROS.fetch_add(started.elapsed().as_micros() as usize, Ordering::SeqCst);
        result
    }
}

impl<S: CompletingRecordSink> CompletingRecordSink for MeteredSink<S> {
    fn finish_with_metrics(self) -> Result<runnel_core::execution::SinkCompletion, ExecutionError> {
        self.inner.finish_with_metrics()
    }

    fn finish(self) -> Result<Vec<ObjectRef>, ExecutionError> {
        self.inner.finish()
    }

    fn spills_deduplication(&self) -> bool {
        self.inner.spills_deduplication()
    }

    fn spill_committed_object(
        &mut self,
        stream_index: usize,
        object: Vec<u8>,
        max_records: usize,
        max_bytes: usize,
        progress: &mut dyn runnel_core::execution::DeduplicationProgress,
    ) -> Result<(), ExecutionError> {
        self.counters.lock().unwrap().committed_object_bytes += object.len();
        self.inner
            .spill_committed_object(stream_index, object, max_records, max_bytes, progress)
    }

    fn finish_deduplicated(
        self,
        input: DeduplicationInput,
    ) -> Result<Vec<ObjectRef>, ExecutionError> {
        self.counters.lock().unwrap().committed_object_bytes += input
            .committed_objects
            .values()
            .flatten()
            .map(Vec::len)
            .sum::<usize>();
        self.inner.finish_deduplicated(input)
    }
}

// ---------------------------------------------------------------------------
// Scenario plumbing
// ---------------------------------------------------------------------------

const CONNECTION_ID: &str = "memory-proof";

const PROPERTIES: &str = r#"{"id":{"type":"integer"},"date":{"type":"string","format":"date"},"name":{"type":"string"},"email":{"type":"string"},"status":{"type":"string"},"amount":{"type":"number"},"quantity":{"type":"integer"},"active":{"type":"boolean"},"city":{"type":"string"},"country":{"type":"string"},"updated_at":{"type":"string"},"notes":{"type":"string"}}"#;

fn scenario_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("memory")
        .join(name);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Load the synthetic connection through the public preflight.
fn load(
    name: &str,
    sync_mode: &str,
    format: &str,
    write_mode: &str,
) -> runnel_core::ValidatedConfiguration {
    load_from(
        name,
        sync_mode,
        format,
        write_mode,
        "https://example.invalid/items",
    )
}

/// `load` for a source that requests `url`.
fn load_from(
    name: &str,
    sync_mode: &str,
    format: &str,
    write_mode: &str,
    url: &str,
) -> runnel_core::ValidatedConfiguration {
    object_fixtures::register_objects();
    let dir = scenario_dir(name);
    let source = dir.join("manifest.json");
    let connection = dir.join("connection.yaml");
    let destination = dir.join("destination.yaml");
    std::fs::write(
        &source,
        format!(
            r#"{{
              "type":"DeclarativeSource","version":"7.28.0",
              "check":{{"type":"CheckStream","stream_names":["items"]}},
              "streams":[{{"type":"DeclarativeStream","name":"items","primary_key":"id",
                "retriever":{{"type":"SimpleRetriever",
                  "requester":{{"type":"HttpRequester","url":"{url}"}},
                  "record_selector":{{"type":"RecordSelector","extractor":{{"type":"DpathExtractor","field_path":["items"]}}}},
                  "paginator":{{"type":"DefaultPaginator",
                    "pagination_strategy":{{"type":"PageIncrement","page_size":{PAGE_SIZE}}},
                    "page_token_option":{{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}}}}}},
                "incremental_sync":{{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-01-01"}},
                "schema_loader":{{"type":"InlineSchemaLoader","schema":{{"type":"object","required":["id"],"properties":{PROPERTIES}}}}}}}]
            }}"#
        ),
    )
    .unwrap();
    std::fs::write(
        &connection,
        format!("id: {CONNECTION_ID}\nstreams:\n  - name: items\n    sync_mode: {sync_mode}\n"),
    )
    .unwrap();
    std::fs::write(
        &destination,
        format!(
            "type: gcs\nbucket: example-bucket\nformat: {format}\nwrite_mode: {write_mode}\nschema: {{\"type\":\"object\",\"required\":[\"id\"],\"properties\":{PROPERTIES}}}\n"
        ),
    )
    .unwrap();
    fixture_connection::load(&source, &connection, &destination)
        .unwrap_or_else(|_| panic!("{name}: synthetic configuration must validate"))
}

#[derive(Debug)]
struct Measurement {
    label: String,
    records: usize,
    peak_bytes: usize,
    buffered_json_bytes: usize,
    committed_object_bytes: usize,
    /// Serialized JSON of the committed rows the merge decodes (their seed
    /// run's buffered JSON; zero when no prior view is read).
    committed_json_bytes: usize,
    output_records: u64,
}

impl Measurement {
    fn budget_bytes(&self) -> usize {
        self.buffered_json_bytes + self.committed_json_bytes
    }

    fn print(&self) {
        let mib = |bytes: usize| bytes as f64 / (1024.0 * 1024.0);
        eprintln!(
            "memory-proof {:<32} records={:>6} peak={:>8.2} MiB peak/record={:>6} B \
             buffered_json={:>7.2} MiB committed_read={:>6.2} MiB output_rows={}",
            self.label,
            self.records,
            mib(self.peak_bytes),
            self.peak_bytes / self.records.max(1),
            mib(self.buffered_json_bytes),
            mib(self.committed_object_bytes),
            self.output_records,
        );
    }
}

static RUNS: AtomicUsize = AtomicUsize::new(0);

/// One committed run of `rows` into `store`. The peak window covers sink
/// construction through the pointer CAS.
fn measure(
    label: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    rows: Rows,
) -> Measurement {
    measure_limited(
        label,
        loaded,
        store,
        rows,
        &mut SyntheticApi::new(rows),
        &Limits::default(),
    )
}

/// `measure` with the rows served by `http`, which must serve exactly `rows`, under `limits`:
/// a workload longer than the defaults allow needs its own.
fn measure_limited(
    label: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    rows: Rows,
    http: &mut impl HttpPort,
    limits: &Limits,
) -> Measurement {
    measure_limited_with_buffer(label, loaded, store, rows, http, limits, None)
}

/// `measure_limited` with the destination's buffer limit set to `buffer_limit`, when one is given.
fn measure_limited_with_buffer(
    label: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    rows: Rows,
    http: &mut impl HttpPort,
    limits: &Limits,
    buffer_limit: Option<usize>,
) -> Measurement {
    let run = try_commit_run_with_buffer(label, loaded, store, http, limits, buffer_limit)
        .unwrap_or_else(|error| panic!("{label}: run must commit: {error:?}"));
    assert_eq!(
        run.records, rows.count,
        "{label}: every synthetic row is read"
    );
    let measurement = Measurement {
        label: label.to_owned(),
        records: run.records,
        peak_bytes: run.peak_bytes,
        buffered_json_bytes: run.buffered_json_bytes,
        committed_object_bytes: run.committed_object_bytes,
        committed_json_bytes: 0,
        output_records: run.output_records,
    };
    measurement.print();
    measurement
}

/// What one committed run read, wrote and held.
struct CommittedRun {
    records: usize,
    /// Records in every object the run published, over all its streams.
    output_records: u64,
    peak_bytes: usize,
    buffered_json_bytes: usize,
    committed_object_bytes: usize,
    /// The run's own account of what it retained (an estimate, never RSS).
    memory: runnel_core::execution::MemoryMetrics,
}

/// One committed run of the loaded configuration into `store`, served by `http`; it must commit.
fn commit_run(
    label: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    http: &mut impl HttpPort,
    limits: &Limits,
) -> CommittedRun {
    try_commit_run(label, loaded, store, http, limits)
        .unwrap_or_else(|error| panic!("{label}: run must commit: {error:?}"))
}

/// What a run that did not commit left: the error, and the heap peak up to it.
#[derive(Debug)]
struct RefusedRun {
    error: runnel_core::execution::CommittedExecutionError,
    peak_bytes: usize,
}

/// `commit_run` for a run that may be refused. The peak window covers sink construction through
/// the pointer CAS, or through the refusal.
fn try_commit_run(
    label: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    http: &mut impl HttpPort,
    limits: &Limits,
) -> Result<CommittedRun, RefusedRun> {
    try_commit_run_with_buffer(label, loaded, store, http, limits, None)
}

/// `try_commit_run` with the destination's buffer limit set to `buffer_limit`, when one is given.
fn try_commit_run_with_buffer(
    label: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    http: &mut impl HttpPort,
    limits: &Limits,
    buffer_limit: Option<usize>,
) -> Result<CommittedRun, RefusedRun> {
    try_commit_run_spilling(label, loaded, store, http, limits, buffer_limit, None)
}

/// `try_commit_run_with_buffer` with the deduplicating merge spilled under `spill`, when given.
fn try_commit_run_spilling(
    label: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    http: &mut impl HttpPort,
    limits: &Limits,
    buffer_limit: Option<usize>,
    spill: Option<&runnel_formats::DedupSpill>,
) -> Result<CommittedRun, RefusedRun> {
    let _ = label;
    let run = RUNS.fetch_add(1, Ordering::Relaxed);
    let (run_id, attempt_id) = (format!("run-{run:04}"), format!("attempt-{run:04}"));
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(120),
        Duration::from_secs(10),
    )
    .unwrap();
    let counters = Arc::new(Mutex::new(SinkCounters::default()));
    let mut control = store.clone();
    let destination = loaded.plan.destination().expect("validated destination");

    let baseline = reset_peak();
    let inner = runnel_formats::ConfiguredRecordSink::new(
        store.clone(),
        destination,
        loaded.connection_id.clone(),
        run_id.clone(),
        attempt_id.clone(),
        runnel_formats::BatchLimits {
            records: CLI_BATCH_RECORDS,
            bytes: CLI_BATCH_BYTES,
            upload_timeout: Duration::from_secs(30),
        },
    )
    .unwrap();
    // As the shipped binary does: the instance's share for a deduplicating run, else the run
    // budget picks the buffer limit.
    let inner = inner
        .with_buffer_limit(buffer_limit.unwrap_or_else(|| {
            runnel_formats::buffer_limit_for_run_budget(loaded.plan.resources().memory_bytes)
        }))
        .unwrap();
    let inner = inner.with_dedup_spill(spill).unwrap();
    let sink = MeteredSink {
        inner,
        counters: counters.clone(),
    };
    let committed = loaded.plan.execute_and_commit_selected_streams(
        &mut control,
        &loaded.connection_id,
        run_id,
        attempt_id,
        "memory-proof-worker",
        lease,
        &NeverCancelled,
        http,
        &mut NoSecrets,
        &mut FixedClock,
        sink,
        limits,
        &BTreeMap::new(),
    );
    let peak_bytes = peak_since(baseline);
    let committed = match committed {
        Ok(committed) => committed,
        Err(error) => return Err(RefusedRun { error, peak_bytes }),
    };

    let records = committed.outcome.report.records;
    let memory = committed.outcome.report.memory;
    drop(committed);
    let output_records = store
        .view_objects(CONNECTION_ID)
        .iter()
        .map(|object| object.records)
        .sum();
    let counters = counters.lock().unwrap();
    Ok(CommittedRun {
        records,
        output_records,
        peak_bytes,
        buffered_json_bytes: counters.buffered_json_bytes,
        committed_object_bytes: counters.committed_object_bytes,
        memory,
    })
}

/// Initialize lazy process-wide state (schema validators, codecs) outside any
/// measured window, so the first scenario is not charged for it.
fn warm_up(loaded: &runnel_core::ValidatedConfiguration) {
    let store = MemoryStore::default();
    let mut http = SyntheticApi::new(Rows::unique(PAGE_SIZE));
    let destination = loaded.plan.destination().unwrap();
    let sink = runnel_formats::ConfiguredRecordSink::new(
        store.clone(),
        destination,
        loaded.connection_id.clone(),
        "warm-up-run".into(),
        "warm-up-attempt".into(),
        runnel_formats::BatchLimits {
            records: CLI_BATCH_RECORDS,
            bytes: CLI_BATCH_BYTES,
            upload_timeout: Duration::from_secs(30),
        },
    )
    .unwrap();
    loaded
        .plan
        .execute_and_commit_selected_streams(
            &mut store.clone(),
            &loaded.connection_id,
            "warm-up-run".into(),
            "warm-up-attempt".into(),
            "memory-proof-worker",
            runnel_core::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(120),
                Duration::from_secs(10),
            )
            .unwrap(),
            &NeverCancelled,
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            sink,
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap_or_else(|error| panic!("warm-up run must commit: {error:?}"));
}

// ---------------------------------------------------------------------------
// Streaming modes: flat peak as volume grows
// ---------------------------------------------------------------------------

fn assert_streaming(format: &str, write_mode: &str) {
    let _serial = serial();
    let name = format!("{write_mode}-{format}");
    let loaded = load(&name, "full_refresh", format, write_mode);
    warm_up(&loaded);
    let small = measure(
        &format!("{name} N"),
        &loaded,
        &MemoryStore::default(),
        Rows::unique(N),
    );
    let large = measure(
        &format!("{name} {SCALE}N"),
        &loaded,
        &MemoryStore::default(),
        Rows::unique(SCALE * N),
    );
    assert_eq!(large.output_records, (SCALE * N) as u64);
    let ratio = large.peak_bytes as f64 / small.peak_bytes.max(1) as f64;
    assert!(
        ratio <= STREAMING_PEAK_RATIO,
        "{name}: peak grew {ratio:.2}x (limit {STREAMING_PEAK_RATIO}x) while input grew {SCALE}x; \
         a streaming path is buffering the run. N peak = {} bytes, {SCALE}N peak = {} bytes",
        small.peak_bytes,
        large.peak_bytes,
    );
    for measurement in [&small, &large] {
        assert!(
            measurement.peak_bytes <= STREAMING_PEAK_CEILING_BYTES,
            "{}: peak {} bytes exceeds the {STREAMING_PEAK_CEILING_BYTES}-byte ceiling \
             (N peak = {} bytes, {SCALE}N peak = {} bytes)",
            measurement.label,
            measurement.peak_bytes,
            small.peak_bytes,
            large.peak_bytes,
        );
    }
}

#[test]
fn append_avro_peak_stays_flat() {
    assert_streaming("avro", "append");
}

#[test]
fn append_parquet_peak_stays_flat() {
    assert_streaming("parquet", "append");
}

#[test]
fn overwrite_avro_peak_stays_flat() {
    assert_streaming("avro", "overwrite");
}

#[test]
fn overwrite_parquet_peak_stays_flat() {
    assert_streaming("parquet", "overwrite");
}

// ---------------------------------------------------------------------------
// Dedup modes: peak against the counted budget
// ---------------------------------------------------------------------------

fn assert_within_budget(measurement: &Measurement) {
    let budget = measurement.budget_bytes();
    let allowed =
        (budget as f64 * DEDUP_HEAP_PER_BUDGET_BYTE) as usize + DEDUP_FIXED_OVERHEAD_BYTES;
    let observed = measurement.peak_bytes as f64 / budget.max(1) as f64;
    eprintln!(
        "memory-proof {:<32} heap per budget byte = {observed:.2} (limit {DEDUP_HEAP_PER_BUDGET_BYTE})",
        measurement.label
    );
    assert!(
        measurement.peak_bytes <= allowed,
        "{}: peak {} bytes exceeds {DEDUP_HEAP_PER_BUDGET_BYTE} x budget {budget} bytes (buffered \
         JSON {} + committed JSON {}) + {DEDUP_FIXED_OVERHEAD_BYTES} overhead = {allowed} bytes",
        measurement.label,
        measurement.peak_bytes,
        measurement.buffered_json_bytes,
        measurement.committed_json_bytes,
    );
}

fn assert_overwrite_deduped(format: &str) {
    let _serial = serial();
    let name = format!("overwrite_deduped-{format}");
    let loaded = load(&name, "full_refresh", format, "overwrite_deduped");
    warm_up(&loaded);
    let duplicates = N / 10;
    let rows = Rows {
        first_id: 0,
        count: N,
        duplicates,
    };
    let measurement = measure(&format!("{name} N"), &loaded, &MemoryStore::default(), rows);
    assert_eq!(measurement.output_records, (N - duplicates) as u64);
    assert_within_budget(&measurement);
}

fn assert_append_deduped(format: &str) {
    let _serial = serial();
    let name = format!("append_deduped-{format}");
    let seed_config = load(&format!("{name}-seed"), "full_refresh", format, "append");
    let incremental = load(&name, "incremental", format, "append_deduped");
    warm_up(&seed_config);
    warm_up(&incremental);
    let store = MemoryStore::default();
    // The committed prior view must stay readable; it is part of the baseline.
    store.retain_output_bytes(true);
    let seed = measure(
        &format!("{name} seed N"),
        &seed_config,
        &store,
        Rows::unique(N),
    );
    store.retain_output_bytes(false);
    // N new rows; the first 10% replace committed ids.
    let overlap = N / 10;
    let rows = Rows::from(N - overlap, N);
    let mut measurement = measure_limited_with_buffer(
        &format!("{name} N+N"),
        &incremental,
        &store,
        rows,
        &mut SyntheticApi::new(rows),
        &Limits::default(),
        Some(DEDUP_BUFFER_1_GIB),
    );
    assert!(
        measurement.committed_object_bytes > 0,
        "{name}: the prior view is read"
    );
    assert_eq!(measurement.output_records, (2 * N - overlap) as u64);
    measurement.committed_json_bytes = seed.buffered_json_bytes;
    assert_within_budget(&measurement);
}

#[test]
fn overwrite_deduped_avro_peak_is_within_budget() {
    assert_overwrite_deduped("avro");
}

#[test]
fn overwrite_deduped_parquet_peak_is_within_budget() {
    assert_overwrite_deduped("parquet");
}

#[test]
fn append_deduped_avro_peak_is_within_budget() {
    assert_append_deduped("avro");
}

#[test]
fn append_deduped_parquet_peak_is_within_budget() {
    assert_append_deduped("parquet");
}

// ---------------------------------------------------------------------------
// Dedup read bound: the committed view is read only up to the sink's budget
// ---------------------------------------------------------------------------

/// The objects `CONNECTION_ID` names, as `sha256 bytes records`, in pointer order.
fn published_objects(store: &MemoryStore) -> Vec<String> {
    store
        .view_objects(CONNECTION_ID)
        .iter()
        .map(|object| format!("{} {} {}", object.sha256, object.bytes, object.records))
        .collect()
}

/// The rows the published objects hold, in pointer order, as a count and a digest over each row's
/// canonical JSON. Avro bytes carry a random sync marker, so the rows are what the golden pins.
fn published_rows_digest(store: &MemoryStore, format: &str) -> (usize, String) {
    let objects = store.view_objects(CONNECTION_ID);
    let state = store.0.lock().unwrap();
    let mut hasher = Sha256::new();
    let mut rows = 0;
    for object in &objects {
        let bytes = state.outputs[&object.path]
            .bytes
            .as_ref()
            .expect("the golden run retains its output bytes");
        let decoded = match format {
            "avro" => runnel_formats::decode_avro_records(bytes, usize::MAX, usize::MAX),
            _ => runnel_formats::decode_parquet_records(bytes, usize::MAX, usize::MAX),
        }
        .expect("a published object decodes");
        for mut record in decoded {
            // The control columns name the run that wrote the row, so they differ between runs.
            // The whole record (`_runnel_data_json`) does not: it stays in the digest, under the
            // name it had in contract version 1, so the pinned values hold across the rename and
            // show that version 2 changed no row.
            if let Some(fields) = record.as_object_mut() {
                let data = fields.remove("_runnel_data_json");
                fields.retain(|name, _| !name.starts_with("_runnel_"));
                if let Some(data) = data {
                    fields.insert("payload_json".to_owned(), data);
                }
            }
            hasher.update(serde_json::to_string(&record).unwrap().as_bytes());
            hasher.update(b"\n");
            rows += 1;
        }
    }
    (rows, hex::encode(hasher.finalize()))
}

/// The golden run: a full-refresh seed of N rows, then an `append_deduped` run of N rows whose
/// first 10% replace committed ids. It keeps the published bytes for the digests.
fn golden_append_deduped(format: &str) -> MemoryStore {
    let name = format!("append_deduped-golden-{format}");
    let seed_config = load(&format!("{name}-seed"), "full_refresh", format, "append");
    let incremental = load(&name, "incremental", format, "append_deduped");
    warm_up(&seed_config);
    warm_up(&incremental);
    let store = MemoryStore::default();
    store.retain_output_bytes(true);
    measure(
        &format!("{name} seed N"),
        &seed_config,
        &store,
        Rows::unique(N),
    );
    let rows = Rows::from(N - N / 10, N);
    measure_limited_with_buffer(
        &format!("{name} N+N"),
        &incremental,
        &store,
        rows,
        &mut SyntheticApi::new(rows),
        &Limits::default(),
        Some(DEDUP_BUFFER_1_GIB),
    );
    store
}

/// The rows the golden run publishes, as count and digest (see `published_rows_digest`), without
/// the control columns that differ between runs. Both formats hold the same rows.
const GOLDEN_ROWS: (usize, &str) = (
    19_000,
    "90501ec86ac02ce06ba556a0dc6495bb0f0123f8c8916cf35709a615f9a6f20b",
);

#[test]
fn append_deduped_avro_output_is_pinned() {
    let _serial = serial();
    let store = golden_append_deduped("avro");
    let (rows, digest) = published_rows_digest(&store, "avro");
    assert_eq!(
        (rows, digest.as_str()),
        GOLDEN_ROWS,
        "avro: the published rows changed"
    );
}

#[test]
fn append_deduped_parquet_output_is_pinned() {
    let _serial = serial();
    let store = golden_append_deduped("parquet");
    let (rows, digest) = published_rows_digest(&store, "parquet");
    assert_eq!(
        (rows, digest.as_str()),
        GOLDEN_ROWS,
        "parquet: the published rows changed"
    );
}

/// The rows an `overwrite_deduped` run of N rows, a tenth repeating earlier ids, publishes in the
/// default (in-memory) mode, without their control columns.
const GOLDEN_OVERWRITE_ROWS: (usize, &str) = (
    9_000,
    "deda21cdd4bc7ffc2b7cf11b58a8c4cae6b89ee344154be9c1e174c20ef95866",
);

fn golden_overwrite_deduped(format: &str, buffer_limit: Option<usize>) -> MemoryStore {
    let name = format!("overwrite_deduped-golden-{format}");
    let loaded = load(&name, "full_refresh", format, "overwrite_deduped");
    warm_up(&loaded);
    let store = MemoryStore::default();
    store.retain_output_bytes(true);
    let rows = Rows {
        first_id: 0,
        count: N,
        duplicates: N / 10,
    };
    measure_limited_with_buffer(
        &format!("{name} N"),
        &loaded,
        &store,
        rows,
        &mut SyntheticApi::new(rows),
        &Limits::default(),
        buffer_limit,
    );
    store
}

#[test]
fn overwrite_deduped_output_is_pinned() {
    let _serial = serial();
    for format in ["avro", "parquet"] {
        let store = golden_overwrite_deduped(format, None);
        let (rows, digest) = published_rows_digest(&store, format);
        assert_eq!(
            (rows, digest.as_str()),
            GOLDEN_OVERWRITE_ROWS,
            "{format}: the published rows changed"
        );
    }
}

/// A committed view past the sink's buffer budget is refused before any of it is read. The view is
/// seeded, the sink is given half its size, and the run adds one row, so the run's own records fit
/// and the view is what the budget refuses.
#[test]
fn append_deduped_refuses_a_view_past_the_sink_budget_before_reading_it() {
    let _serial = serial();
    let seed_config = load(
        "append_deduped-budget-seed",
        "full_refresh",
        "avro",
        "append",
    );
    let incremental = load(
        "append_deduped-budget",
        "incremental",
        "avro",
        "append_deduped",
    );
    warm_up(&seed_config);
    warm_up(&incremental);
    let store = MemoryStore::default();
    store.retain_output_bytes(true);
    measure(
        "append_deduped-budget seed N",
        &seed_config,
        &store,
        Rows::unique(N),
    );
    store.retain_output_bytes(false);
    let view_bytes: usize = store
        .view_objects(CONNECTION_ID)
        .iter()
        .map(|object| object.bytes as usize)
        .sum();
    assert!(view_bytes > 0, "the seed run commits a view to read");
    let seed_objects = published_objects(&store);
    let reads_before = store.0.lock().unwrap().output_reads;
    // The quota admits the whole view, so only the sink's budget can refuse it.
    let limits = Limits {
        total_bytes: 256 * 1024 * 1024,
        ..Limits::default()
    };
    let refused = try_commit_run_with_buffer(
        "append_deduped-budget",
        &incremental,
        &store,
        &mut SyntheticApi::new(Rows::unique(1)),
        &limits,
        Some(view_bytes / 2),
    )
    .err()
    .expect("a view past the sink's budget is refused");
    assert!(
        matches!(
            refused.error,
            runnel_core::execution::CommittedExecutionError::Execution(ExecutionError::Budget)
        ),
        "the refusal is the sink's budget: {:?}",
        refused.error
    );
    let reads = store.0.lock().unwrap().output_reads - reads_before;
    eprintln!("budget refusal: view {view_bytes} bytes, output reads {reads}");
    assert_eq!(reads, 0, "no committed object is read past the budget");
    // The refused run still records its claim and failure in the pointer, so the pointer's
    // generation moves; what must not change is the set of published objects.
    assert_eq!(
        published_objects(&store),
        seed_objects,
        "a refused run publishes nothing"
    );
}

// ---------------------------------------------------------------------------
// Opt-in dedup spill: the merge spills to local files
// ---------------------------------------------------------------------------

/// The buffer the spill scenarios give the sink: far under what the in-memory merge of the golden
/// inputs needs, so the default mode refuses them.
const SPILL_BUFFER_BYTES: usize = 4 * 1024 * 1024;

/// The heap ceiling of an `append_deduped` merge with `SPILL_BUFFER_BYTES` in spill mode, the
/// streaming modes' ceiling. The in-memory merge of the golden input, with its default buffer,
/// passes it (measured on 2026-11-13, debug build: about 6.2 MiB in spill mode, 48 MiB in memory).
const SPILL_PEAK_CEILING_BYTES: usize = STREAMING_PEAK_CEILING_BYTES;

/// An empty spill root for one scenario.
fn spill_root(name: &str) -> PathBuf {
    let dir = scenario_dir(name).join("spill");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn spill_entries(root: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}

/// The committed view of the golden `append_deduped` input: N rows from a full-refresh seed, with
/// the store keeping every object's bytes. Returns the incremental configuration and the store.
fn seed_golden_view(
    name: &str,
    format: &str,
) -> (runnel_core::ValidatedConfiguration, MemoryStore) {
    let seed_config = load(&format!("{name}-seed"), "full_refresh", format, "append");
    let incremental = load(name, "incremental", format, "append_deduped");
    warm_up(&seed_config);
    warm_up(&incremental);
    let store = MemoryStore::default();
    store.retain_output_bytes(true);
    measure(
        &format!("{name} seed N"),
        &seed_config,
        &store,
        Rows::unique(N),
    );
    (incremental, store)
}

/// The golden `append_deduped` run of N rows, a tenth replacing committed ids, on a seeded view.
fn golden_append_run(
    label: &str,
    incremental: &runnel_core::ValidatedConfiguration,
    store: &MemoryStore,
    buffer_limit: Option<usize>,
    spill: Option<&runnel_formats::DedupSpill>,
) -> Result<CommittedRun, RefusedRun> {
    let rows = Rows::from(N - N / 10, N);
    try_commit_run_spilling(
        label,
        incremental,
        store,
        &mut SyntheticApi::new(rows),
        &Limits::default(),
        buffer_limit,
        spill,
    )
}

/// A refusal by the sink's buffer: `Budget` when the merge refuses the committed view, `Sink` when
/// the sink refuses a page of the run (the runner reports a refused page as a sink failure), and
/// `DedupBufferExceeded` when a full in-memory dedup buffer fails with its own registered code.
fn assert_budget_refusal(label: &str, refused: &RefusedRun) {
    assert!(
        matches!(
            refused.error,
            runnel_core::execution::CommittedExecutionError::Execution(
                ExecutionError::Budget | ExecutionError::Sink | ExecutionError::DedupBufferExceeded
            )
        ),
        "{label}: the refusal is the sink's buffer: {:?}",
        refused.error
    );
}

/// A view the default mode refuses for its buffer merges in spill mode under the same buffer, and
/// publishes exactly the rows the in-memory merge publishes with its default buffer; spill mode's
/// heap peak stays under a ceiling the in-memory merge passes. No spill file is left behind.
#[test]
fn append_deduped_spill_merges_a_view_the_buffer_refuses_into_the_in_memory_rows() {
    let _serial = serial();
    for format in ["avro", "parquet"] {
        let name = format!("append_deduped-spill-{format}");
        // Default mode under the small buffer: refused, nothing published.
        let (incremental, store) = seed_golden_view(&format!("{name}-refused"), format);
        let seed_objects = published_objects(&store);
        let refused = golden_append_run(
            &format!("{name} default"),
            &incremental,
            &store,
            Some(SPILL_BUFFER_BYTES),
            None,
        )
        .err()
        .expect("the default mode refuses the view for the small buffer");
        assert_budget_refusal(&name, &refused);
        assert_eq!(published_objects(&store), seed_objects);

        // Default mode with the buffer of a 1 GiB instance: the golden rows, and the in-memory peak.
        let (incremental, store) = seed_golden_view(&format!("{name}-memory"), format);
        let in_memory = golden_append_run(
            &format!("{name} memory"),
            &incremental,
            &store,
            Some(DEDUP_BUFFER_1_GIB),
            None,
        )
        .unwrap_or_else(|refused| panic!("{name}: the in-memory run commits: {refused:?}"));
        assert_eq!(
            published_rows_digest(&store, format),
            golden_owned(GOLDEN_ROWS)
        );

        // Spill mode under the small buffer: the same rows.
        let root = spill_root(&name);
        let spill = runnel_formats::DedupSpill {
            dir: root.clone(),
            max_bytes: runnel_formats::DedupSpill::DEFAULT_MAX_BYTES,
        };
        let (incremental, store) = seed_golden_view(&format!("{name}-spill"), format);
        let spilled = golden_append_run(
            &format!("{name} spill"),
            &incremental,
            &store,
            Some(SPILL_BUFFER_BYTES),
            Some(&spill),
        )
        .unwrap_or_else(|refused| panic!("{name}: the spill run commits: {refused:?}"));
        assert!(
            spilled.committed_object_bytes > 0,
            "{name}: the view is read"
        );
        assert_eq!(spilled.output_records, in_memory.output_records);
        assert_eq!(
            published_rows_digest(&store, format),
            golden_owned(GOLDEN_ROWS),
            "{name}: spill mode publishes the in-memory rows"
        );
        assert!(
            spill_entries(&root).is_empty(),
            "{name}: no spill file is left"
        );
        eprintln!(
            "memory-proof {name}: in-memory peak {} bytes (default buffer), spill peak {} bytes \
             ({SPILL_BUFFER_BYTES}-byte buffer), ceiling {SPILL_PEAK_CEILING_BYTES} bytes",
            in_memory.peak_bytes, spilled.peak_bytes
        );
        assert!(
            spilled.peak_bytes <= SPILL_PEAK_CEILING_BYTES,
            "{name}: spill peak {} bytes passes the {SPILL_PEAK_CEILING_BYTES}-byte ceiling",
            spilled.peak_bytes
        );
        assert!(
            in_memory.peak_bytes > SPILL_PEAK_CEILING_BYTES,
            "{name}: the in-memory peak {} bytes no longer passes the ceiling, so it proves nothing",
            in_memory.peak_bytes
        );
    }
}

fn golden_owned((rows, digest): (usize, &str)) -> (usize, String) {
    (rows, digest.to_owned())
}

/// Spill mode's peak does not follow the committed view: a view of SCALE x N rows merges within the
/// ratio the streaming modes keep against a view of N rows, under the same ceiling.
#[test]
fn append_deduped_spill_peak_stays_flat_as_the_view_grows() {
    let _serial = serial();
    let mut peaks = Vec::new();
    for view in [N, SCALE * N] {
        let name = format!("append_deduped-spill-flat-{view}");
        let seed_config = load(&format!("{name}-seed"), "full_refresh", "avro", "append");
        let incremental = load(&name, "incremental", "avro", "append_deduped");
        warm_up(&seed_config);
        warm_up(&incremental);
        let store = MemoryStore::default();
        store.retain_output_bytes(true);
        measure(
            &format!("{name} seed"),
            &seed_config,
            &store,
            Rows::unique(view),
        );
        store.retain_output_bytes(false);
        let root = spill_root(&name);
        let spill = runnel_formats::DedupSpill {
            dir: root.clone(),
            max_bytes: runnel_formats::DedupSpill::DEFAULT_MAX_BYTES,
        };
        let rows = Rows::from(view - N / 10, N);
        let run = try_commit_run_spilling(
            &name,
            &incremental,
            &store,
            &mut SyntheticApi::new(rows),
            &Limits::default(),
            Some(SPILL_BUFFER_BYTES),
            Some(&spill),
        )
        .unwrap_or_else(|refused| panic!("{name}: the spill run commits: {refused:?}"));
        assert_eq!(run.output_records, (view + N - N / 10) as u64);
        assert!(
            spill_entries(&root).is_empty(),
            "{name}: no spill file is left"
        );
        eprintln!("memory-proof {name}: spill peak {} bytes", run.peak_bytes);
        assert!(
            run.peak_bytes <= SPILL_PEAK_CEILING_BYTES,
            "{name}: spill peak {} bytes passes the {SPILL_PEAK_CEILING_BYTES}-byte ceiling",
            run.peak_bytes
        );
        peaks.push(run.peak_bytes);
    }
    let ratio = peaks[1] as f64 / peaks[0].max(1) as f64;
    assert!(
        ratio <= STREAMING_PEAK_RATIO,
        "spill peak grew {ratio:.2}x (limit {STREAMING_PEAK_RATIO}x) while the view grew {SCALE}x: \
         {peaks:?}"
    );
}

/// `overwrite_deduped` under the small buffer: refused by default, the pinned rows in spill mode.
#[test]
fn overwrite_deduped_spill_publishes_the_in_memory_rows_under_a_small_buffer() {
    let _serial = serial();
    let rows = Rows {
        first_id: 0,
        count: N,
        duplicates: N / 10,
    };
    for format in ["avro", "parquet"] {
        let name = format!("overwrite_deduped-spill-{format}");
        let loaded = load(&name, "full_refresh", format, "overwrite_deduped");
        warm_up(&loaded);
        let store = MemoryStore::default();
        store.retain_output_bytes(true);
        let refused = try_commit_run_with_buffer(
            &name,
            &loaded,
            &store,
            &mut SyntheticApi::new(rows),
            &Limits::default(),
            Some(SPILL_BUFFER_BYTES),
        )
        .err()
        .expect("the default mode refuses the run for the small buffer");
        assert_budget_refusal(&name, &refused);
        let root = spill_root(&name);
        let spill = runnel_formats::DedupSpill {
            dir: root.clone(),
            max_bytes: runnel_formats::DedupSpill::DEFAULT_MAX_BYTES,
        };
        let store = MemoryStore::default();
        store.retain_output_bytes(true);
        let spilled = try_commit_run_spilling(
            &name,
            &loaded,
            &store,
            &mut SyntheticApi::new(rows),
            &Limits::default(),
            Some(SPILL_BUFFER_BYTES),
            Some(&spill),
        )
        .unwrap_or_else(|refused| panic!("{name}: the spill run commits: {refused:?}"));
        eprintln!(
            "memory-proof {name}: spill peak {} bytes",
            spilled.peak_bytes
        );
        assert_eq!(
            published_rows_digest(&store, format),
            golden_owned(GOLDEN_OVERWRITE_ROWS),
            "{name}: spill mode publishes the in-memory rows"
        );
        assert!(
            spill_entries(&root).is_empty(),
            "{name}: no spill file is left"
        );
    }
}

/// Spill files past their byte cap stop the run with the cap's own error, publish nothing, and are
/// removed.
#[test]
fn a_spill_past_its_byte_cap_is_refused_and_leaves_no_file() {
    let _serial = serial();
    let name = "append_deduped-spill-cap";
    let (incremental, store) = seed_golden_view(name, "avro");
    let seed_objects = published_objects(&store);
    let root = spill_root(name);
    let spill = runnel_formats::DedupSpill {
        dir: root.clone(),
        max_bytes: 64 * 1024,
    };
    let refused = golden_append_run(
        name,
        &incremental,
        &store,
        Some(SPILL_BUFFER_BYTES),
        Some(&spill),
    )
    .err()
    .expect("the spill files outgrow a 64 KiB cap");
    assert!(
        matches!(
            refused.error,
            runnel_core::execution::CommittedExecutionError::Execution(
                ExecutionError::DedupSpillCapExceeded
            )
        ),
        "the refusal is the spill cap: {:?}",
        refused.error
    );
    assert_eq!(
        published_objects(&store),
        seed_objects,
        "a refused run publishes nothing"
    );
    assert!(
        spill_entries(&root).is_empty(),
        "the spill files are removed on failure"
    );
}

// ---------------------------------------------------------------------------
// Regression guard: the ratio assertion catches a path that buffers the run
// ---------------------------------------------------------------------------

#[test]
fn ratio_assertion_catches_a_streaming_path_that_buffers() {
    let _serial = serial();
    // The dedup sink is a real path that buffers every row until finish. Run it through the
    // streaming tests' comparison at N and 2N: 4N rows are past what the default dedup budget
    // admits now that the estimate prices a row at its heap (the gate's refusal row), so the
    // run would be refused instead of measured.
    let loaded = load("guard", "full_refresh", "avro", "overwrite_deduped");
    warm_up(&loaded);
    let small = measure(
        "guard buffering N",
        &loaded,
        &MemoryStore::default(),
        Rows::unique(N),
    );
    let rows = Rows::unique(2 * N);
    let large = measure_limited_with_buffer(
        "guard buffering 2N",
        &loaded,
        &MemoryStore::default(),
        rows,
        &mut SyntheticApi::new(rows),
        &Limits::default(),
        Some(DEDUP_BUFFER_1_GIB),
    );
    let ratio = large.peak_bytes as f64 / small.peak_bytes.max(1) as f64;
    assert!(
        ratio > STREAMING_PEAK_RATIO,
        "a buffering path grew only {ratio:.2}x; the streaming ratio {STREAMING_PEAK_RATIO} \
         would not catch it"
    );
}

#[test]
fn counting_allocator_tracks_live_and_peak_bytes() {
    const BLOCK: usize = 4 * 1024 * 1024;
    // Harness threads waiting on `SERIAL` may still allocate or free a little.
    const SLACK: usize = 256 * 1024;
    let _serial = serial();
    let baseline = reset_peak();
    let block = std::hint::black_box(vec![1_u8; BLOCK]);
    let held = LIVE_BYTES.load(Ordering::Relaxed);
    drop(block);
    let after = LIVE_BYTES.load(Ordering::Relaxed);
    assert!(
        held + SLACK >= baseline + BLOCK,
        "live heap saw the block: baseline {baseline}, held {held}"
    );
    assert!(
        after + BLOCK <= held + SLACK,
        "freeing the block lowered live heap: held {held}, after {after}"
    );
    assert!(
        peak_since(baseline) + SLACK >= BLOCK,
        "the peak keeps the freed block until the next reset"
    );
}

// ---------------------------------------------------------------------------
// One response, many bytes: heap per response byte (lightweight-memory audit)
// ---------------------------------------------------------------------------

const MIB: usize = 1024 * 1024;
/// Response sizes of the audited cases. 4 MiB is half the 8 MiB default response cap, yet
/// the audit measured 337 MiB of heap for it: transport bytes do not bound decoded heap.
const PAGE_BYTES_SMALL: usize = MIB;
const PAGE_BYTES_LARGE: usize = 4 * MIB;
/// A wide parent record, kept by the expander in each of its children.
const EXPANDER_PAGE_BYTES: usize = 512 * 1024;
const EXPANDER_CHILDREN: usize = 128;
/// Size of the unmeasured response that initializes lazy decoder state.
const WARM_UP_PAGE_BYTES: usize = 16 * 1024;
/// Retained budget for the case that must be refused before its tree outgrows it. It is the
/// runtime's estimate of retained heap, which counts a tiny object at about a fifth of what
/// the allocator gives it (see `docs/operations/memory-sizing.md`), so the refusal comes with
/// real heap several times this number.
const SMALL_BUDGET_BYTES: usize = 16 * MIB;
/// Bytes of one tiny selected record `{"id":1}` and its comma, and the wrapper around them.
const SELECTED_RECORD_BYTES: usize = 9;
const SELECTED_WRAPPER_BYTES: usize = 11;
/// Bytes of one tiny unselected object `{"x":0}` and its comma.
const UNUSED_RECORD_BYTES: usize = 8;

/// A single-response case, run through the real executor in `Mode::Read` with a counting sink
/// (no destination). The first four come from a memory audit
/// of 2026-10-28 and keep their configuration, which is
/// not incremental, so they measure the budgeted fallback. The `Items*` cases are the same
/// shapes in a configuration the runtime streams.
#[derive(Clone, Copy, Debug)]
enum PageCase {
    /// Ordinary JSON: one selected record and a large array no stream field selects.
    JsonUnused,
    /// `JsonUnused` with a paginator that reads the response through an index, so the page cannot
    /// be read as it arrives: the budgeted fallback, which holds and decodes the whole document.
    JsonUnusedBuffered,
    /// `JsonUnusedBuffered` under a retained budget its tree outgrows: refused, nothing emitted.
    JsonUnusedSmallBudget,
    /// `JsonUnused` with a paginator that reads one fixed object key of the response: the page is
    /// read as it arrives, and the paginator is evaluated over the value it captured.
    JsonCursorFixed,
    /// The same document through `JsonItemsDecoder`, which drops unselected subtrees.
    ItemsUnused,
    /// Many selected records under a one-record limit, ordinary JSON: a budget error.
    SelectedLimit,
    /// `RecordExpander` keeping its parent in each of 128 children, ordinary JSON.
    Expander,
    /// A dense array of selected records through `JsonItemsDecoder`: every record arrives.
    ItemsSelected,
    /// `ItemsSelected` under a one-record limit: a budget error at the second record.
    ItemsSelectedLimit,
    /// `RecordExpander` keeping its parent, through `JsonItemsDecoder`.
    ItemsExpander,
}

/// What a case must do, exactly.
#[derive(Debug, PartialEq, Eq)]
enum Expected {
    Records(usize),
    /// A budget error after at most this many records reached the sink.
    Budget {
        emitted_at_most: usize,
    },
}

impl PageCase {
    fn name(self) -> &'static str {
        match self {
            Self::JsonUnused => "json-unused",
            Self::JsonUnusedBuffered => "json-unused-buffered",
            Self::JsonUnusedSmallBudget => "json-unused-small-budget",
            Self::JsonCursorFixed => "json-cursor-fixed",
            Self::ItemsUnused => "items-unused",
            Self::SelectedLimit => "selected-limit",
            Self::Expander => "expander",
            Self::ItemsSelected => "items-selected",
            Self::ItemsSelectedLimit => "items-selected-limit",
            Self::ItemsExpander => "items-expander",
        }
    }

    /// Whether the manifest reads the page through `JsonItemsDecoder`.
    fn items_decoder(self) -> bool {
        matches!(
            self,
            Self::ItemsUnused
                | Self::ItemsSelected
                | Self::ItemsSelectedLimit
                | Self::ItemsExpander
        )
    }

    /// Whether the manifest's cursor reads the response other than through fixed object keys,
    /// which keeps the page from being read as it arrives.
    fn reads_response(self) -> bool {
        matches!(self, Self::JsonUnusedBuffered | Self::JsonUnusedSmallBudget)
    }

    /// The cursor the manifest paginates with, for the cases that paginate.
    fn cursor(self) -> Option<&'static str> {
        match self {
            // An index into the response: no fixed path reaches it, so the page is held whole.
            Self::JsonUnusedBuffered | Self::JsonUnusedSmallBudget => {
                Some("{{ response.get('items', [{}])[0].get('next', '') }}")
            }
            // Object keys only: the page streams.
            Self::JsonCursorFixed => Some("{{ response.get('next', '') }}"),
            _ => None,
        }
    }

    /// Whether the executor reads the page incrementally in this configuration: the transport
    /// streams and nothing reads the response. Ordinary JSON with a static `DpathExtractor`
    /// streams too, with the audit's manifests unchanged.
    fn streams(self) -> bool {
        !self.reads_response()
    }

    fn manifest(self, url: &str) -> Value {
        let mut retriever = serde_json::json!({
            "type": "SimpleRetriever",
            "requester": {"type": "HttpRequester", "url": url},
            "record_selector": {
                "type": "RecordSelector",
                "extractor": {"type": "DpathExtractor", "field_path": ["items"]}
            }
        });
        if self.items_decoder() {
            retriever["decoder"] =
                serde_json::json!({"type": "JsonItemsDecoder", "items_path": "items"});
            retriever["record_selector"]["extractor"]["field_path"] = serde_json::json!([]);
        }
        if let Some(cursor) = self.cursor() {
            retriever["paginator"] = serde_json::json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": cursor
                },
                "page_token_option": {
                    "type": "RequestOption",
                    "inject_into": "request_parameter",
                    "field_name": "after"
                }
            });
        }
        if matches!(self, Self::Expander | Self::ItemsExpander) {
            retriever["record_selector"]["extractor"]["record_expander"] = serde_json::json!({
                "type": "RecordExpander",
                "expand_records_from_field": ["children"],
                "remain_original_record": true,
                "merge_parent": false
            });
        }
        serde_json::json!({
            "type": "DeclarativeSource", "version": "7.28.0",
            "check": {"type": "CheckStream", "stream_names": ["items"]},
            "streams": [{
                "type": "DeclarativeStream", "name": "items", "primary_key": "id",
                "retriever": retriever,
                "schema_loader": {"type": "InlineSchemaLoader", "schema": {
                    "type": "object", "required": ["id"],
                    "properties": serde_json::from_str::<Value>(PROPERTIES).unwrap()
                }}
            }]
        })
    }

    fn limits(self) -> Limits {
        Limits {
            records: match self {
                Self::Expander | Self::ItemsExpander => 1_000,
                Self::ItemsSelected => 1_000_000,
                _ => 1,
            },
            ..Limits::default()
        }
    }

    /// The retained budget this case runs under, when it is not the default.
    fn resources(self) -> Option<runnel_core::execution::ResourceLimits> {
        matches!(self, Self::JsonUnusedSmallBudget).then(|| {
            runnel_core::execution::ResourceLimits {
                memory_bytes: SMALL_BUDGET_BYTES,
                batch_bytes: 512 * 1024,
                record_bytes: MIB,
                parent_cache_bytes: SMALL_BUDGET_BYTES,
                ..Default::default()
            }
        })
    }

    /// Selected records in a response of about `target` bytes.
    fn selected_records(target: usize) -> usize {
        target.saturating_sub(128) / SELECTED_RECORD_BYTES
    }

    fn expected(self, target: usize) -> Expected {
        match self {
            // The default 256 MiB budget admits the 1 MiB page and refuses the 4 MiB one.
            Self::JsonUnusedBuffered if target == PAGE_BYTES_LARGE => {
                Expected::Budget { emitted_at_most: 0 }
            }
            Self::JsonUnused
            | Self::JsonUnusedBuffered
            | Self::JsonCursorFixed
            | Self::ItemsUnused => Expected::Records(1),
            Self::JsonUnusedSmallBudget | Self::SelectedLimit => {
                Expected::Budget { emitted_at_most: 0 }
            }
            Self::ItemsSelectedLimit => Expected::Budget { emitted_at_most: 1 },
            Self::ItemsSelected => Expected::Records(Self::selected_records(target)),
            Self::Expander | Self::ItemsExpander => Expected::Records(EXPANDER_CHILDREN),
        }
    }

    /// A response of about `target` bytes. Its generation is inside the measured window, as
    /// the heap a real response occupies is.
    fn body(self, target: usize) -> String {
        let mut body = String::with_capacity(target + 4096);
        match self {
            Self::Expander | Self::ItemsExpander => {
                body.push_str("{\"items\":[{\"id\":1,\"blob\":\"");
                body.extend(std::iter::repeat_n('x', target));
                body.push_str("\",\"children\":[");
                for child in 0..EXPANDER_CHILDREN {
                    if child > 0 {
                        body.push(',');
                    }
                    write!(body, "{{\"id\":{child}}}").unwrap();
                }
                body.push_str("]}]}");
            }
            Self::SelectedLimit | Self::ItemsSelected | Self::ItemsSelectedLimit => {
                body.push_str("{\"items\":[");
                for index in 0..Self::selected_records(target) {
                    if index > 0 {
                        body.push(',');
                    }
                    body.push_str("{\"id\":1}");
                }
                body.push_str("]}");
            }
            Self::JsonUnused
            | Self::JsonUnusedBuffered
            | Self::JsonUnusedSmallBudget
            | Self::JsonCursorFixed
            | Self::ItemsUnused => {
                body.push_str("{\"items\":[{\"id\":1}],\"unused\":[");
                let count = target.saturating_sub(128) / UNUSED_RECORD_BYTES;
                for index in 0..count {
                    if index > 0 {
                        body.push(',');
                    }
                    body.push_str("{\"x\":0}");
                }
                body.push_str("]}");
            }
        }
        body
    }

    /// Heap ceiling above baseline, per response size. A ceiling is the measured peak plus
    /// about 14% (the count is deterministic): it stops the pipeline getting worse. It is a
    /// regression bound for these inputs, not a promise for other manifests.
    fn ceiling_bytes(self, target: usize) -> usize {
        match (self, target) {
            // Ordinary JSON read as it arrives: the page in the window plus a constant.
            (Self::JsonUnused, PAGE_BYTES_SMALL) => 2 * MIB,
            (Self::JsonUnused, PAGE_BYTES_LARGE) => 5 * MIB,
            // The same page through a fixed-key cursor: its ceiling is the dense ordinary JSON one.
            (Self::JsonCursorFixed, PAGE_BYTES_LARGE) => 5 * MIB,
            // The budgeted fallback: a page whose manifest reads the response is held whole.
            (Self::JsonUnusedBuffered, PAGE_BYTES_SMALL) => 96 * MIB,
            (Self::JsonUnusedBuffered, PAGE_BYTES_LARGE) => 256 * MIB,
            (Self::JsonUnusedSmallBudget, PAGE_BYTES_LARGE) => 17 * MIB,
            (Self::ItemsUnused, PAGE_BYTES_LARGE) => 5 * MIB,
            (Self::SelectedLimit, PAGE_BYTES_LARGE) => 5 * MIB,
            (Self::Expander, EXPANDER_PAGE_BYTES) => 13 * MIB / 4,
            (Self::ItemsSelected, PAGE_BYTES_SMALL | PAGE_BYTES_LARGE) => MIB,
            (Self::ItemsSelectedLimit, PAGE_BYTES_LARGE) => 5 * MIB,
            (Self::ItemsExpander, EXPANDER_PAGE_BYTES) => 13 * MIB / 4,
            _ => panic!("{self:?} has no ceiling for {target} response bytes"),
        }
    }
}

/// The body of `ItemsSelected`: `records` tiny selected records, produced as they are read,
/// so the response never exists whole and a measurement sees only what the executor keeps.
struct SelectedArrayBody {
    piece: &'static [u8],
    offset: usize,
    next: usize,
    records: usize,
}

impl SelectedArrayBody {
    fn new(records: usize) -> Self {
        Self {
            piece: b"",
            offset: 0,
            next: 0,
            records,
        }
    }
}

impl Read for SelectedArrayBody {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let mut written = 0;
        while written < out.len() {
            if self.offset == self.piece.len() {
                self.piece = match self.next {
                    0 => b"{\"items\":[{\"id\":1}",
                    index if index < self.records => b",{\"id\":1}",
                    index if index == self.records => b"]}",
                    _ => break,
                };
                self.next += 1;
                self.offset = 0;
            }
            let count = (self.piece.len() - self.offset).min(out.len() - written);
            out[written..written + count]
                .copy_from_slice(&self.piece[self.offset..self.offset + count]);
            self.offset += count;
            written += count;
        }
        Ok(written)
    }
}

/// What one response is made of.
enum PageBody {
    Bytes(Vec<u8>),
    Selected(SelectedArrayBody),
}

/// Serves one prepared response; a second request is a bug in the case. It reads lazily only
/// when `streaming`, so a case run without it takes the executor's buffered path.
struct OnePage {
    body: Option<PageBody>,
    streaming: bool,
}

impl OnePage {
    fn take(&mut self, max_bytes: usize) -> PageBody {
        let body = self.body.take().expect("one request only");
        if let PageBody::Bytes(bytes) = &body {
            assert!(
                bytes.len() <= max_bytes,
                "the case must respect the transport byte bound"
            );
        }
        body
    }
}

impl HttpPort for OnePage {
    fn send(
        &mut self,
        _: &HttpRequest,
        max_bytes: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let body = match self.take(max_bytes) {
            PageBody::Bytes(bytes) => bytes,
            PageBody::Selected(mut reader) => {
                let mut bytes = Vec::new();
                reader.read_to_end(&mut bytes).unwrap();
                bytes
            }
        };
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body,
        })
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        if !self.streaming {
            let response = self.send(request, max_bytes, timeout)?;
            return Ok(HttpStreamResponse {
                status: response.status,
                headers: response.headers,
                body: Box::new(std::io::Cursor::new(response.body)),
            });
        }
        let body: Box<dyn Read + Send> = match self.take(max_bytes) {
            PageBody::Bytes(bytes) => Box::new(std::io::Cursor::new(bytes)),
            PageBody::Selected(reader) => Box::new(reader),
        };
        Ok(HttpStreamResponse {
            status: 200,
            headers: Default::default(),
            body,
        })
    }

    fn streams_bodies(&self) -> bool {
        self.streaming
    }
}

/// Counts the records delivered and keeps none.
#[derive(Default)]
struct CountingSink(usize);

impl RecordSink for CountingSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.0 += records.len();
        Ok(())
    }
}

struct PageMeasurement {
    input_bytes: usize,
    peak_bytes: usize,
    /// What the run's budget saw, when the run reported it: an estimate, never RSS.
    memory: Option<runnel_core::execution::MemoryMetrics>,
    emitted: usize,
    outcome: Result<(), ExecutionError>,
}

/// How a single-page case reaches the executor.
#[derive(Clone, Copy)]
enum PageTransport {
    /// An in-memory port for the case's configuration: it reads lazily exactly when the
    /// executor can use that, and the response is produced inside the measured window.
    Memory,
    /// The production HTTPS client against a local TLS provider, as a process sees it.
    Tls,
}

enum PagePort {
    Memory(OnePage),
    Tls(runnel_http::HttpsClient),
}

impl HttpPort for PagePort {
    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        match self {
            Self::Memory(port) => port.send(request, max_bytes, timeout),
            Self::Tls(client) => client.send(request, max_bytes, timeout),
        }
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        match self {
            Self::Memory(port) => port.send_streaming(request, max_bytes, timeout),
            Self::Tls(client) => client.send_streaming(request, max_bytes, timeout),
        }
    }

    fn streams_bodies(&self) -> bool {
        match self {
            Self::Memory(port) => port.streams_bodies(),
            Self::Tls(client) => client.streams_bodies(),
        }
    }
}

/// Whether a streamed page's body is read ahead of its first delivered record
/// (`ExecutionPlan::set_body_prefetch_bytes`).
#[derive(Clone, Copy)]
enum ReadAhead {
    /// The plan's default, `DEFAULT_BODY_PREFETCH_BYTES`: what a run does.
    Default,
    /// None: the page is decoded as it arrives, so the measurement is what the decoding
    /// pipeline itself keeps. The core's own streamed-page tests pin this contract the same way.
    Off,
}

/// A page over the in-memory port, decoded as it arrives: the ceilings of `PageCase` are for
/// this. `the_default_read_ahead_costs_a_streamed_page_at_most_its_own_bytes_again` measures
/// what the read-ahead adds.
fn run_page(case: PageCase, target: usize) -> PageMeasurement {
    run_page_with(case, target, PageTransport::Memory, ReadAhead::Off)
}

/// A page as a run reads it, the read-ahead included.
fn run_page_over(case: PageCase, target: usize, transport: PageTransport) -> PageMeasurement {
    run_page_with(case, target, transport, ReadAhead::Default)
}

fn run_page_with(
    case: PageCase,
    target: usize,
    transport: PageTransport,
    read_ahead: ReadAhead,
) -> PageMeasurement {
    let name = format!("page-{}-{target}-{}", case.name(), transport as u8);
    let dir = scenario_dir(&name);
    // A provider holds its response before the window opens, as a separate process would.
    let provider = matches!(transport, PageTransport::Tls).then(|| {
        let body = Arc::new(case.body(target).into_bytes());
        TlsProvider::start(move |_| Arc::clone(&body))
    });
    let url = provider
        .as_ref()
        .map_or_else(|| "https://example.invalid/items".to_owned(), |p| p.url());
    // The standard loader writes the connection and destination documents.
    drop(load_from(&name, "full_refresh", "avro", "append", &url));
    let manifest = dir.join("manifest.json");
    std::fs::write(&manifest, serde_json::to_vec(&case.manifest(&url)).unwrap()).unwrap();
    let mut loaded = fixture_connection::load(
        &manifest,
        &dir.join("connection.yaml"),
        &dir.join("destination.yaml"),
    )
    .unwrap_or_else(|_| panic!("{name}: synthetic configuration must validate"));
    if let Some(resources) = case.resources() {
        loaded.plan.set_resources(resources).unwrap();
    }
    if matches!(read_ahead, ReadAhead::Off) {
        loaded.plan.set_body_prefetch_bytes(0);
    }
    let limits = case.limits();
    let mut sink = CountingSink::default();
    let client = provider.as_ref().map(|p| p.client());

    let baseline = reset_peak();
    let (mut http, input_bytes) = match client {
        Some(client) => (PagePort::Tls(client), target),
        None if matches!(case, PageCase::ItemsSelected) => {
            let records = PageCase::selected_records(target);
            (
                PagePort::Memory(OnePage {
                    body: Some(PageBody::Selected(SelectedArrayBody::new(records))),
                    streaming: true,
                }),
                records * SELECTED_RECORD_BYTES + SELECTED_WRAPPER_BYTES,
            )
        }
        None => {
            let body = case.body(target);
            let input_bytes = body.len();
            (
                PagePort::Memory(OnePage {
                    body: Some(PageBody::Bytes(body.into_bytes())),
                    streaming: case.streams(),
                }),
                input_bytes,
            )
        }
    };
    let result = loaded.plan.execute(
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &mut sink,
        &limits,
        Mode::Read,
        &BTreeMap::new(),
    );
    let memory = result.as_ref().ok().map(|outcome| outcome.report.memory);
    PageMeasurement {
        input_bytes,
        peak_bytes: peak_since(baseline),
        memory,
        emitted: sink.0,
        outcome: result.map(|_| ()),
    }
}

/// The exact records a case must deliver, or the budget error it must fail with.
fn assert_page_outcome(case: PageCase, target: usize, measurement: &PageMeasurement) {
    match case.expected(target) {
        Expected::Records(records) => {
            if let Err(error) = &measurement.outcome {
                panic!("{case:?}: the page must succeed: {error:?}");
            }
            assert_eq!(measurement.emitted, records, "{case:?}: exact records");
        }
        Expected::Budget { emitted_at_most } => {
            assert!(
                matches!(measurement.outcome, Err(ExecutionError::Budget)),
                "{case:?}: the page must fail with a budget error, not {:?}",
                measurement.outcome
            );
            assert!(
                measurement.emitted <= emitted_at_most,
                "{case:?}: a refused page emits at most {emitted_at_most} records, not {}",
                measurement.emitted
            );
        }
    }
}

/// Run `case` once unmeasured, then measured, and assert its exact output and its ceiling.
fn assert_page(case: PageCase, target: usize) -> PageMeasurement {
    let _serial = serial();
    drop(run_page(case, WARM_UP_PAGE_BYTES));
    let measurement = run_page(case, target);
    let mib = |bytes: usize| bytes as f64 / MIB as f64;
    eprintln!(
        "memory-proof page-{:<24} input={:>6.2} MiB peak={:>8.2} MiB heap/input={:>6.1}x \
         estimated={} emitted={} status={}",
        case.name(),
        mib(measurement.input_bytes),
        mib(measurement.peak_bytes),
        measurement.peak_bytes as f64 / measurement.input_bytes.max(1) as f64,
        measurement.memory.map_or_else(
            || "na".to_owned(),
            |memory| format!("{:.2} MiB", mib(memory.peak_bytes)),
        ),
        measurement.emitted,
        match &measurement.outcome {
            Ok(()) => "ok",
            Err(ExecutionError::Budget) => "budget",
            Err(_) => "error",
        },
    );
    assert_page_outcome(case, target, &measurement);
    let ceiling = case.ceiling_bytes(target);
    assert!(
        measurement.peak_bytes <= ceiling,
        "{case:?}: peak {} bytes exceeds the {ceiling}-byte ceiling for {} input bytes",
        measurement.peak_bytes,
        measurement.input_bytes,
    );
    measurement
}

#[test]
fn json_page_with_an_unselected_array_stays_within_its_ceiling() {
    assert_page(PageCase::JsonUnused, PAGE_BYTES_SMALL);
    let large = assert_page(PageCase::JsonUnused, PAGE_BYTES_LARGE);
    // Read as it arrives, the page costs its own bytes and a constant, and the run says so: one
    // streamed page, selected as a path.
    let memory = large.memory.expect("the run reports its estimate");
    assert_eq!(
        (memory.streamed_pages, memory.buffered_pages),
        (1, 0),
        "{memory:?}"
    );
    assert_eq!(memory.rejections, 0, "{memory:?}");
}

#[test]
fn json_cursor_fixed_streams_the_page_within_its_ceiling() {
    // A cursor that reads one object key streams: one streamed page, nothing buffered, and the
    // heap stays within three times the response it read (the dense ordinary JSON model).
    assert!(PageCase::JsonCursorFixed.streams());
    let page = assert_page(PageCase::JsonCursorFixed, PAGE_BYTES_LARGE);
    let memory = page.memory.expect("the run reports its estimate");
    assert_eq!(
        (memory.streamed_pages, memory.buffered_pages),
        (1, 0),
        "{memory:?}"
    );
    assert!(
        page.peak_bytes <= 3 * page.input_bytes,
        "peak {} bytes for {} input bytes",
        page.peak_bytes,
        page.input_bytes
    );
}

#[test]
fn the_buffered_fallback_estimates_what_the_allocator_holds() {
    // The page is held and decoded whole because the manifest reads the response. The estimate
    // that admits it must not undercount (the audit found the heap at 3x to 8x the estimate)
    // and must not be absurdly high.
    let _serial = serial();
    drop(run_page(PageCase::JsonUnusedBuffered, WARM_UP_PAGE_BYTES));
    let page = run_page(PageCase::JsonUnusedBuffered, PAGE_BYTES_SMALL);
    assert_page_outcome(PageCase::JsonUnusedBuffered, PAGE_BYTES_SMALL, &page);
    assert!(page.peak_bytes <= PageCase::JsonUnusedBuffered.ceiling_bytes(PAGE_BYTES_SMALL));
    let memory = page.memory.expect("the run reports its estimate");
    assert_eq!(
        (memory.streamed_pages, memory.buffered_pages),
        (0, 1),
        "{memory:?}"
    );
    let ratio = memory.peak_bytes as f64 / page.peak_bytes as f64;
    eprintln!("memory-proof page-json-unused-buffered    estimate / heap = {ratio:.2}x");
    assert!(
        (0.85..=1.6).contains(&ratio),
        "the estimate is {ratio:.2}x the heap; it must neither undercount nor inflate"
    );
}

#[test]
fn a_buffered_page_over_the_default_budget_is_refused_not_run_to_the_process_limit() {
    let page = assert_page(PageCase::JsonUnusedBuffered, PAGE_BYTES_LARGE);
    assert!(
        matches!(page.outcome, Err(ExecutionError::Budget)),
        "{:?}",
        page.outcome
    );
}

#[test]
fn a_buffered_page_whose_tree_outgrows_the_retained_budget_is_refused_early() {
    assert_page(PageCase::JsonUnusedSmallBudget, PAGE_BYTES_LARGE);
}

#[test]
fn json_items_decoder_drops_unselected_subtrees() {
    assert_page(PageCase::ItemsUnused, PAGE_BYTES_LARGE);
}

#[test]
fn selected_records_over_the_limit_fail_with_a_budget_error_and_emit_nothing() {
    assert_page(PageCase::SelectedLimit, PAGE_BYTES_LARGE);
}

#[test]
fn a_streamed_page_over_the_record_limit_stops_without_reading_the_rest() {
    // Ordinary JSON and `JsonItemsDecoder` read the 4 MiB page as it arrives and stop at the
    // second record, so neither holds more than the page's own bytes in this harness.
    for case in [PageCase::SelectedLimit, PageCase::ItemsSelectedLimit] {
        let page = assert_page(case, PAGE_BYTES_LARGE);
        assert!(
            page.peak_bytes <= PAGE_BYTES_LARGE + MIB,
            "{case:?}: {}",
            page.peak_bytes
        );
    }
}

#[test]
fn record_expander_keeping_its_parent_delivers_every_child_within_its_ceiling() {
    assert_page(PageCase::Expander, EXPANDER_PAGE_BYTES);
}

#[test]
fn a_streamed_expander_hands_its_children_on_one_at_a_time() {
    // The wide parent is read once and kept in each child by reference to a bounded copy: both
    // decoders stay near the parent's own size, not 128 times it.
    for case in [PageCase::Expander, PageCase::ItemsExpander] {
        // `assert_page` holds each to its ceiling (3.25 MiB); 128 copies of the parent would be
        // 64 MiB.
        let page = assert_page(case, EXPANDER_PAGE_BYTES);
        assert!(
            page.peak_bytes < 16 * EXPANDER_PAGE_BYTES,
            "{case:?}: {}",
            page.peak_bytes
        );
    }
}

#[test]
fn a_streamed_selected_array_keeps_its_peak_flat_as_it_grows_fourfold() {
    let small = assert_page(PageCase::ItemsSelected, PAGE_BYTES_SMALL);
    let large = assert_page(PageCase::ItemsSelected, PAGE_BYTES_LARGE);
    let ratio = large.peak_bytes as f64 / small.peak_bytes.max(1) as f64;
    assert!(
        ratio <= STREAMING_PEAK_RATIO,
        "peak grew {ratio:.2}x (limit {STREAMING_PEAK_RATIO}x) while the response grew \
         {SCALE}x: the page is being buffered. {} bytes at {} input bytes, {} at {}",
        small.peak_bytes,
        small.input_bytes,
        large.peak_bytes,
        large.input_bytes,
    );
}

#[test]
fn the_default_read_ahead_costs_a_streamed_page_at_most_its_own_bytes_again() {
    // A run reads a streamed body of up to `DEFAULT_BODY_PREFETCH_BYTES` whole before it delivers
    // the first record, so that a slow consumer never leaves the connection idle mid-body. That
    // copy is the only thing the default adds to a page decoded as it arrives: the ceiling here
    // is that page's ceiling plus the body, at most the read-ahead bound.
    let prefetch = runnel_core::execution::DEFAULT_BODY_PREFETCH_BYTES;
    for (case, target) in [
        // Its body is produced as it is read, so without the read-ahead it never exists whole.
        (PageCase::ItemsSelected, PAGE_BYTES_SMALL),
        (PageCase::JsonUnused, PAGE_BYTES_LARGE),
    ] {
        let _serial = serial();
        drop(run_page_with(
            case,
            WARM_UP_PAGE_BYTES,
            PageTransport::Memory,
            ReadAhead::Default,
        ));
        let page = run_page_with(case, target, PageTransport::Memory, ReadAhead::Default);
        eprintln!(
            "memory-proof page-{}-read-ahead input={:.2} MiB peak={:.2} MiB",
            case.name(),
            page.input_bytes as f64 / MIB as f64,
            page.peak_bytes as f64 / MIB as f64,
        );
        assert_page_outcome(case, target, &page);
        assert!(
            page.input_bytes <= prefetch,
            "{case:?}: the body fits the bound"
        );
        let ceiling = case.ceiling_bytes(target) + page.input_bytes.min(prefetch);
        assert!(
            page.peak_bytes <= ceiling,
            "{case:?}: peak {} bytes exceeds the {ceiling}-byte ceiling with the read-ahead for \
             {} input bytes",
            page.peak_bytes,
            page.input_bytes,
        );
    }
    // The read-ahead is in effect: the lazily produced body is held whole.
    let _serial = serial();
    let lazy = run_page_with(
        PageCase::ItemsSelected,
        PAGE_BYTES_SMALL,
        PageTransport::Memory,
        ReadAhead::Default,
    );
    assert!(
        lazy.peak_bytes >= lazy.input_bytes,
        "the body was not read ahead: peak {} bytes for {} input bytes",
        lazy.peak_bytes,
        lazy.input_bytes
    );
}

#[path = "memory/fake_gcs.rs"]
mod fake_gcs;

#[path = "memory/gate_shapes.rs"]
mod gate_shapes;

#[path = "memory/matrix.rs"]
mod matrix;

#[path = "memory/maintenance.rs"]
mod maintenance;
#[path = "memory/raw_files.rs"]
mod raw_files;

// ---------------------------------------------------------------------------
// Linux cgroup gate workloads
//
// `dev/scripts/memory-cgroup-gate.sh` runs each of these `#[ignore]`d tests in its own
// container with a memory limit, and judges the container's `memory.peak` and OOM events
// together with the `gate-result` line a workload prints. Unlike the scenarios above, a
// workload goes over real TLS through the production HTTPS client and is not warmed up:
// the process pays for everything it loads. The allocator heap in its result line is a
// third, different number from the RSS and the cgroup peak beside it.
// ---------------------------------------------------------------------------

/// Pages a streaming workload serves. The gate runs it at 1x and 4x to show that a longer
/// run, with the same page size, does not raise the peak.
fn gate_pages() -> usize {
    match std::env::var("GATE_PAGES") {
        Ok(pages) => pages
            .parse()
            .ok()
            .filter(|pages| *pages > 0)
            .unwrap_or_else(|| panic!("GATE_PAGES must be a positive whole number, not {pages:?}")),
        Err(_) => 40,
    }
}

/// Time the provider spent answering, summed and longest, in microseconds, and the fake store's
/// time in `serve` likewise: a matrix cell reports them to tell a slow run from a slow fake.
static PROVIDER_ANSWER_MICROS: AtomicUsize = AtomicUsize::new(0);
static PROVIDER_ANSWER_MAX_MICROS: AtomicUsize = AtomicUsize::new(0);
/// Time the in-process harness spends outside the product: building the provider's pages, and
/// sizing each record in `MeteredSink`; and the time the sink's `page` takes (encoding).
static INPROC_PROVIDER_MICROS: AtomicUsize = AtomicUsize::new(0);
static METERING_MICROS: AtomicUsize = AtomicUsize::new(0);
static SINK_PAGE_MICROS: AtomicUsize = AtomicUsize::new(0);
static FAKE_SERVE_MICROS: AtomicUsize = AtomicUsize::new(0);
static FAKE_SERVE_MAX_MICROS: AtomicUsize = AtomicUsize::new(0);

/// A local HTTPS provider. Each connection gets the response `respond` builds for its
/// request number, then closes. It stands for a provider on another host, but it lives in this
/// process: the single-page cases build their response before the measured window opens, the
/// streaming workloads build each page as it is asked for, and the counting allocator and the
/// process's resident set include both.
struct TlsProvider {
    address: SocketAddr,
    certificate_pem: String,
    stop: Arc<AtomicBool>,
    requests: Arc<AtomicUsize>,
}

impl TlsProvider {
    fn start(respond: impl Fn(usize) -> Arc<Vec<u8>> + Send + Sync + 'static) -> Self {
        Self::start_routed(move |_, request| Body::Whole(respond(request)))
    }

    /// `start` for a provider whose answer depends on the request target (`/path?query`) as
    /// well as on the request number.
    fn start_routed(respond: impl Fn(&str, usize) -> Body + Send + Sync + 'static) -> Self {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let key =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der());
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.cert.der().clone()], key.into())
            .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let requests = Arc::new(AtomicUsize::new(0));
        let request_count = Arc::clone(&requests);
        let respond = Arc::new(respond);
        thread::spawn(move || {
            for socket in listener.incoming() {
                if stopping.load(Ordering::SeqCst) {
                    return;
                }
                let Ok(socket) = socket else { continue };
                let number = request_count.fetch_add(1, Ordering::SeqCst);
                let (config, respond) = (Arc::clone(&config), Arc::clone(&respond));
                thread::spawn(move || {
                    let started = std::time::Instant::now();
                    answer(socket, config, |target| respond(target, number));
                    let micros = started.elapsed().as_micros() as usize;
                    PROVIDER_ANSWER_MICROS.fetch_add(micros, Ordering::SeqCst);
                    PROVIDER_ANSWER_MAX_MICROS.fetch_max(micros, Ordering::SeqCst);
                });
            }
        });
        Self {
            address,
            certificate_pem: certificate.cert.pem(),
            stop,
            requests,
        }
    }

    fn url(&self) -> String {
        format!("{}/items", self.origin())
    }

    fn origin(&self) -> String {
        format!("https://localhost:{}", self.address.port())
    }

    fn client(&self) -> runnel_http::HttpsClient {
        runnel_http::HttpsClient::with_root_certificate_pem(self.certificate_pem.as_bytes())
            .expect("the provider certificate is valid")
    }
}

impl Drop for TlsProvider {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wake the accept loop so it sees the flag.
        let _ = TcpStream::connect(self.address);
    }
}

/// Read one request (headers, and the body its `Content-Length` announces, so closing the
/// socket never resets a response the client has not read), then send what `respond` builds
/// for its target as the whole response.
fn answer(
    socket: TcpStream,
    config: Arc<rustls::ServerConfig>,
    respond: impl FnOnce(&str) -> Body,
) {
    socket
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let connection = rustls::ServerConnection::new(config).unwrap();
    let mut tls = rustls::StreamOwned::new(connection, socket);
    let mut request = Vec::new();
    let mut byte = [0; 1];
    while !request.ends_with(b"\r\n\r\n") {
        if tls.read_exact(&mut byte).is_err() || request.len() > 8192 {
            return;
        }
        request.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&request).into_owned();
    let target = head.split_whitespace().nth(1).unwrap_or("/").to_owned();
    let announced = head
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|value| value.trim().parse::<usize>().ok())
        })
        .unwrap_or(0)
        .min(64 * 1024);
    if announced > 0 && tls.read_exact(&mut vec![0; announced]).is_err() {
        return;
    }
    let _ = match respond(&target) {
        Body::Whole(body) => {
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                body.len()
            );
            tls.write_all(head.as_bytes())
                .and_then(|()| tls.write_all(&body))
        }
        Body::Headed(headers, body) => {
            let extra: String = headers
                .iter()
                .map(|(name, value)| format!("{name}: {value}\r\n"))
                .collect();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                body.len()
            );
            tls.write_all(head.as_bytes())
                .and_then(|()| tls.write_all(&body))
        }
        Body::Pieces(mut pieces) => send_chunked(&mut tls, &mut pieces),
    }
    .and_then(|()| tls.flush());
    tls.conn.send_close_notify();
    let _ = tls.flush();
}

/// What a provider answers with.
enum Body {
    /// A response that exists whole before it is sent.
    Whole(Arc<Vec<u8>>),
    /// `Whole` with extra response headers (a cursor a provider returns in a header).
    Headed(Vec<(String, String)>, Arc<Vec<u8>>),
    /// A response produced while the client reads it, so the provider never holds more than a
    /// chunk of it: volume it serves does not show up as the provider's own memory.
    Pieces(Box<dyn Read + Send>),
}

fn send_chunked(tls: &mut impl std::io::Write, pieces: &mut impl Read) -> std::io::Result<()> {
    tls.write_all(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\
          Connection: close\r\n\r\n",
    )?;
    let mut chunk = vec![0; 16 * 1024];
    loop {
        let count = pieces.read(&mut chunk)?;
        if count == 0 {
            return tls.write_all(b"0\r\n\r\n");
        }
        write!(tls, "{count:x}\r\n")?;
        tls.write_all(&chunk[..count])?;
        tls.write_all(b"\r\n")?;
    }
}

/// The process's peak resident set in KiB (`VmHWM`), where `/proc` exists.
fn peak_rss_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| {
            line.strip_prefix("VmHWM:")?
                .trim()
                .strip_suffix("kB")?
                .trim()
                .parse()
                .ok()
        })
}

/// Read the process's cgroup-v2 counters when they are exposed. `memory.peak` counts the
/// entire cgroup, including its tmpfs pages and any other processes. Its lifetime peak may
/// predate this test unless the cgroup is fresh; `shmem` is current, not a peak and must not be
/// added to `memory.peak`. On other platforms these fields are absent.
fn cgroup_memory_counters() -> Option<(u64, u64, u64)> {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let relative = cgroups.lines().find_map(|line| line.strip_prefix("0::"))?;
    let path = Path::new(relative.strip_prefix('/').unwrap_or(relative));
    if path
        .components()
        .any(|part| !matches!(part, std::path::Component::Normal(_)))
    {
        return None;
    }
    let directory = Path::new("/sys/fs/cgroup").join(path);
    let peak = std::fs::read_to_string(directory.join("memory.peak"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let stat = std::fs::read_to_string(directory.join("memory.stat")).ok()?;
    let shmem = stat
        .lines()
        .find_map(|line| line.strip_prefix("shmem ")?.parse().ok())?;
    let events = std::fs::read_to_string(directory.join("memory.events")).ok()?;
    let oom_kill = events
        .lines()
        .find_map(|line| line.strip_prefix("oom_kill ")?.parse().ok())?;
    Some((peak, shmem, oom_kill))
}

/// Quotas for a gate run of any length: the work is the pages the gate asks for, so no quota
/// may end it early (the defaults allow 100 pages and 100,000 records).
fn gate_limits() -> Limits {
    Limits {
        requests: 10_000,
        pages: 10_000,
        records: 1_000_000,
        total_bytes: 4 * 1024 * MIB,
        ..Limits::default()
    }
}

/// The memory limit the gate runs under, in MiB: `GATE_LIMIT_MIB`, which
/// `dev/scripts/memory-cgroup-gate.sh` sets to the container's limit, or 512 when it is unset.
fn gate_limit_mib() -> u64 {
    gate_limit_mib_from(std::env::var("GATE_LIMIT_MIB").ok().as_deref())
}

/// `gate_limit_mib` for a given value of `GATE_LIMIT_MIB` (the environment is not read here).
fn gate_limit_mib_from(value: Option<&str>) -> u64 {
    value.map_or(512, |mib| {
        mib.parse().ok().filter(|mib| *mib > 0).unwrap_or_else(|| {
            panic!("GATE_LIMIT_MIB must be a positive whole number, not {mib:?}")
        })
    })
}

/// The profile of the gate's instance: the run budget and dedup buffer that its limit derives
/// (19-3d). One CPU, as the gate's container has.
fn gate_profile() -> ResourceProfile {
    gate_profile_for_mib(gate_limit_mib())
}

fn gate_profile_for_mib(mib: u64) -> ResourceProfile {
    ResourceProfile::for_instance(InstanceLimits {
        memory_bytes: mib * 1024 * 1024,
        cpus: 1,
    })
}

/// The plan's resource limits for the gate's run budget: the profile's run memory, other defaults.
fn gate_resources(profile: &ResourceProfile) -> ResourceLimits {
    ResourceLimits {
        memory_bytes: profile.run_memory_bytes,
        parent_cache_bytes: profile.run_memory_bytes,
        ..ResourceLimits::default()
    }
}

/// The profile of the gate's limit, checked for the append workloads: a 512 MiB instance gets the
/// 64 MiB dedup buffer and 128 MiB run budget, and 1024 MiB gets a 128 MiB buffer.
#[test]
fn gate_profile_follows_the_instance_limit() {
    assert_eq!(gate_limit_mib_from(None), 512);
    let at_512 = gate_profile_for_mib(gate_limit_mib_from(None));
    assert_eq!(at_512.dedup_buffer_bytes, 64 * 1024 * 1024);
    assert_eq!(at_512.run_memory_bytes, 128 * 1024 * 1024);
    let at_1024 = gate_profile_for_mib(gate_limit_mib_from(Some("1024")));
    assert_eq!(at_1024.dedup_buffer_bytes, 128 * 1024 * 1024);
    assert_eq!(at_1024.run_memory_bytes, 256 * 1024 * 1024);
}

/// A 256 MiB instance under default settings: the run budget is 72 MiB, the writer buffer limit
/// half of it, and a run of ordinary records starts and commits. The 64 MiB buffer limit that every
/// run took before it followed the budget (64 + 2 x (1 + 8) MiB kept free is 82 MiB) is refused
/// before the first request, as `execution_failed` with a budget cause.
#[test]
fn a_256_mib_instance_admits_the_default_configuration_and_refuses_the_old_writer_buffer() {
    let _serial = serial();
    let profile = gate_profile_for_mib(256);
    assert_eq!(profile.run_memory_bytes, 72 * MIB);
    let name = "admission-256-mib";
    let mut loaded = load(name, "full_refresh", "parquet", "append");
    loaded.plan.set_resources(gate_resources(&profile)).unwrap();
    let rows = Rows::unique(N);
    let run = try_commit_run(
        name,
        &loaded,
        &MemoryStore::default(),
        &mut SyntheticApi::new(rows),
        &Limits::default(),
    )
    .unwrap_or_else(|refused| panic!("a 256 MiB instance must admit its defaults: {refused:?}"));
    assert_eq!(run.records, rows.count);
    assert_eq!(run.memory.limit_bytes, 72 * MIB);
    assert!(
        (36 * MIB..=72 * MIB).contains(&run.memory.peak_bytes),
        "the 36 MiB writer reservation is in the estimate, which stays inside the budget: {:?}",
        run.memory
    );
    let refused = try_commit_run_with_buffer(
        name,
        &loaded,
        &MemoryStore::default(),
        &mut SyntheticApi::new(rows),
        &Limits::default(),
        Some(64 * MIB),
    )
    .err()
    .expect("the old 64 MiB buffer cannot be reserved in 72 MiB");
    assert_eq!(format!("{:?}", refused.error), "Execution(Budget)");
}

/// How a gate workload ended. A refusal is a correct outcome for some inputs, but it never
/// counts as an extraction: the verifier compares this word with the one the workload table
/// (`dev/scripts/memory-gate-workloads.tsv`) expects.
#[derive(Clone, Copy)]
enum Outcome {
    Extracted,
    Refused,
}

/// The line `dev/scripts/memory-cgroup-gate.sh` reads; the exact count is asserted before it. It
/// starts a line of its own because the test harness leaves `test name ... ` unfinished.
/// `memory` is the run's own estimate, printed apart from the heap, RSS and cgroup numbers.
fn print_gate_result(
    case: &str,
    outcome: Outcome,
    records: usize,
    heap_peak_bytes: usize,
    memory: Option<runnel_core::execution::MemoryMetrics>,
) {
    print_gate_result_with_rss(
        case,
        outcome,
        records,
        heap_peak_bytes,
        peak_rss_kib(),
        memory,
    );
}

/// `print_gate_result` with the resident set given: a workload that runs the production binary
/// reports that process's, not this one's.
fn print_gate_result_with_rss(
    case: &str,
    outcome: Outcome,
    records: usize,
    heap_peak_bytes: usize,
    rss_kib: Option<u64>,
    memory: Option<runnel_core::execution::MemoryMetrics>,
) {
    let cgroup = cgroup_memory_counters().map_or_else(
        || " cgroup_peak_bytes=na cgroup_shmem_current_bytes=na cgroup_oom_kill=na".to_owned(),
        |(peak, shmem, oom)| {
            format!(
                " cgroup_peak_bytes={peak} cgroup_shmem_current_bytes={shmem} cgroup_oom_kill={oom}"
            )
        },
    );
    let estimate = memory.map_or_else(String::new, |memory| {
        format!(
            " estimate_peak_bytes={} estimate_limit_bytes={} estimate_waits={} \
             estimate_rejections={} estimate_streamed_pages={} estimate_buffered_pages={}",
            memory.peak_bytes,
            memory.limit_bytes,
            memory.waits,
            memory.rejections,
            memory.streamed_pages,
            memory.buffered_pages
        )
    });
    println!(
        "\ngate-result case={case} outcome={} records={records} heap_peak_bytes={heap_peak_bytes} \
         process_peak_rss_kib={}{estimate}{cgroup}",
        match outcome {
            Outcome::Extracted => "extracted",
            Outcome::Refused => "refused",
        },
        rss_kib.map_or_else(|| "na".to_owned(), |kib| kib.to_string()),
    );
}

/// Stream `GATE_PAGES` pages over TLS into a committed GCS-shaped output, exactly counted.
fn gate_stream(format: &str, write_mode: &str, expected_output: impl Fn(usize) -> usize) {
    let _serial = serial();
    let rows = Rows::unique(gate_pages() * PAGE_SIZE);
    let provider =
        TlsProvider::start(move |request| Arc::new(synthetic_page(rows, request).into_bytes()));
    let name = format!("gate-{write_mode}-{format}");
    let loaded = load_from(&name, "full_refresh", format, write_mode, &provider.url());
    let measurement = measure_limited(
        &name,
        &loaded,
        &MemoryStore::default(),
        rows,
        &mut provider.client(),
        &gate_limits(),
    );
    assert_eq!(
        measurement.output_records,
        expected_output(rows.count) as u64
    );
    print_gate_result(
        &name,
        Outcome::Extracted,
        measurement.records,
        measurement.peak_bytes,
        None,
    );
}

/// A single-response case over TLS: its exact outcome, with no heap ceiling of its own.
fn gate_page(case: PageCase, target: usize) {
    let _serial = serial();
    let measurement = run_page_over(case, target, PageTransport::Tls);
    assert_page_outcome(case, target, &measurement);
    print_gate_result(
        &format!("page-{}", case.name()),
        if measurement.outcome.is_ok() {
            Outcome::Extracted
        } else {
            Outcome::Refused
        },
        measurement.emitted,
        measurement.peak_bytes,
        measurement.memory,
    );
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_stream_avro_append() {
    gate_stream("avro", "append", |rows| rows);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_stream_parquet_overwrite() {
    gate_stream("parquet", "overwrite", |rows| rows);
}

/// Rows of the dedup workload: `rows_per_page` rows for each of `GATE_PAGES` pages, a tenth of
/// them repeating earlier ids.
fn dedup_rows(rows_per_page: usize) -> Rows {
    let count = gate_pages() * rows_per_page;
    Rows {
        first_id: 0,
        count,
        duplicates: count / 10,
    }
}

fn dedup_provider_and_config(rows: Rows) -> (TlsProvider, runnel_core::ValidatedConfiguration) {
    let provider =
        TlsProvider::start(move |request| Arc::new(synthetic_page(rows, request).into_bytes()));
    let loaded = load_from(
        "gate-dedup",
        "full_refresh",
        "avro",
        "overwrite_deduped",
        &provider.url(),
    );
    (provider, loaded)
}

/// A bounded, in-memory mode by design: `GATE_PAGES` pages of 250 rows (a quarter of a page of
/// the other workloads), a tenth of them repeating earlier ids, and the output is the distinct
/// ids. The default dedup budget admits this many rows of this shape and no more (see
/// `gate_dedup_overwrite_refused`).
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dedup_overwrite_avro() {
    let _serial = serial();
    let rows = dedup_rows(PAGE_SIZE / 4);
    let (provider, loaded) = dedup_provider_and_config(rows);
    let measurement = measure_limited(
        "gate-dedup",
        &loaded,
        &MemoryStore::default(),
        rows,
        &mut provider.client(),
        &gate_limits(),
    );
    assert_eq!(
        measurement.output_records,
        (rows.count - rows.duplicates) as u64
    );
    print_gate_result(
        "dedup-overwrite-avro",
        Outcome::Extracted,
        measurement.records,
        measurement.peak_bytes,
        None,
    );
}

/// The same mode at four times the rows: past what the default dedup budget holds, so the run
/// is refused before it publishes anything. A refusal, never a completed extraction.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dedup_overwrite_refused() {
    let _serial = serial();
    let rows = dedup_rows(PAGE_SIZE);
    let (provider, loaded) = dedup_provider_and_config(rows);
    let store = MemoryStore::default();
    let refused = try_commit_run(
        "gate-dedup-refused",
        &loaded,
        &store,
        &mut provider.client(),
        &gate_limits(),
    )
    .err()
    .expect("the default dedup budget refuses this many rows");
    assert!(
        matches!(
            refused.error,
            runnel_core::execution::CommittedExecutionError::Execution(
                ExecutionError::Sink | ExecutionError::Budget | ExecutionError::DedupBufferExceeded
            )
        ),
        "the refusal is the dedup budget's: {:?}",
        refused.error
    );
    // The failed run is recorded, but no stream became visible and no object was published.
    assert!(
        store.pointer(CONNECTION_ID).streams.is_empty(),
        "a refused run publishes nothing"
    );
    print_gate_result(
        "dedup-overwrite-refused",
        Outcome::Refused,
        0,
        refused.peak_bytes,
        None,
    );
}

/// Rows of the committed view the append workloads start from: `GATE_PAGES` pages of
/// `PAGE_SIZE / 8` rows, with no repeated ids. The in-memory merge holds every committed and every
/// new row at about 3.3 KB for the gate's 1.1 KB rows, so the 64 MiB buffer of a 512 MiB instance
/// admits about 19,000 of them: 5,000 + 5,000 extract (31 MiB measured). The refusal workload keeps
/// its own, larger sizes (`append_refused_new_rows`); 10,000 + 10,000 rows were refused.
fn append_view_rows() -> usize {
    gate_pages() * (PAGE_SIZE / 8)
}

/// The new rows of the refused append workload, and a quarter of its view: 10,000 at the default
/// `GATE_PAGES`. The view of 40,000 and these rows (about 165 MB in memory) pass the 64 MiB buffer
/// of a 512 MiB instance and the 128 MiB buffer of a 1 GiB one.
fn append_refused_new_rows() -> usize {
    gate_pages() * (PAGE_SIZE / 4)
}

/// Commits `rows` as the committed view of `CONNECTION_ID` in `store`: an in-process append run
/// that keeps its bytes, so the measured run reads them back.
fn commit_prior_view(store: &MemoryStore, name: &str, rows: Rows) {
    let seed = load(&format!("{name}-seed"), "full_refresh", "avro", "append");
    store.retain_output_bytes(true);
    measure_limited(
        &format!("{name} seed"),
        &seed,
        store,
        rows,
        &mut SyntheticApi::new(rows),
        &gate_limits(),
    );
    store.retain_output_bytes(false);
}

/// The provider and configuration of an `append_deduped` run of `rows`, served over TLS.
fn append_dedup_provider_and_config(
    name: &str,
    rows: Rows,
) -> (TlsProvider, runnel_core::ValidatedConfiguration) {
    let provider =
        TlsProvider::start(move |request| Arc::new(synthetic_page(rows, request).into_bytes()));
    let loaded = load_from(
        name,
        "incremental",
        "avro",
        "append_deduped",
        &provider.url(),
    );
    (provider, loaded)
}

/// `append_deduped` over a committed view, at the gate's instance budgets (19-3d): the view's
/// `append_view_rows()` rows are read back and merged with as many new rows, a tenth of which
/// replace committed ids. Both fit the 64 MiB buffer of a 512 MiB instance, so the run must extract.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dedup_append_avro() {
    let _serial = serial();
    let profile = gate_profile();
    let view = append_view_rows();
    let overlap = view / 10;
    let store = MemoryStore::default();
    commit_prior_view(&store, "gate-dedup-append", Rows::unique(view));
    let rows = Rows::from(view - overlap, view);
    let (provider, mut loaded) = append_dedup_provider_and_config("gate-dedup-append", rows);
    loaded.plan.set_resources(gate_resources(&profile)).unwrap();
    let measurement = measure_limited_with_buffer(
        "gate-dedup-append",
        &loaded,
        &store,
        rows,
        &mut provider.client(),
        &gate_limits(),
        Some(profile.dedup_buffer_bytes),
    );
    assert!(
        measurement.committed_object_bytes > 0,
        "the prior view is read"
    );
    assert_eq!(measurement.output_records, (2 * view - overlap) as u64);
    print_gate_result(
        "dedup-append-avro",
        Outcome::Extracted,
        measurement.records,
        measurement.peak_bytes,
        None,
    );
}

/// The same mode with a committed view four times as large (40,000 rows at the default
/// `GATE_PAGES`), so the view and the run's rows are past the buffer's room together. The quota
/// (`gate_limits`) is raised above the view, so the buffer alone refuses it with a budget error,
/// and nothing is published. A refusal, never a completed extraction.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dedup_append_refused() {
    let _serial = serial();
    let profile = gate_profile();
    let new_rows = append_refused_new_rows();
    let view = 4 * new_rows;
    let overlap = new_rows / 10;
    let store = MemoryStore::default();
    commit_prior_view(&store, "gate-dedup-append-refused", Rows::unique(view));
    let published = published_objects(&store);
    let rows = Rows::from(view - overlap, new_rows);
    let (provider, mut loaded) =
        append_dedup_provider_and_config("gate-dedup-append-refused", rows);
    loaded.plan.set_resources(gate_resources(&profile)).unwrap();
    let refused = try_commit_run_with_buffer(
        "gate-dedup-append-refused",
        &loaded,
        &store,
        &mut provider.client(),
        &gate_limits(),
        Some(profile.dedup_buffer_bytes),
    )
    .err()
    .expect("the buffer's room refuses this view with its new rows");
    assert!(
        matches!(
            refused.error,
            runnel_core::execution::CommittedExecutionError::Execution(ExecutionError::Budget)
        ),
        "the refusal is the buffer's budget: {:?}",
        refused.error
    );
    // The pointer's generation moves: a refused run records its claim and failure there (see the
    // budget test above), so what must stay unchanged is the set of published objects.
    assert_eq!(
        published_objects(&store),
        published,
        "a refused run publishes nothing"
    );
    print_gate_result(
        "dedup-append-refused",
        Outcome::Refused,
        0,
        refused.peak_bytes,
        None,
    );
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dense_json_page() {
    gate_page(PageCase::JsonUnused, PAGE_BYTES_LARGE);
}

/// The dense page through a manifest that reads the response, so it is held and decoded whole:
/// refused by the default budget. The refusal is the correct outcome, and its process still has
/// to stay inside the margin: the budget stops it before the tree is built, not after.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dense_json_buffered() {
    gate_page(PageCase::JsonUnusedBuffered, PAGE_BYTES_LARGE);
}

/// The dense page through a fixed-key cursor: read as it arrives, one record, no buffering.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dense_json_cursor_fixed() {
    gate_page(PageCase::JsonCursorFixed, PAGE_BYTES_LARGE);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_json_items_page() {
    gate_page(PageCase::ItemsUnused, PAGE_BYTES_LARGE);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_selected_limit_page() {
    gate_page(PageCase::SelectedLimit, PAGE_BYTES_LARGE);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_expander_page() {
    gate_page(PageCase::Expander, EXPANDER_PAGE_BYTES);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_items_selected_page() {
    gate_page(PageCase::ItemsSelected, PAGE_BYTES_LARGE);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_items_selected_limit_page() {
    gate_page(PageCase::ItemsSelectedLimit, PAGE_BYTES_LARGE);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_items_expander_page() {
    gate_page(PageCase::ItemsExpander, EXPANDER_PAGE_BYTES);
}
