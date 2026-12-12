//! Gate workloads for the shapes the single-page cases leave out: compressed and archived
//! bodies, parents that hand fields to their children, parallel workers (also under a
//! deliberately small budget), an asynchronous export, and the production `runnel` binary.
//!
//! The rules of the section above hold: each workload is an `#[ignore]`d test that
//! `dev/scripts/memory-cgroup-gate.sh` runs in its own container, over real TLS and the production
//! HTTPS client, and each prints one `gate-result` line after asserting its exact output. The
//! provider lives in this process; a body it serves for volume is produced while the client
//! reads it (`Body::Pieces`), so a longer run does not show up as the provider's own memory.

use super::*;
use runnel_core::execution::ResourceLimits;
use serde_json::json;

// A child module, so `gate_run.rs` reaches this file's private helpers (`write_shape`, `ChildPeak`).
#[path = "gate_run.rs"]
mod gate_run;

const ALTERNATING_DATE_RUN: usize = 50;

fn alternating_row(id: usize) -> Value {
    let mut row = json!({"id": id, "name": format!("item-{id}")});
    match (id / ALTERNATING_DATE_RUN) % 3 {
        0 => row["updated_at"] = json!("2026-09-02T00:30:00+02:00"),
        1 => row["updated_at"] = json!("2026-09-02T12:00:00Z"),
        _ => {} // The extraction date is the required fallback.
    }
    row
}

fn alternating_day(id: usize) -> &'static str {
    match (id / ALTERNATING_DATE_RUN) % 3 {
        0 => "2026-09-01",
        1 => "2026-09-02",
        _ => "2026-10-01",
    }
}

fn alternating_page(rows: Rows, page: usize) -> Vec<u8> {
    let start = (page * PAGE_SIZE).min(rows.count);
    let end = (start + PAGE_SIZE).min(rows.count);
    serde_json::to_vec(&json!({"items": (start..end).map(alternating_row).collect::<Vec<_>>() }))
        .unwrap()
}

/// Validate each uploaded file while it is still present, then discard it. The validator's
/// decoder allocations are included in the measurement; it does not retain the run's rows.
pub(super) struct AlternatingValidation {
    records: usize,
    files: usize,
    bytes: usize,
    generation: Option<i64>,
    run_id: Option<String>,
    attempt_id: Option<String>,
    mapper: runnel_core::mapping::Mapper,
    stream_key: String,
}

impl AlternatingValidation {
    fn new(mapper: runnel_core::mapping::Mapper, stream_key: String) -> Self {
        Self {
            records: 0,
            files: 0,
            bytes: 0,
            generation: None,
            run_id: None,
            attempt_id: None,
            mapper,
            stream_key,
        }
    }

    pub(super) fn check(&mut self, path: &str, bytes: &[u8]) {
        let rows = runnel_formats::decode_parquet_records(bytes, 16 * MIB, PAGE_SIZE)
            .expect("staged parquet must decode");
        assert!(!rows.is_empty());
        self.files += 1;
        self.bytes += bytes.len();
        for row in rows {
            let id = self.records;
            let day = alternating_day(id);
            assert!(path.contains(&format!("/partition_date={day}/")));
            assert_eq!(row["id"], json!(id), "physical order and row identity");
            assert_eq!(row["_runnel_partition_date"], day);
            let payload: Value =
                serde_json::from_str(row["_runnel_data_json"].as_str().unwrap()).unwrap();
            let mut prepared = alternating_row(id);
            prepared["_runnel_partition_date"] = json!(day);
            assert_eq!(
                payload, prepared,
                "source payload and derived partition date"
            );
            assert!(
                row["_runnel_raw_id"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
            );
            let generation = row["_runnel_generation_id"].as_i64().unwrap();
            assert!(generation > 0);
            assert_eq!(*self.generation.get_or_insert(generation), generation);
            let extracted =
                chrono::DateTime::parse_from_rfc3339(row["_runnel_extracted_at"].as_str().unwrap())
                    .unwrap();
            assert_eq!(extracted.timestamp(), FixedClock.now().timestamp());
            let meta: Value =
                serde_json::from_str(row["_runnel_metadata_json"].as_str().unwrap()).unwrap();
            let run = meta["run_id"].as_str().unwrap();
            // The meta names the run only; the attempt is the path segment after the run's.
            let attempt = path
                .split_once(&format!("/{run}/"))
                .and_then(|(_, rest)| rest.split('/').next())
                .filter(|segment| !segment.is_empty())
                .expect("the object path holds the run and the attempt");
            assert_eq!(
                self.run_id.get_or_insert_with(|| run.to_owned()).as_str(),
                run
            );
            assert_eq!(
                self.attempt_id
                    .get_or_insert_with(|| attempt.to_owned())
                    .as_str(),
                attempt
            );
            let context = runnel_core::mapping::RecordContext {
                connection_id: CONNECTION_ID.into(),
                stream_key: self.stream_key.clone(),
                record_offset: 0,
                generation_id: generation,
                extracted_at: FixedClock.now(),
                loaded_at: FixedClock.now(),
                run_id: run.to_owned(),
                attempt_id: attempt.to_owned(),
            };
            let expected = self
                .mapper
                .map_record_with_context(0, id, &prepared, &context, &["id", "date"])
                .expect("expected metadata mapping");
            assert_eq!(
                row["_runnel_raw_id"], expected["_runnel_raw_id"],
                "durable record identity"
            );
            let expected_meta: Value =
                serde_json::from_str(expected["_runnel_metadata_json"].as_str().unwrap()).unwrap();
            assert_eq!(meta, expected_meta, "complete control metadata");
            self.records += 1;
        }
    }
}

fn run_alternating_dates(pages: usize, delay: Duration) {
    let _serial = serial();
    let rows = Rows::unique(pages * PAGE_SIZE);
    let provider = TlsProvider::start(move |request| Arc::new(alternating_page(rows, request)));
    let name = "gate-alternating-dates-slow-parquet";
    drop(load_from(
        name,
        "full_refresh",
        "parquet",
        "overwrite",
        &provider.url(),
    ));
    let dir = scenario_dir(name);
    let destination = dir.join("destination.yaml");
    let original = std::fs::read_to_string(&destination).unwrap();
    std::fs::write(
        &destination,
        format!(
            "{original}date_partitioning:\n  source_path: [updated_at]\n  source_type: date-time\n"
        ),
    )
    .unwrap();
    let loaded = fixture_connection::load(
        &dir.join("manifest.json"),
        &dir.join("connection.yaml"),
        &destination,
    )
    .unwrap();
    let selected = loaded.plan.selected_stream_descriptors();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].source_index, 0);
    let store = MemoryStore::default();
    {
        let mut state = store.0.lock().unwrap();
        state.alternating_validation = Some(AlternatingValidation::new(
            loaded
                .plan
                .mapper_of(selected[0].source_index)
                .unwrap()
                .clone(),
            selected[0].stream_key.clone(),
        ));
        state.upload_delay = delay;
    }
    let started = std::time::Instant::now();
    let run = commit_run(
        name,
        &loaded,
        &store,
        &mut provider.client(),
        &gate_limits(),
    );
    let elapsed = started.elapsed();
    assert_eq!(run.records, rows.count);
    assert_eq!(run.output_records, rows.count as u64);
    let state = store.0.lock().unwrap();
    let checked = state.alternating_validation.as_ref().unwrap();
    assert_eq!(checked.records, rows.count);
    assert_eq!(checked.files, rows.count.div_ceil(ALTERNATING_DATE_RUN));
    let (files, bytes) = (checked.files, checked.bytes);
    assert_eq!(state.output_puts, files);
    let source_requests = provider.requests.load(Ordering::SeqCst);
    assert_eq!(
        source_requests,
        pages + 1,
        "one final empty page ends pagination"
    );
    let (puts, verifications, reads) = (
        state.output_puts,
        state.output_verifications,
        state.output_reads,
    );
    // Catch repeated scans of the full staged set as output grows. This is a test budget,
    // not a proof that every other publication path is linear.
    assert!(
        verifications <= files.saturating_mul(4).saturating_add(16),
        "{verifications} output verifications for {files} files"
    );
    let (control_reads, control_creates, control_cas) = (
        state.control_reads,
        state.control_creates,
        state.control_cas,
    );
    let (control_bytes_read, control_bytes_written) =
        (state.control_bytes_read, state.control_bytes_written);
    drop(state);
    println!(
        "gate-output files={files} bytes={bytes} slow_upload_ms={} elapsed_ms={} date_run_records={ALTERNATING_DATE_RUN}",
        delay.as_millis(),
        elapsed.as_millis()
    );
    println!(
        "gate-operations source_requests={source_requests} output_puts={puts} output_verifications={verifications} output_reads={reads} control_reads={control_reads} control_creates={control_creates} control_cas={control_cas} control_bytes_read={control_bytes_read} control_bytes_written={control_bytes_written}"
    );
    print_gate_result(
        name,
        Outcome::Extracted,
        run.records,
        run.peak_bytes,
        Some(run.memory),
    );
}

#[test]
fn alternating_dates_and_slow_upload_preserve_rows_and_metadata() {
    run_alternating_dates(1, Duration::from_millis(1));
}

#[test]
#[ignore = "long cgroup qualification workload; run explicitly in an isolated cgroup"]
fn gate_alternating_dates_slow_parquet() {
    run_alternating_dates(gate_pages(), Duration::from_millis(1));
}

/// Quotas for a shape of any length. The product's own ceilings apply: a response, and what it
/// decompresses to, may not pass 32 MiB, and a run may not have more than 10,000 partitions, so
/// volume comes from more pages and more parents, never from a larger response.
fn shape_limits() -> Limits {
    Limits {
        response_bytes: 32 * MIB,
        partitions: 10_000,
        ..gate_limits()
    }
}

/// The page a request names (`?page=N` or the cursor `?after=N`, from 1); the first request
/// names none.
fn page_of(target: &str) -> usize {
    target
        .split("page=")
        .nth(1)
        .or_else(|| target.split("after=").nth(1))
        .and_then(|page| page.split('&').next())
        .and_then(|page| page.parse().ok())
        .unwrap_or(1)
}

/// The rows of page `page` of `rows` (pages count from 1; one past the last is empty).
fn page_rows(rows: Rows, page: usize) -> std::ops::Range<usize> {
    let start = ((page - 1) * PAGE_SIZE).min(rows.count);
    start..(start + PAGE_SIZE).min(rows.count)
}

/// A body made piece by piece as it is read.
struct Pieces {
    next: Box<dyn FnMut() -> Option<Vec<u8>> + Send>,
    buffer: Vec<u8>,
    offset: usize,
}

impl Pieces {
    fn body(next: impl FnMut() -> Option<Vec<u8>> + Send + 'static) -> Body {
        Body::Pieces(Box::new(Self {
            next: Box::new(next),
            buffer: Vec::new(),
            offset: 0,
        }))
    }
}

impl Read for Pieces {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.offset == self.buffer.len() {
            match (self.next)() {
                Some(piece) => (self.buffer, self.offset) = (piece, 0),
                None => return Ok(0),
            }
        }
        let count = (self.buffer.len() - self.offset).min(out.len());
        out[..count].copy_from_slice(&self.buffer[self.offset..self.offset + count]);
        self.offset += count;
        Ok(count)
    }
}

/// Rows `range` of `rows` as JSON lines.
fn jsonl_chunk(rows: Rows, range: std::ops::Range<usize>) -> String {
    let mut text = String::with_capacity(range.len() * 420);
    for row in range {
        write_row(&mut text, rows, row);
        text.push('\n');
    }
    text
}

/// Every row of `rows` as JSON lines, a page at a time.
fn jsonl_body(rows: Rows) -> Body {
    let mut next_row = 0;
    Pieces::body(move || {
        (next_row < rows.count).then(|| {
            let end = (next_row + PAGE_SIZE).min(rows.count);
            let text = jsonl_chunk(rows, next_row..end);
            next_row = end;
            text.into_bytes()
        })
    })
}

/// One page of `rows` as a gzip member of JSON lines.
fn gzip_page(rows: Rows, page: usize) -> Body {
    use flate2::{Compression, write::GzEncoder};
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(jsonl_chunk(rows, page_rows(rows, page)).as_bytes())
        .unwrap();
    Body::Whole(Arc::new(encoder.finish().unwrap()))
}

/// One page of `rows` as a ZIP archive of four JSON-lines files (a quarter of the page each).
fn zip_page(rows: Rows, page: usize) -> Body {
    let range = page_rows(rows, page);
    let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    let per_file = range.len().div_ceil(4).max(1);
    for file in 0..4 {
        let start = (range.start + file * per_file).min(range.end);
        let end = (start + per_file).min(range.end);
        archive
            .start_file(format!("part-{file}.jsonl"), options)
            .unwrap();
        archive
            .write_all(jsonl_chunk(rows, start..end).as_bytes())
            .unwrap();
    }
    Body::Whole(Arc::new(archive.finish().unwrap().into_inner()))
}

/// One page of `rows` as ordinary JSON, `{"items":[...]}`, each row carrying 1 KiB of text: a
/// page of this decodes to a tree of a few MiB, so a few of them held at once are pressure on a
/// small budget.
fn wide_page(rows: Rows, page: usize, note_bytes: usize) -> String {
    let notes = "n".repeat(note_bytes);
    let items: Vec<String> = page_rows(rows, page)
        .map(|row| format!("{{\"id\":{},\"notes\":\"{notes}\"}}", rows.id(row)))
        .collect();
    // The cursor of the next page, empty after the last: the paginator reads it from the body.
    let next = if page * PAGE_SIZE < rows.count {
        (page + 1).to_string()
    } else {
        String::new()
    };
    format!("{{\"items\":[{}],\"next\":\"{next}\"}}", items.join(","))
}

/// One page of `rows` as plain JSON lines.
fn jsonl_page(rows: Rows, page: usize) -> Body {
    Body::Whole(Arc::new(
        jsonl_chunk(rows, page_rows(rows, page)).into_bytes(),
    ))
}

fn schema_loader() -> Value {
    json!({"type":"InlineSchemaLoader","schema":{
        "type":"object","required":["id"],
        "properties":serde_json::from_str::<Value>(PROPERTIES).unwrap()
    }})
}

/// A stream reading pages (`?page=N`, `PAGE_SIZE` rows each, from page 1) from `url` through
/// `decoder`; its records are each page's top level (JSON lines), not a selected array.
/// The paginator reads one page past the last, which is empty.
fn items_stream(name: &str, url: &str, decoder: Value) -> Value {
    let mut stream = paged_stream(name, url);
    stream["retriever"]["decoder"] = decoder;
    stream["retriever"]["record_selector"]["extractor"]["field_path"] = json!([]);
    stream
}

/// A stream that reads ordinary JSON pages through a paginator that takes the next cursor from the
/// response body (`{"items":[...],"next":"N"}`): nothing can read such a page as it arrives, so
/// each is held and decoded whole under the run's budget.
fn cursor_stream(name: &str, url: &str) -> Value {
    let mut stream = paged_stream(name, url);
    stream["retriever"]["paginator"] = json!({
        "type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination",
            "cursor_value":"{{ response.get('next', '') if response.get('items', [{}])[0] is mapping else '' }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}
    });
    stream
}

/// `items_stream` with the default decoder, which reads each page whole and selects `items`.
fn paged_stream(name: &str, url: &str) -> Value {
    json!({
        "type":"DeclarativeStream","name":name,"primary_key":"id",
        "retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url":url},
            "record_selector":{"type":"RecordSelector",
                "extractor":{"type":"DpathExtractor","field_path":["items"]}},
            "paginator":{
                "type":"DefaultPaginator",
                "pagination_strategy":{"type":"PageIncrement","page_size":PAGE_SIZE,"start_from_page":1},
                "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}
            }
        },
        "schema_loader":schema_loader()
    })
}

fn source_of(streams: Vec<Value>) -> Value {
    json!({
        "type":"DeclarativeSource","version":"7.28.0",
        "check":{"type":"CheckStream","stream_names":[streams[0]["name"]]},
        "streams":streams
    })
}

/// Write a shape's three documents and return their paths: source, connection, destination.
/// The limits of a gate run of the shipped binary, as the Connection's `limits` block. The command
/// line has no limit flags; a Connection document carries them.
pub(super) const GATE_LIMITS: &str = "limits:\n  max_records: 1000000\n  max_pages: 10000\n  max_requests: 10000\n  max_response_bytes: 33554432\n  max_total_bytes: 4294967296\n  deadline_seconds: 900\n";

/// The documents of [`write_shape`], with [`GATE_LIMITS`] in the Connection settings: what a child
/// `runnel` process reads. The in-process workloads pass their limits to the executor instead.
pub(super) fn write_shape_for_binary(
    name: &str,
    source: &Value,
    selected: &[&str],
) -> [PathBuf; 3] {
    let paths = write_shape(name, source, selected);
    let mut settings = std::fs::read_to_string(&paths[1]).unwrap();
    settings.push_str(GATE_LIMITS);
    std::fs::write(&paths[1], settings).unwrap();
    paths
}

fn write_shape(name: &str, source: &Value, selected: &[&str]) -> [PathBuf; 3] {
    let dir = scenario_dir(name);
    let paths = [
        dir.join("manifest.json"),
        dir.join("connection.yaml"),
        dir.join("destination.yaml"),
    ];
    std::fs::write(&paths[0], serde_json::to_vec(source).unwrap()).unwrap();
    let streams: String = selected
        .iter()
        .map(|stream| format!("  - name: {stream}\n    sync_mode: full_refresh\n"))
        .collect();
    std::fs::write(
        &paths[1],
        format!("id: {CONNECTION_ID}\nnetwork:\n  allow_hosts: [localhost]\nstreams:\n{streams}"),
    )
    .unwrap();
    std::fs::write(
        &paths[2],
        format!(
            "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema: {{\"type\":\"object\",\"required\":[\"id\"],\"properties\":{PROPERTIES}}}\n"
        ),
    )
    .unwrap();
    paths
}

fn load_shape(
    name: &str,
    source: &Value,
    selected: &[&str],
    resources: Option<ResourceLimits>,
) -> runnel_core::ValidatedConfiguration {
    object_fixtures::register_objects();
    let [manifest, connection, destination] = write_shape(name, source, selected);
    let mut loaded = fixture_connection::load(&manifest, &connection, &destination)
        .unwrap_or_else(|_| panic!("{name}: synthetic configuration must validate"));
    if let Some(resources) = resources {
        loaded.plan.set_resources(resources).unwrap();
    }
    loaded
}

/// Run `loaded` to a committed output over `provider` and assert its exact record count:
/// `expected` rows land, and the run read those and the `parent_rows` it needed to find them.
fn run_shape(
    name: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    provider: &TlsProvider,
    expected: usize,
    parent_rows: usize,
) -> CommittedRun {
    let run = commit_run(
        name,
        loaded,
        &MemoryStore::default(),
        &mut provider.client(),
        &shape_limits(),
    );
    assert_eq!(
        run.records,
        expected + parent_rows,
        "{name}: every row is read"
    );
    assert_eq!(
        run.output_records, expected as u64,
        "{name}: every row lands"
    );
    print_gate_result(
        name,
        Outcome::Extracted,
        run.output_records as usize,
        run.peak_bytes,
        Some(run.memory),
    );
    run
}

/// `GATE_PAGES` pages of rows, each page one compressed or archived response.
fn gate_compressed(name: &str, decoder: Value, page: fn(Rows, usize) -> Body) {
    let _serial = serial();
    let rows = Rows::unique(gate_pages() * PAGE_SIZE);
    let provider = TlsProvider::start_routed(move |target, _| page(rows, page_of(target)));
    let source = source_of(vec![items_stream("items", &provider.url(), decoder)]);
    let loaded = load_shape(name, &source, &["items"], None);
    run_shape(name, &loaded, &provider, rows.count, 0);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_gzip_jsonl() {
    gate_compressed(
        "gzip-jsonl",
        json!({"type":"GzipDecoder","decoder":{"type":"JsonlDecoder"}}),
        gzip_page,
    );
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_zip_jsonl() {
    gate_compressed(
        "zip-jsonl",
        json!({"type":"ZipfileDecoder","decoder":{"type":"JsonlDecoder"}}),
        zip_page,
    );
}

/// Parents that each hand a field to their children: `25 * GATE_PAGES` parents, each read by
/// a child request that returns five records.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_parents_extra_fields() {
    const CHILDREN: usize = 5;
    let _serial = serial();
    let parents = gate_pages() * 25;
    let provider = TlsProvider::start_routed(move |target, _| {
        if target.starts_with("/parents") {
            let mut next = 0;
            return Pieces::body(move || {
                (next < parents).then(|| {
                    let end = (next + 500).min(parents);
                    let mut rows = String::new();
                    if next == 0 {
                        rows.push_str("{\"items\":[");
                    }
                    for parent in next..end {
                        if parent > 0 {
                            rows.push(',');
                        }
                        write!(
                            rows,
                            "{{\"id\":{parent},\"name\":\"parent-{parent}\",\"blob\":\"{}\"}}",
                            "x".repeat(256)
                        )
                        .unwrap();
                    }
                    next = end;
                    if next == parents {
                        rows.push_str("]}");
                    }
                    rows.into_bytes()
                })
            });
        }
        let parent: usize = target
            .rsplit('-')
            .next()
            .and_then(|digits| digits.split('?').next())
            .and_then(|digits| digits.parse().ok())
            .expect("a child request names its parent");
        let records: Vec<String> = (0..CHILDREN)
            .map(|child| format!("{{\"id\":{}}}", parent * CHILDREN + child))
            .collect();
        Body::Whole(Arc::new(
            format!("{{\"items\":[{}]}}", records.join(",")).into_bytes(),
        ))
    });
    let origin = provider.origin();
    let parent_stream = json!({
        "type":"DeclarativeStream","name":"parents","primary_key":"id",
        "retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url":format!("{origin}/parents")},
            "record_selector":{"type":"RecordSelector",
                "extractor":{"type":"DpathExtractor","field_path":["items"]}}
        },
        "schema_loader":schema_loader()
    });
    let child_stream = json!({
        "type":"DeclarativeStream","name":"items","primary_key":"id",
        "retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url_base":origin,
                "path":"children/{{ stream_slice.extra_fields.name }}"},
            "record_selector":{"type":"RecordSelector",
                "extractor":{"type":"DpathExtractor","field_path":["items"]}},
            "partition_router":{"type":"SubstreamPartitionRouter","parent_stream_configs":[{
                "type":"ParentStreamConfig","stream":parent_stream,"parent_key":"id",
                "partition_field":"pid","extra_fields":[["name"]]
            }]}
        },
        "schema_loader":schema_loader()
    });
    let source = source_of(vec![child_stream, parent_stream]);
    let loaded = load_shape("parents-extra-fields", &source, &["items"], None);
    run_shape(
        "parents-extra-fields",
        &loaded,
        &provider,
        parents * CHILDREN,
        parents,
    );
}

/// How each worker's stream is read.
#[derive(Clone, Copy)]
enum Pages {
    /// JSON lines, read incrementally.
    Streamed,
    /// Ordinary JSON whose cursor is read from an index of the body (`cursor_stream`): each page
    /// is decoded whole and held until it is delivered, the shape that makes workers wait on one
    /// another. The field is the bytes of the `notes` text of each of a page's rows.
    Buffered(usize),
}

/// The provider, configuration and stream names of four streams read by four workers, each a
/// quarter of the pages, and the rows of one stream. With `resources`, the run is held to that
/// budget.
fn workers_shape(
    name: &str,
    pages: Pages,
    resources: Option<ResourceLimits>,
) -> (
    TlsProvider,
    runnel_core::ValidatedConfiguration,
    [&'static str; 4],
    usize,
) {
    let per_stream = gate_pages() * PAGE_SIZE / 4;
    let rows = Rows::unique(per_stream);
    let provider = TlsProvider::start_routed(move |target, _| match pages {
        Pages::Streamed => jsonl_page(rows, page_of(target)),
        Pages::Buffered(note_bytes) => Body::Whole(Arc::new(
            wide_page(rows, page_of(target), note_bytes).into_bytes(),
        )),
    });
    let origin = provider.origin();
    let names = ["items0", "items1", "items2", "items3"];
    let mut source = source_of(
        names
            .iter()
            .map(|stream| {
                let url = format!("{origin}/{stream}");
                match pages {
                    Pages::Streamed => items_stream(stream, &url, json!({"type":"JsonlDecoder"})),
                    Pages::Buffered(_) => cursor_stream(stream, &url),
                }
            })
            .collect(),
    );
    source["concurrency_level"] = json!({"type":"ConcurrencyLevel","default_concurrency":4});
    let loaded = load_shape(name, &source, &names, resources);
    (provider, loaded, names, per_stream)
}

/// Four streams read by four workers, each a quarter of the pages. With `resources`, the run is
/// held to that budget.
fn gate_workers(name: &str, pages: Pages, resources: Option<ResourceLimits>) -> CommittedRun {
    let _serial = serial();
    let (provider, loaded, names, per_stream) = workers_shape(name, pages, resources);
    let run = run_shape(name, &loaded, &provider, per_stream * names.len(), 0);
    // Every page is read. A page-increment paginator reads one empty page past the last; a
    // cursor taken from the body stops at the last.
    let pages_per_stream = per_stream / PAGE_SIZE;
    match pages {
        Pages::Streamed => assert_eq!(
            run.memory.streamed_pages,
            names.len() * (pages_per_stream + 1),
            "{name}: streamed"
        ),
        Pages::Buffered(_) => assert_eq!(
            run.memory.buffered_pages,
            names.len() * pages_per_stream,
            "{name}: buffered"
        ),
    }
    run
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_multi_worker() {
    gate_workers("multi-worker", Pages::Streamed, None);
}

/// The smallest retained budget the runtime allows.
fn pressure_budget() -> ResourceLimits {
    ResourceLimits {
        memory_bytes: 4 * MIB,
        batch_records: 100,
        batch_bytes: 256 * 1024,
        record_bytes: 256 * 1024,
        parent_cache_bytes: 4 * MIB,
    }
}

/// Four workers on ordinary JSON pages whose cursor is read through an index of the body. No
/// fixed key reaches it, so each page is held whole and decoded under the run's budget (a cursor
/// that reads only an object key outside the records streams instead: `gate_multi_worker`).
/// Under the smallest retained budget, 4 MiB, a page of 1,000 rows of 512 bytes of text is about
/// 0.55 MiB as a body and more as a tree. The four workers fit: the account peaks near 94% of
/// the limit, never passes it, and nothing is refused. Every row still arrives. That the workers
/// wait on one another when the budget is tighter is proven by the core test
/// `parallel_streams_under_a_small_budget_finish_in_order_without_starving_the_head`.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_multi_worker_pressure() {
    let run = gate_workers(
        "multi-worker-pressure",
        Pages::Buffered(512),
        Some(pressure_budget()),
    );
    assert_eq!(run.memory.limit_bytes, 4 * MIB);
    assert!(
        run.memory.peak_bytes <= run.memory.limit_bytes,
        "the budget's account stays inside its limit: {:?}",
        run.memory
    );
    assert_eq!(
        run.memory.rejections, 0,
        "nothing was refused: {:?}",
        run.memory
    );
}

/// The same four workers and budget with pages of 1,000 rows of 4 KiB of text: one body alone is
/// over the 4 MiB budget, so a page held whole cannot fit. The run is refused with the budget
/// error before it publishes anything, and its process stays inside the margin: the budget stops
/// the page when its body arrives, before a tree is built. A refusal, never a completed
/// extraction.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_multi_worker_pressure_refused() {
    let _serial = serial();
    let (provider, loaded, _, _) = workers_shape(
        "multi-worker-pressure-refused",
        Pages::Buffered(4096),
        Some(pressure_budget()),
    );
    let store = MemoryStore::default();
    let refused = try_commit_run(
        "multi-worker-pressure-refused",
        &loaded,
        &store,
        &mut provider.client(),
        &shape_limits(),
    )
    .err()
    .expect("a page whose body is over the budget cannot be held");
    assert!(
        matches!(
            refused.error,
            runnel_core::execution::CommittedExecutionError::Execution(ExecutionError::Budget)
        ),
        "the refusal is the budget's: {:?}",
        refused.error
    );
    assert!(
        store.view_objects(CONNECTION_ID).is_empty(),
        "a refused run publishes nothing"
    );
    print_gate_result(
        "multi-worker-pressure-refused",
        Outcome::Refused,
        0,
        refused.peak_bytes,
        None,
    );
}

/// An asynchronous export: create, poll once to completion, download the report as JSON lines.
/// A report is one file held whole while it is decoded, so it is bounded by its size, not
/// streamed: `GATE_PAGES * factor * 1,000` rows.
fn gate_async(
    name: &str,
    factor: usize,
) -> (TlsProvider, Rows, runnel_core::ValidatedConfiguration) {
    let rows = Rows::unique(gate_pages() * factor * PAGE_SIZE);
    let origin = Arc::new(std::sync::OnceLock::<String>::new());
    let served = Arc::clone(&origin);
    let provider = TlsProvider::start_routed(move |target, _| {
        let origin = served
            .get()
            .expect("the origin is set before the first request");
        if target.starts_with("/download") {
            jsonl_body(rows)
        } else if target.starts_with("/exports/") {
            Body::Whole(Arc::new(
                format!(r#"{{"status":"DONE","download_url":"{origin}/download"}}"#).into_bytes(),
            ))
        } else {
            Body::Whole(Arc::new(br#"{"id":"job-1"}"#.to_vec()))
        }
    });
    origin.set(provider.origin()).unwrap();
    let origin = provider.origin();
    let source = source_of(vec![json!({
        "type":"DeclarativeStream","name":"items","primary_key":"id",
        "retriever":{
            "type":"AsyncRetriever",
            "creation_requester":{"type":"HttpRequester","url":format!("{origin}/exports"),
                "http_method":"POST","request_body_json":{"kind":"daily"}},
            "polling_requester":{"type":"HttpRequester",
                "url":format!("{origin}/exports/{{{{ creation_response.id }}}}")},
            "status_mapping":{"type":"AsyncJobStatusMap","running":["RUNNING"],
                "completed":["DONE"],"failed":["ERROR"],"timeout":["EXPIRED"],"skipped":["EMPTY"]},
            "status_extractor":{"type":"DpathExtractor","field_path":["status"]},
            "download_target_extractor":{"type":"DpathExtractor","field_path":["download_url"]},
            "download_extractor":{"type":"DpathExtractor","field_path":[]},
            "download_requester":{"type":"HttpRequester","url":format!("{origin}/")},
            "record_selector":{"type":"RecordSelector",
                "extractor":{"type":"DpathExtractor","field_path":[]}},
            "download_decoder":{"type":"JsonlDecoder"}
        },
        "schema_loader":schema_loader()
    })]);
    let loaded = load_shape(name, &source, &["items"], None);
    (provider, rows, loaded)
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_async_export() {
    let _serial = serial();
    let (provider, rows, loaded) = gate_async("async-export", 1);
    run_shape("async-export", &loaded, &provider, rows.count, 0);
}

/// The same export at four times the rows: its decoded report outgrows the default 256 MiB
/// retained budget, and the run is refused (before the report's tree is complete) instead of
/// growing until the process is killed. A refusal, never a completed extraction.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_async_export_refused() {
    let _serial = serial();
    let (provider, _, loaded) = gate_async("async-export-refused", 4);
    let refused = try_commit_run(
        "async-export-refused",
        &loaded,
        &MemoryStore::default(),
        &mut provider.client(),
        &shape_limits(),
    )
    .err()
    .expect("the default budget refuses a report this large");
    assert!(
        matches!(
            refused.error,
            runnel_core::execution::CommittedExecutionError::Execution(ExecutionError::Budget)
        ),
        "the refusal is the retained budget's: {:?}",
        refused.error
    );
    assert!(
        refused.peak_bytes < 320 * MIB,
        "the refusal came before the heap reached {} bytes",
        refused.peak_bytes
    );
    print_gate_result(
        "async-export-refused",
        Outcome::Refused,
        0,
        refused.peak_bytes,
        None,
    );
}

/// One ordinary-JSON page, `GzipDecoder` over the default `JsonDecoder`, whose 4 MiB of decoded
/// text is one selected record and an array nothing selects. The compressed body is a few KiB;
/// the decoded size is what the run must not hold.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_gzip_json_page() {
    use flate2::{Compression, write::GzEncoder};
    let _serial = serial();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(PageCase::JsonUnused.body(PAGE_BYTES_LARGE).as_bytes())
        .unwrap();
    let body = Arc::new(encoder.finish().unwrap());
    let provider = TlsProvider::start(move |_| Arc::clone(&body));
    let mut source = PageCase::JsonUnused.manifest(&provider.url());
    source["streams"][0]["retriever"]["decoder"] =
        json!({"type":"GzipDecoder","decoder":{"type":"JsonDecoder"}});
    let loaded = load_shape("gzip-json-page", &source, &["items"], None);
    run_shape("gzip-json-page", &loaded, &provider, 1, 0);
}

/// One ordinary-JSON page whose unselected part is a single object of 100,000 keys: the keys
/// of a skipped object are charged while they are checked for repeats, and the run must stay
/// small although the object has no records in it.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_wide_skipped_object_page() {
    let _serial = serial();
    let mut text = String::from("{\"items\":[{\"id\":1}],\"unused\":{");
    for key in 0..100_000 {
        if key > 0 {
            text.push(',');
        }
        write!(text, "\"key-{key:06}\":0").unwrap();
    }
    text.push_str("}}");
    let body = Arc::new(text.into_bytes());
    let provider = TlsProvider::start(move |_| Arc::clone(&body));
    let source = PageCase::JsonUnused.manifest(&provider.url());
    let loaded = load_shape("wide-skipped-object", &source, &["items"], None);
    run_shape("wide-skipped-object", &loaded, &provider, 1, 0);
}

/// An early refusal: the dense ordinary-JSON page under a 16 MiB retained budget. It must
/// fail with a budget error before any record is emitted, and the process must stay far below
/// what accepting the page would have cost. It is a refusal, never a completed extraction.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_dense_json_refused() {
    let _serial = serial();
    let measurement = run_page_over(
        PageCase::JsonUnusedSmallBudget,
        PAGE_BYTES_LARGE,
        PageTransport::Tls,
    );
    assert_page_outcome(
        PageCase::JsonUnusedSmallBudget,
        PAGE_BYTES_LARGE,
        &measurement,
    );
    print_gate_result(
        "page-json-unused-small-budget",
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

// ---------------------------------------------------------------------------
// The production binary
// ---------------------------------------------------------------------------

/// The child's peak resident set (`VmHWM`) seen while it ran: the kernel keeps it per process
/// and drops it at exit, so a poller keeps the highest figure it read.
struct ChildPeak {
    stop: Arc<AtomicBool>,
    reader: thread::JoinHandle<u64>,
}

impl ChildPeak {
    fn watch(pid: u32) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let reader = thread::spawn(move || {
            let mut peak = 0;
            while !stopping.load(Ordering::SeqCst) {
                if let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status"))
                    && let Some(kib) = status.lines().find_map(|line| {
                        line.strip_prefix("VmHWM:")?
                            .trim()
                            .strip_suffix("kB")?
                            .trim()
                            .parse::<u64>()
                            .ok()
                    })
                {
                    peak = peak.max(kib);
                }
                thread::sleep(Duration::from_millis(5));
            }
            peak
        });
        Self { stop, reader }
    }

    fn finish(self) -> u64 {
        self.stop.store(true, Ordering::SeqCst);
        self.reader.join().unwrap()
    }
}

/// Run the production `runnel dry-run` (the binary the image ships, named by `GATE_RUNNEL`) on
/// `source`, trusting only the provider's certificate, and return its parsed JSON report and
/// peak resident set. The provider shares this process and its cgroup, as does the child, so the
/// cgroup's `memory.peak` counts the whole tree; the child's own peak is in the result line.
fn run_dry_run(name: &str, source: &Value, provider: &TlsProvider) -> (Value, u64) {
    let binary =
        std::env::var("GATE_RUNNEL").expect("GATE_RUNNEL names the production runnel binary");
    let [manifest, connection, destination] = write_shape_for_binary(name, source, &["items"]);
    // The command takes the one connection document, which names its source and destination.
    let documents =
        fixture_connection::ConnectionFixture::new(&manifest, &connection, &destination)
            .unwrap_or_else(|_| panic!("{name}: synthetic configuration must validate"));
    let certificate = scenario_dir(name).join("provider.pem");
    std::fs::write(&certificate, &provider.certificate_pem).unwrap();
    let mut child = std::process::Command::new(binary)
        .args(["dry-run", "--json", "--connection"])
        .arg(&documents.connection)
        .arg("--sample-pages=10000")
        .env("SSL_CERT_FILE", &certificate)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("the production binary starts");
    let peak = ChildPeak::watch(child.id());
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let (out, err) = (
        thread::spawn(move || std::io::read_to_string(stdout).unwrap()),
        thread::spawn(move || std::io::read_to_string(stderr).unwrap()),
    );
    let status = child.wait().unwrap();
    let rss_kib = peak.finish();
    let (out, err) = (out.join().unwrap(), err.join().unwrap());
    assert!(status.success(), "{name}: dry-run exited {status}: {err}");
    (
        serde_json::from_str(out.trim()).unwrap_or_else(|_| panic!("{name}: JSON report: {out}")),
        rss_kib,
    )
}

fn print_dry_run(name: &str, report: &Value, rss_kib: u64) {
    let estimate = &report["memory_estimate"];
    let counter = |key: &str| {
        estimate[key]
            .as_u64()
            .expect("the report carries the estimate")
    };
    assert_eq!(
        counter("rejections"),
        0,
        "{name}: no refusal in an extraction"
    );
    println!(
        "\ngate-result case={name} outcome=extracted records={} heap_peak_bytes=0 \
         process_peak_rss_kib={rss_kib} estimate_peak_bytes={} estimate_limit_bytes={} \
         estimate_waits={} estimate_rejections=0 estimate_streamed_pages={} \
         estimate_buffered_pages={}",
        report["records"],
        counter("peak_bytes"),
        counter("limit_bytes"),
        counter("waits"),
        counter("streamed_pages"),
        counter("buffered_pages"),
    );
}

/// The unchanged dense ordinary-JSON manifest (`JsonDecoder`, `DpathExtractor`) through the
/// shipped binary: one selected record beside a 4 MiB array nothing selects.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_cli_dense_json() {
    let _serial = serial();
    let case = PageCase::JsonUnused;
    let body = Arc::new(case.body(PAGE_BYTES_LARGE).into_bytes());
    let provider = TlsProvider::start(move |_| Arc::clone(&body));
    let source = case.manifest(&provider.url());
    let (report, rss_kib) = run_dry_run("cli-dense-json", &source, &provider);
    assert_eq!(report["records"], 1, "the one selected record");
    print_dry_run("cli-dense-json", &report, rss_kib);
}

/// The same binary on `GATE_PAGES` pages of gzip JSON lines, one compressed response per page.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_cli_gzip_jsonl() {
    let _serial = serial();
    let rows = Rows::unique(gate_pages() * PAGE_SIZE);
    let provider = TlsProvider::start_routed(move |target, _| gzip_page(rows, page_of(target)));
    let source = source_of(vec![items_stream(
        "items",
        &provider.url(),
        json!({"type":"GzipDecoder","decoder":{"type":"JsonlDecoder"}}),
    )]);
    let (report, rss_kib) = run_dry_run("cli-gzip-jsonl", &source, &provider);
    assert_eq!(report["records"], rows.count, "every row is read");
    print_dry_run("cli-gzip-jsonl", &report, rss_kib);
}
