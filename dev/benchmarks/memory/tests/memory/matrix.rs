//! The size matrix: one cell is one `runnel run` of the shipped binary against a scripted TLS
//! provider and a fake Cloud Storage, described by `MX_*` environment variables and measured as
//! a child process (peak resident set, CPU time, wall time, exit status, diagnostic code), with
//! the cgroup's `memory.peak` and OOM counters when the cell runs in the gate's container. The
//! provider and the fake store live in the test process, inside the same cgroup.
//!
//! `dev/scripts/memory-matrix.sh` runs the cells, each in a fresh process (and, on Linux, in a fresh
//! container), and prints one `matrix-result` line each. No cell asserts a memory figure: the
//! matrix measures, and a cell fails only when the run's outcome is not the one the cell declares
//! with `MX_EXPECT` (`ok`, the default, or `fail`).
//!
//! Dimensions: records, record width, JSON shape, decoder, page size, pagination, write mode,
//! destination format, column profile, and the instance memory the run derives its budgets from.

use super::*;
use fake_gcs::FakeGcs;
use serde_json::json;
use std::process::{Command, Stdio};
use std::time::Instant;

#[path = "matrix_inprocess.rs"]
mod inprocess;

/// When the measured child was spawned, and when the provider saw its first and last request after
/// that: whether a long run waited before its first request, between requests or after its last.
static SPAWNED_AT: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
static FIRST_REQUEST_MICROS: AtomicUsize = AtomicUsize::new(usize::MAX);
static LAST_REQUEST_MICROS: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Shape {
    /// Scalar fields and one padding string.
    Flat,
    /// An object nested twenty levels deep, a string at each level.
    Nested,
    /// A list of many tiny objects (`{"k":1}`): the shape whose tree is largest per byte.
    Dense,
    /// A list of small order-line objects.
    Arrays,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Decoder {
    JsonStatic,
    JsonDynamic,
    Jsonl,
    Csv,
    Gzip,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Pagination {
    Offset,
    CursorBody,
    CursorHeader,
    Substream,
    /// The records come from an asynchronous job: one POST creates it, a status request reports it
    /// fulfilled, and its results are read page by page, a cursor in each page's body (as the
    /// Orbital Herbarium source reads its export jobs).
    AsyncCursor,
}

struct Cell {
    records: usize,
    width: usize,
    shape: Shape,
    decoder: Decoder,
    page: usize,
    pagination: Pagination,
    mode: String,
    format: String,
    profile: String,
    spill: bool,
    instance_mib: Option<u64>,
    budget_bytes: Option<usize>,
    parents: usize,
    expect_fail: bool,
}

fn env_text(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn env_number(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |text| {
        text.parse()
            .unwrap_or_else(|_| panic!("{name} must be a whole number, not {text:?}"))
    })
}

impl Cell {
    fn from_env() -> Self {
        let shape = match env_text("MX_SHAPE", "flat").as_str() {
            "flat" => Shape::Flat,
            "nested" => Shape::Nested,
            "dense" => Shape::Dense,
            "arrays" => Shape::Arrays,
            other => panic!("MX_SHAPE: unknown shape {other:?}"),
        };
        let decoder = match env_text("MX_DECODER", "json").as_str() {
            "json" => Decoder::JsonStatic,
            "json_dynamic" => Decoder::JsonDynamic,
            "jsonl" => Decoder::Jsonl,
            "csv" => Decoder::Csv,
            "gzip" => Decoder::Gzip,
            other => panic!("MX_DECODER: unknown decoder {other:?}"),
        };
        let pagination = match env_text("MX_PAGINATION", "offset").as_str() {
            "offset" => Pagination::Offset,
            "cursor_body" => Pagination::CursorBody,
            "cursor_header" => Pagination::CursorHeader,
            "substream" => Pagination::Substream,
            "async_cursor" => Pagination::AsyncCursor,
            other => panic!("MX_PAGINATION: unknown pagination {other:?}"),
        };
        let width = env_number("MX_WIDTH", 200);
        // A response may not pass 32 MiB: a page of wide records holds fewer of them.
        let page = env_number("MX_PAGE", 1000).min((16 * MIB / width.max(1)).max(1));
        Self {
            records: env_number("MX_RECORDS", 1000),
            width,
            shape,
            decoder,
            page,
            pagination,
            mode: env_text("MX_MODE", "append"),
            format: env_text("MX_FORMAT", "parquet"),
            profile: env_text("MX_PROFILE", "runnel"),
            spill: env_text("MX_SPILL", "") == "1",
            instance_mib: std::env::var("MX_INSTANCE_MIB")
                .ok()
                .map(|mib| mib.parse().expect("MX_INSTANCE_MIB is a whole number")),
            budget_bytes: std::env::var("MX_BUDGET_BYTES")
                .ok()
                .map(|bytes| bytes.parse().expect("MX_BUDGET_BYTES is a whole number")),
            parents: env_number("MX_PARENTS", 1000),
            expect_fail: env_text("MX_EXPECT", "ok") == "fail",
        }
    }

    fn label(&self) -> String {
        format!(
            "n={} w={} shape={:?} dec={:?} page={} pag={:?} mode={}{} fmt={} prof={}",
            self.records,
            self.width,
            self.shape,
            self.decoder,
            self.page,
            self.pagination,
            self.mode,
            if self.spill { "+spill" } else { "" },
            self.format,
            self.profile,
        )
    }
}

/// Padding text of `len` bytes, different for each `seed` and about as compressible as prose: no
/// character that JSON, CSV or a template needs escaped.
fn pad(len: usize, seed: usize) -> String {
    const LETTERS: &[u8] = b"etaoin shrdlu cmfwyp vbgkjq xz ";
    let mut state = (seed as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            LETTERS[(state % LETTERS.len() as u64) as usize] as char
        })
        .collect()
}

/// Record `id` of a cell as one compact JSON object about `width` bytes long. `date` carries the
/// declared cursor column, `name` a text column.
fn record_json(cell: &Cell, id: usize) -> String {
    let head = format!(
        "{{\"id\":{id},\"date\":\"2026-09-{:02}\",\"name\":\"visitor-{id:08}\"",
        1 + id % 28
    );
    let room = cell.width.saturating_sub(head.len() + 2);
    let mut text = head;
    match cell.shape {
        Shape::Flat => {
            text.push_str(",\"notes\":\"");
            text.push_str(&pad(room.saturating_sub(10), id));
            text.push('"');
        }
        Shape::Nested => {
            const DEPTH: usize = 20;
            let each = room.saturating_sub(10 * DEPTH) / DEPTH;
            text.push_str(",\"n\":");
            for _ in 0..DEPTH {
                text.push_str("{\"v\":\"");
                text.push_str(&pad(each, id));
                text.push_str("\",\"n\":");
            }
            text.push_str("null");
            text.push_str(&"}".repeat(DEPTH));
        }
        Shape::Dense => {
            text.push_str(",\"d\":[");
            let count = (room / 9).max(1);
            for index in 0..count {
                if index > 0 {
                    text.push(',');
                }
                write!(text, "{{\"k\":{}}}", index % 10).unwrap();
            }
            text.push(']');
        }
        Shape::Arrays => {
            text.push_str(",\"lines\":[");
            let count = (room / 70).max(1);
            for index in 0..count {
                if index > 0 {
                    text.push(',');
                }
                write!(
                    text,
                    "{{\"sku\":\"SKU-{:05}\",\"qty\":{},\"price\":{},\"desc\":\"item {index}\"}}",
                    index % 100_000,
                    1 + index % 9,
                    index % 500
                )
                .unwrap();
            }
            text.push(']');
        }
    }
    text.push('}');
    text
}

/// A CSV row of a flat record: `id,date,name,notes`.
fn record_csv(cell: &Cell, id: usize) -> String {
    let fixed = format!("{id},2026-09-{:02},visitor-{id:08},", 1 + id % 28);
    format!(
        "{fixed}{}",
        pad(cell.width.saturating_sub(fixed.len() + 1), id)
    )
}

/// Rows `start..end` of the stream as one response body, in the cell's decoder format.
fn page_body(cell: &Cell, ids: impl Iterator<Item = usize>) -> Vec<u8> {
    use flate2::{Compression, write::GzEncoder};
    let ids: Vec<usize> = ids.collect();
    match cell.decoder {
        Decoder::JsonStatic | Decoder::JsonDynamic => {
            let mut text = String::with_capacity(ids.len() * (cell.width + 16) + 64);
            text.push_str("{\"items\":[");
            for (index, id) in ids.iter().enumerate() {
                if index > 0 {
                    text.push(',');
                }
                if cell.decoder == Decoder::JsonDynamic {
                    text.push_str("{\"record\":");
                    text.push_str(&record_json(cell, *id));
                    text.push('}');
                } else {
                    text.push_str(&record_json(cell, *id));
                }
            }
            text.push_str("]}");
            text.into_bytes()
        }
        Decoder::Jsonl | Decoder::Gzip => {
            let mut text = String::with_capacity(ids.len() * (cell.width + 2));
            for id in &ids {
                text.push_str(&record_json(cell, *id));
                text.push('\n');
            }
            if cell.decoder == Decoder::Gzip {
                let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                encoder.write_all(text.as_bytes()).unwrap();
                encoder.finish().unwrap()
            } else {
                text.into_bytes()
            }
        }
        Decoder::Csv => {
            let mut text = String::from("id,date,name,notes\n");
            for id in &ids {
                text.push_str(&record_csv(cell, *id));
                text.push('\n');
            }
            text.into_bytes()
        }
    }
}

fn query_number(target: &str, name: &str) -> Option<usize> {
    target
        .split_once('?')?
        .1
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('=')?.parse().ok())
}

/// What the scripted provider answers: pages of `total` records starting at the offset or cursor
/// the request names, for `/items` (one stream), `/parents` (`parents` small records) and
/// `/children/{pid}` (each parent's share of the records).
fn answer_target(cell: &Cell, first_id: usize, target: &str) -> Body {
    let path = target.split('?').next().unwrap_or(target);
    if path == "/parents" {
        let items: Vec<String> = (0..cell.parents)
            .map(|pid| format!("{{\"id\":{pid}}}"))
            .collect();
        return Body::Whole(Arc::new(
            format!("{{\"items\":[{}]}}", items.join(",")).into_bytes(),
        ));
    }
    if path == "/jobs" {
        return Body::Whole(Arc::new(br#"{"id":"job-1"}"#.to_vec()));
    }
    if path == "/jobs/job-1" {
        return Body::Whole(Arc::new(br#"{"status":"FULFILLED"}"#.to_vec()));
    }
    let path = if path == "/jobs/job-1/results" {
        "/items"
    } else {
        path
    };
    let (base, total) = match path.strip_prefix("/children/") {
        Some(pid) => {
            let pid: usize = pid.parse().expect("a child request names its parent");
            let per = cell.records / cell.parents;
            (pid * per, per)
        }
        None => (first_id, cell.records),
    };
    let start = query_number(target, "offset")
        .or_else(|| query_number(target, "after"))
        .unwrap_or(0)
        .min(total);
    let end = (start + cell.page).min(total);
    let body = Arc::new(page_body(cell, (start..end).map(|row| base + row)));
    match cell.pagination {
        Pagination::CursorHeader => {
            let next = if end < total {
                end.to_string()
            } else {
                String::new()
            };
            Body::Headed(vec![("x-next".to_owned(), next)], body)
        }
        Pagination::CursorBody | Pagination::AsyncCursor
            if matches!(cell.decoder, Decoder::JsonStatic) =>
        {
            let next = if end < total {
                end.to_string()
            } else {
                String::new()
            };
            let mut text = body.as_slice().to_vec();
            // The cursor follows the selected array, as a provider's `meta` usually does.
            text.truncate(text.len() - 1);
            text.extend_from_slice(format!(",\"next\":\"{next}\"}}").as_bytes());
            Body::Whole(Arc::new(text))
        }
        _ => Body::Whole(body),
    }
}

fn paginator(cell: &Cell) -> Value {
    match cell.pagination {
        Pagination::Offset | Pagination::Substream => json!({
            "type":"DefaultPaginator",
            "pagination_strategy":{"type":"OffsetIncrement","page_size":cell.page},
            "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"offset"}
        }),
        Pagination::CursorBody | Pagination::AsyncCursor => json!({
            "type":"DefaultPaginator",
            "pagination_strategy":{"type":"CursorPagination",
                "cursor_value":"{{ response.get('next', '') }}"},
            "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}
        }),
        Pagination::CursorHeader => json!({
            "type":"DefaultPaginator",
            "pagination_strategy":{"type":"CursorPagination",
                "cursor_value":"{{ headers.get('x-next', '') }}"},
            "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"after"}
        }),
    }
}

fn decoder_json(cell: &Cell) -> (Value, Value) {
    // (decoder, extractor field path)
    match cell.decoder {
        Decoder::JsonStatic => (json!({"type":"JsonDecoder"}), json!(["items"])),
        Decoder::JsonDynamic => (
            json!({"type":"JsonDecoder"}),
            json!(["items", "*", "record"]),
        ),
        Decoder::Jsonl => (json!({"type":"JsonlDecoder"}), json!([])),
        Decoder::Csv => (json!({"type":"CsvDecoder"}), json!([])),
        Decoder::Gzip => (
            json!({"type":"GzipDecoder","decoder":{"type":"JsonlDecoder"}}),
            json!([]),
        ),
    }
}

/// The declared columns. A CSV body carries only text, so its columns are text.
fn matrix_properties(cell: &Cell) -> &'static str {
    if cell.decoder == Decoder::Csv {
        r#"{"id":{"type":"string"},"date":{"type":"string"},"name":{"type":"string"}}"#
    } else {
        r#"{"id":{"type":"integer"},"date":{"type":"string","format":"date"},"name":{"type":"string"}}"#
    }
}

fn matrix_schema_loader(cell: &Cell) -> Value {
    json!({"type":"InlineSchemaLoader","schema":{
        "type":"object","required":["id"],
        "properties":serde_json::from_str::<Value>(matrix_properties(cell)).unwrap()
    }})
}

fn matrix_source(cell: &Cell, origin: &str) -> Value {
    let (decoder, field_path) = decoder_json(cell);
    let incremental = cell.mode.contains("deduped");
    let mut items = json!({
        "type":"DeclarativeStream","name":"items","primary_key":"id",
        "retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url_base":origin,"path":"items"},
            "decoder":decoder,
            "record_selector":{"type":"RecordSelector",
                "extractor":{"type":"DpathExtractor","field_path":field_path}},
            "paginator":paginator(cell)
        },
        "schema_loader":matrix_schema_loader(cell)
    });
    let mut streams = Vec::new();
    if cell.pagination == Pagination::AsyncCursor {
        let job = "jobs/{{ creation_response['id'] }}";
        items["retriever"] = json!({
            "type":"AsyncRetriever",
            "creation_requester":{"type":"HttpRequester","url_base":origin,"path":"jobs",
                "http_method":"POST","request_body_json":{"kind":"matrix"}},
            "polling_requester":{"type":"HttpRequester","url_base":origin,"path":job},
            "status_extractor":{"type":"DpathExtractor","field_path":["status"]},
            "status_mapping":{"type":"AsyncJobStatusMap","running":["RUNNING"],
                "completed":["FULFILLED"],"failed":["FAILED"],"timeout":["EXPIRED"]},
            "download_requester":{"type":"HttpRequester","url_base":origin,
                "path":format!("{job}/results")},
            "download_paginator":{
                "type":"DefaultPaginator",
                "pagination_strategy":{"type":"CursorPagination","page_size":cell.page,
                    "cursor_value":"{{ response.get('next', '') }}",
                    "stop_condition":"{{ not response.get('next') }}"},
                "page_token_option":{"type":"RequestOption","inject_into":"request_parameter",
                    "field_name":"after"},
                "page_size_option":{"type":"RequestOption","inject_into":"request_parameter",
                    "field_name":"pageSize"}
            },
            "download_extractor":{"type":"DpathExtractor","field_path":["items"]},
            "download_decoder":{"type":"JsonDecoder"},
            "record_selector":{"type":"RecordSelector",
                "extractor":{"type":"DpathExtractor","field_path":["items"]}}
        });
        streams.push(items);
    } else if cell.pagination == Pagination::Substream {
        let parent = json!({
            "type":"DeclarativeStream","name":"parents","primary_key":"id",
            "retriever":{
                "type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url_base":origin,"path":"parents"},
                "record_selector":{"type":"RecordSelector",
                    "extractor":{"type":"DpathExtractor","field_path":["items"]}}
            },
            "schema_loader":matrix_schema_loader(cell)
        });
        items["retriever"]["requester"]["path"] = json!("children/{{ stream_slice.pid }}");
        items["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter","parent_stream_configs":[{
                "type":"ParentStreamConfig","stream":parent,"parent_key":"id","partition_field":"pid"
            }]
        });
        streams.push(items);
        streams.push(parent);
    } else {
        if incremental {
            items["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date",
                "datetime_format":"%Y-%m-%d","start_datetime":"2026-01-01"});
        }
        streams.push(items);
    }
    json!({
        "type":"DeclarativeSource","version":"7.28.0",
        "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":streams
    })
}

/// The product's own ceilings (`Limits::validate`), as the Connection's `limits` block: a run reads at
/// most 10^6 records and 10,000 pages and requests, whatever the stream holds. The command line has
/// no limit flags; a Connection document carries them.
const MATRIX_LIMITS: &str = "limits:\n  max_records: 1000000\n  max_pages: 10000\n  max_requests: 10000\n  max_partitions: 10000\n  max_response_bytes: 33554432\n  max_total_bytes: 17179869184\n  deadline_seconds: 86400\n";

/// The one Connection document the command takes, linked to the cell's source and destination.
fn linked(documents: &[PathBuf; 3]) -> fixture_connection::ConnectionFixture {
    fixture_connection::ConnectionFixture::new(&documents[0], &documents[1], &documents[2])
        .unwrap_or_else(|_| panic!("the cell's documents must link into one Connection"))
}

fn write_documents(cell: &Cell, name: &str, source: &Value) -> [PathBuf; 3] {
    let dir = scenario_dir(name);
    let paths = [
        dir.join("manifest.json"),
        dir.join("connection.yaml"),
        dir.join("destination.yaml"),
    ];
    std::fs::write(&paths[0], serde_json::to_vec(source).unwrap()).unwrap();
    let sync_mode = if cell.mode.contains("deduped") {
        "incremental"
    } else {
        "full_refresh"
    };
    std::fs::write(
        &paths[1],
        format!(
            "id: {CONNECTION_ID}\nnetwork:\n  allow_hosts: [localhost]\n  extra_ca_file: {}\nstreams:\n  - name: items\n    sync_mode: {sync_mode}\n{MATRIX_LIMITS}",
            // The scripted provider's certificate (`run_child` writes it here): the connection's
            // own trust setting, so a release binary reaches the provider on macOS too.
            dir.join("provider.pem").display()
        ),
    )
    .unwrap();
    std::fs::write(
        &paths[2],
        format!(
            "type: gcs\nbucket: example-bucket\nformat: {}\nwrite_mode: {}\nschema: {{\"type\":\"object\",\"required\":[\"id\"],\"properties\":{}}}\n",
            cell.format,
            cell.mode,
            matrix_properties(cell)
        ),
    )
    .unwrap();
    paths
}

/// What one child run showed.
#[derive(Default)]
struct ChildUsage {
    rss_kib: u64,
    cpu_ms: u64,
}

/// Poll `/proc` for the child's peak resident set and CPU time (Linux).
struct ProcWatch {
    stop: Arc<AtomicBool>,
    reader: thread::JoinHandle<ChildUsage>,
}

impl ProcWatch {
    fn start(pid: u32) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let reader = thread::spawn(move || {
            let mut usage = ChildUsage::default();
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
                    usage.rss_kib = usage.rss_kib.max(kib);
                }
                if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                    && let Some(rest) = stat.rsplit_once(')').map(|(_, rest)| rest)
                {
                    let fields: Vec<&str> = rest.split_whitespace().collect();
                    // After the command name: state is field 3 (index 0), utime 14, stime 15.
                    if let (Some(user), Some(system)) = (fields.get(11), fields.get(12))
                        && let (Ok(user), Ok(system)) = (user.parse::<u64>(), system.parse::<u64>())
                    {
                        usage.cpu_ms = usage.cpu_ms.max((user + system) * 10);
                    }
                }
                thread::sleep(Duration::from_millis(5));
            }
            usage
        });
        Self { stop, reader }
    }

    fn finish(self) -> ChildUsage {
        self.stop.store(true, Ordering::SeqCst);
        self.reader.join().unwrap()
    }
}

/// The figures `/usr/bin/time -l` prints on macOS: peak resident set (bytes) and user plus
/// system CPU seconds. Returns the stderr with that report removed.
fn parse_time_report(stderr: &str) -> (String, ChildUsage) {
    let mut usage = ChildUsage::default();
    let mut kept = Vec::new();
    for line in stderr.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        if line.contains("maximum resident set size") {
            usage.rss_kib = words
                .first()
                .and_then(|bytes| bytes.parse::<u64>().ok())
                .map_or(0, |bytes| bytes / 1024);
        } else if words.len() >= 6 && words[1] == "real" && words[3] == "user" && words[5] == "sys"
        {
            let seconds = |text: &str| text.parse::<f64>().unwrap_or(0.0);
            usage.cpu_ms = ((seconds(words[2]) + seconds(words[4])) * 1000.0) as u64;
        } else if !(line.contains(" page reclaims")
            || line.contains(" page faults")
            || line.contains("swaps")
            || line.contains("block input")
            || line.contains("block output")
            || line.contains("messages")
            || line.contains("signals")
            || line.contains("context switches")
            || line.contains("instructions retired")
            || line.contains("cycles elapsed")
            || line.contains("peak memory footprint")
            || line.contains("shared memory size")
            || line.contains("resident set size")
            || line.contains("stack size")
            || line.contains("data size"))
        {
            kept.push(line);
        }
    }
    (kept.join("\n"), usage)
}

struct ChildRun {
    wall: Duration,
    status_code: Option<i32>,
    signal: Option<i32>,
    stdout: String,
    stderr: String,
    usage: ChildUsage,
}

/// Run `runnel run --json` for `documents` and measure it.
#[allow(clippy::too_many_arguments)]
fn run_child(
    cell: &Cell,
    binary: &Path,
    name: &str,
    documents: &[PathBuf; 3],
    provider: &TlsProvider,
    fake: &FakeGcs,
    key: &str,
    spill: Option<&Path>,
) -> ChildRun {
    let dir = scenario_dir(name);
    let certificate = dir.join("provider.pem");
    std::fs::write(&certificate, &provider.certificate_pem).unwrap();
    let macos = cfg!(target_os = "macos");
    let mut command = if macos {
        let mut command = Command::new("/usr/bin/time");
        command.arg("-l").arg(binary);
        command
    } else {
        Command::new(binary)
    };
    let connection = linked(documents);
    command
        .args(["run", "--json", "--connection"])
        .arg(&connection.connection)
        .arg("--idempotency-key")
        .arg(key)
        .current_dir(&dir)
        .env("HOME", &dir)
        .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
        .env("SSL_CERT_FILE", &certificate)
        .env("RUNNEL_GCS_LOOPBACK_ENDPOINT", fake.endpoint())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // A debug binary reads the certificate from this variable (it works where `SSL_CERT_FILE` does
    // not, as on macOS); a release binary refuses the variable and reads `SSL_CERT_FILE`.
    if env_text("MX_DEBUG_BINARY", "") == "1" {
        command.env("RUNNEL_TEST_CA_CERT", &certificate);
    }
    if let Some(budget) = cell.budget_bytes {
        command.arg(format!("--memory-limit-bytes={budget}"));
    }
    if let Some(mib) = cell.instance_mib {
        command.env(
            "RUNNEL_INSTANCE_MEMORY_BYTES",
            (mib * MIB as u64).to_string(),
        );
    }
    if let Some(spill) = spill {
        command.env("RUNNEL_DEDUP_SPILL_DIR", spill);
    }
    let started = Instant::now();
    *SPAWNED_AT.lock().unwrap() = Some(started);
    FIRST_REQUEST_MICROS.store(usize::MAX, Ordering::SeqCst);
    LAST_REQUEST_MICROS.store(0, Ordering::SeqCst);
    let mut child = command.spawn().expect("the binary starts");
    let watch = (!macos).then(|| ProcWatch::start(child.id()));
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let (out, err) = (
        thread::spawn(move || std::io::read_to_string(stdout).unwrap_or_default()),
        thread::spawn(move || {
            // Each line carries the time it arrived (Linux), so the run's own events place a wait.
            use std::io::BufRead;
            let mut text = String::new();
            for line in std::io::BufReader::new(stderr)
                .lines()
                .map_while(Result::ok)
            {
                if !macos {
                    write!(text, "[+{:.2}s] ", started.elapsed().as_secs_f64()).unwrap();
                }
                text.push_str(&line);
                text.push('\n');
            }
            text
        }),
    );
    let status = child.wait().unwrap();
    let wall = started.elapsed();
    let mut usage = watch.map(ProcWatch::finish).unwrap_or_default();
    let (out, mut err) = (out.join().unwrap(), err.join().unwrap());
    if macos {
        let (kept, from_time) = parse_time_report(&err);
        err = kept;
        usage = from_time;
    }
    #[cfg(unix)]
    let signal = std::os::unix::process::ExitStatusExt::signal(&status);
    #[cfg(not(unix))]
    let signal = None;
    ChildRun {
        wall,
        status_code: status.code(),
        signal,
        stdout: out,
        stderr: err,
        usage,
    }
}

fn matrix_limits_mib(cell: &Cell) -> u64 {
    cell.instance_mib.unwrap_or_else(gate_limit_mib)
}

/// One cell of the matrix. See the module documentation for the variables.
#[test]
#[ignore = "matrix workload: dev/scripts/memory-matrix.sh"]
fn matrix_cell() {
    let _serial = serial();
    let cell = Cell::from_env();
    let binary = std::env::var("GATE_RUNNEL").expect("GATE_RUNNEL names the runnel binary");
    let deduped = cell.mode.contains("deduped");
    let first_id = Arc::new(AtomicUsize::new(0));
    let cell = Arc::new(cell);
    // The provider's own time to build pages, in microseconds: it shares the container's one CPU.
    let provider_micros = Arc::new(AtomicUsize::new(0));
    let provider = {
        let (cell, first_id) = (Arc::clone(&cell), Arc::clone(&first_id));
        let micros = Arc::clone(&provider_micros);
        TlsProvider::start_routed(move |target, _| {
            let started = Instant::now();
            if let Some(spawned) = *SPAWNED_AT.lock().unwrap() {
                let at = spawned.elapsed().as_micros() as usize;
                FIRST_REQUEST_MICROS.fetch_min(at, Ordering::SeqCst);
                LAST_REQUEST_MICROS.fetch_max(at, Ordering::SeqCst);
            }
            let body = answer_target(&cell, first_id.load(Ordering::SeqCst), target);
            micros.fetch_add(started.elapsed().as_micros() as usize, Ordering::SeqCst);
            body
        })
    };
    let name = "matrix-cell";
    let source = matrix_source(&cell, &provider.origin());
    let documents = write_documents(&cell, name, &source);
    // The commit reads every staged object back, so the fake keeps them all: `fake_retained_mib`
    // is the part of the cgroup's peak that is the store, not the run.
    let fake = FakeGcs::start();
    // On the gate `MX_SPILL_DIR` names a path on the container's memory-backed /tmp, as on Cloud Run.
    let spill_in = || match std::env::var("MX_SPILL_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir).unwrap();
            PathBuf::from(dir)
        }
        Err(_) => scenario_dir("matrix-spill"),
    };
    let spill_dir = cell.spill.then(spill_in);
    // `MX_SEED_SPILL=1` seeds the committed view through the spill merge, so a cell can measure a
    // run that must refuse a view its buffer cannot take.
    let seed_spill = (cell.spill || env_text("MX_SEED_SPILL", "") == "1").then(spill_in);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut seeded = String::new();
    if deduped {
        // Seed a committed view of the same size: a first plain run of the same stream.
        let seed = run_child(
            &cell,
            Path::new(&binary),
            name,
            &documents,
            &provider,
            &fake,
            &format!("seed-{}-{nanos}", std::process::id()),
            seed_spill.as_deref(),
        );
        seeded = format!(
            " seed_exit={} seed_wall_s={:.1}",
            seed.status_code
                .map_or_else(|| "signal".to_owned(), |code| code.to_string()),
            seed.wall.as_secs_f64()
        );
        // The measured run overlaps a tenth of the committed ids.
        first_id.store(cell.records * 9 / 10, Ordering::SeqCst);
        provider.requests.store(0, Ordering::SeqCst);
    }
    let run = run_child(
        &cell,
        Path::new(&binary),
        name,
        &documents,
        &provider,
        &fake,
        &format!("run-{}-{nanos}", std::process::id()),
        spill_dir.as_deref(),
    );
    let result: Value = serde_json::from_str(run.stdout.trim()).unwrap_or(Value::Null);
    let published: u64 = result["outputs"].as_array().map_or(0, |outputs| {
        outputs
            .iter()
            .map(|output| output["records"].as_u64().unwrap_or(0))
            .sum()
    });
    let status = result["status"].as_str().unwrap_or("none");
    let code = result["error_code"]
        .as_str()
        .or_else(|| result["code"].as_str())
        .unwrap_or("-");
    let tail = run
        .stderr
        .lines()
        .rev()
        .find(|line| line.contains("RNL-"))
        .unwrap_or("-")
        .chars()
        .take(160)
        .collect::<String>()
        .replace(' ', "_");
    let wall = run.wall.as_secs_f64();
    // When the run's lifecycle events arrived: a wait after the last request shows as a late `run`.
    let lifecycle_at = run
        .stderr
        .lines()
        .filter(|line| line.contains("runnel_run_lifecycle"))
        .filter_map(|line| {
            let at = line.get(..line.find("s]")? + 1)?.trim_start_matches("[+");
            let phase = line.split("\"phase\":\"").nth(1)?.split('"').next()?;
            let state = line.split("\"state\":\"").nth(1)?.split('"').next()?;
            Some(format!("{phase}-{state}@{at}"))
        })
        .collect::<Vec<_>>()
        .join(",");
    let cgroup = cgroup_memory_counters().map_or_else(
        || " cgroup_peak_mib=na cgroup_oom_kill=na".to_owned(),
        |(peak, _, oom)| {
            format!(
                " cgroup_peak_mib={:.1} cgroup_oom_kill={oom}",
                peak as f64 / MIB as f64
            )
        },
    );
    let rate = if wall > 0.0 {
        published as f64 / wall
    } else {
        0.0
    };
    println!(
        "\nmatrix-result cell=[{}] limit_mib={} status={status} code={code} exit={} signal={} \
         records_published={published} wall_s={wall:.1} cpu_s={:.1} rec_per_s={rate:.0} \
         child_rss_mib={:.1} requests={} first_req_s={:.1} last_req_s={:.1} provider_gen_s={:.1} answer_s={:.1}/{:.1} serve_s={:.1}/{:.1} fake_retained_mib={:.1} lifecycle_at={lifecycle_at} stderr_tail={tail}{seeded}{cgroup}",
        cell.label(),
        matrix_limits_mib(&cell),
        run.status_code
            .map_or_else(|| "none".to_owned(), |code| code.to_string()),
        run.signal
            .map_or_else(|| "none".to_owned(), |signal| signal.to_string()),
        run.usage.cpu_ms as f64 / 1000.0,
        run.usage.rss_kib as f64 / 1024.0,
        provider.requests.load(Ordering::SeqCst),
        FIRST_REQUEST_MICROS.load(Ordering::SeqCst) as f64 / 1e6,
        LAST_REQUEST_MICROS.load(Ordering::SeqCst) as f64 / 1e6,
        provider_micros.load(Ordering::SeqCst) as f64 / 1e6,
        PROVIDER_ANSWER_MICROS.load(Ordering::SeqCst) as f64 / 1e6,
        PROVIDER_ANSWER_MAX_MICROS.load(Ordering::SeqCst) as f64 / 1e6,
        FAKE_SERVE_MICROS.load(Ordering::SeqCst) as f64 / 1e6,
        FAKE_SERVE_MAX_MICROS.load(Ordering::SeqCst) as f64 / 1e6,
        fake.retained_bytes() as f64 / MIB as f64,
    );
    // What the run asked the store for, by method and object kind: a request per batch shows here.
    let mut histogram: BTreeMap<String, usize> = BTreeMap::new();
    for request in fake.requests() {
        let (method, rest) = request.split_once(' ').unwrap_or((&request, ""));
        let name = rest
            .split(['?', '&'])
            .find_map(|part| part.strip_prefix("name="))
            .unwrap_or(rest.split('?').next().unwrap_or(""));
        let name = name.replace("%2F", "/");
        let mut kind: Vec<&str> = name.split('/').collect();
        kind.retain(|part| !part.chars().any(|c| c.is_ascii_digit()) || part.contains('.'));
        let kind = format!("{method} {}", kind.join("/"));
        *histogram
            .entry(kind.chars().take(90).collect())
            .or_default() += 1;
    }
    println!("matrix-store-requests {histogram:?}");
    println!(
        "matrix-store-errors {:?}",
        fake.errors()
            .iter()
            // Reading the pointer before the first run created it is an ordinary 404.
            .filter(|error| !error.contains("commit-pointer.json?alt=media -> 404"))
            .map(|error| error.chars().take(110).collect::<String>())
            .take(10)
            .collect::<Vec<_>>()
    );
    // The longest silence between two store requests, and the request that ended it.
    let times = fake.request_times();
    let requests = fake.requests();
    if let Some((index, gap)) = times
        .windows(2)
        .enumerate()
        .map(|(index, pair)| (index + 1, pair[1] - pair[0]))
        .max_by(|left, right| left.1.total_cmp(&right.1))
    {
        println!(
            "matrix-store-longest-gap {gap:.2}s before request {index} of {}: {}",
            requests.len(),
            requests[index].chars().take(120).collect::<String>()
        );
    }
    let succeeded = run.status_code == Some(0) && status == "succeeded";
    if !succeeded {
        let requests = fake.requests();
        let from = requests.len().saturating_sub(8);
        println!("matrix-fake-requests-tail {:?}", &requests[from..]);
        // Every write to the store, in order: what the run did before it stopped.
        let writes: Vec<&String> = requests
            .iter()
            .filter(|request| !request.starts_with("GET"))
            .take(80)
            .collect();
        println!("matrix-fake-writes {writes:?}");
        for (name, text) in fake.texts(&["outcomes/", "runs/"]) {
            println!("matrix-object {name} {text}");
        }
        // A dry run of the same documents says more about a failure than the run's outcome code.
        let connection = linked(&documents);
        let dry = Command::new(&binary)
            .args(["dry-run", "--json", "--log-level", "debug", "--connection"])
            .arg(&connection.connection)
            .arg("--sample-pages=3")
            .env("SSL_CERT_FILE", scenario_dir(name).join("provider.pem"))
            .output()
            .expect("dry-run starts");
        println!(
            "matrix-dry-run exit={:?} stdout={} stderr={}",
            dry.status.code(),
            String::from_utf8_lossy(&dry.stdout)
                .chars()
                .take(1500)
                .collect::<String>(),
            String::from_utf8_lossy(&dry.stderr)
                .chars()
                .take(2500)
                .collect::<String>()
        );
        println!(
            "matrix-stderr-start {}",
            run.stderr.chars().take(3000).collect::<String>()
        );
    }
    if env_text("MX_EXPECT", "ok") == "any" {
        // A cell at a limit's edge: either end is a result, a kill is not.
        assert_ne!(run.signal, Some(9), "the cell was killed");
    } else if cell.expect_fail {
        assert!(!succeeded, "the cell was expected to fail: {result}");
        assert_ne!(
            run.signal,
            Some(9),
            "the cell was killed instead of failing with a diagnostic"
        );
        assert_ne!(code, "-", "a failure names its error code: {result}");
    } else {
        assert!(succeeded, "the cell failed: {result} {}", run.stderr);
        if !deduped {
            assert_eq!(published, cell.records as u64, "every record lands");
        }
    }
}
