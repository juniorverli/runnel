//! Raw-file landing on a 256 MiB instance (slice 4 of the raw-files design): a 200 MiB file, larger
//! than the whole 72 MiB run budget, streams from a provider through the download engine and the
//! Cloud Storage file sink into a resumable upload, and the peak heap of the run stays a small
//! fraction of the file.
//!
//! Everything is the production path except the two ends: the provider is a synthetic HTTP fake
//! that generates the body as it is read, and Cloud Storage is the fake JSON API of the
//! `runnel-gcs-client` tests, which checks the resumable framing and the CRC32C and keeps no body.
//! The run commits through the shared commit protocol into the in-memory store of this benchmark.

use super::*;
use runnel_core::execution::FileSinkProvider;

#[path = "../../../../../providers/gcp/gcs-client/tests/support/fake_gcs.rs"]
mod fake_json_gcs;

/// The file the provider serves: bigger than the run budget, and a multiple of the upload quantum.
const FILE_BYTES: u64 = 200 * MIB as u64;
/// The most the whole run may hold at its peak: the upload chunk, its pipe and the fake's request
/// body, the engine's read buffers, a page of one record and the writer's first part. The file itself
/// is 200 MiB, so any buffering of it would show.
const RAW_FILES_PEAK_CEILING_BYTES: usize = 40 * MIB;
const FILES_CONNECTION: &str = "raw-files-memory";
const FILE_ORIGIN: &str = "https://media.example.com";
const BYTE_PATTERN_SALT: u8 = 0x5a;

/// The body of the file, generated on demand: bytes that depend on their position.
struct PatternBody {
    position: u64,
    total: u64,
}

impl PatternBody {
    fn fill(position: u64, buffer: &mut [u8]) {
        for (offset, byte) in buffer.iter_mut().enumerate() {
            *byte = ((position + offset as u64) as u8).wrapping_mul(31) ^ BYTE_PATTERN_SALT;
        }
    }
}

impl Read for PatternBody {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let n = buffer.len().min((self.total - self.position) as usize);
        PatternBody::fill(self.position, &mut buffer[..n]);
        self.position += n as u64;
        Ok(n)
    }
}

/// The API serves one record; the file host serves the generated body.
struct Provider;

impl HttpPort for Provider {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://api.example.com/"));
        let page = serde_json::json!({"entities": [{
            "id": "rec1",
            "surveyId": "conv1",
            "memoUris": {"S": {"memoUri": format!("{FILE_ORIGIN}/rec1?sig=presigned")}},
        }]});
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&page).unwrap(),
        })
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        if !request.url.starts_with(FILE_ORIGIN) {
            return self
                .send(request, max_bytes, timeout)
                .map(HttpStreamResponse::buffered);
        }
        Ok(HttpStreamResponse {
            status: 200,
            headers: BTreeMap::from([
                ("content-type".to_owned(), "audio/ogg".to_owned()),
                ("content-length".to_owned(), FILE_BYTES.to_string()),
            ]),
            body: Box::new(PatternBody {
                position: 0,
                total: FILE_BYTES,
            }),
        })
    }
}

/// The in-memory store, plus where this run lands files.
#[derive(Clone)]
struct FilesStore {
    inner: MemoryStore,
    files: Arc<dyn FileSinkProvider>,
}

impl ObjectPort for FilesStore {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        self.inner.put(path, data, timeout)
    }

    fn file_sinks(&self) -> Option<Arc<dyn FileSinkProvider>> {
        Some(self.files.clone())
    }
}

fn load_raw_files(name: &str) -> runnel_core::ValidatedConfiguration {
    object_fixtures::register_objects();
    let dir = scenario_dir(name);
    let source = dir.join("manifest.json");
    let connection = dir.join("connection.yaml");
    let destination = dir.join("destination.yaml");
    std::fs::write(
        &source,
        r#"{
          "type":"DeclarativeSource","version":"7.28.0",
          "spec":{"type":"Spec","connection_specification":{"type":"object","properties":{"tenant":{"type":"string","default":"example"}}}},
          "check":{"type":"CheckStream","stream_names":["memo_files"]},
          "streams":[{"type":"DeclarativeStream","name":"memo_files","primary_key":"id",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://api.example.com/survey_memos"},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["entities"]}}},
            "file_uploader":{"type":"FileUploader",
              "requester":{"type":"HttpRequester","url_base":"{{ download_target }}","http_method":"GET"},
              "download_target_extractor":{"type":"DpathExtractor","field_path":["memoUris","S","memoUri"]},
              "filename_extractor":"{{ record.surveyId }}/{{ record.id }}.opus"},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],
              "properties":{"id":{"type":"string"},"surveyId":{"type":"string"}}}}}]
        }"#,
    )
    .unwrap();
    std::fs::write(
        &connection,
        format!(
            "id: {FILES_CONNECTION}\nstreams:\n  - name: memo_files\n    sync_mode: full_refresh\n    files:\n      allowed_origins: [\"{FILE_ORIGIN}\"]\n      content_types: [audio/ogg]\n      max_file_bytes: 268435456\n      max_run_bytes: 1073741824\n      max_files_per_run: 10\n      concurrency: 2\n      upload_chunk_bytes: 4194304\n      timeouts: {{first_byte_seconds: 30, idle_seconds: 30, file_seconds: 300}}\n"
        ),
    )
    .unwrap();
    std::fs::write(
        &destination,
        "type: gcs\nbucket: example-bucket\nprefix: survey_memos\nformat: parquet\nwrite_mode: append\nschema: {\"type\":\"object\",\"required\":[\"id\"],\"properties\":{\"id\":{\"type\":\"string\"},\"surveyId\":{\"type\":\"string\"}}}\n",
    )
    .unwrap();
    fixture_connection::load(&source, &connection, &destination)
        .unwrap_or_else(|_| panic!("{name}: the raw-files configuration must validate"))
}

/// The SHA-256 of the generated file, computed by streaming it once.
fn expected_digest() -> String {
    let mut body = PatternBody {
        position: 0,
        total: FILE_BYTES,
    };
    let mut digest = Sha256::new();
    let mut block = vec![0_u8; 256 * 1024];
    loop {
        let n = body.read(&mut block).unwrap();
        if n == 0 {
            return hex::encode(digest.finalize());
        }
        digest.update(&block[..n]);
    }
}

/// A 256 MiB instance lands a 200 MiB file: the file object holds all of its bytes, the row
/// says `stored` with the right digest, and the heap peak of the whole run stays far under the file.
#[test]
fn a_256_mib_instance_lands_a_200_mib_file_within_its_run_budget() {
    let _serial = serial();
    let profile = gate_profile_for_mib(256);
    assert_eq!(profile.run_memory_bytes, 72 * MIB);
    let name = "raw-files-200-mib";
    let mut loaded = load_raw_files(name);
    loaded
        .plan
        .set_resources(gate_resources(&profile))
        .expect("the files reservation fits the 72 MiB budget");
    // concurrency 2 x (4 MiB chunk + 1 MiB) is the reservation the run takes before its first file.
    assert_eq!(loaded.plan.file_reserve_bytes(), 2 * 5 * MIB);
    let digest = expected_digest();

    let fake = Arc::new(fake_json_gcs::FakeGcs::start());
    let files: Arc<dyn FileSinkProvider> = {
        let fake = fake.clone();
        Arc::new(runnel_gcs::GcsFileSinks::new(
            "example-bucket",
            "survey_memos",
            "run-0001",
            move || Ok(fake.client()),
        ))
    };
    let store = MemoryStore::default();
    let files_store = FilesStore {
        inner: store.clone(),
        files,
    };

    let run = RUNS.fetch_add(1, Ordering::Relaxed);
    let (run_id, attempt_id) = (format!("run-{run:04}"), format!("attempt-{run:04}"));
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        // The run deadline leaves room for one file of `file_seconds`; the lease is much shorter
        // than a file, and the stage's heartbeat renews it.
        Duration::from_secs(900),
        Duration::from_secs(10),
    )
    .unwrap();
    let counters = Arc::new(Mutex::new(SinkCounters::default()));
    let mut control = store.clone();
    let destination = loaded.plan.destination().expect("validated destination");
    let baseline = reset_peak();
    let inner = runnel_formats::ConfiguredRecordSink::new(
        files_store,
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
    .unwrap()
    .with_buffer_limit(runnel_formats::buffer_limit_for_run_budget(
        loaded.plan.resources().memory_bytes,
    ))
    .unwrap();
    let sink = MeteredSink {
        inner,
        counters: counters.clone(),
    };
    let limits = Limits {
        elapsed: Duration::from_secs(900),
        ..Limits::default()
    };
    let started = std::time::Instant::now();
    let committed = loaded
        .plan
        .execute_and_commit_selected_streams(
            &mut control,
            &loaded.connection_id,
            run_id,
            attempt_id,
            "memory-proof-worker",
            lease,
            &NeverCancelled,
            &mut Provider,
            &mut NoSecrets,
            &mut FixedClock,
            sink,
            &limits,
            &BTreeMap::new(),
        )
        .unwrap_or_else(|error| panic!("the run must commit: {error:?}"));
    let elapsed = started.elapsed();
    let peak = peak_since(baseline);
    let report = serde_json::to_value(&committed.outcome.report).unwrap();
    drop(committed);

    eprintln!(
        "memory-proof raw-files 200 MiB file: peak={:.2} MiB elapsed={elapsed:?} report.files={}",
        peak as f64 / MIB as f64,
        report["files"]
    );
    assert!(
        peak <= RAW_FILES_PEAK_CEILING_BYTES,
        "peak heap {peak} B passes {RAW_FILES_PEAK_CEILING_BYTES} B for a {FILE_BYTES} B file"
    );
    assert!(
        (peak as u64) < FILE_BYTES / 4,
        "the run must not hold a large part of the file at once"
    );
    // The object holds every byte, the one record's row says so, and the report counts it.
    let object = fake
        .state
        .lock()
        .unwrap()
        .object
        .clone()
        .expect("an object");
    assert_eq!(object["size"], FILE_BYTES.to_string());
    assert_eq!(
        object["name"],
        "survey_memos/raw/raw-files-memory/_files/memo_files/conv1/rec1.opus"
    );
    assert_eq!(object["metadata"]["runnel-sha256"], digest);
    assert_eq!(report["files"]["0"]["counts"]["stored"], 1);
    assert_eq!(report["files"]["0"]["stored_bytes"], FILE_BYTES);
    assert_eq!(store.pointer(FILES_CONNECTION).streams.len(), 1);
    // The run's own estimate stays inside the 72 MiB budget, with the files reservation in it.
    assert!(report["memory_estimate"]["peak_bytes"].as_u64().unwrap() <= 72 * MIB as u64);
    assert!(
        report["memory_estimate"]["peak_bytes"].as_u64().unwrap() >= 10 * MIB as u64,
        "the files reservation is in the estimate"
    );
}
