use super::*;
use crate::execution::{HttpRequest, HttpResponse, HttpStreamResponse};
use crate::file_download::{CreatedFile, ExistingFile, FileCreate, FileObject};
use crate::insecure_http::InsecureHttpHosts;
use serde_json::json;
use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::sync::{Arc, Mutex};

const ORIGIN: &str = "https://files.example.com";
const PIPELINE: &str = "survey-memos-example";
const MIB: u64 = 1024 * 1024;

/// What the fake host answers for one path.
#[derive(Clone)]
struct Reply {
    status: u16,
    body: Vec<u8>,
    content_type: String,
    /// How long the host takes to answer, to make the finishing order differ from the record order.
    delay_ms: u64,
}

#[derive(Default)]
struct HostState {
    replies: Mutex<BTreeMap<String, Reply>>,
    requests: Mutex<Vec<String>>,
    /// Every URL the host was asked for, whole, with the headers it was sent.
    sent: Mutex<Vec<(String, BTreeMap<String, String>)>>,
    /// Authorization values the host answers `401` to, whatever the path.
    rejected: Mutex<Vec<String>>,
    forkable: bool,
}

#[derive(Clone)]
struct Host(Arc<HostState>);

impl Host {
    fn new(forkable: bool) -> Self {
        Self(Arc::new(HostState {
            forkable,
            ..HostState::default()
        }))
    }

    fn serve(&self, path: &str, status: u16, body: &[u8], delay_ms: u64) {
        self.serve_as(path, "audio/ogg", status, body, delay_ms);
    }

    fn serve_as(&self, path: &str, content_type: &str, status: u16, body: &[u8], delay_ms: u64) {
        self.0.replies.lock().unwrap().insert(
            path.to_owned(),
            Reply {
                status,
                body: body.to_vec(),
                content_type: content_type.to_owned(),
                delay_ms,
            },
        );
    }

    fn requests(&self) -> Vec<String> {
        self.0.requests.lock().unwrap().clone()
    }

    fn sent(&self) -> Vec<(String, BTreeMap<String, String>)> {
        self.0.sent.lock().unwrap().clone()
    }

    /// Answer `401` to every request that sends this Authorization value.
    fn reject(&self, authorization: &str) {
        self.0
            .rejected
            .lock()
            .unwrap()
            .push(authorization.to_owned());
    }
}

impl HttpPort for Host {
    fn streams_bodies(&self) -> bool {
        true
    }

    fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        unreachable!("the engine streams")
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse> {
        let path = request
            .url
            .strip_prefix(ORIGIN)
            .unwrap_or(&request.url)
            .split('?')
            .next()
            .unwrap_or_default()
            .to_owned();
        self.0.requests.lock().unwrap().push(path.clone());
        self.0
            .sent
            .lock()
            .unwrap()
            .push((request.url.clone(), request.headers.clone()));
        let mut reply = self
            .0
            .replies
            .lock()
            .unwrap()
            .get(&path)
            .cloned()
            .unwrap_or(Reply {
                status: 404,
                body: Vec::new(),
                content_type: "audio/ogg".to_owned(),
                delay_ms: 0,
            });
        let rejected = request
            .headers
            .get("Authorization")
            .is_some_and(|value| self.0.rejected.lock().unwrap().contains(value));
        if rejected {
            reply.status = 401;
        }
        std::thread::sleep(Duration::from_millis(reply.delay_ms));
        Ok(HttpStreamResponse {
            status: reply.status,
            headers: BTreeMap::from([
                ("content-type".to_owned(), reply.content_type),
                ("content-length".to_owned(), reply.body.len().to_string()),
            ]),
            body: Box::new(Cursor::new(reply.body)),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        self.0.forkable.then(|| Box::new(self.clone()) as _)
    }
}

#[derive(Clone)]
struct Stored {
    bytes: Vec<u8>,
    sha256: Option<String>,
    generation: u64,
}

#[derive(Default)]
struct Store {
    objects: Mutex<BTreeMap<String, Stored>>,
    creates: Mutex<Vec<String>>,
    next_generation: Mutex<u64>,
    /// `seal` fails, as when the process dies between the upload and the digest.
    fail_seal: bool,
    /// The errors the next seals return, in order. The object stays as the upload left it (all
    /// its bytes, no digest) unless `seal_failure_drops_object` is set.
    seal_errors: Mutex<std::collections::VecDeque<FileSinkError>>,
    /// A failed seal also removes the object, as a sink does that cannot keep an unsealed one.
    seal_failure_drops_object: bool,
}

/// A destination in memory that every worker's sink shares.
#[derive(Clone, Default)]
struct Memory(Arc<Store>);

impl Memory {
    fn failing_seal() -> Self {
        Self(Arc::new(Store {
            fail_seal: true,
            ..Store::default()
        }))
    }

    /// A destination whose next seals fail with `errors`, in order, and then succeed.
    fn sealing_with(errors: &[FileSinkError], drops_object: bool) -> Self {
        Self(Arc::new(Store {
            seal_errors: Mutex::new(errors.iter().copied().collect()),
            seal_failure_drops_object: drops_object,
            ..Store::default()
        }))
    }

    fn names(&self) -> Vec<String> {
        self.0.objects.lock().unwrap().keys().cloned().collect()
    }

    fn creates(&self) -> usize {
        self.0.creates.lock().unwrap().len()
    }
}

impl FileSinkProvider for Memory {
    fn open(&self, _: usize) -> std::result::Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(self.clone()))
    }
}

fn uri(name: &str) -> String {
    format!("mem://{name}")
}

impl FileSink for Memory {
    fn existing(&mut self, name: &str) -> std::result::Result<Option<ExistingFile>, FileSinkError> {
        Ok(self
            .0
            .objects
            .lock()
            .unwrap()
            .get(name)
            .map(|stored| ExistingFile {
                path: uri(name),
                generation: Some(stored.generation),
                bytes: stored.bytes.len() as u64,
                sha256: stored.sha256.clone(),
                content_type: Some("audio/ogg".into()),
            }))
    }

    fn adopt(
        &mut self,
        file: &ExistingFile,
        _: u64,
    ) -> std::result::Result<FileObject, FileSinkError> {
        let name = file.path.strip_prefix("mem://").unwrap();
        let mut objects = self.0.objects.lock().unwrap();
        let stored = objects.get_mut(name).unwrap();
        let sha256 = crate::digest::sha256_hex(&stored.bytes);
        stored.sha256 = Some(sha256.clone());
        Ok(FileObject {
            path: file.path.clone(),
            generation: file.generation,
            bytes: stored.bytes.len() as u64,
            sha256,
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> std::result::Result<CreatedFile, FileSinkError> {
        let mut bytes = Vec::new();
        source
            .read_to_end(&mut bytes)
            .map_err(|_| FileSinkError::Source)?;
        let mut objects = self.0.objects.lock().unwrap();
        if objects.contains_key(request.name) {
            return Err(FileSinkError::Exists);
        }
        let mut next = self.0.next_generation.lock().unwrap();
        *next += 1;
        objects.insert(
            request.name.to_owned(),
            Stored {
                bytes,
                sha256: None,
                generation: *next,
            },
        );
        self.0.creates.lock().unwrap().push(request.name.to_owned());
        Ok(CreatedFile {
            path: uri(request.name),
            generation: Some(*next),
        })
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> std::result::Result<FileObject, FileSinkError> {
        if self.0.fail_seal {
            return Err(FileSinkError::Unavailable);
        }
        let name = created.path.strip_prefix("mem://").unwrap();
        let failure = self.0.seal_errors.lock().unwrap().pop_front();
        if let Some(error) = failure {
            if self.0.seal_failure_drops_object {
                self.0.objects.lock().unwrap().remove(name);
            }
            return Err(error);
        }
        self.0.objects.lock().unwrap().get_mut(name).unwrap().sha256 = Some(sha256.to_owned());
        Ok(FileObject {
            path: created.path.clone(),
            generation: created.generation,
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }
}

fn files_block(edits: Value) -> Value {
    let mut block = json!({
        "allowed_origins": [ORIGIN],
        "content_types": ["audio/ogg"],
        "max_file_bytes": 16 * MIB,
        "max_run_bytes": 1024 * MIB,
        "max_files_per_run": 1000,
        "concurrency": 1,
        "upload_chunk_bytes": 262_144,
        "timeouts": {"first_byte_seconds": 5, "idle_seconds": 5, "file_seconds": 30}
    });
    for (key, value) in edits.as_object().unwrap() {
        block[key] = value.clone();
    }
    block
}

const NAME_TEMPLATE: &str = "{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}.opus";

fn uploader(name_template: &str) -> FileUploader {
    FileUploader::parse(
        &json!({
            "type": "FileUploader",
            "request": {"type": "Request", "url_base": "{{ download_target }}", "http_method": "GET"},
            "download_target_extractor": {"type": "PathExtractor", "field_path": ["memoUris", "S", "memoUri"]},
            "filename_extractor": name_template
        }),
        "/streams/0/file_uploader",
    )
    .unwrap()
}

fn landing(edits: Value) -> FileLanding {
    landing_named(edits, NAME_TEMPLATE)
}

fn landing_named(edits: Value, name_template: &str) -> FileLanding {
    let config = FilesConfig::parse(&files_block(edits), "/streams/0/files").unwrap();
    let stream = StreamFiles::new(
        "memo_files",
        config,
        uploader(name_template),
        InsecureHttpHosts::none(),
        None,
    )
    .unwrap();
    FileLanding::new(PIPELINE, BTreeMap::from([(0, stream)]))
}

fn record(id: &str) -> Value {
    json!({
        "id": id,
        "surveyId": "c1",
        "memoUris": {"S": {"memoUri": format!("{ORIGIN}/{id}?sig=secret-token")}}
    })
}

fn object_name(id: &str) -> String {
    format!("raw/{PIPELINE}/_files/memo_files/example/c1/{id}.opus")
}

fn config() -> Map<String, Value> {
    json!({"tenant": "example", "token": "CANARY-TOKEN"})
        .as_object()
        .unwrap()
        .clone()
}

struct Run {
    landing: FileLanding,
    state: FileRunState,
    memory: Arc<MemoryBudget>,
}

impl Run {
    fn new(edits: Value) -> Self {
        Self::with_landing(landing(edits))
    }

    fn with_landing(landing: FileLanding) -> Self {
        Self {
            landing,
            state: FileRunState::default(),
            memory: MemoryBudget::new(72 * 1024 * 1024),
        }
    }

    fn page(
        &self,
        provider: &dyn FileSinkProvider,
        records: &mut [Value],
        http: &mut dyn HttpPort,
    ) -> Result<FileStreamReport> {
        self.page_with(provider, records, http, None, &mut || Ok(()))
    }

    fn page_with(
        &self,
        provider: &dyn FileSinkProvider,
        records: &mut [Value],
        http: &mut dyn HttpPort,
        cancellation: Option<&dyn crate::execution::CancellationPort>,
        heartbeat: &mut dyn FnMut() -> Result<()>,
    ) -> Result<FileStreamReport> {
        let page = PageLanding {
            landing: &self.landing,
            state: &self.state,
            provider,
            memory: &self.memory,
            config: &config(),
            now: chrono::Utc::now(),
            deadline: None,
        };
        let Some(mut pages) = PageRun::start(&page, 0, records)? else {
            return Ok(FileStreamReport::default());
        };
        pages.run(
            &page,
            http,
            Control {
                cancellation,
                heartbeat,
            },
            None,
            None,
        )?;
        let landed = pages.finish()?;
        // The caller adds the columns to its mapped rows; these tests read them off the records.
        attach_columns(records, landed.columns);
        Ok(landed.report)
    }
}

fn status_of(record: &Value) -> &str {
    record["_runnel_file_status"].as_str().unwrap()
}

fn reason_of(record: &Value) -> Option<&str> {
    record["_runnel_file_reason"].as_str()
}

#[test]
fn a_page_lands_every_file_and_fills_the_columns() {
    let host = Host::new(false);
    let memory = Memory::default();
    for id in ["r1", "r2"] {
        host.serve(&format!("/{id}"), 200, format!("body-{id}").as_bytes(), 0);
    }
    let run = Run::new(json!({}));
    let mut records = vec![record("r1"), record("r2")];
    let report = run.page(&memory, &mut records, &mut host.clone()).unwrap();
    assert_eq!(report.count(FileStatus::Stored), 2);
    assert_eq!(report.stored_bytes, 2 * "body-r1".len() as u64);
    assert_eq!(memory.names(), [object_name("r1"), object_name("r2")]);
    let row = &records[0];
    assert_eq!(status_of(row), "stored");
    assert_eq!(row["_runnel_file_path"], uri(&object_name("r1")));
    assert_eq!(row["_runnel_file_bytes"], "body-r1".len());
    assert_eq!(
        row["_runnel_file_sha256"],
        crate::digest::sha256_hex(b"body-r1")
    );
    assert_eq!(row["_runnel_file_content_type"], "audio/ogg");
    assert_eq!(row["_runnel_file_http_status"], 200);
    assert_eq!(row["_runnel_file_reason"], Value::Null);
    assert!(row["_runnel_file_generation"].is_u64());
    // The download URL stays in the payload field the source sent, and never lands in a column.
    for column in crate::mapping::file_columns::FILE_COLUMNS {
        assert!(
            !row[column].to_string().contains("secret-token"),
            "{column}"
        );
    }
}

#[test]
fn outcomes_keep_record_order_whatever_order_the_downloads_finish_in() {
    let host = Host::new(true);
    let memory = Memory::default();
    // The first record is the slowest, so a pool finishes it last.
    for (index, id) in ["r1", "r2", "r3", "r4", "r5"].iter().enumerate() {
        host.serve(
            &format!("/{id}"),
            200,
            id.as_bytes(),
            (5 - index as u64) * 40,
        );
    }
    let run = Run::new(json!({"concurrency": 3}));
    let mut records = ["r1", "r2", "r3", "r4", "r5"].map(record).to_vec();
    run.page(&memory, &mut records, &mut host.clone()).unwrap();
    for (record, id) in records.iter().zip(["r1", "r2", "r3", "r4", "r5"]) {
        assert_eq!(record["_runnel_file_path"], uri(&object_name(id)), "{id}");
        assert_eq!(record["id"], id);
    }
    // That the downloads overlap is `at_most_concurrency_downloads_run_at_once`'s to prove: a
    // wall-clock bound here failed on a loaded macOS runner, where 600 ms of service in sequence
    // took 580 ms with three workers.
}

#[test]
fn at_most_concurrency_downloads_run_at_once() {
    struct Gauge(Arc<(Mutex<usize>, Mutex<usize>)>, Host);
    impl HttpPort for Gauge {
        fn streams_bodies(&self) -> bool {
            true
        }
        fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            unreachable!()
        }
        fn send_streaming(
            &mut self,
            request: &HttpRequest,
            max: usize,
            timeout: Duration,
        ) -> Result<HttpStreamResponse> {
            let (now, peak) = (&self.0.0, &self.0.1);
            let live = {
                let mut now = now.lock().unwrap();
                *now += 1;
                *now
            };
            {
                let mut peak = peak.lock().unwrap();
                *peak = (*peak).max(live);
            }
            let response = self.1.send_streaming(request, max, timeout);
            *now.lock().unwrap() -= 1;
            response
        }
        fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
            Some(Box::new(Self(self.0.clone(), self.1.clone())))
        }
    }
    let host = Host::new(true);
    for index in 0..8 {
        host.serve(&format!("/r{index}"), 200, b"x", 30);
    }
    let gauge = Arc::new((Mutex::new(0), Mutex::new(0)));
    let run = Run::new(json!({"concurrency": 2}));
    let mut records = (0..8).map(|i| record(&format!("r{i}"))).collect::<Vec<_>>();
    run.page(
        &Memory::default(),
        &mut records,
        &mut Gauge(gauge.clone(), host),
    )
    .unwrap();
    assert_eq!(*gauge.1.lock().unwrap(), 2);
    assert!(records.iter().all(|record| status_of(record) == "stored"));
}

#[test]
fn a_transport_that_cannot_fork_runs_the_page_in_sequence() {
    let host = Host::new(false);
    for index in 0..4 {
        host.serve(&format!("/r{index}"), 200, b"x", 0);
    }
    let run = Run::new(json!({"concurrency": 4}));
    let mut records = (0..4).map(|i| record(&format!("r{i}"))).collect::<Vec<_>>();
    run.page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    assert_eq!(host.requests(), ["/r0", "/r1", "/r2", "/r3"]);
}

#[test]
fn files_past_max_files_per_run_are_deferred_with_file_count() {
    let host = Host::new(false);
    for id in ["r1", "r2", "r3"] {
        host.serve(&format!("/{id}"), 200, b"x", 0);
    }
    let run = Run::new(json!({"max_files_per_run": 2}));
    let memory = Memory::default();
    let mut records = ["r1", "r2", "r3"].map(record).to_vec();
    let report = run.page(&memory, &mut records, &mut host.clone()).unwrap();
    assert_eq!(report.count(FileStatus::Stored), 2);
    assert_eq!(report.count(FileStatus::Deferred), 1);
    assert_eq!(status_of(&records[2]), "deferred");
    assert_eq!(reason_of(&records[2]), Some("file_count"));
    assert_eq!(records[2]["_runnel_file_path"], Value::Null);
    // The cap is run-wide: a second page of the same run starts nothing.
    let mut more = vec![record("r4")];
    host.serve("/r4", 200, b"x", 0);
    run.page(&memory, &mut more, &mut host.clone()).unwrap();
    assert_eq!(reason_of(&more[0]), Some("file_count"));
    assert_eq!(host.requests().len(), 2, "no request for a deferred file");
}

#[test]
fn a_reused_file_does_not_count_against_max_files_per_run() {
    let host = Host::new(false);
    let memory = Memory::default();
    for id in ["r1", "r2", "r3"] {
        host.serve(&format!("/{id}"), 200, id.as_bytes(), 0);
    }
    // First run lands all three.
    let first = Run::new(json!({}));
    let mut records = ["r1", "r2", "r3"].map(record).to_vec();
    first
        .page(&memory, &mut records, &mut host.clone())
        .unwrap();
    // The next run may start one file, and the three records are all reused.
    let second = Run::new(json!({"max_files_per_run": 1}));
    host.0.requests.lock().unwrap().clear();
    let mut again = ["r1", "r2", "r3"].map(record).to_vec();
    let report = second.page(&memory, &mut again, &mut host.clone()).unwrap();
    assert_eq!(report.count(FileStatus::Reused), 3);
    assert!(host.requests().is_empty(), "reuse makes no source call");
}

#[test]
fn files_past_max_run_bytes_are_deferred_with_run_bytes() {
    let host = Host::new(false);
    host.serve("/r1", 200, &[7_u8; 100], 0);
    host.serve("/r2", 200, &[7_u8; 100], 0);
    let run = Run::new(json!({"max_run_bytes": 100, "max_file_bytes": 100}));
    let mut records = ["r1", "r2"].map(record).to_vec();
    let report = run
        .page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    assert_eq!(status_of(&records[0]), "stored");
    assert_eq!(status_of(&records[1]), "deferred");
    assert_eq!(reason_of(&records[1]), Some("run_bytes"));
    assert_eq!(report.stored_bytes, 100);
}

#[test]
fn five_auth_failures_in_a_row_defer_the_rest_of_the_stream() {
    let host = Host::new(false);
    for index in 0..8 {
        host.serve(&format!("/r{index}"), 401, b"", 0);
    }
    let run = Run::new(json!({}));
    let mut records = (0..8).map(|i| record(&format!("r{i}"))).collect::<Vec<_>>();
    let report = run
        .page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    assert_eq!(report.count(FileStatus::AuthFailed), 5);
    assert_eq!(report.count(FileStatus::Deferred), 3);
    for record in &records[5..] {
        assert_eq!(status_of(record), "deferred");
        assert_eq!(reason_of(record), Some("circuit_open"));
    }
    assert_eq!(
        host.requests().len(),
        5,
        "no request once the circuit opens"
    );
}

#[test]
fn a_success_between_auth_failures_resets_the_streak() {
    let host = Host::new(false);
    for index in 0..10 {
        let status = if index == 3 { 200 } else { 401 };
        host.serve(&format!("/r{index}"), status, b"x", 0);
    }
    let run = Run::new(json!({}));
    let mut records = (0..10)
        .map(|i| record(&format!("r{i}")))
        .collect::<Vec<_>>();
    let report = run
        .page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    // Three failures, one success, then five more failures open the circuit for the last record.
    assert_eq!(report.count(FileStatus::AuthFailed), 8);
    assert_eq!(report.count(FileStatus::Stored), 1);
    assert_eq!(report.count(FileStatus::Deferred), 1);
}

#[test]
fn a_record_without_a_url_or_with_a_bad_name_is_skipped_without_a_request() {
    let host = Host::new(false);
    let run = Run::new(json!({}));
    let mut records = vec![
        json!({"id": "r1", "surveyId": "c1"}),
        json!({"id": "../r2", "surveyId": "c1", "memoUris": {"S": {"memoUri": format!("{ORIGIN}/r2")}}}),
        json!({"id": "r3", "memoUris": {"S": {"memoUri": format!("{ORIGIN}/r3")}}}),
    ];
    run.page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    assert_eq!(reason_of(&records[0]), Some("no_url"));
    assert_eq!(reason_of(&records[1]), Some("bad_name"));
    assert_eq!(reason_of(&records[2]), Some("bad_name"));
    assert!(records.iter().all(|record| status_of(record) == "skipped"));
    assert!(host.requests().is_empty());
}

#[test]
fn a_destination_failure_fails_the_page_instead_of_becoming_a_status() {
    let host = Host::new(false);
    host.serve("/r1", 200, b"x", 0);
    let run = Run::new(json!({}));
    let mut records = vec![record("r1")];
    let error = run
        .page(&Memory::failing_seal(), &mut records, &mut host.clone())
        .unwrap_err();
    assert_eq!(
        error,
        ExecutionError::FileLanding(crate::execution::FileLandingFault {
            code: crate::file_download::CODE_WRITE_FAILED,
            key: Some("example/c1/r1.opus".into()),
            reason: "sink_unavailable",
        })
    );
}

#[test]
fn a_seal_that_hits_its_deadline_is_retried_for_its_file_and_the_page_goes_on() {
    let host = Host::new(false);
    host.serve("/r1", 200, b"payload", 0);
    host.serve("/r2", 200, b"second", 0);
    let memory = Memory::sealing_with(&[FileSinkError::Deadline], false);
    let run = Run::new(json!({}));
    let mut records = vec![record("r1"), record("r2")];
    let report = run
        .page(&memory, &mut records, &mut host.clone())
        .expect("the retry of the file lands it, and the run goes on");
    // The first attempt uploaded the file and could not seal it. The retry finds the object at
    // its name, adopts it by a bounded read and reports it reused; the next file lands as usual.
    assert_eq!(status_of(&records[0]), "reused");
    assert_eq!(
        records[0]["_runnel_file_sha256"],
        crate::digest::sha256_hex(b"payload")
    );
    assert_eq!(status_of(&records[1]), "stored");
    assert_eq!(report.count(FileStatus::Reused), 1);
    assert_eq!(report.count(FileStatus::Stored), 1);
    assert_eq!(host.requests(), ["/r1", "/r1", "/r2"]);
    assert_eq!(memory.creates(), 2);
}

#[test]
fn a_seal_retry_that_uploads_the_file_again_ends_the_page_stored() {
    let host = Host::new(false);
    host.serve("/r1", 200, b"payload", 0);
    let memory = Memory::sealing_with(&[FileSinkError::Storage], true);
    let run = Run::new(json!({}));
    let mut records = vec![record("r1")];
    let report = run
        .page(&memory, &mut records, &mut host.clone())
        .expect("the second attempt lands the file");
    assert_eq!(status_of(&records[0]), "stored");
    assert_eq!(report.count(FileStatus::Stored), 1);
    assert_eq!(report.stored_bytes, "payload".len() as u64);
    assert_eq!(host.requests(), ["/r1", "/r1"]);
    assert_eq!(memory.names(), [object_name("r1")]);
}

#[test]
fn a_seal_that_keeps_failing_fails_the_page_with_the_reason_after_the_attempts() {
    let host = Host::new(false);
    host.serve("/r1", 200, b"payload", 0);
    let memory = Memory::sealing_with(&[FileSinkError::Deadline; 3], true);
    let run = Run::new(json!({}));
    let mut records = vec![record("r1")];
    let error = run
        .page(&memory, &mut records, &mut host.clone())
        .unwrap_err();
    assert_eq!(
        error,
        ExecutionError::FileLanding(crate::execution::FileLandingFault {
            code: crate::file_download::CODE_WRITE_FAILED,
            key: Some("example/c1/r1.opus".into()),
            reason: "sink_deadline",
        })
    );
    // The first attempt and the policy's two retries.
    assert_eq!(host.requests().len(), 3);
}

#[test]
fn a_file_with_no_digest_after_a_crash_is_adopted_not_downloaded_again() {
    let host = Host::new(false);
    host.serve("/r1", 200, b"payload", 0);
    let memory = Memory::default();
    // The upload completed and the process died before the digest was recorded.
    let crashed = Memory(Arc::new(Store {
        fail_seal: true,
        ..Store::default()
    }));
    let run = Run::new(json!({}));
    let mut records = vec![record("r1")];
    assert!(run.page(&crashed, &mut records, &mut host.clone()).is_err());
    assert_eq!(crashed.names(), [object_name("r1")]);
    // The next run finds the object, hashes it by a bounded read and reports it reused.
    let survivor = Memory(Arc::new(Store {
        objects: Mutex::new(crashed.0.objects.lock().unwrap().clone()),
        ..Store::default()
    }));
    let _ = memory;
    host.0.requests.lock().unwrap().clear();
    let rerun = Run::new(json!({}));
    let mut again = vec![record("r1")];
    rerun
        .page(&survivor, &mut again, &mut host.clone())
        .unwrap();
    assert_eq!(status_of(&again[0]), "reused");
    assert_eq!(
        again[0]["_runnel_file_sha256"],
        crate::digest::sha256_hex(b"payload")
    );
    assert!(host.requests().is_empty());
    assert_eq!(survivor.creates(), 0);
}

#[test]
fn the_run_reserves_concurrency_times_chunk_plus_one_mib_and_refuses_what_does_not_fit() {
    let run = Run::new(json!({"concurrency": 3, "upload_chunk_bytes": 4 * MIB}));
    assert_eq!(
        run.landing.reserve_bytes(),
        3 * (4 * 1024 * 1024 + 1024 * 1024)
    );
    let host = Host::new(false);
    host.serve("/r1", 200, b"x", 0);
    let mut records = vec![record("r1")];
    run.page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    assert_eq!(run.memory.used(), run.landing.reserve_bytes());
    // The reservation is taken once, not once per page.
    run.page(&Memory::default(), &mut [record("r1")], &mut host.clone())
        .unwrap();
    assert_eq!(run.memory.used(), run.landing.reserve_bytes());
    let mut small = Run::new(json!({"concurrency": 3, "upload_chunk_bytes": 4 * MIB}));
    small.memory = MemoryBudget::new(8 * 1024 * 1024);
    let error = small
        .page(&Memory::default(), &mut [record("r1")], &mut host.clone())
        .unwrap_err();
    assert_eq!(error, ExecutionError::Budget);
}

/// A provider that counts the sinks it opens. Opening a sink can be costly (a storage client, its
/// token and pipelines), so a run opens each worker's sink once.
#[derive(Default)]
struct Counting {
    memory: Memory,
    opened: Mutex<usize>,
}

impl FileSinkProvider for Counting {
    fn open(&self, size: usize) -> std::result::Result<Box<dyn FileSink + Send>, FileSinkError> {
        *self.opened.lock().unwrap() += 1;
        self.memory.open(size)
    }
}

#[test]
fn a_run_opens_each_workers_sink_once_not_once_per_page() {
    for forkable in [false, true] {
        let host = Host::new(forkable);
        for index in 0..5 {
            host.serve(&format!("/r{index}"), 200, b"x", 0);
        }
        // A child stream's page holds the files of one parent record: often a single file.
        let run = Run::new(json!({"concurrency": 2}));
        let provider = Counting::default();
        for index in 0..5 {
            let mut records = vec![record(&format!("r{index}"))];
            run.page(&provider, &mut records, &mut host.clone())
                .unwrap();
            assert_eq!(status_of(&records[0]), "stored");
        }
        assert_eq!(*provider.opened.lock().unwrap(), 1, "forkable {forkable}");
        assert_eq!(provider.memory.creates(), 5);
    }
}

#[test]
fn a_wider_page_opens_only_the_sinks_the_run_does_not_hold_yet() {
    let host = Host::new(true);
    for index in 0..6 {
        host.serve(&format!("/r{index}"), 200, b"x", 0);
    }
    let run = Run::new(json!({"concurrency": 3}));
    let provider = Counting::default();
    run.page(&provider, &mut [record("r0")], &mut host.clone())
        .unwrap();
    let mut wide = ["r1", "r2", "r3", "r4"].map(record).to_vec();
    run.page(&provider, &mut wide, &mut host.clone()).unwrap();
    run.page(&provider, &mut [record("r5")], &mut host.clone())
        .unwrap();
    assert_eq!(*provider.opened.lock().unwrap(), 3);
    assert_eq!(provider.memory.creates(), 6);
}

#[test]
fn a_sink_that_failed_is_not_used_again() {
    let host = Host::new(false);
    host.serve("/r1", 200, b"x", 0);
    host.serve("/r2", 200, b"x", 0);
    let run = Run::new(json!({}));
    let failing = Counting {
        memory: Memory::failing_seal(),
        ..Counting::default()
    };
    assert!(
        run.page(&failing, &mut [record("r1")], &mut host.clone())
            .is_err()
    );
    assert!(
        run.page(&failing, &mut [record("r2")], &mut host.clone())
            .is_err()
    );
    assert_eq!(*failing.opened.lock().unwrap(), 2);
}

#[test]
fn object_names_are_checked_per_segment() {
    assert!(valid_object_name("raw/c/_files/s/a/b.opus"));
    assert!(valid_object_name("raw/c/_files/s/a_b-c.d"));
    for bad in [
        "raw/c/_files/s/",
        "raw/c/_files/s/../x",
        "raw/c/_files/s/./x",
        "raw/c/_files/s//x",
        "raw/c/_files/s/a b",
        "raw/c/_files/s/é",
        "raw/c/_files/s/a?b",
    ] {
        assert!(!valid_object_name(bad), "{bad}");
    }
    let long = format!("raw/c/_files/s/{}", "a".repeat(MAX_FILE_NAME_BYTES + 1));
    assert!(!valid_object_name(&long));
    let longest = format!("raw/c/_files/s/{}", "a".repeat(MAX_FILE_NAME_BYTES));
    assert!(valid_object_name(&longest));
}

#[test]
fn the_report_merges_counts_and_bytes() {
    let mut total = FileStreamReport::default();
    let one = FileStreamReport {
        counts: BTreeMap::from([("stored", 2), ("failed", 1)]),
        stored_bytes: 10,
    };
    total.merge(&one);
    total.merge(&one);
    assert_eq!(total.count(FileStatus::Stored), 4);
    assert_eq!(total.count(FileStatus::Failed), 2);
    assert_eq!(total.count(FileStatus::Missing), 0);
    assert_eq!(total.stored_bytes, 20);
}

#[test]
fn the_calling_thread_keeps_the_lease_alive_while_a_file_downloads() {
    let host = Host::new(true);
    host.serve("/r1", 200, b"x", 400);
    let run = Run::new(json!({}));
    let beats = std::sync::atomic::AtomicUsize::new(0);
    let mut heartbeat = || {
        beats.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    let mut records = vec![record("r1")];
    run.page_with(
        &Memory::default(),
        &mut records,
        &mut host.clone(),
        None,
        &mut heartbeat,
    )
    .unwrap();
    assert_eq!(status_of(&records[0]), "stored");
    let beats = beats.load(Ordering::SeqCst);
    // The heartbeat runs on the calling thread while the download goes on, so it runs more than
    // once. A larger count depends on the runner's speed: a loaded macOS runner gave 3.
    assert!(
        beats >= 2,
        "a 400 ms download is watched more than once: {beats}"
    );
}

#[test]
fn a_failed_heartbeat_ends_the_page_with_its_error_and_stops_the_downloads() {
    let host = Host::new(true);
    for index in 0..8 {
        host.serve(&format!("/r{index}"), 200, b"x", 150);
    }
    let run = Run::new(json!({}));
    let mut beats = 0;
    let mut heartbeat = || {
        beats += 1;
        if beats > 1 {
            Err(ExecutionError::Lease)
        } else {
            Ok(())
        }
    };
    let mut records = (0..8).map(|i| record(&format!("r{i}"))).collect::<Vec<_>>();
    let error = run
        .page_with(
            &Memory::default(),
            &mut records,
            &mut host.clone(),
            None,
            &mut heartbeat,
        )
        .unwrap_err();
    assert_eq!(error, ExecutionError::Lease);
    assert!(host.requests().len() < 8, "{:?}", host.requests());
}

#[test]
fn a_cancelled_run_starts_no_download() {
    struct Cancelled;
    impl crate::execution::CancellationPort for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
        fn fork_for_worker(&self) -> Option<Box<dyn crate::execution::CancellationPort + Send>> {
            Some(Box::new(Self))
        }
    }
    let host = Host::new(true);
    host.serve("/r1", 200, b"x", 0);
    let run = Run::new(json!({"concurrency": 2}));
    let error = run
        .page_with(
            &Memory::default(),
            &mut [record("r1")],
            &mut host.clone(),
            Some(&Cancelled),
            &mut || Ok(()),
        )
        .unwrap_err();
    assert_eq!(error, ExecutionError::Cancelled);
    assert!(host.requests().is_empty());
}

#[test]
fn the_run_never_stores_more_than_max_run_bytes_whatever_the_concurrency() {
    let host = Host::new(true);
    for index in 0..8 {
        host.serve(&format!("/r{index}"), 200, &[3_u8; 40], 20);
    }
    // 100 bytes for the run, up to 60 per file: two files of 40 bytes fit, three do not.
    let run = Run::new(json!({"concurrency": 4, "max_run_bytes": 100, "max_file_bytes": 60}));
    let mut records = (0..8).map(|i| record(&format!("r{i}"))).collect::<Vec<_>>();
    let report = run
        .page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    assert!(report.stored_bytes <= 100, "{}", report.stored_bytes);
    assert!(report.count(FileStatus::Stored) >= 1);
    assert_eq!(
        report.count(FileStatus::Stored) + report.count(FileStatus::Deferred),
        8
    );
    let deferred = records
        .iter()
        .filter(|record| status_of(record) == "deferred")
        .collect::<Vec<_>>();
    assert!(!deferred.is_empty());
    assert!(
        deferred
            .iter()
            .all(|record| reason_of(record) == Some("run_bytes"))
    );
}

#[test]
fn the_extension_and_the_content_type_come_from_the_manifest_and_the_config_not_the_stage() {
    let host = Host::new(false);
    host.serve_as("/r1", "audio/webm", 200, b"webm-bytes", 0);
    host.serve_as("/r2", "audio/ogg", 200, b"ogg-bytes", 0);
    host.serve_as("/r3", "video/webm", 200, b"not-audio", 0);
    let landing = landing_named(
        json!({"content_types": ["audio/webm", "audio/ogg"]}),
        "{{ record.surveyId }}/{{ record.id }}.{{ record.ext }}",
    );
    let run = Run::with_landing(landing);
    let mut records = ["r1", "r2", "r3"]
        .into_iter()
        .zip(["webm", "ogg", "webm"])
        .map(|(id, ext)| {
            let mut record = record(id);
            record["ext"] = json!(ext);
            record
        })
        .collect::<Vec<_>>();
    let memory = Memory::default();
    run.page(&memory, &mut records, &mut host.clone()).unwrap();
    assert_eq!(
        memory.names(),
        [
            format!("raw/{PIPELINE}/_files/memo_files/c1/r1.webm"),
            format!("raw/{PIPELINE}/_files/memo_files/c1/r2.ogg"),
        ]
    );
    assert_eq!(records[0]["_runnel_file_content_type"], "audio/webm");
    assert_eq!(records[1]["_runnel_file_content_type"], "audio/ogg");
    assert_eq!(status_of(&records[2]), "skipped");
    assert_eq!(reason_of(&records[2]), Some("content_type"));
}

#[test]
fn a_file_not_ready_is_deferred_in_its_row_and_asked_for_again_by_the_next_run() {
    let host = Host::new(false);
    host.serve("/r1", 202, b"", 0);
    let memory = Memory::default();
    let mut records = vec![record("r1")];
    let first = Run::new(json!({}));
    let report = first
        .page(&memory, &mut records, &mut host.clone())
        .unwrap();
    assert_eq!(report.count(FileStatus::Deferred), 1);
    assert_eq!(status_of(&records[0]), "deferred");
    assert_eq!(reason_of(&records[0]), Some("not_ready"));
    assert_eq!(records[0]["_runnel_file_http_status"], 202);
    assert_eq!(records[0]["_runnel_file_path"], Value::Null);
    assert!(memory.names().is_empty());
    // The file is ready by the next run, which finds the record again and stores it.
    host.serve("/r1", 200, b"ready", 0);
    let second = Run::new(json!({}));
    let mut again = vec![record("r1")];
    second.page(&memory, &mut again, &mut host.clone()).unwrap();
    assert_eq!(status_of(&again[0]), "stored");
}

fn stored_without_digest(name: &str, bytes: usize) -> Memory {
    Memory(Arc::new(Store {
        objects: Mutex::new(BTreeMap::from([(
            name.to_owned(),
            Stored {
                bytes: vec![7; bytes],
                sha256: None,
                generation: 3,
            },
        )])),
        ..Store::default()
    }))
}

#[test]
fn under_size_match_an_existing_object_over_the_cap_stops_the_page_with_its_code_and_key() {
    let host = Host::new(false);
    let memory = stored_without_digest(&object_name("r1"), 2000);
    let run = Run::new(json!({"max_file_bytes": 1000}));
    let mut records = vec![record("r1")];
    let error = run
        .page(&memory, &mut records, &mut host.clone())
        .unwrap_err();
    assert_eq!(
        error,
        ExecutionError::FileLanding(crate::execution::FileLandingFault {
            code: crate::file_download::CODE_EXISTING_SIZE_MISMATCH,
            key: Some("example/c1/r1.opus".into()),
            reason: "stored_over_max_file_bytes",
        })
    );
    assert_eq!(
        error.to_string(),
        "RNL-FILES-EXISTING-SIZE-MISMATCH: key=example/c1/r1.opus reason=stored_over_max_file_bytes"
    );
    assert!(
        host.requests().is_empty(),
        "no media request for an existing object"
    );
    assert_eq!(memory.creates(), 0);
}

#[test]
fn under_any_the_same_object_is_reused_with_its_stored_size_and_no_media_request() {
    let host = Host::new(false);
    let body = vec![7_u8; 2000];
    let memory = stored_without_digest(&object_name("r1"), 2000);
    let run = Run::new(json!({"max_file_bytes": 1000, "reuse_existing": "any"}));
    let mut records = vec![record("r1")];
    let report = run.page(&memory, &mut records, &mut host.clone()).unwrap();
    assert_eq!(report.count(FileStatus::Reused), 1);
    assert_eq!(report.stored_bytes, 0, "a reused file wrote no bytes");
    let row = &records[0];
    assert_eq!(status_of(row), "reused");
    assert_eq!(row["_runnel_file_bytes"], 2000);
    assert_eq!(row["_runnel_file_sha256"], crate::digest::sha256_hex(&body));
    assert_eq!(row["_runnel_file_path"], uri(&object_name("r1")));
    assert!(
        host.requests().is_empty(),
        "no media request for an existing object"
    );
    assert_eq!(memory.creates(), 0);
}

/// The URL of a record built from its `path` field, under the allowed origin.
const TEMPLATE_PATH: &str = "https://files.example.com/files/{{ record.path }}";
/// The URL of a record built from its `id` field, under the allowed origin.
const TEMPLATE_ID: &str = "https://files.example.com/files/{{ record.id }}";

/// A landing whose requester is `url` (a template, or `{{ download_target }}` read from the record's
/// `url` field), with the requester fields `extra`, and whose authenticator (when given) is
/// compiled from `pipeline`.
fn landing_with(
    url: &str,
    extra: Value,
    authenticator: Option<Value>,
    pipeline: Value,
) -> FileLanding {
    let mut requester = json!({"type": "Request", "url_base": url, "http_method": "GET"});
    for (key, value) in extra.as_object().unwrap() {
        requester[key] = value.clone();
    }
    if let Some(auth) = authenticator {
        requester["request_auth"] = auth;
    }
    let mut uploader = json!({
        "type": "FileUploader",
        "request": requester,
        "filename_extractor": NAME_TEMPLATE
    });
    if url == "{{ download_target }}" {
        uploader["download_target_extractor"] =
            json!({"type": "PathExtractor", "field_path": ["url"]});
    }
    let uploader = FileUploader::parse(&uploader, "/streams/0/file_uploader").unwrap();
    let credential = uploader
        .authenticator
        .as_ref()
        .map(|auth| crate::execution::compile_file_credential(auth, &pipeline).unwrap());
    let config = FilesConfig::parse(&files_block(json!({})), "/streams/0/files").unwrap();
    let stream = StreamFiles::new(
        "memo_files",
        config,
        uploader,
        InsecureHttpHosts::none(),
        credential,
    )
    .unwrap();
    FileLanding::new(PIPELINE, BTreeMap::from([(0, stream)]))
}

#[test]
fn a_templated_url_stays_at_the_allowed_origin_whatever_the_record_holds() {
    let steering = [
        "a.opus",
        "https://evil.example.net/x",
        "//evil.example.net/x",
        "../../../x@evil.example.net",
        "%2F%2Fevil.example.net/x",
    ];
    let host = Host::new(false);
    let memory = Memory::default();
    let run = Run::with_landing(landing_with(TEMPLATE_PATH, json!({}), None, json!({})));
    for (index, path) in steering.iter().enumerate() {
        let mut record = record(&format!("r{index}"));
        record["path"] = json!(path);
        let mut records = vec![record];
        run.page(&memory, &mut records, &mut host.clone()).unwrap();
    }
    let sent = host.sent();
    assert_eq!(sent.len(), steering.len());
    for (url, headers) in &sent {
        assert!(url.starts_with(&format!("{ORIGIN}/")), "{url}");
        assert!(headers.is_empty(), "{url}");
    }
}

#[test]
fn query_parameters_from_the_record_are_encoded_into_the_url() {
    let host = Host::new(false);
    let memory = Memory::default();
    let extra = json!({"request_parameters": {"q": "{{ record.path }}"}});
    let run = Run::with_landing(landing_with(TEMPLATE_ID, extra, None, json!({})));
    host.serve("/files/r1", 200, b"body", 0);
    let mut record = record("r1");
    record["path"] = json!("a&b=c");
    let mut records = vec![record];
    run.page(&memory, &mut records, &mut host.clone()).unwrap();
    let sent = host.sent();
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].0.ends_with("/files/r1?q=a%26b%3Dc"),
        "{}",
        sent[0].0
    );
}

#[test]
fn a_static_credential_goes_only_to_the_allowed_origin_and_never_into_a_row() {
    // The token is a secret of the pipeline; its value reaches the run through the run's config.
    let pipeline = json!({"secrets": {"token": "projects/p/secrets/t/versions/1"}});
    let bearer = json!({"type": "BearerAuth", "api_token": "{{ config['token'] }}"});
    let host = Host::new(false);
    let memory = Memory::default();
    let run = Run::with_landing(landing_with(
        "{{ download_target }}",
        json!({}),
        Some(bearer),
        pipeline,
    ));
    host.serve("/r1", 200, b"body", 0);
    let mut records = vec![
        {
            let mut record = record("r1");
            record["url"] = json!(format!("{ORIGIN}/r1"));
            record
        },
        {
            let mut record = record("r2");
            record["url"] = json!("https://evil.example.net/r2");
            record
        },
    ];
    let report = run.page(&memory, &mut records, &mut host.clone()).unwrap();
    assert_eq!(report.count(FileStatus::Stored), 1);
    assert_eq!(report.count(FileStatus::Skipped), 1);
    let sent = host.sent();
    assert_eq!(sent.len(), 1, "the other origin is never called");
    assert_eq!(sent[0].1["Authorization"], "Bearer CANARY-TOKEN");
    assert_eq!(reason_of(&records[1]), Some("origin_refused"));
    for row in &records {
        assert!(!row.to_string().contains("CANARY-TOKEN"));
    }
}

/// A stream whose `file_uploader` lists its files: each element of `files` is one file, and the
/// filename reads the element.
fn listed_landing(edits: Value) -> FileLanding {
    let config = FilesConfig::parse(&files_block(edits), "/streams/0/files").unwrap();
    let uploader = FileUploader::parse(
        &json!({
            "type": "FileUploader",
            "request": {"type": "Request", "url_base": "{{ download_target }}", "http_method": "GET"},
            "list_extractor": {"type": "PathExtractor", "field_path": ["files"]},
            "download_target_extractor": {"type": "PathExtractor", "field_path": ["url"]},
            "filename_extractor": "{{ record.id }}.opus"
        }),
        "/streams/0/file_uploader",
    )
    .unwrap();
    let stream = StreamFiles::new(
        "memo_files",
        config,
        uploader,
        InsecureHttpHosts::none(),
        None,
    )
    .unwrap();
    FileLanding::new(PIPELINE, BTreeMap::from([(0, stream)]))
}

/// A listed element: its own id names its object, and its URL is a signed link on the origin.
fn element(id: &str) -> Value {
    json!({"id": id, "url": format!("{ORIGIN}/{id}?sig=secret-token")})
}

fn listed_object(id: &str) -> String {
    format!("raw/{PIPELINE}/_files/memo_files/{id}.opus")
}

fn list_of_row(record: &Value) -> Vec<Value> {
    let text = record["_runnel_files"]
        .as_str()
        .expect("a JSON array as text");
    serde_json::from_str::<Value>(text)
        .unwrap()
        .as_array()
        .unwrap()
        .clone()
}

#[test]
fn a_failed_file_is_a_status_in_its_own_element_and_the_record_and_its_other_files_land() {
    // The rule: a file that does not land is a status in its element. The record and the files
    // after it still land, and the row keeps one element per file in list order.
    let host = Host::new(false);
    let memory = Memory::default();
    host.serve("/r1-0", 200, b"first", 0);
    host.serve("/r1-2", 200, b"third", 0);
    let run = Run::with_landing(listed_landing(json!({})));
    let mut records = vec![json!({
        "id": "r1",
        "files": [element("r1-0"), element("r1-1"), element("r1-2")]
    })];
    let report = run.page(&memory, &mut records, &mut host.clone()).unwrap();
    let files = list_of_row(&records[0]);
    assert_eq!(files.len(), 3);
    assert_eq!(files[0]["status"], "stored");
    assert_eq!(files[0]["path"], uri(&listed_object("r1-0")));
    assert_eq!(files[1]["status"], "missing");
    assert_eq!(files[1]["reason"], "not_found");
    assert_eq!(files[1]["path"], Value::Null);
    assert_eq!(files[2]["status"], "stored");
    assert_eq!(files[2]["path"], uri(&listed_object("r1-2")));
    assert_eq!(report.count(FileStatus::Stored), 2);
    assert_eq!(report.count(FileStatus::Missing), 1);
    assert_eq!(
        memory.names(),
        [listed_object("r1-0"), listed_object("r1-2")]
    );
    // A listed row has no single-file columns, and no URL reaches the list.
    assert!(records[0].get("_runnel_file_status").is_none());
    assert!(
        !records[0]["_runnel_files"]
            .to_string()
            .contains("secret-token")
    );
}

#[test]
fn a_listed_record_with_no_list_or_an_empty_one_lands_a_null_column_and_asks_nothing() {
    let host = Host::new(false);
    let memory = Memory::default();
    let run = Run::with_landing(listed_landing(json!({})));
    let mut records = vec![json!({"id": "r1"}), json!({"id": "r2", "files": []})];
    let report = run.page(&memory, &mut records, &mut host.clone()).unwrap();
    assert!(
        records
            .iter()
            .all(|record| record["_runnel_files"].is_null())
    );
    assert!(host.requests().is_empty());
    assert_eq!(report.count(FileStatus::Stored), 0);
}

#[test]
fn the_jobs_and_outcomes_of_a_page_are_charged_to_the_run_budget_before_any_download() {
    let host = Host::new(false);
    let memory = Memory::default();
    let landing = listed_landing(json!({"max_files_per_run": 1000}));
    // Room for the downloads' buffers and a few jobs, not for two hundred.
    let room = landing.reserve_bytes() + 64 * 1024;
    let mut run = Run::with_landing(landing);
    run.memory = MemoryBudget::new(room);
    let many = |name: &str| {
        let files = (0..100)
            .map(|index| element(&format!("{name}-{index}")))
            .collect::<Vec<_>>();
        json!({"id": name, "files": files})
    };
    let mut records = vec![many("a"), many("b")];
    let Err(error) = run.page(&memory, &mut records, &mut host.clone()) else {
        panic!("two hundred files must not fit the budget");
    };
    assert!(matches!(error, ExecutionError::Budget), "{error:?}");
    assert!(host.requests().is_empty());
    // What the refused page charged is returned: only the downloads' reservation stays.
    assert_eq!(run.memory.used(), run.landing.reserve_bytes());
    // The same budget holds a page of a few files, and the page's columns stay charged.
    let mut small = vec![json!({"id": "c", "files": [element("c-0")]})];
    host.serve("/c-0", 200, b"body", 0);
    let page = PageLanding {
        landing: &run.landing,
        state: &run.state,
        provider: &memory,
        memory: &run.memory,
        config: &config(),
        now: chrono::Utc::now(),
        deadline: None,
    };
    let mut pages = PageRun::start(&page, 0, &small).unwrap().unwrap();
    pages
        .run(
            &page,
            &mut host.clone(),
            Control {
                cancellation: None,
                heartbeat: &mut || Ok(()),
            },
            None,
            None,
        )
        .unwrap();
    let landed = pages.finish().unwrap();
    attach_columns(&mut small, landed.columns);
    let held = landed.held.expect("the page's charge goes to the caller");
    assert!(held.bytes() > 0);
    assert_eq!(
        run.memory.used(),
        run.landing.reserve_bytes() + held.bytes()
    );
}

#[test]
fn a_list_over_max_files_per_run_is_a_diagnostic_and_no_file_of_the_page_is_downloaded() {
    let host = Host::new(false);
    let memory = Memory::default();
    let run = Run::with_landing(listed_landing(json!({"max_files_per_run": 2})));
    let mut records = vec![json!({
        "id": "r1",
        "files": [element("r1-0"), element("r1-1"), element("r1-2")]
    })];
    let Err(error) = run.page(&memory, &mut records, &mut host.clone()) else {
        panic!("a list longer than max_files_per_run must fail the page");
    };
    assert!(
        matches!(&error, ExecutionError::FileLanding(fault) if fault.code == CODE_LIST_LIMIT),
        "{error:?}"
    );
    assert!(host.requests().is_empty());
}

#[test]
fn a_listed_stream_adds_one_column_and_a_single_file_stream_adds_eight() {
    let listed = column_properties(true);
    assert_eq!(
        listed.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        [crate::mapping::file_columns::FILE_LIST_COLUMN]
    );
    assert_eq!(column_properties(false).len(), 8);
}

#[test]
fn a_row_names_one_state_per_listed_file_and_none_for_a_null_list() {
    let listed = json!({
        "_runnel_files": "[{\"status\":\"stored\",\"reason\":null},{\"status\":\"skipped\",\"reason\":\"no_url\"}]"
    });
    let states = file_states(listed.as_object().unwrap());
    assert_eq!(
        states,
        [
            ("stored".to_owned(), None),
            ("skipped".to_owned(), Some("no_url".to_owned())),
        ]
    );
    let none = json!({"_runnel_files": null});
    assert!(file_states(none.as_object().unwrap()).is_empty());
}

/// A stream that inherits a token: the tests pass its tokens in, as the run passes the requester's.
fn token_landing() -> FileLanding {
    let config = FilesConfig::parse(&files_block(json!({})), "/streams/0/files").unwrap();
    let stream = StreamFiles::new(
        "memo_files",
        config,
        uploader(NAME_TEMPLATE),
        InsecureHttpHosts::none(),
        Some(FileCredential::supplied_for_tests()),
    )
    .unwrap();
    FileLanding::new(PIPELINE, BTreeMap::from([(0, stream)]))
}

/// The page's files in passes, as the run lands them: the first pass with the first token, then one
/// retry with the next token for the files a 401 left unanswered, while there is one.
fn land_in_passes(
    run: &Run,
    provider: &dyn FileSinkProvider,
    records: &mut [Value],
    http: &mut dyn HttpPort,
    tokens: &[&str],
) -> Result<FileStreamReport> {
    let config = config();
    let page = PageLanding {
        landing: &run.landing,
        state: &run.state,
        provider,
        memory: &run.memory,
        config: &config,
        now: chrono::Utc::now(),
        deadline: None,
    };
    let Some(mut pages) = PageRun::start(&page, 0, records)? else {
        panic!("the stream lands files");
    };
    let mut retry: Vec<usize> = Vec::new();
    for (pass, token) in tokens.iter().enumerate() {
        let only = (pass > 0).then_some(retry.as_slice());
        pages.run(
            &page,
            http,
            Control {
                cancellation: None,
                heartbeat: &mut || Ok(()),
            },
            Some(*token),
            only,
        )?;
        retry = pages.unauthorized();
        if retry.is_empty() {
            break;
        }
    }
    let landed = pages.finish()?;
    attach_columns(records, landed.columns);
    Ok(landed.report)
}

#[test]
fn a_401_on_the_run_token_refreshes_once_and_the_file_lands_on_the_new_token() {
    let host = Host::new(false);
    let memory = Memory::default();
    host.serve("/r1", 200, b"body", 0);
    host.reject("Bearer CANARY-STALE");
    let run = Run::with_landing(token_landing());
    let mut records = vec![record("r1")];
    let report = land_in_passes(
        &run,
        &memory,
        &mut records,
        &mut host.clone(),
        &["CANARY-STALE", "CANARY-FRESH"],
    )
    .unwrap();
    assert_eq!(report.count(FileStatus::Stored), 1);
    assert_eq!(status_of(&records[0]), "stored");
    // One 401 on the first token, then one retry on the refreshed one: two requests, no more.
    let sent = host.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].1["Authorization"], "Bearer CANARY-STALE");
    assert_eq!(sent[1].1["Authorization"], "Bearer CANARY-FRESH");
    assert_eq!(memory.names(), [object_name("r1")]);
}

#[test]
fn a_second_401_after_the_refresh_ends_the_file_as_auth_failed() {
    let host = Host::new(false);
    let memory = Memory::default();
    host.serve("/r1", 200, b"body", 0);
    host.reject("Bearer CANARY-STALE");
    let run = Run::with_landing(token_landing());
    let mut records = vec![record("r1")];
    let report = land_in_passes(
        &run,
        &memory,
        &mut records,
        &mut host.clone(),
        &["CANARY-STALE", "CANARY-STALE"],
    )
    .unwrap();
    assert_eq!(report.count(FileStatus::AuthFailed), 1);
    assert_eq!(status_of(&records[0]), "auth_failed");
    assert_eq!(reason_of(&records[0]), Some("credentials"));
    assert_eq!(host.requests().len(), 2, "one retry at most");
    assert!(memory.names().is_empty());
}

#[test]
fn the_token_is_in_no_row_whatever_pass_sent_it() {
    let host = Host::new(false);
    let memory = Memory::default();
    host.serve("/r1", 200, b"body", 0);
    host.reject("Bearer CANARY-STALE");
    let run = Run::with_landing(token_landing());
    let mut records = vec![record("r1")];
    land_in_passes(
        &run,
        &memory,
        &mut records,
        &mut host.clone(),
        &["CANARY-STALE", "CANARY-FRESH"],
    )
    .unwrap();
    assert!(!records[0].to_string().contains("CANARY-"));
}

#[test]
fn the_failure_note_counts_the_workers_that_failed_and_keeps_the_first_error() {
    use crate::sources::failure::{note_failure, take_failure};
    let host = Host::new(true);
    for id in ["r1", "r2", "r3"] {
        host.serve(&format!("/{id}"), 200, b"payload", 0);
    }
    let run = Run::new(json!({"concurrency": 3}));
    let mut records = ["r1", "r2", "r3"].map(record).to_vec();
    let _ = take_failure();
    let error = run
        .page(&Memory::failing_seal(), &mut records, &mut host.clone())
        .unwrap_err();
    assert!(matches!(error, ExecutionError::FileLanding(_)));
    note_failure("sink", "file_land", &error);
    let noted = take_failure().expect("a note");
    // Every worker that was running failed: how many were is up to the scheduler, at least one.
    assert!((1..=3).contains(&noted.worker_errors), "{noted:?}");
    // The memory sink cannot tell a class.
    assert_eq!(noted.storage_class, None);
    assert_eq!(noted.reason, Some("sink_unavailable"));
    // The detail is the failure's own: the next note starts clean.
    note_failure("sink", "file_land", &error);
    assert_eq!(take_failure().unwrap().worker_errors, 0);
}

#[test]
fn a_page_that_lands_every_file_leaves_no_worker_error_behind() {
    use crate::sources::failure::{note_code, take_failure};
    let host = Host::new(true);
    host.serve("/r1", 200, b"payload", 0);
    let run = Run::new(json!({"concurrency": 2}));
    let mut records = vec![record("r1")];
    let _ = take_failure();
    run.page(&Memory::default(), &mut records, &mut host.clone())
        .unwrap();
    note_code("sink", "write", "RNL-EXECUTION-SINK");
    let noted = take_failure().unwrap();
    assert_eq!((noted.storage_class, noted.worker_errors), (None, 0));
}

#[test]
fn the_reservation_of_a_stream_read_by_workers_grows_with_their_number() {
    let mut pooled = landing(json!({"concurrency": 2}));
    let one = pooled.reserve_bytes();
    assert!(one > 0);
    assert!(!pooled.is_pooled());
    assert_eq!(pooled.indices(), [0]);
    pooled.set_pools(BTreeMap::from([(0, 4)]));
    assert!(pooled.is_pooled());
    assert_eq!(pooled.reserve_bytes(), one * 4);
    // A pool of one is no pool, and a stream outside the map has one worker.
    pooled.set_pools(BTreeMap::from([(0, 1)]));
    assert!(!pooled.is_pooled());
    assert_eq!(pooled.reserve_bytes(), one);
    pooled.set_pools(BTreeMap::from([(7, 4)]));
    assert_eq!(pooled.reserve_bytes(), one);
}
