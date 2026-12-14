//! Raw-file landing in a run (slice 4 of the raw-files design): a Pipeline document with a
//! `files` block runs against a fake API and a fake file host, and every record's row carries the
//! outcome of its file. The destination is a directory shared by the runs of a test, so a second
//! run meets what the first one left.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
mod common;
#[path = "../../../dev/test-fixtures/src/native.rs"]
mod native;

use common::scripted::{Rows, Secrets, Time};
use runnel_core::execution::{
    ExecutionError, FileSinkProvider, HttpPort, HttpRequest, HttpResponse, HttpStreamResponse,
    Limits, RecordSink,
};
use runnel_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const FILE_ORIGIN: &str = "https://media.example.com";
const CDN_ORIGIN: &str = "https://cdn.example.com";
const TOKEN_URL: &str = "https://auth.example.com/token";
/// The files of the fixture bundle and where each lands in a copy: the manifest keeps its place
/// under `manifests/`, and the Pipeline document is written as `pipelines/pipeline.yaml`.
const FIXTURE_FILES: [(&str, &str); 2] = [
    (
        "manifests/memos/manifest.yaml",
        "manifests/memos/manifest.yaml",
    ),
    (
        "pipelines/survey-memos-example/pipeline.yaml",
        "pipelines/pipeline.yaml",
    ),
];
static NEXT: AtomicUsize = AtomicUsize::new(0);

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/raw-files")
}

/// A copy of the fixture with the `files` block of the pipeline edited.
fn pipeline(edits: &[(&str, &str)]) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "raw-files-run-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    for (from_fixture, to_copy) in FIXTURE_FILES {
        let mut text = std::fs::read_to_string(fixture_dir().join(from_fixture)).unwrap();
        if to_copy.ends_with("pipeline.yaml") {
            for (from, to) in edits {
                assert!(text.contains(from), "no `{from}` in the fixture");
                text = text.replacen(from, to, 1);
            }
        }
        let target = dir.join(to_copy);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, text).unwrap();
        // The fixture manifest is in the Airbyte declarative format: Runnel runs its conversion.
        native::nativize(&target);
    }
    dir.join("pipelines/pipeline.yaml")
}

/// The API returns one page of records; the file host returns what `files` maps the path to.
struct World {
    records: Vec<(String, String)>,
    api_response: Option<Value>,
    files: Mutex<BTreeMap<String, (u16, Vec<u8>)>>,
    file_requests: Mutex<Vec<String>>,
    /// The token endpoint's requests so far; the Nth answers with `token-N`.
    token_requests: AtomicUsize,
    /// The `Authorization` each API request and each file request sent.
    api_authorizations: Mutex<Vec<String>>,
    file_authorizations: Mutex<Vec<String>>,
    /// The file host answers 401 to this `Authorization` value.
    stale_token: Mutex<Option<String>>,
    /// The file host redirects every download to the CDN, which answers 401 to anyone.
    redirect_to_cdn: std::sync::atomic::AtomicBool,
    cdn_authorizations: Mutex<Vec<String>>,
}

impl World {
    fn new(ids: &[&str]) -> Arc<Self> {
        let world = Arc::new(Self {
            records: ids
                .iter()
                .map(|id| ((*id).to_owned(), format!("conv-{id}")))
                .collect(),
            api_response: None,
            files: Mutex::default(),
            file_requests: Mutex::default(),
            token_requests: AtomicUsize::new(0),
            api_authorizations: Mutex::default(),
            file_authorizations: Mutex::default(),
            stale_token: Mutex::default(),
            redirect_to_cdn: std::sync::atomic::AtomicBool::new(false),
            cdn_authorizations: Mutex::default(),
        });
        for id in ids {
            world.serve(id, 200, format!("audio-bytes-{id}").as_bytes());
        }
        world
    }

    fn serve(&self, id: &str, status: u16, body: &[u8]) {
        self.files
            .lock()
            .unwrap()
            .insert(format!("/{id}"), (status, body.to_vec()));
    }

    fn requested(&self) -> Vec<String> {
        self.file_requests.lock().unwrap().clone()
    }

    fn api_page(&self) -> Value {
        if let Some(response) = &self.api_response {
            return response.clone();
        }
        json!({"entities": self.records.iter().map(|(id, survey)| json!({
            "id": id,
            "surveyId": survey,
            "memoUris": {"S": {"memoUri": format!("{FILE_ORIGIN}/{id}?X-Signature=presigned-secret")}},
        })).collect::<Vec<_>>()})
    }
}

/// The `Authorization` a request sends, whatever the case of the header name.
fn authorization(request: &HttpRequest) -> String {
    request
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .map(|(_, value)| value.clone())
        .unwrap_or_default()
}

#[derive(Clone)]
struct Network(Arc<World>);

impl HttpPort for Network {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if request.url.starts_with(TOKEN_URL) {
            let number = self.0.token_requests.fetch_add(1, Ordering::Relaxed) + 1;
            return Ok(common::scripted::reply(
                200,
                json!({"access_token": format!("token-{number}"), "expires_in": 3600}),
            ));
        }
        assert!(
            request.url.starts_with("https://api.example.com/"),
            "the API and the token endpoint are the only buffered requests: {}",
            request.url
        );
        self.0
            .api_authorizations
            .lock()
            .unwrap()
            .push(authorization(request));
        Ok(common::scripted::reply(200, self.0.api_page()))
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        if request.url.starts_with(CDN_ORIGIN) {
            self.0
                .cdn_authorizations
                .lock()
                .unwrap()
                .push(authorization(request));
            return Ok(HttpStreamResponse {
                status: 401,
                headers: BTreeMap::new(),
                body: Box::new(Cursor::new(Vec::new())),
            });
        }
        let Some(path) = request.url.strip_prefix(FILE_ORIGIN) else {
            return self
                .send(request, max_bytes, timeout)
                .map(HttpStreamResponse::buffered);
        };
        let path = path.split('?').next().unwrap_or_default().to_owned();
        self.0.file_requests.lock().unwrap().push(path.clone());
        let authorization = authorization(request);
        self.0
            .file_authorizations
            .lock()
            .unwrap()
            .push(authorization.clone());
        if self.0.redirect_to_cdn.load(Ordering::Relaxed) {
            return Ok(HttpStreamResponse {
                status: 302,
                headers: BTreeMap::from([("location".to_owned(), format!("{CDN_ORIGIN}{path}"))]),
                body: Box::new(Cursor::new(Vec::new())),
            });
        }
        let stale = self.0.stale_token.lock().unwrap().clone();
        let (status, body) = if stale.as_deref() == Some(authorization.as_str()) {
            (401, Vec::new())
        } else {
            self.0
                .files
                .lock()
                .unwrap()
                .get(&path)
                .cloned()
                .unwrap_or((404, Vec::new()))
        };
        Ok(HttpStreamResponse {
            status,
            headers: BTreeMap::from([
                ("content-type".to_owned(), "audio/ogg".to_owned()),
                ("content-length".to_owned(), body.len().to_string()),
            ]),
            body: Box::new(Cursor::new(body)),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

/// A destination directory: plain files, create-only, durable across runs of one test.
struct Directory {
    root: PathBuf,
    /// Seal fails for this many more files: the process died after the upload.
    fail_seals: Mutex<usize>,
}

impl Directory {
    fn new(case: &str) -> Arc<Self> {
        let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("raw-files-dest-{case}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        Arc::new(Self {
            root,
            fail_seals: Mutex::new(0),
        })
    }
}

struct DirectorySink(Arc<Directory>);

/// The provider: every worker gets a sink over the same directory.
struct DirectoryFiles(Arc<Directory>);

impl FileSinkProvider for DirectoryFiles {
    fn open(&self, _: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        Ok(Box::new(DirectorySink(self.0.clone())))
    }
}

impl DirectorySink {
    fn path(&self, name: &str) -> PathBuf {
        self.0.root.join(name)
    }
}

impl FileSink for DirectorySink {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        let path = self.path(name);
        let digest = std::fs::read_to_string(path.with_extension("sha256")).ok();
        Ok(std::fs::metadata(&path).ok().map(|metadata| ExistingFile {
            path: format!("test://{name}"),
            generation: Some(1),
            bytes: metadata.len(),
            sha256: digest,
            content_type: Some("audio/ogg".into()),
        }))
    }

    fn adopt(&mut self, file: &ExistingFile, _: u64) -> Result<FileObject, FileSinkError> {
        let name = file.path.strip_prefix("test://").unwrap();
        let bytes = std::fs::read(self.path(name)).map_err(|_| FileSinkError::Unavailable)?;
        let sha256 = runnel_core::digest::sha256_hex(&bytes);
        std::fs::write(self.path(name).with_extension("sha256"), &sha256).unwrap();
        Ok(FileObject {
            path: file.path.clone(),
            generation: Some(1),
            bytes: bytes.len() as u64,
            sha256,
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        let mut bytes = Vec::new();
        source
            .read_to_end(&mut bytes)
            .map_err(|_| FileSinkError::Source)?;
        let path = self.path(request.name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = std::fs::OpenOptions::new();
        let mut file = file
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|_| FileSinkError::Exists)?;
        std::io::Write::write_all(&mut file, &bytes).unwrap();
        Ok(CreatedFile {
            path: format!("test://{}", request.name),
            generation: Some(1),
        })
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        {
            let mut left = self.0.fail_seals.lock().unwrap();
            if *left > 0 {
                *left -= 1;
                return Err(FileSinkError::Unavailable);
            }
        }
        let name = created.path.strip_prefix("test://").unwrap();
        std::fs::write(self.path(name).with_extension("sha256"), sha256).unwrap();
        Ok(FileObject {
            path: created.path.clone(),
            generation: Some(1),
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }
}

/// The destination's record sink: collects rows and hands out the directory as its file sink.
struct Destination {
    rows: Rows,
    files: Arc<Directory>,
    /// The page that reaches the sink fails: the process died between the upload and the commit.
    fail_page: bool,
}

impl RecordSink for Destination {
    fn file_sinks(&self) -> Option<Arc<dyn FileSinkProvider>> {
        Some(Arc::new(DirectoryFiles(self.files.clone())))
    }

    fn page(&mut self, stream: usize, rows: &[Value]) -> Result<(), ExecutionError> {
        if self.fail_page {
            return Err(ExecutionError::Sink);
        }
        self.rows.page(stream, rows)
    }
}

/// The run's deadline must leave room for one file, as the fixture's file timeout is 300 seconds.
fn run_limits() -> Limits {
    Limits {
        elapsed: Duration::from_secs(900),
        ..Limits::default()
    }
}

struct Outcome {
    rows: Vec<Value>,
    report: Value,
}

fn run(
    path: &Path,
    world: &Arc<World>,
    files: &Arc<Directory>,
    fail_page: bool,
) -> Result<Outcome, ExecutionError> {
    common::register_objects();
    let loaded = runnel_core::load_pipeline(path, runnel_core::LoadScope::All, None)
        .unwrap_or_else(|error| panic!("{error}"));
    let mut destination = Destination {
        rows: Rows::default(),
        files: files.clone(),
        fail_page,
    };
    let outcome = loaded.plan.execute_from_state(
        &mut Network(world.clone()),
        &mut Secrets,
        &mut Time::default(),
        &mut destination,
        &run_limits(),
        BTreeMap::new(),
    )?;
    Ok(Outcome {
        rows: destination.rows.0.remove(&0).unwrap_or_default(),
        report: serde_json::to_value(&outcome.report).unwrap(),
    })
}

fn status(row: &Value) -> &str {
    row["_runnel_file_status"].as_str().unwrap()
}

#[test]
fn native_files_land_only_from_allowed_origins() {
    let path = pipeline(&[]);
    let dir = path.parent().unwrap();
    // `manifest.yaml` is the manifest the Pipeline names; any other name is beside the Pipeline.
    let write = |name: &str, value: Value| {
        let target = match name {
            "manifest.yaml" => dir.join("../manifests/memos/manifest.yaml"),
            name => dir.join(name),
        };
        std::fs::write(target, serde_json::to_vec(&value).unwrap()).unwrap();
    };
    write(
        "manifest.yaml",
        json!({
            "api_version": "runnel/v1", "kind": "manifest",
            "id": "artifact-api", "version": "0.1.0", "base_url": "https://api.example.com/",
            "streams": [{
                "name": "artifacts", "path": "artifacts", "records_path": ["items"],
                "schema": {"type": "object", "properties": {"id": {"type": "string"}}},
                "files": {"url_path": ["file", "url"], "filename": "{{ record.id }}.bin"}
            }]
        }),
    );
    write(
        "pipeline.yaml",
        json!({
            "api_version": "runnel/v1", "kind": "pipeline", "id": "artifacts",
            "source": {"manifest": "memos"},
            "destination": {"manifest": "gcs", "config": {"bucket": "replace-with-your-bucket", "format": "parquet"}},
            "streams": [{
                "name": "artifacts", "sync_mode": "full_refresh",
                // The run holds `max_file_bytes` for every file in flight, and two workers start
                // both records at once: with `max_run_bytes` equal to `max_file_bytes` the one
                // that starts second is deferred, whichever it is. The room for two keeps this
                // test about origins.
                "files": {
                    "allowed_origins": [FILE_ORIGIN], "content_types": ["audio/ogg"],
                    "max_file_bytes": 1000, "max_run_bytes": 2000, "max_files_per_run": 10
                }
            }],
            "output": {"write_mode": "overwrite"}
        }),
    );
    let mut world = World::new(&[]);
    Arc::get_mut(&mut world).unwrap().api_response = Some(json!({
        "items": [
            {"id": "a1", "file": {"url": format!("{FILE_ORIGIN}/a1")}},
            {"id": "a2", "file": {"url": "https://unlisted.example.com/a2"}}
        ]
    }));
    world.serve("a1", 200, b"artifact");

    let files = Directory::new("native-lands");
    let outcome = run(&path, &world, &files, false).unwrap();
    assert_eq!(outcome.rows.len(), 2);
    assert_eq!(status(&outcome.rows[0]), "stored");
    assert_eq!(outcome.rows[0]["_runnel_file_bytes"], 8);
    assert_eq!(status(&outcome.rows[1]), "skipped");
    assert_eq!(world.requested(), ["/a1"]);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_lands_each_file_and_its_row_carries_the_outcome() {
    let (world, files) = (World::new(&["r1", "r2", "r3"]), Directory::new("lands"));
    let outcome = run(&pipeline(&[]), &world, &files, false).unwrap();
    assert_eq!(outcome.rows.len(), 3);
    for (row, id) in outcome.rows.iter().zip(["r1", "r2", "r3"]) {
        assert_eq!(row["id"], id, "record order is kept");
        assert_eq!(status(row), "stored");
        assert_eq!(
            row["_runnel_file_path"],
            format!(
                "test://raw/survey-memos-example/_files/memo_files/example/conv-{id}/{id}.opus"
            )
        );
        let body = format!("audio-bytes-{id}");
        assert_eq!(row["_runnel_file_bytes"], body.len());
        assert_eq!(
            row["_runnel_file_sha256"],
            runnel_core::digest::sha256_hex(body.as_bytes())
        );
        assert_eq!(row["_runnel_file_content_type"], "audio/ogg");
        assert_eq!(row["_runnel_file_generation"], 1);
        assert_eq!(row["_runnel_file_reason"], Value::Null);
        // The raw payload is the record as the source sent it: the presigned URL is still in it, and
        // the file columns are not. The URL never lands in a file column.
        let payload = row["_runnel_data_json"]
            .as_str()
            .expect("the undeclared fields stay in the payload");
        assert!(payload.contains("presigned-secret"), "{payload}");
        assert!(!payload.contains("_runnel_file_"), "{payload}");
        for (name, value) in row.as_object().unwrap() {
            if name.starts_with("_runnel_file_") {
                assert!(!value.to_string().contains("presigned-secret"), "{name}");
            }
        }
    }
    assert_eq!(
        std::fs::read(
            files
                .root
                .join("raw/survey-memos-example/_files/memo_files/example/conv-r2/r2.opus")
        )
        .unwrap(),
        b"audio-bytes-r2"
    );
    // The outcome counts files by status and the bytes stored, for the stream.
    let counts = &outcome.report["files"]["0"];
    assert_eq!(counts["counts"]["stored"], 3);
    assert_eq!(counts["stored_bytes"], 3 * "audio-bytes-r1".len());
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_killed_between_the_upload_and_the_commit_finds_its_files_reused() {
    let (world, files) = (World::new(&["r1", "r2"]), Directory::new("killed"));
    let path = pipeline(&[]);
    // Every file is uploaded and sealed, then the page fails before it reaches the destination: the
    // pointer never moves.
    let error = run(&path, &world, &files, true)
        .err()
        .expect("the run fails");
    assert_eq!(error, ExecutionError::Sink);
    let mut requested = world.requested();
    requested.sort();
    assert_eq!(requested, ["/r1", "/r2"]);
    // The rerun reads the same records. The files exist, so it calls the file host no more.
    let rerun = run(&path, &world, &files, false).unwrap();
    assert_eq!(
        world.requested().len(),
        2,
        "no source call for a reused file"
    );
    assert!(rerun.rows.iter().all(|row| status(row) == "reused"));
    assert_eq!(rerun.report["files"]["0"]["counts"]["reused"], 2);
    assert_eq!(rerun.report["files"]["0"]["stored_bytes"], 0);
    assert_eq!(rerun.rows[0]["_runnel_file_http_status"], Value::Null);
    assert_eq!(
        rerun.rows[0]["_runnel_file_sha256"],
        runnel_core::digest::sha256_hex(b"audio-bytes-r1")
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_file_without_a_digest_after_a_crash_is_hashed_and_reused_without_a_source_call() {
    let (world, files) = (World::new(&["r1"]), Directory::new("unsealed"));
    let path = pipeline(&[]);
    *files.fail_seals.lock().unwrap() = 1;
    let error = run(&path, &world, &files, false)
        .err()
        .expect("seal failed");
    assert_eq!(
        error,
        ExecutionError::FileLanding(runnel_core::execution::FileLandingFault {
            code: runnel_core::file_download::CODE_WRITE_FAILED,
            key: Some("example/conv-r1/r1.opus".into()),
            reason: "sink_unavailable",
        })
    );
    let rerun = run(&path, &world, &files, false).unwrap();
    assert_eq!(status(&rerun.rows[0]), "reused");
    assert_eq!(world.requested().len(), 1);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_missing_file_is_a_status_in_its_row_and_the_run_still_succeeds() {
    let (world, files) = (World::new(&["r1", "r2"]), Directory::new("missing"));
    world.serve("r2", 404, b"");
    let outcome = run(&pipeline(&[]), &world, &files, false).unwrap();
    assert_eq!(status(&outcome.rows[0]), "stored");
    assert_eq!(status(&outcome.rows[1]), "missing");
    assert_eq!(outcome.rows[1]["_runnel_file_reason"], "not_found");
    assert_eq!(outcome.rows[1]["_runnel_file_http_status"], 404);
    assert_eq!(outcome.rows[1]["_runnel_file_path"], Value::Null);
    assert_eq!(outcome.report["files"]["0"]["counts"]["missing"], 1);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn the_caps_of_the_pipeline_defer_the_files_past_them() {
    let (world, files) = (World::new(&["r1", "r2", "r3"]), Directory::new("caps"));
    let path = pipeline(&[
        ("max_files_per_run: 2000", "max_files_per_run: 2"),
        ("concurrency: 2", "concurrency: 1"),
    ]);
    let outcome = run(&path, &world, &files, false).unwrap();
    assert_eq!(
        outcome.rows.iter().map(status).collect::<Vec<_>>(),
        ["stored", "stored", "deferred"]
    );
    assert_eq!(outcome.rows[2]["_runnel_file_reason"], "file_count");
    let (world, files) = (World::new(&["r1", "r2"]), Directory::new("run-bytes"));
    let path = pipeline(&[
        ("max_file_bytes: 268435456", "max_file_bytes: 14"),
        ("max_run_bytes: 4294967296", "max_run_bytes: 14"),
        ("concurrency: 2", "concurrency: 1"),
    ]);
    let outcome = run(&path, &world, &files, false).unwrap();
    assert_eq!(
        outcome.rows.iter().map(status).collect::<Vec<_>>(),
        ["stored", "deferred"]
    );
    assert_eq!(outcome.rows[1]["_runnel_file_reason"], "run_bytes");
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_destination_that_cannot_hold_files_fails_the_run_before_any_download() {
    struct Bare(Rows);
    impl RecordSink for Bare {
        fn page(&mut self, stream: usize, rows: &[Value]) -> Result<(), ExecutionError> {
            self.0.page(stream, rows)
        }
    }
    common::register_objects();
    let world = World::new(&["r1"]);
    let loaded =
        runnel_core::load_pipeline(&pipeline(&[]), runnel_core::LoadScope::All, None).unwrap();
    let error = loaded
        .plan
        .execute_from_state(
            &mut Network(world.clone()),
            &mut Secrets,
            &mut Time::default(),
            &mut Bare(Rows::default()),
            &run_limits(),
            BTreeMap::new(),
        )
        .err()
        .expect("no file sink");
    assert_eq!(error, ExecutionError::Configuration);
    assert!(world.requested().is_empty());
}

#[cfg(feature = "airbyte-import")]
#[test]
fn the_stage_adds_the_file_columns_to_the_output_schema_of_its_stream_only() {
    common::register_objects();
    let loaded =
        runnel_core::load_pipeline(&pipeline(&[]), runnel_core::LoadScope::All, None).unwrap();
    let mapper = loaded.plan.mapper_of(0).expect("a mapper");
    let schema = mapper.format_schema();
    for column in runnel_core::mapping::file_columns::FILE_COLUMNS {
        assert!(schema["properties"][column].is_object(), "{column}");
    }
    assert!(schema["properties"]["id"].is_object());
}

/// A pipeline whose manifest signs in with OAuth client credentials, and whose files take the
/// stream's own token (`auth: inherit`). Returns the pipeline and the world that serves it.
fn inheriting_pipeline(case: &str) -> (PathBuf, Arc<World>, Arc<Directory>) {
    let path = pipeline(&[]);
    let dir = path.parent().unwrap();
    // `manifest.yaml` is the manifest the Pipeline names; any other name is beside the Pipeline.
    let write = |name: &str, value: Value| {
        let target = match name {
            "manifest.yaml" => dir.join("../manifests/memos/manifest.yaml"),
            name => dir.join(name),
        };
        std::fs::write(target, serde_json::to_vec(&value).unwrap()).unwrap();
    };
    write(
        "manifest.yaml",
        json!({
            "api_version": "runnel/v1", "kind": "manifest",
            "id": "artifact-api", "version": "0.1.0", "base_url": "https://api.example.com/",
            "config_schema": {
                "type": "object",
                "properties": {
                    "client_id": {"type": "string"},
                    "client_secret": {"type": "string", "secret": true}
                },
                "additionalProperties": false,
                "required": ["client_id", "client_secret"]
            },
            "auth": {
                "type": "oauth2_client_credentials", "token_url": TOKEN_URL,
                "client_id": "{{ config.client_id }}", "client_secret": "{{ config.client_secret }}"
            },
            "streams": [{
                "name": "artifacts", "path": "artifacts", "records_path": ["items"],
                "schema": {"type": "object", "properties": {"id": {"type": "string"}}},
                "files": {
                    "url_path": ["file", "url"], "filename": "{{ record.id }}.bin",
                    "auth": "inherit"
                }
            }]
        }),
    );
    write(
        "pipeline.yaml",
        json!({
            "api_version": "runnel/v1", "kind": "pipeline", "id": "artifacts",
            "source": {
                "manifest": "memos",
                "config": {"client_id": "client-1"},
                "secrets": {"client_secret": "projects/p/secrets/client-secret/versions/1"}
            },
            "destination": {"manifest": "gcs", "config": {"bucket": "replace-with-your-bucket", "format": "parquet"}},
            "streams": [{
                "name": "artifacts", "sync_mode": "full_refresh",
                "files": {
                    "allowed_origins": [FILE_ORIGIN, CDN_ORIGIN], "content_types": ["audio/ogg"],
                    "max_file_bytes": 1000, "max_run_bytes": 1000, "max_files_per_run": 10
                }
            }],
            "output": {"write_mode": "overwrite"}
        }),
    );
    let mut world = World::new(&[]);
    Arc::get_mut(&mut world).unwrap().api_response = Some(json!({
        "items": [{"id": "a1", "file": {"url": format!("{FILE_ORIGIN}/a1")}}]
    }));
    world.serve("a1", 200, b"artifact");
    (path, world, Directory::new(case))
}

#[test]
fn an_inherited_token_is_the_one_the_requester_already_holds() {
    let (path, world, files) = inheriting_pipeline("inherited-token");
    let outcome = run(&path, &world, &files, false).unwrap();
    assert_eq!(status(&outcome.rows[0]), "stored");
    // One grant serves the page request and the download: the run's token cache answers the
    // file, and the token endpoint is asked once.
    assert_eq!(world.token_requests.load(Ordering::Relaxed), 1);
    assert_eq!(
        *world.api_authorizations.lock().unwrap(),
        ["Bearer token-1"]
    );
    assert_eq!(
        *world.file_authorizations.lock().unwrap(),
        ["Bearer token-1"]
    );
    assert!(
        !serde_json::to_string(&outcome.rows)
            .unwrap()
            .contains("token-")
    );
}

#[test]
fn a_401_on_the_inherited_token_gets_one_new_grant_and_one_retry() {
    let (path, world, files) = inheriting_pipeline("inherited-refresh");
    *world.stale_token.lock().unwrap() = Some("Bearer token-1".to_owned());
    let outcome = run(&path, &world, &files, false).unwrap();
    assert_eq!(status(&outcome.rows[0]), "stored");
    assert_eq!(world.token_requests.load(Ordering::Relaxed), 2);
    assert_eq!(
        *world.file_authorizations.lock().unwrap(),
        ["Bearer token-1", "Bearer token-2"]
    );
    assert!(
        !serde_json::to_string(&outcome.rows)
            .unwrap()
            .contains("token-")
    );
}

#[test]
fn a_401_from_a_hop_that_carried_no_token_does_not_refresh_the_token() {
    let (path, world, files) = inheriting_pipeline("anonymous-401");
    world.redirect_to_cdn.store(true, Ordering::Relaxed);
    let outcome = run(&path, &world, &files, false).unwrap();
    assert_eq!(
        status(&outcome.rows[0]),
        "auth_failed",
        "{:?}",
        outcome.rows[0]
    );
    // The file host got the token; the CDN got none and answered 401. The token was fine.
    assert_eq!(world.token_requests.load(Ordering::Relaxed), 1);
    assert_eq!(
        *world.file_authorizations.lock().unwrap(),
        ["Bearer token-1"]
    );
    assert_eq!(*world.cdn_authorizations.lock().unwrap(), [""]);
}
