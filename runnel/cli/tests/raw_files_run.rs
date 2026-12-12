#![cfg(all(feature = "http", feature = "localfs"))]
//! Raw-file landing through the binary (slice 4 of the raw-files design): `runnel run` reads a
//! fake API of survey_memos, downloads each memo from a fake file host and lands it as a plain
//! file beside the committed rows, with the local destination. Each row of the committed view
//! carries the outcome of its file in the `_runnel_file_*` columns. A rerun with the files in place
//! calls the file host no more, and a file the host no longer has is a status, not a failed run.

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;
use std::{
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use runnel_core::commit::{CommitControlPort, ObjectRef, ViewCursor, read_view_increment};
use runnel_core::execution::DestinationFormat;
use runnel_local::LocalObjectStore;
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(30);
const CONNECTION: &str = "survey-memos-example";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-raw-files-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) {
        std::fs::write(self.0.join(name), native::native_text(contents)).unwrap();
    }

    fn store(&self) -> PathBuf {
        self.0.join("store")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The file host's answers: status and body by path.
type Media = Arc<Mutex<std::collections::BTreeMap<String, (u16, Vec<u8>)>>>;

/// One server for the API (`/survey_memos`) and the file host (`/media/<id>`), by status and body.
struct Host {
    port: u16,
    api: Media,
    media: Media,
    media_hits: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Host {
    fn start(ids: &[&str]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let media = Media::default();
        for id in ids {
            media.lock().unwrap().insert(
                format!("/media/{id}"),
                (200, format!("opus-bytes-of-{id}").into_bytes()),
            );
        }
        let entities = ids
            .iter()
            .map(|id| {
                json!({
                    "id": id,
                    "surveyId": format!("conv-{id}"),
                    "memoUris": {"S": {"memoUri": format!("http://127.0.0.1:{port}/media/{id}?sig=presigned")}},
                })
            })
            .collect::<Vec<_>>();
        let api = Media::default();
        api.lock().unwrap().insert(
            "/survey_memos".into(),
            (
                200,
                serde_json::to_vec(&json!({"entities": entities})).unwrap(),
            ),
        );
        let (hits, stop) = (
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(AtomicBool::new(false)),
        );
        let handle = {
            let (api, media, hits, stop) = (api.clone(), media.clone(), hits.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok((mut socket, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    let mut head = Vec::new();
                    let mut byte = [0];
                    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                        if socket.read_exact(&mut byte).is_err() {
                            break;
                        }
                        head.push(byte[0]);
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let target = head
                        .lines()
                        .next()
                        .and_then(|line| line.split(' ').nth(1))
                        .unwrap_or("")
                        .to_owned();
                    let path = target.split('?').next().unwrap_or("").to_owned();
                    let answer = api.lock().unwrap().get(&path).cloned();
                    let (status, content_type, body) = if let Some((status, body)) = answer {
                        (status, "application/json", body)
                    } else {
                        hits.lock().unwrap().push(path.clone());
                        match media.lock().unwrap().get(&path) {
                            Some((status, body)) => (*status, "audio/ogg", body.clone()),
                            None => (404, "audio/ogg", Vec::new()),
                        }
                    };
                    let reason = if status == 200 { "OK" } else { "Not Found" };
                    let _ = socket.write_all(
                        format!(
                            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    );
                    let _ = socket.write_all(&body);
                    let _ = socket.flush();
                }
            })
        };
        Self {
            port,
            api,
            media,
            media_hits: hits,
            stop,
            handle: Some(handle),
        }
    }

    fn hits(&self) -> Vec<String> {
        self.media_hits.lock().unwrap().clone()
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn write_documents(workspace: &Workspace, port: u16, files_edits: &[(&str, &str)]) {
    workspace.write(
        "source.yaml",
        &format!(
            "type: DeclarativeSource
version: 0.1.0
spec:
  type: Spec
  connection_specification:
    type: object
    properties:
      tenant: {{type: string, default: example}}
check: {{type: CheckStream, stream_names: [memo_files]}}
streams:
  - type: DeclarativeStream
    name: memo_files
    primary_key: [id]
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: http://127.0.0.1:{port}/
        path: survey_memos
        http_method: GET
        authenticator: {{type: NoAuth}}
      record_selector:
        type: RecordSelector
        extractor: {{type: DpathExtractor, field_path: [entities]}}
    file_uploader:
      type: FileUploader
      requester:
        type: HttpRequester
        url_base: \"{{{{ download_target }}}}\"
        http_method: GET
      download_target_extractor:
        type: DpathExtractor
        field_path: [memoUris, S, memoUri]
      filename_extractor: \"{{{{ config['tenant'] }}}}/{{{{ record.surveyId }}}}/{{{{ record.id }}}}.opus\"
    schema_loader:
      type: InlineSchemaLoader
      schema:
        type: object
        properties:
          id: {{type: string}}
          surveyId: {{type: string}}
        required: [id]
"
        ),
    );
    let mut files = format!(
        "      allowed_origins: [\"https://127.0.0.1:{port}\"]
      content_types: [audio/ogg]
      max_file_bytes: 1048576
      max_run_bytes: 104857600
      max_files_per_run: 100
      concurrency: 2
      upload_chunk_bytes: 262144
      timeouts: {{first_byte_seconds: 10, idle_seconds: 10, file_seconds: 60}}
"
    );
    for (from, to) in files_edits {
        assert!(files.contains(from), "no `{from}` in the files block");
        files = files.replacen(from, to, 1);
    }
    workspace.write(
        "connection.yaml",
        &format!(
            "id: {CONNECTION}\nconfig: {{tenant: example}}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\nstreams:\n  - name: memo_files\n    sync_mode: full_refresh\n    files:\n{files}"
        ),
    );
    workspace.write(
        "destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: parquet\nwrite_mode: append\nschema: {{type: object, properties: {{id: {{type: string}}, surveyId: {{type: string}}}}}}\n",
            workspace.store().display()
        ),
    );
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn runnel_run(workspace: &Workspace, key: &str) -> Output {
    let args = legacy_args::expand_in(
        &[
            "run".to_owned(),
            "--json".to_owned(),
            "--idempotency-key".to_owned(),
            key.to_owned(),
            "--source".to_owned(),
            "source.yaml".to_owned(),
            "--connection".to_owned(),
            "connection.yaml".to_owned(),
            "--destination".to_owned(),
            "destination.yaml".to_owned(),
        ],
        &workspace.0,
    );
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel")
}

fn succeeded(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0), "{}", rendered(output));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let result: Value = stdout
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("no JSON result: {}", rendered(output)));
    assert_eq!(result["status"], "succeeded", "{result}");
    result
}

/// Every row of the stream's committed view, decoded as `runnel-view` decodes it.
fn view_rows(root: &Path) -> Vec<Value> {
    view_rows_for(root, "memo_files")
}

fn view_rows_for(root: &Path, stream: &str) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, stream)).unwrap();
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        CONNECTION,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = runnel_core::commit::read_schema_document(
                store,
                CONNECTION,
                &identity.schema,
                TIMEOUT,
            )
            .map_err(|e| format!("{e:?}"))?
            .ok_or("no schema document")?;
            for object in batch {
                let bytes = store
                    .read_output(object, 64 << 20, TIMEOUT)
                    .map_err(|e| format!("{e:?}"))?;
                rows.extend(
                    runnel_formats::decode_committed_records(
                        DestinationFormat::Parquet,
                        &bytes,
                        &schema,
                        identity,
                        64 << 20,
                        1_000_000,
                        512 << 20,
                    )
                    .map_err(|e| format!("{e:?}"))?,
                );
            }
            Ok::<(), String>(())
        },
        |e| format!("{e:?}"),
    )
    .unwrap();
    rows
}

fn status(row: &Value) -> &str {
    row["_runnel_file_status"].as_str().unwrap()
}

#[test]
fn a_run_lands_each_memo_as_a_plain_file_and_its_row_says_so() {
    let workspace = Workspace::new("lands");
    let host = Host::start(&["r1", "r2", "r3"]);
    write_documents(&workspace, host.port, &[]);

    let first = succeeded(&runnel_run(&workspace, "files-1"));
    assert_eq!(first["reused"], false);
    // Two files download at once, so the host sees them in either order.
    let mut hits = host.hits();
    hits.sort();
    assert_eq!(hits, ["/media/r1", "/media/r2", "/media/r3"]);
    for id in ["r1", "r2", "r3"] {
        let file = workspace.store().join(format!(
            "raw/{CONNECTION}/_files/memo_files/example/conv-{id}/{id}.opus"
        ));
        assert_eq!(
            std::fs::read(&file).unwrap(),
            format!("opus-bytes-of-{id}").as_bytes(),
            "{}",
            file.display()
        );
    }
    let rows = view_rows(&workspace.store());
    assert_eq!(rows.len(), 3);
    let mut seen = rows
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    seen.sort();
    assert_eq!(seen, ["r1", "r2", "r3"]);
    for row in &rows {
        let id = row["id"].as_str().unwrap();
        let body = format!("opus-bytes-of-{id}");
        assert_eq!(status(row), "stored", "{row}");
        assert_eq!(row["_runnel_file_bytes"], body.len());
        assert_eq!(
            row["_runnel_file_sha256"],
            runnel_core::digest::sha256_hex(body.as_bytes())
        );
        assert_eq!(row["_runnel_file_content_type"], "audio/ogg");
        assert!(
            row["_runnel_file_generation"].is_null(),
            "a local file has none"
        );
        assert!(
            row["_runnel_file_path"]
                .as_str()
                .unwrap()
                .starts_with(&format!(
                    "file://{}/raw/{CONNECTION}/_files/",
                    workspace.store().display()
                )),
            "{row}"
        );
        let payload = row["_runnel_data_json"].as_str().unwrap();
        assert!(!payload.contains("_runnel_file_"), "{payload}");
        for (name, value) in row.as_object().unwrap() {
            if name.starts_with("_runnel_file_") {
                assert!(!value.to_string().contains("presigned"), "{name}");
            }
        }
    }

    // A rerun with another key reads the API again and finds every file in place: no file request.
    let hits = host.hits().len();
    let second = succeeded(&runnel_run(&workspace, "files-2"));
    assert_eq!(second["reused"], false);
    assert_eq!(
        host.hits().len(),
        hits,
        "a reused file makes no source call"
    );
    let rows = view_rows(&workspace.store());
    assert_eq!(rows.len(), 6, "append keeps the rows of both runs");
    assert_eq!(rows.iter().filter(|row| status(row) == "reused").count(), 3);
    assert_eq!(rows.iter().filter(|row| status(row) == "stored").count(), 3);
}

#[test]
fn a_file_the_host_lost_is_a_status_in_its_row_and_the_run_still_succeeds() {
    let workspace = Workspace::new("missing");
    let host = Host::start(&["r1", "r2"]);
    host.media
        .lock()
        .unwrap()
        .insert("/media/r2".to_owned(), (404, Vec::new()));
    write_documents(&workspace, host.port, &[]);
    succeeded(&runnel_run(&workspace, "files-missing"));
    let rows = view_rows(&workspace.store());
    let by_id = |id: &str| rows.iter().find(|row| row["id"] == id).unwrap();
    assert_eq!(status(by_id("r1")), "stored");
    assert_eq!(status(by_id("r2")), "missing");
    assert_eq!(by_id("r2")["_runnel_file_reason"], "not_found");
    assert_eq!(by_id("r2")["_runnel_file_http_status"], 404);
    assert!(by_id("r2")["_runnel_file_path"].is_null());
    assert!(
        !workspace
            .store()
            .join(format!(
                "raw/{CONNECTION}/_files/memo_files/example/conv-r2"
            ))
            .exists()
    );
}

#[test]
fn the_caps_defer_the_files_past_them_with_their_reason() {
    let workspace = Workspace::new("caps");
    let host = Host::start(&["r1", "r2", "r3"]);
    write_documents(
        &workspace,
        host.port,
        &[("max_files_per_run: 100", "max_files_per_run: 2")],
    );
    succeeded(&runnel_run(&workspace, "files-cap"));
    let rows = view_rows(&workspace.store());
    let mut by_status = rows.iter().map(status).collect::<Vec<_>>();
    by_status.sort_unstable();
    assert_eq!(by_status, ["deferred", "stored", "stored"]);
    let deferred = rows.iter().find(|row| status(row) == "deferred").unwrap();
    assert_eq!(deferred["_runnel_file_reason"], "file_count");
    assert_eq!(host.hits().len(), 2, "a deferred file is never requested");
}

#[test]
fn an_origin_that_is_not_allowed_is_skipped_and_never_requested() {
    let workspace = Workspace::new("origin");
    let host = Host::start(&["r1"]);
    write_documents(&workspace, host.port, &[]);
    // The connection allows another origin than the one the records point to.
    let connection = std::fs::read_to_string(workspace.0.join("connection.yaml")).unwrap();
    workspace.write(
        "connection.yaml",
        &connection.replace(
            &format!("https://127.0.0.1:{}", host.port),
            "https://media.example.com",
        ),
    );
    succeeded(&runnel_run(&workspace, "files-origin"));
    let rows = view_rows(&workspace.store());
    assert_eq!(status(&rows[0]), "skipped");
    assert_eq!(rows[0]["_runnel_file_reason"], "origin_refused");
    assert!(host.hits().is_empty());
}

#[test]
fn a_not_ready_memo_reports_owed_then_landed_late_without_an_otel_exporter() {
    let workspace = Workspace::new("partition-retry");
    let host = Host::start(&["r1"]);
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../core/tests/fixtures/partition-retry");
    std::fs::create_dir_all(workspace.0.join("manifests/memos")).unwrap();
    std::fs::create_dir_all(workspace.0.join("connections")).unwrap();
    workspace.write(
        "manifests/memos/manifest.yaml",
        &std::fs::read_to_string(fixture.join("manifests/memos/manifest.yaml"))
            .unwrap()
            .replace(
                "https://api.example.com/",
                &format!("http://127.0.0.1:{}/", host.port),
            ),
    );
    let document = std::fs::read_to_string(
        fixture.join("connections/survey-memos-retry-example/connection.yaml"),
    )
    .unwrap();
    let fixture_destination = "destination:\n  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: parquet\n";
    assert!(document.contains(fixture_destination));
    workspace.write(
        "connections/connection.yaml",
        &document
            .replace("survey-memos-retry-example", CONNECTION)
            .replace(
                "https://media.example.com",
                &format!("https://127.0.0.1:{}", host.port),
            )
            .replace("audio/webm", "audio/ogg")
            .replace(
                fixture_destination,
                &format!(
                    "  network:\n    insecure_http_hosts: [\"127.0.0.1:{}\"]\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
                    host.port,
                    workspace.store().display()
                ),
            ),
    );
    host.api.lock().unwrap().extend([
        (
            "/surveys".into(),
            (
                200,
                serde_json::to_vec(&json!({"surveys": [
                    {"surveyId": "c1", "surveyEnd": "2026-11-21T11:40:00Z"}
                ]}))
                .unwrap(),
            ),
        ),
        ("/surveys/c1/survey_memos".into(), (202, Vec::new())),
    ]);

    let run = |key| {
        // Explicitly disable the SDK even in an all-features build. Logs must still arrive.
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args([
                "run",
                "--json",
                "--idempotency-key",
                key,
                "--connection",
                "connections/connection.yaml",
            ])
            .env("OTEL_SDK_DISABLED", "true")
            .env("RUNNEL_LOG_LEVEL", "info")
            .env_remove("RUNNEL_CONTROL_BUCKET")
            .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
            .env_remove("RUNNEL_TEST_EGRESS_STRICT")
            .current_dir(&workspace.0)
            .output()
            .unwrap()
    };
    let retry_event = |output: &Output| {
        let events = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|event| event["event"] == "runnel_partition_retries")
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 1, "{}", rendered(output));
        events.into_iter().next().unwrap()
    };
    let first = run("preparing");
    let first_result = succeeded(&first);
    assert!(host.hits().is_empty(), "202 must not download a file");
    let event = retry_event(&first);
    assert_eq!(event["run_id"], first_result["run_id"]);
    assert_eq!(event["connection_id"], CONNECTION);
    assert_eq!(event["severity"], "INFO");
    assert_eq!(event["partition_retries"]["owed"], 1);
    assert_eq!(event["partition_retries"]["pending"], 1);
    assert!(
        !event.to_string().contains("\"c1\""),
        "no partition identifiers"
    );

    host.api.lock().unwrap().insert(
        "/surveys/c1/survey_memos".into(),
        (
            200,
            serde_json::to_vec(&json!([{
                "id": "r1", "surveyId": "c1", "memoState": "READY",
                "startTime": "2026-11-21T11:00:00Z",
                "memoUri": format!("http://127.0.0.1:{}/media/r1?sig=private", host.port)
            }]))
            .unwrap(),
        ),
    );
    // The inclusive parent cursor lists c1 again, so this settles the owed entry even before
    // the retry pass's backoff is due.
    let late = run("ready");
    let late_result = succeeded(&late);
    let event = retry_event(&late);
    assert_eq!(event["run_id"], late_result["run_id"]);
    assert_eq!(event["partition_retries"]["retried"], 1);
    assert_eq!(event["partition_retries"]["landed_late"], 1);
    assert_eq!(event["partition_retries"]["pending"], 0);
    assert_eq!(host.hits(), ["/media/r1"]);
    assert!(!event.to_string().contains("private"));

    let reused = run("ready");
    assert_eq!(succeeded(&reused)["reused"], true);
    assert!(!String::from_utf8_lossy(&reused.stderr).contains("runnel_partition_retries"));
    assert_eq!(host.hits(), ["/media/r1"], "replay does no new work");

    let observed_again = run("observed-again");
    assert_eq!(succeeded(&observed_again)["reused"], false);
    assert!(!String::from_utf8_lossy(&observed_again.stderr).contains("runnel_partition_retries"));
    assert_eq!(
        host.hits(),
        ["/media/r1"],
        "a repeated listing reuses the file"
    );
    let rows = view_rows_for(&workspace.store(), "survey_memos");
    assert_eq!(
        rows.len(),
        2,
        "append retains both observations of the same key"
    );
    for row in &rows {
        assert_eq!(row["surveyId"], "c1");
        assert_eq!(row["id"], "r1");
    }
    let mut statuses = rows.iter().map(status).collect::<Vec<_>>();
    statuses.sort_unstable();
    assert_eq!(statuses, ["reused", "stored"]);
}
