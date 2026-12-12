#![cfg(all(feature = "http", feature = "localfs"))]
//! Orphan raw files through the binary: `runnel run` lands survey_memos from a fake file host as
//! plain files beside committed rows, in both part formats. A second run is killed between the
//! upload of a file and the commit that would name it, which leaves that file as an orphan. The
//! files collector (`runnel_local::files_gc`) then reads the REAL committed parts with the
//! production column reader and, with the clock under the test's control, keeps every referenced
//! file, keeps the orphan until it is past the seven day floor and then removes only the orphan.
//! Every committed row still resolves to its file afterwards.

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;
use std::{
    collections::BTreeSet,
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use chrono::Utc;
use runnel_core::commit::{CommitControlPort, ObjectRef, ViewCursor, read_view_increment};
use runnel_core::execution::DestinationFormat;
use runnel_local::LocalObjectStore;
use runnel_local::files_gc::{
    LocalFileStream, LocalFilesGarbage, LocalFilesGcOptions, LocalFilesTarget,
};
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(30);
const WAIT: Duration = Duration::from_secs(30);
const CONNECTION: &str = "survey-memos-example";
const STREAM: &str = "memo_files";
/// The floor of the collector in days (`FILES_MIN_AGE_FLOOR_SECONDS` is seven days).
const FLOOR_DAYS: i64 = 7;

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-raw-orphans-{name}-{}-{}",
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

    fn files(&self) -> PathBuf {
        self.store()
            .join(format!("raw/{CONNECTION}/_files/{STREAM}"))
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// What the host serves now: the survey_memos the API lists and the media paths that never answer.
#[derive(Default)]
struct Script {
    ids: Vec<String>,
    stalled: BTreeSet<String>,
}

/// One server for the API (`/survey_memos`) and the file host (`/media/<id>`).
struct Host {
    port: u16,
    script: Arc<Mutex<Script>>,
    hits: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

fn body_of(id: &str) -> Vec<u8> {
    format!("opus-bytes-of-{id}").into_bytes()
}

impl Host {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let script = Arc::new(Mutex::new(Script::default()));
        let hits = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (script, hits, stop) = (script.clone(), hits.clone(), stop.clone());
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
                    let (status, content_type, body) = if path == "/survey_memos" {
                        let entities = script
                            .lock()
                            .unwrap()
                            .ids
                            .iter()
                            .map(|id| {
                                json!({
                                    "id": id,
                                    "surveyId": format!("conv-{id}"),
                                    "memoUris": {"S": {"memoUri": format!("http://127.0.0.1:{port}/media/{id}?sig=presigned")}},
                                })
                            })
                            .collect::<Vec<_>>();
                        (
                            200,
                            "application/json",
                            serde_json::to_vec(&json!({"entities": entities})).unwrap(),
                        )
                    } else {
                        hits.lock().unwrap().push(path.clone());
                        // A stalled path holds the connection open until the test lets go: the
                        // run is killed while it waits for the first byte.
                        while script.lock().unwrap().stalled.contains(&path)
                            && !stop.load(Ordering::SeqCst)
                        {
                            thread::sleep(Duration::from_millis(10));
                        }
                        match path.strip_prefix("/media/") {
                            Some(id) => (200, "audio/ogg", body_of(id)),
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
            script,
            hits,
            stop,
            handle: Some(handle),
        }
    }

    fn list(&self, ids: &[&str]) {
        self.script.lock().unwrap().ids = ids.iter().map(|id| (*id).to_owned()).collect();
    }

    fn stall(&self, id: &str) {
        self.script
            .lock()
            .unwrap()
            .stalled
            .insert(format!("/media/{id}"));
    }

    fn release(&self) {
        self.script.lock().unwrap().stalled.clear();
    }

    fn requested(&self, id: &str) -> bool {
        self.hits.lock().unwrap().contains(&format!("/media/{id}"))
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

fn write_documents(workspace: &Workspace, port: u16, format: &str) {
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
check: {{type: CheckStream, stream_names: [{STREAM}]}}
streams:
  - type: DeclarativeStream
    name: {STREAM}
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
    // One download at a time, so the file before the stalled one is complete when the host hangs.
    workspace.write(
        "connection.yaml",
        &format!(
            "id: {CONNECTION}
config: {{tenant: example}}
network:
  insecure_http_hosts: [\"127.0.0.1:{port}\"]
streams:
  - name: {STREAM}
    sync_mode: full_refresh
    files:
      allowed_origins: [\"https://127.0.0.1:{port}\"]
      content_types: [audio/ogg]
      max_file_bytes: 1048576
      max_run_bytes: 104857600
      max_files_per_run: 100
      concurrency: 1
      upload_chunk_bytes: 262144
      timeouts: {{first_byte_seconds: 10, idle_seconds: 10, file_seconds: 60}}
"
        ),
    );
    workspace.write(
        "destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: {format}\nwrite_mode: append\nschema: {{type: object, properties: {{id: {{type: string}}, surveyId: {{type: string}}}}}}\n",
            workspace.store().display()
        ),
    );
}

fn runnel_command(workspace: &Workspace, key: &str) -> Command {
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
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command
        .args(args)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT")
        .current_dir(&workspace.0);
    command
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn succeeded(workspace: &Workspace, key: &str) {
    let output = runnel_command(workspace, key).output().expect("run runnel");
    assert_eq!(output.status.code(), Some(0), "{}", rendered(&output));
}

/// Every row of the stream's committed view, decoded as `runnel-view` decodes it.
fn view_rows(root: &Path, format: DestinationFormat) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, STREAM)).unwrap();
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
                        format,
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

/// The paths of the files below the stream's landed-files directory, sorted.
fn landed(workspace: &Workspace) -> Vec<PathBuf> {
    fn walk(directory: &Path, found: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(directory) else {
            return;
        };
        for entry in entries.map(Result::unwrap) {
            if entry.file_type().unwrap().is_dir() {
                walk(&entry.path(), found);
            } else {
                found.push(entry.path());
            }
        }
    }
    let mut found = Vec::new();
    walk(&workspace.files(), &mut found);
    found.sort();
    found
}

fn file_of(workspace: &Workspace, id: &str) -> PathBuf {
    workspace
        .files()
        .join(format!("example/conv-{id}/{id}.opus"))
}

/// Run the collector over the workspace's store as `runnel-ops gc --files` does: the real column
/// reader, the real committed parts, and `now` chosen by the test.
fn collect(workspace: &Workspace, now_days: i64, delete: bool) -> LocalFilesGarbage {
    let mut store = LocalObjectStore::open_existing(workspace.store()).unwrap();
    let read = |name: &str, bytes: &[u8]| {
        runnel_formats::string_column_values(
            name,
            bytes,
            runnel_core::mapping::file_columns::FILE_PATH_COLUMN,
        )
        .map_err(|_| ())
    };
    let streams = [LocalFileStream {
        key: serde_json::to_string(&(None::<&str>, STREAM)).unwrap(),
        dir: STREAM.to_owned(),
    }];
    let selected = [streams[0].key.clone()];
    let options = LocalFilesGcOptions {
        min_age: Duration::from_secs(1800),
        delete,
        timeout: TIMEOUT,
        max_listed_files: 10_000,
        cancellation: None,
        read_paths: &read,
    };
    store
        .collect_file_garbage(
            LocalFilesTarget {
                connection_id: CONNECTION,
                raw_path: CONNECTION,
                file_streams: &streams,
                selected_keys: &selected,
            },
            Utc::now() + chrono::Duration::days(now_days),
            &options,
        )
        .unwrap()
}

fn kill(mut child: Child) {
    child.kill().expect("kill the run");
    let status = child.wait().unwrap();
    assert!(!status.success(), "the run was killed, not finished");
}

fn names(files: &[runnel_local::files_gc::LocalFile]) -> Vec<String> {
    let mut names = files
        .iter()
        .map(|file| {
            file.path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn orphan_story(format: &str, decoded_as: DestinationFormat) {
    let workspace = Workspace::new(format);
    let host = Host::start();
    write_documents(&workspace, host.port, format);

    // Run A commits r1 and r2.
    host.list(&["r1", "r2"]);
    succeeded(&workspace, "orphans-a");
    let committed = view_rows(&workspace.store(), decoded_as);
    assert_eq!(committed.len(), 2);
    for row in &committed {
        assert_eq!(row["_runnel_file_status"], "stored", "{row}");
    }

    // Run B lists r1..r4. It finds r1 and r2 in place, uploads r3 and then waits for r4 forever.
    // Killing it there leaves r3 on disk and in no committed row.
    host.list(&["r1", "r2", "r3", "r4"]);
    host.stall("r4");
    let child = runnel_command(&workspace, "orphans-b")
        .stdout(std::fs::File::create(workspace.0.join("b.out")).unwrap())
        .stderr(std::fs::File::create(workspace.0.join("b.err")).unwrap())
        .spawn()
        .expect("spawn the run");
    let started = Instant::now();
    while !(host.requested("r4") && file_of(&workspace, "r3").exists()) {
        assert!(
            started.elapsed() < WAIT,
            "timed out: hits {:?}, files {:?}, out {} err {}",
            host.hits.lock().unwrap(),
            landed(&workspace),
            std::fs::read_to_string(workspace.0.join("b.out")).unwrap_or_default(),
            std::fs::read_to_string(workspace.0.join("b.err")).unwrap_or_default(),
        );
        thread::sleep(Duration::from_millis(20));
    }
    kill(child);
    host.release();
    assert_eq!(
        std::fs::read(file_of(&workspace, "r3")).unwrap(),
        body_of("r3"),
        "the orphan holds its whole body"
    );
    assert_eq!(
        view_rows(&workspace.store(), decoded_as).len(),
        2,
        "the killed run committed nothing"
    );
    let on_disk = landed(&workspace);
    let orphans = on_disk
        .iter()
        .filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            !name.starts_with("r1.") && !name.starts_with("r2.")
        })
        .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert!(orphans.contains(&"r3.opus".to_owned()), "{on_disk:?}");

    // The floor: today and six days on, the orphan is too young, however unreferenced it is.
    for days in [0, FLOOR_DAYS - 2] {
        let report = collect(&workspace, days, true);
        assert!(
            report.found.is_empty() && report.deleted.is_empty(),
            "day {days}: {report:?}"
        );
        assert_eq!(landed(&workspace), on_disk, "day {days}");
    }

    // Past the floor a dry run lists the orphans and keeps them; the referenced files are not
    // among them although they are just as old.
    let now = FLOOR_DAYS + 2;
    let dry = collect(&workspace, now, false);
    assert_eq!(names(&dry.found), {
        let mut expected = orphans.clone();
        expected.sort();
        expected
    });
    assert_eq!(landed(&workspace), on_disk, "a dry run deletes nothing");

    let report = collect(&workspace, now, true);
    let mut expected = orphans.clone();
    expected.sort();
    assert_eq!(names(&report.deleted), expected, "{report:?}");
    assert!(report.failed.is_empty() && report.skipped.is_empty());
    for kept in ["r1", "r2"] {
        assert_eq!(
            std::fs::read(file_of(&workspace, kept)).unwrap(),
            body_of(kept),
            "{kept} is referenced and stays"
        );
    }
    assert!(!file_of(&workspace, "r3").exists());

    // Every committed row still resolves to its file, with the bytes it names.
    let rows = view_rows(&workspace.store(), decoded_as);
    assert_eq!(rows.len(), 2);
    for row in &rows {
        let path = row["_runnel_file_path"]
            .as_str()
            .unwrap()
            .strip_prefix("file://")
            .unwrap();
        let bytes = std::fs::read(path).unwrap_or_else(|error| panic!("{path}: {error}"));
        assert_eq!(
            row["_runnel_file_sha256"],
            runnel_core::digest::sha256_hex(&bytes)
        );
    }

    // A second pass finds nothing left to do.
    let again = collect(&workspace, now, true);
    assert!(
        again.found.is_empty() && again.deleted.is_empty(),
        "{again:?}"
    );
}

#[test]
fn a_killed_run_leaves_an_orphan_that_real_parquet_parts_do_not_name() {
    orphan_story("parquet", DestinationFormat::Parquet);
}

#[test]
fn a_killed_run_leaves_an_orphan_that_real_avro_parts_do_not_name() {
    orphan_story("avro", DestinationFormat::Avro);
}
