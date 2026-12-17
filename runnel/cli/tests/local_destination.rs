#![allow(dead_code, unused_imports)]
#![cfg(all(feature = "http", feature = "localfs"))]
//! The `local` destination through the binaries, with no cloud account. `runnel validate` refuses
//! an invalid or missing path and an origin that names no usable location, offline. A declarative
//! manifest source reads a scripted fake HTTP API and `runnel run` writes raw to a directory;
//! a rerun with the same idempotency key is reused, a second run reads only what changed, and
//! `runnel-transform run` reads that raw through `runnel-view` and writes a deduplicated output to
//! another directory. An idle rerun leaves the output's pointer as it was but for its epoch.

#[path = "support/legacy_args.rs"]
mod legacy_args;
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

/// A directory for one test: documents, the raw store and the derived store.
struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-local-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `pipelines` folder of a bundle, beside its `manifests`.
        let dir = dir.join("pipelines");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn raw(&self) -> PathBuf {
        self.0.join("raw")
    }

    fn derived(&self) -> PathBuf {
        self.0.join("derived")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

// ---------------------------------------------------------------------------------------------
// Offline validation of the documents
// ---------------------------------------------------------------------------------------------

const SOURCE_FOR_VALIDATION: &str = "type: DeclarativeSource
version: 0.1.0
check: {type: CheckStream, stream_names: [items]}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url: https://example.invalid/items
        http_method: GET
        authenticator: {type: NoAuth}
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: []}
    schema_loader:
      type: InlineSchemaLoader
      schema: {type: object}
";
const PIPELINE_FOR_VALIDATION: &str =
    "id: local-test\nstreams:\n  - name: items\n    sync_mode: full_refresh\n";

fn destination_document(extra: &str) -> String {
    format!(
        "type: local\n{extra}format: avro\nwrite_mode: append\nschema: {{type: object, additionalProperties: true}}\n"
    )
}

/// `runnel validate --json` on the three documents: the exit code and the diagnostics.
fn validate(workspace: &Workspace, destination: &str) -> (Option<i32>, Value) {
    let source = workspace.write("source.yaml", SOURCE_FOR_VALIDATION);
    let pipeline = workspace.write("pipeline.yaml", PIPELINE_FOR_VALIDATION);
    let destination = workspace.write("destination.yaml", destination);
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(legacy_args::expand(&[
            "validate".to_owned(),
            "--json".to_owned(),
            "--source".to_owned(),
            source.to_string_lossy().into_owned(),
            "--pipeline".to_owned(),
            pipeline.to_string_lossy().into_owned(),
            "--destination".to_owned(),
            destination.to_string_lossy().into_owned(),
        ]))
        .output()
        .expect("run runnel");
    // A report is the whole of stdout; a refusal is one JSON line.
    let stdout = String::from_utf8_lossy(&output.stdout);
    let json = serde_json::from_str::<Value>(&stdout)
        .ok()
        .or_else(|| {
            String::from_utf8_lossy(&output.stderr)
                .lines()
                .find_map(|line| serde_json::from_str::<Value>(line).ok())
        })
        .unwrap_or_else(|| panic!("no JSON in the output: {}", rendered(&output)));
    // A refusal is the list of diagnostics; a report holds its warnings in `warnings`.
    let json = if json.is_array() {
        json!({"diagnostics": json})
    } else {
        json
    };
    (output.status.code(), json)
}

fn codes(report: &Value) -> Vec<(String, String)> {
    report["diagnostics"]
        .as_array()
        .map(|list| {
            list.iter()
                .map(|d| {
                    (
                        d["code"].as_str().unwrap().to_owned(),
                        d["path"].as_str().unwrap().to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `runnel validate` on a `runnel-view` origin needs the `view` feature; it is covered by the
/// origin unit tests of `runnel-view` in every build, and by `runnel-transform run` below.
#[test]
fn the_destination_description_is_the_local_one() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["destination", "describe", "local", "--json"])
        .output()
        .expect("run runnel");
    assert!(output.status.success(), "{}", rendered(&output));
    let described: Value = serde_json::from_slice(&output.stdout).unwrap();
    let values = described["values"].as_array().unwrap();
    let named = |name: &str| values.iter().find(|value| value["name"] == name);
    assert!(named("bucket").is_none());
    assert_eq!(
        named("path").expect("local asks for a path")["required"],
        true
    );
}

// ---------------------------------------------------------------------------------------------
// The scripted fake API
// ---------------------------------------------------------------------------------------------

/// A plain HTTP server over rows it can be told to change. `GET /items?since=T` answers the rows
/// whose `updated_at` is at or after T, and records each request target.
struct Api {
    port: u16,
    rows: Arc<Mutex<Vec<Value>>>,
    requests: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    fn start(rows: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let rows = Arc::new(Mutex::new(rows));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (rows, requests, stop) = (rows.clone(), requests.clone(), stop.clone());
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
                    requests.lock().unwrap().push(target.clone());
                    let since = target
                        .split_once("since=")
                        .map(|(_, rest)| rest.split('&').next().unwrap_or(""))
                        .map(|value| value.replace("%3A", ":").replace("%3a", ":"))
                        .unwrap_or_default();
                    let body: Vec<Value> = rows
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|row| row["updated_at"].as_str().unwrap_or("") >= since.as_str())
                        .cloned()
                        .collect();
                    let body = serde_json::to_vec(&body).unwrap();
                    let _ = socket.write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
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
            rows,
            requests,
            stop,
            handle: Some(handle),
        }
    }

    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

impl Drop for Api {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn row(id: i64, name: &str, updated_at: &str) -> Value {
    json!({"id": id, "name": name, "updated_at": updated_at})
}

const ITEM_SCHEMA: &str = "{type: object, properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}}}";

fn api_source(port: u16) -> String {
    format!(
        "type: DeclarativeSource
version: 0.1.0
check: {{type: CheckStream, stream_names: [items]}}
streams:
  - type: DeclarativeStream
    name: items
    primary_key: [id]
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: http://127.0.0.1:{port}/
        path: items
        http_method: GET
        authenticator: {{type: NoAuth}}
      record_selector:
        type: RecordSelector
        extractor: {{type: DpathExtractor, field_path: []}}
    incremental_sync:
      type: DatetimeBasedCursor
      cursor_field: updated_at
      datetime_format: \"%Y-%m-%dT%H:%M:%SZ\"
      start_datetime: {{type: MinMaxDatetime, datetime: \"2026-01-01T00:00:00Z\", datetime_format: \"%Y-%m-%dT%H:%M:%SZ\"}}
      start_time_option: {{type: RequestOption, inject_into: request_parameter, field_name: since}}
    schema_loader:
      type: InlineSchemaLoader
      schema: {ITEM_SCHEMA}
"
    )
}

// ---------------------------------------------------------------------------------------------
// The binaries
// ---------------------------------------------------------------------------------------------

fn runnel_run(workspace: &Workspace, key: &str) -> Output {
    let args = legacy_args::expand_in(
        &[
            "run".to_owned(),
            "--json".to_owned(),
            "--idempotency-key".to_owned(),
            key.to_owned(),
            "--source".to_owned(),
            "raw-source.yaml".to_owned(),
            "--pipeline".to_owned(),
            "raw-pipeline.yaml".to_owned(),
            "--destination".to_owned(),
            "raw-destination.yaml".to_owned(),
        ],
        &workspace.0,
    );
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel")
}

/// The `runnel-transform` binary of the same build profile, built when it is not there. `runnel-transform-cli` cannot
/// be a dependency of this package, so the test builds the binary the way a user would.
fn transform_binary() -> PathBuf {
    let runnel = Path::new(env!("CARGO_BIN_EXE_runnel"));
    let profile_dir = runnel.parent().expect("the binary has a directory");
    let target_dir = profile_dir.parent().expect("the profile has a target dir");
    let mut build = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()));
    build
        .args([
            "build",
            "--locked",
            "-p",
            "runnel-transform-cli",
            "--bin",
            "runnel-transform",
        ])
        .arg("--target-dir")
        .arg(target_dir);
    if profile_dir
        .file_name()
        .is_some_and(|name| name == "release")
    {
        build.arg("--release");
    }
    let status = build
        .status()
        .expect("run cargo build for runnel-transform");
    assert!(
        status.success(),
        "the runnel-transform binary did not build"
    );
    profile_dir.join("runnel-transform")
}

fn transform_run(workspace: &Workspace, binary: &Path, key: &str) -> Output {
    Command::new(binary)
        .args(["run", "--json", "--idempotency-key", key])
        .args(["--pipeline", "derived-pipeline.yaml"])
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel-transform")
}

/// The JSON result printed on stdout, after asserting the run succeeded.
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

fn record_count(result: &Value) -> u64 {
    result["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|output| output["records"].as_u64().unwrap())
        .sum()
}

/// Every row of a stream's committed view in a local store, decoded as `runnel-view` decodes it.
fn view_rows(
    root: &Path,
    pipeline_id: &str,
    stream: &str,
    format: DestinationFormat,
) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, stream)).unwrap();
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        pipeline_id,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = runnel_core::commit::read_schema_document(
                store,
                pipeline_id,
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

fn pointer(root: &Path, pipeline_id: &str) -> Value {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let object = store
        .read(&runnel_core::commit::pointer_path(pipeline_id), TIMEOUT)
        .unwrap()
        .expect("the pointer exists");
    serde_json::from_slice(&object.bytes).unwrap()
}

fn without_epoch(pointer: &Value) -> Value {
    let mut copy = pointer.clone();
    if let Some(object) = copy.as_object_mut() {
        object.remove("fencing_epoch");
    }
    copy
}
