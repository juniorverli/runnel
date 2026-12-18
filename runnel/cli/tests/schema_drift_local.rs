#![cfg(all(feature = "http", feature = "localfs"))]
//! Schema drift (experimental) on the `local` destination, through the binary, with a scripted
//! fake API: a stream is written, its schema changes, and the next run is applied or refused as
//! the policy says. The local destination shares the commit protocol, the schema documents and the
//! drift check with Cloud Storage, Amazon S3 and Azure Blob Storage, whose emulator-backed runs are
//! in `object_store_emulators.rs`. A refused run writes nothing and does not move the cursor: the
//! fake API counts the requests, and the commit pointer is compared before and after.

#[path = "support/document_args.rs"]
mod document_args;
use std::{
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use runnel_core::commit::CommitControlPort;
use runnel_local::LocalObjectStore;
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(30);
const PIPELINE: &str = "drift-items";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-drift-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let dir = dir.join("pipelines");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) {
        std::fs::write(self.0.join(name), contents).unwrap();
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

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// A plain HTTP server over rows it can be told to change; it counts the requests it answers.
struct Api {
    port: u16,
    rows: Arc<Mutex<Vec<Value>>>,
    requests: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    fn start(rows: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let rows = Arc::new(Mutex::new(rows));
        let requests = Arc::new(AtomicUsize::new(0));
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
                    requests.fetch_add(1, Ordering::SeqCst);
                    let target = head
                        .lines()
                        .next()
                        .and_then(|line| line.split(' ').nth(1))
                        .unwrap_or("")
                        .to_owned();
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
        self.requests.load(Ordering::SeqCst)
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
    json!({"id": id, "name": name, "updated_at": updated_at, "created_at": updated_at})
}

fn api_source(port: u16, primary_key: &str, cursor_field: &str) -> String {
    format!(
        "api_version: runnel/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: http://127.0.0.1:{port}/
check: {{stream_names: [items]}}
streams:
  - name: items
    path: items
    primary_key: {primary_key}
    records_path: []
    incremental:
      cursor_field: {cursor_field}
      format: \"%Y-%m-%dT%H:%M:%SZ\"
      start: \"2026-01-01T00:00:00Z\"
      start_param: since
    schema: {{type: object, properties: {{id: {{type: integer}}, name: {{}}, updated_at: {{type: string}}}}}}
"
    )
}

/// The schema a stream is written with, as a flow-style YAML mapping.
const BASE: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}}}";
/// A schema a deduplicating mode accepts: its cursor is a typed column.
const DEDUPED: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string, format: date-time}}}";
const ADDED: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}, region: {type: string}}}";
const ADDED_REQUIRED: &str = "{type: object, required: [id, region], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}, region: {type: string}}}";
const WITHOUT_NAME: &str =
    "{type: object, required: [id], properties: {id: {type: integer}, updated_at: {type: string}}}";
const ID_AS_NUMBER: &str = "{type: object, required: [id], properties: {id: {type: number}, name: {type: string}, updated_at: {type: string}}}";
const NAME_AS_INTEGER: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: integer}, updated_at: {type: string}}}";

/// One stream written to a local store, one run at a time, each with the schema and the policy
/// it is given.
struct Flow {
    workspace: Workspace,
    api: Api,
    runs: usize,
    write_mode: &'static str,
}

impl Flow {
    fn new(name: &str) -> Self {
        let workspace = Workspace::new(name);
        let api = Api::start(vec![
            row(1, "alpha", "2026-01-01T00:00:00Z"),
            row(2, "beta", "2026-01-02T00:00:00Z"),
        ]);
        workspace.write("source.yaml", &api_source(api.port, "[id]", "updated_at"));
        Self {
            workspace,
            api,
            runs: 0,
            write_mode: "append",
        }
    }

    /// The stream is written in `write_mode` from now on.
    fn in_write_mode(mut self, write_mode: &'static str) -> Self {
        self.write_mode = write_mode;
        self
    }

    /// The source declares `primary_key` (a YAML list) and `cursor_field` from now on.
    fn declare(&self, primary_key: &str, cursor_field: &str) {
        self.workspace.write(
            "source.yaml",
            &api_source(self.api.port, primary_key, cursor_field),
        );
    }

    /// Run the pipeline with `schema` and the destination-wide `drift` policy (a YAML mapping, or
    /// empty), and the stream's own `stream_drift` (the same).
    fn run(&mut self, schema: &str, drift: &str, stream_drift: &str) -> Output {
        self.runs += 1;
        let drift_line = if drift.is_empty() {
            String::new()
        } else {
            format!("schema_drift: {drift}\n")
        };
        self.workspace.write(
            "destination.yaml",
            &format!(
                "type: local\npath: {}\nformat: parquet\nwrite_mode: {}\nschema: {schema}\n{drift_line}",
                self.workspace.store().display(),
                self.write_mode
            ),
        );
        let stream_line = if stream_drift.is_empty() {
            String::new()
        } else {
            format!("    schema_drift: {stream_drift}\n")
        };
        self.workspace.write(
            "pipeline.yaml",
            &format!(
                "id: {PIPELINE}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: incremental\n{stream_line}",
                self.api.port
            ),
        );
        let args = document_args::expand_in(
            &[
                "run".to_owned(),
                "--json".to_owned(),
                "--idempotency-key".to_owned(),
                format!("drift-{}", self.runs),
                "--source".to_owned(),
                "source.yaml".to_owned(),
                "--pipeline".to_owned(),
                "pipeline.yaml".to_owned(),
                "--destination".to_owned(),
                "destination.yaml".to_owned(),
            ],
            &self.workspace.0,
        );
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(args)
            .env_remove("RUNNEL_CONTROL_BUCKET")
            .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
            .env_remove("RUNNEL_TEST_EGRESS_STRICT")
            .current_dir(&self.workspace.0)
            .output()
            .expect("run runnel")
    }

    /// The next run has a row to read.
    fn add_row(&self, id: i64) {
        self.api.rows.lock().unwrap().push(row(
            id,
            "later",
            &format!("2026-02-{:02}T00:00:00Z", id.min(28)),
        ));
    }

    fn pointer(&self) -> Value {
        let mut store = LocalObjectStore::open_existing(self.workspace.store()).unwrap();
        let object = store
            .read(&runnel_core::commit::pointer_path(PIPELINE), TIMEOUT)
            .unwrap()
            .expect("the pointer exists");
        serde_json::from_slice(&object.bytes).unwrap()
    }

    /// The part of the pointer a refused run must leave as it was: what is committed.
    fn committed(&self) -> Value {
        let pointer = self.pointer();
        json!({
            "streams": pointer["streams"],
            "cursor_states": pointer["cursor_states"],
        })
    }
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

/// The schema drift diagnostics a refused run printed, one JSON line each.
fn refusals(output: &Output) -> Vec<Value> {
    assert!(!output.status.success(), "{}", rendered(output));
    String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|value| {
            value["code"]
                .as_str()
                .is_some_and(|code| code.starts_with("RNL-SCHEMA-DRIFT-"))
        })
        .collect()
}

fn changes_of(result: &Value) -> Vec<(String, String)> {
    result["schema_changes"]
        .as_array()
        .map(|list| {
            list.iter()
                .map(|change| {
                    (
                        change["code"].as_str().unwrap().to_owned(),
                        change["field"].as_str().unwrap().to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Run once with the base schema, so that a later run meets a committed schema.
fn first_run(flow: &mut Flow) {
    succeeded(&flow.run(BASE, "", ""));
    flow.add_row(3);
}

// -----------------------------------------------------------------------------------------------
// additive
// -----------------------------------------------------------------------------------------------

#[test]
fn an_additive_change_is_applied_by_default_and_reported_in_the_status_output() {
    let mut flow = Flow::new("additive-apply");
    first_run(&mut flow);
    let second = succeeded(&flow.run(ADDED, "", ""));
    assert_eq!(
        changes_of(&second),
        [("RNL-SCHEMA-DRIFT-ADDITIVE".to_owned(), "region".to_owned())],
        "{second}"
    );
    // The run that applied the change reads on from the cursor and writes the new rows.
    assert!(
        second["outputs"][0]["records"]
            .as_u64()
            .is_some_and(|records| records >= 1),
        "{second}"
    );
}

#[test]
fn an_additive_change_is_refused_before_anything_is_written_when_the_policy_says_refuse() {
    let mut flow = Flow::new("additive-refuse");
    first_run(&mut flow);
    let committed = flow.committed();
    let requests = flow.api.request_count();
    let output = flow.run(ADDED, "{additive: refuse}", "");
    let found = refusals(&output);
    assert_eq!(found.len(), 1, "{}", rendered(&output));
    assert_eq!(found[0]["code"], "RNL-SCHEMA-DRIFT-ADDITIVE");
    assert_eq!(found[0]["field"], "region");
    assert_eq!(found[0]["outcome"], "refused");
    assert_eq!(flow.committed(), committed, "the committed state moved");
    assert_eq!(flow.api.request_count(), requests, "the source was read");
}

#[test]
fn a_stream_policy_overrides_the_pipeline_policy() {
    let mut flow = Flow::new("additive-stream-override");
    first_run(&mut flow);
    let refused = flow.run(ADDED, "{additive: apply}", "{additive: refuse}");
    assert_eq!(refusals(&refused).len(), 1, "{}", rendered(&refused));
    let applied = succeeded(&flow.run(ADDED, "{additive: refuse}", "{additive: apply}"));
    assert_eq!(changes_of(&applied).len(), 1, "{applied}");
}

// -----------------------------------------------------------------------------------------------
// removal
// -----------------------------------------------------------------------------------------------

#[test]
fn a_removed_field_is_accepted_by_default_and_refused_when_the_policy_says_refuse() {
    let mut flow = Flow::new("removal");
    first_run(&mut flow);
    let committed = flow.committed();
    let requests = flow.api.request_count();
    let output = flow.run(WITHOUT_NAME, "{removal: refuse}", "");
    let found = refusals(&output);
    assert_eq!(found.len(), 1, "{}", rendered(&output));
    assert_eq!(found[0]["code"], "RNL-SCHEMA-DRIFT-REMOVAL");
    assert_eq!(found[0]["field"], "name");
    assert_eq!(flow.committed(), committed);
    assert_eq!(flow.api.request_count(), requests);
    let applied = succeeded(&flow.run(WITHOUT_NAME, "", ""));
    assert_eq!(
        changes_of(&applied),
        [("RNL-SCHEMA-DRIFT-REMOVAL".to_owned(), "name".to_owned())],
        "{applied}"
    );
}

// -----------------------------------------------------------------------------------------------
// widening
// -----------------------------------------------------------------------------------------------

#[test]
fn a_widening_is_refused_by_default_and_applied_when_the_policy_allows_it() {
    let mut flow = Flow::new("widening");
    first_run(&mut flow);
    let committed = flow.committed();
    let requests = flow.api.request_count();
    let output = flow.run(ID_AS_NUMBER, "", "");
    let found = refusals(&output);
    assert_eq!(found.len(), 1, "{}", rendered(&output));
    assert_eq!(found[0]["code"], "RNL-SCHEMA-DRIFT-WIDENING");
    assert_eq!(found[0]["old_type"], "integer not null");
    assert_eq!(found[0]["new_type"], "number not null");
    assert_eq!(flow.committed(), committed);
    assert_eq!(flow.api.request_count(), requests);
    let applied = succeeded(&flow.run(ID_AS_NUMBER, "{widening: apply}", ""));
    assert_eq!(
        changes_of(&applied),
        [("RNL-SCHEMA-DRIFT-WIDENING".to_owned(), "id".to_owned())],
        "{applied}"
    );
}

// -----------------------------------------------------------------------------------------------
// breaking
// -----------------------------------------------------------------------------------------------

#[test]
fn a_breaking_change_is_refused_under_every_policy_with_what_to_do() {
    let mut flow = Flow::new("breaking");
    first_run(&mut flow);
    let committed = flow.committed();
    let requests = flow.api.request_count();
    for schema in [NAME_AS_INTEGER, ADDED_REQUIRED] {
        let output = flow.run(
            schema,
            "{additive: apply, removal: keep, widening: apply}",
            "",
        );
        let found = refusals(&output);
        assert_eq!(found.len(), 1, "{}", rendered(&output));
        assert_eq!(found[0]["code"], "RNL-SCHEMA-DRIFT-BREAKING");
        assert_eq!(found[0]["stream"], "[null,\"items\"]");
        let message = found[0]["message"].as_str().unwrap();
        assert!(message.contains("Nothing was written"), "{message}");
        let action = found[0]["action"].as_str().unwrap();
        assert!(action.contains("runnel state reset"), "{action}");
        assert!(action.contains("new stream name"), "{action}");
        assert_eq!(flow.committed(), committed);
        assert_eq!(flow.api.request_count(), requests);
    }
    let output = flow.run(NAME_AS_INTEGER, "", "");
    let found = refusals(&output);
    assert_eq!(found[0]["field"], "name");
    assert_eq!(found[0]["old_type"], "string");
    assert_eq!(found[0]["new_type"], "integer");
}

#[test]
fn a_refused_run_leaves_the_stream_able_to_continue_when_the_schema_is_declared_again() {
    let mut flow = Flow::new("recover");
    first_run(&mut flow);
    let output = flow.run(NAME_AS_INTEGER, "", "");
    assert_eq!(refusals(&output).len(), 1);
    let again = succeeded(&flow.run(BASE, "", ""));
    assert!(
        again["outputs"][0]["records"]
            .as_u64()
            .is_some_and(|records| records >= 1),
        "{again}"
    );
    assert!(changes_of(&again).is_empty(), "{again}");
}

#[test]
fn a_primary_key_change_is_breaking_where_the_key_decides_what_is_stored() {
    let mut flow = Flow::new("key-change").in_write_mode("append_deduped");
    succeeded(&flow.run(DEDUPED, "", ""));
    flow.add_row(3);
    let committed = flow.committed();
    let requests = flow.api.request_count();
    flow.declare("[id, name]", "updated_at");
    let output = flow.run(
        DEDUPED,
        "{additive: apply, removal: keep, widening: apply}",
        "",
    );
    let found = refusals(&output);
    assert_eq!(found.len(), 1, "{}", rendered(&output));
    assert_eq!(found[0]["code"], "RNL-SCHEMA-DRIFT-BREAKING");
    assert_eq!(found[0]["field"], "primary_key");
    assert_eq!(found[0]["old_type"], "id");
    assert_eq!(found[0]["new_type"], "id, name");
    let message = found[0]["message"].as_str().unwrap();
    assert!(
        message.contains("the primary key changed from id to id, name"),
        "{message}"
    );
    assert!(message.contains("Nothing was written"), "{message}");
    let action = found[0]["action"].as_str().unwrap();
    assert!(action.contains("runnel state reset"), "{action}");
    assert!(action.contains("new stream name"), "{action}");
    assert_eq!(flow.committed(), committed);
    assert_eq!(flow.api.request_count(), requests);
    // The key declared again, the stream continues.
    flow.declare("[id]", "updated_at");
    succeeded(&flow.run(DEDUPED, "", ""));
}

#[test]
fn a_cursor_change_is_not_drift_and_the_run_continues_and_names_the_change() {
    let mut flow = Flow::new("cursor-change");
    first_run(&mut flow);
    let before = flow.committed();
    flow.declare("[id]", "created_at");
    let output = flow.run(BASE, "", "");
    succeeded(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("RNL-SCHEMA-DRIFT-BREAKING"), "{stderr}");
    let warned: Vec<Value> = stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|value| value["code"] == "RNL-STATE-IDENTITY-MISMATCH")
        .collect();
    assert_eq!(warned.len(), 1, "{stderr}");
    assert_eq!(warned[0]["outcome"], "continued");
    assert_eq!(warned[0]["field"], "cursor_field");
    assert_eq!(warned[0]["old_type"], "updated_at");
    assert_eq!(warned[0]["new_type"], "created_at");
    let message = warned[0]["message"].as_str().unwrap();
    assert!(
        message.contains("cursor field (updated_at -> created_at)"),
        "{message}"
    );
    let action = warned[0]["action"].as_str().unwrap();
    assert!(action.contains("runnel repair plan"), "{action}");
    assert!(action.contains("runnel state reset"), "{action}");
    // Every object the stream had committed is still in its view, in place.
    let after = flow.committed();
    let held = before["streams"]
        .as_object()
        .unwrap()
        .values()
        .map(|view| view["objects"].as_array().unwrap().clone());
    for (objects, view) in held.zip(after["streams"].as_object().unwrap().values()) {
        assert!(
            view["objects"].as_array().unwrap().starts_with(&objects),
            "{view}"
        );
    }
}

// -----------------------------------------------------------------------------------------------
// validation
// -----------------------------------------------------------------------------------------------

fn validate(flow: &mut Flow, destination: &str, stream_drift: &str) -> (Option<i32>, String) {
    let stream_line = if stream_drift.is_empty() {
        String::new()
    } else {
        format!("    schema_drift: {stream_drift}\n")
    };
    flow.workspace.write("destination.yaml", destination);
    flow.workspace.write(
        "pipeline.yaml",
        &format!(
            "id: {PIPELINE}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: {}\n{stream_line}",
            flow.api.port,
            // devnull keeps no cursor, so it takes only a full refresh.
            if destination.starts_with("type: devnull") {
                "full_refresh"
            } else {
                "incremental"
            }
        ),
    );
    let args = document_args::expand_in(
        &[
            "validate".to_owned(),
            "--json".to_owned(),
            "--source".to_owned(),
            "source.yaml".to_owned(),
            "--pipeline".to_owned(),
            "pipeline.yaml".to_owned(),
            "--destination".to_owned(),
            "destination.yaml".to_owned(),
        ],
        &flow.workspace.0,
    );
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .current_dir(&flow.workspace.0)
        .output()
        .expect("run runnel");
    (output.status.code(), rendered(&output))
}

fn local_destination(flow: &Flow, drift: &str) -> String {
    let drift_line = if drift.is_empty() {
        String::new()
    } else {
        format!("schema_drift: {drift}\n")
    };
    format!(
        "type: local\npath: {}\nformat: parquet\nwrite_mode: append\nschema: {BASE}\n{drift_line}",
        flow.workspace.store().display()
    )
}

#[test]
fn validate_accepts_every_policy_the_object_destinations_support() {
    let mut flow = Flow::new("validate-ok");
    for drift in [
        "{additive: apply, removal: keep, widening: refuse}",
        "{additive: refuse, removal: refuse, widening: apply}",
    ] {
        let destination = local_destination(&flow, drift);
        let (code, report) = validate(&mut flow, &destination, "{widening: apply}");
        assert_eq!(code, Some(0), "{drift}: {report}");
    }
}

#[test]
fn validate_refuses_a_value_the_vocabulary_does_not_have_and_a_breaking_setting() {
    let mut flow = Flow::new("validate-invalid");
    for drift in [
        "{breaking: apply}",
        "{additive: maybe}",
        "{removal: apply}",
        "{widening: 1}",
    ] {
        let destination = local_destination(&flow, drift);
        let (code, report) = validate(&mut flow, &destination, "");
        assert_eq!(code, Some(2), "{drift}: {report}");
        assert!(
            report.contains("RNL-SCHEMA-DRIFT-POLICY-INVALID")
                || report.contains("RNL-DOCUMENT")
                || report.contains("schema_drift"),
            "{drift}: {report}"
        );
    }
}

#[test]
fn validate_refuses_a_policy_the_destination_type_does_not_support() {
    let mut flow = Flow::new("validate-unsupported");
    let destination = "type: devnull\nwrite_mode: append\nschema: {type: object, additionalProperties: true}\nschema_drift: {additive: refuse}\n";
    let (code, report) = validate(&mut flow, destination, "");
    assert_eq!(code, Some(2), "{report}");
    assert!(
        report.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED"),
        "{report}"
    );
    let destination =
        "type: devnull\nwrite_mode: append\nschema: {type: object, additionalProperties: true}\n";
    let (code, report) = validate(&mut flow, destination, "{widening: apply}");
    assert_eq!(code, Some(2), "{report}");
    assert!(
        report.contains("RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED"),
        "{report}"
    );
}
