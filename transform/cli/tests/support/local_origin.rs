//! An origin for a stage test: a connection committed to a local directory with the real object
//! writer, which a `runnel-view` source then reads. Everything is a file under the test's directory.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::{self, LeasePolicy, TerminalStatus};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use runnel_local::LocalObjectStore;
use runnel_runtime::derived::run::NoSecrets;
use serde_json::{Value, json};

pub const ORIGIN_CONNECTION: &str = "origin-readings";
pub const STREAM: &str = "readings";
const MAX_BYTES: usize = 2 * 1024 * 1024;

/// Writes the source manifest `id` of the bundle that holds `connections`, the directory the
/// connection documents are in (the loader finds `<bundle>/manifests/<id>/manifest.yaml`).
fn write_manifest(connections: &Path, id: &str, text: &str) {
    let dir = bundle_of(connections).join("manifests").join(id);
    std::fs::create_dir_all(&dir).expect("create the manifest directory");
    std::fs::write(dir.join("manifest.yaml"), text).expect("write the manifest");
}

/// The bundle of a directory under a folder named `connections`.
fn bundle_of(directory: &Path) -> std::path::PathBuf {
    directory
        .ancestors()
        .find(|ancestor| {
            ancestor
                .file_name()
                .is_some_and(|name| name == "connections")
        })
        .and_then(Path::parent)
        .expect("the directory is under a folder named connections")
        .to_path_buf()
}

/// Commits `rows` (objects with `reading_id` and `value`) as the next view object of the origin in
/// `root`, with its documents written under `documents`.
pub fn publish(documents: &Path, root: &Path, run: &str, rows: Vec<Value>) {
    runnel_local::register_local().expect("the local destination registers");
    let schema = json!({"type": "object", "properties": {
        "reading_id": {"type": "string"},
        "value": {"type": "integer"},
    }, "required": ["reading_id"]});
    std::fs::create_dir_all(documents).expect("create the origin documents");
    write_manifest(
        documents,
        "origin-source",
        &json!({
            "api_version": "runnel/v1",
            "kind": "manifest",
            "id": "origin-source",
            "version": "0.1.0",
            "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
            "base_url": "https://api.example.com/",
            "auth": {"type": "none"},
            "check": {"stream_names": [STREAM]},
            "streams": [{
                "name": STREAM,
                "path": STREAM,
                "method": "GET",
                "records_path": ["records"],
                "schema": schema,
            }],
        })
        .to_string(),
    );
    std::fs::write(
        documents.join("connection.json"),
        json!({
            "api_version": "runnel/v1", "kind": "connection", "id": ORIGIN_CONNECTION,
            "source": {"manifest": "origin-source"},
            "destination": {
                "manifest": "local",
                "config": {"path": root.display().to_string(), "format": "parquet"},
            },
            "streams": [{"name": STREAM, "sync_mode": "full_refresh"}],
            "output": {"write_mode": "append", "schema": schema},
        })
        .to_string(),
    )
    .expect("write the origin connection");
    let origin = runnel_core::load_connection(
        &documents.join("connection.json"),
        runnel_core::LoadScope::All,
        None,
    )
    .unwrap_or_else(|error| panic!("the origin does not load: {error:?}"));
    let mut store = LocalObjectStore::new(root.to_owned()).expect("the origin store");
    let output = LocalObjectStore::new(root.to_owned()).expect("the origin store");
    let selected: Vec<usize> = origin
        .plan
        .selected_stream_descriptors()
        .iter()
        .map(|stream| stream.source_index)
        .collect();
    let run_id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, run.as_bytes()).to_string();
    let limits = Limits {
        requests: 32,
        pages: 32,
        records: rows.len().max(64),
        response_bytes: MAX_BYTES,
        total_bytes: MAX_BYTES,
        retries: 0,
        ..Limits::default()
    };
    let (manifest, _) = commit::run_object_with_ports(
        &origin,
        &run_id,
        "attempt",
        "worker",
        &limits,
        |destination| {
            ConfiguredRecordSink::new_for_selection(
                output,
                destination,
                ORIGIN_CONNECTION.to_owned(),
                run_id.clone(),
                "attempt".to_owned(),
                BatchLimits {
                    records: 64,
                    bytes: MAX_BYTES,
                    upload_timeout: Duration::from_secs(5),
                },
                &selected,
            )
        },
        &mut store,
        &mut Records { rows },
        &mut NoSecrets,
        &mut FixedTime,
        &NeverCancelled,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .expect("a lease policy"),
    )
    .expect("the origin run starts");
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
}

/// Writes a stage over the origin in `root`: the view manifest of the bundle, and a connection `id`
/// with a `transform` block whose one output `reading_totals` selects every reading. `destination` is
/// the caller's `destination:` block, as YAML ending in a newline. `dir` is the `connections`
/// folder of the bundle.
pub fn write_stage(dir: &Path, root: &Path, id: &str, destination: &str) -> std::path::PathBuf {
    write_manifest(
        dir,
        "origin-view",
        &format!(
            "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: {ORIGIN_CONNECTION}\n  path: {}\n  format: parquet\nstreams:\n  - name: {STREAM}\n",
            root.display()
        ),
    );
    std::fs::write(
        dir.join("reading_totals.sql"),
        format!("SELECT reading_id, value * 2 AS doubled FROM {STREAM}"),
    )
    .expect("write the SQL");
    let connection = dir.join(format!("{id}.yaml"));
    std::fs::write(
        &connection,
        format!(
            "api_version: runnel/v1
kind: connection
id: {id}
source:
  manifest: origin-view
{destination}streams:
  - name: {STREAM}
    sync_mode: incremental
transform:
  outputs:
    reading_totals:
      sql: reading_totals.sql
      primary_key: [reading_id]
output:
  write_mode: append_deduped
  schema: {{type: object}}
  stream_schemas:
    reading_totals:
      type: object
      required: [reading_id]
      properties:
        reading_id: {{type: string}}
        doubled: {{type: integer}}
"
        ),
    )
    .expect("write the connection");
    connection
}

struct Records {
    rows: Vec<Value>,
}

impl HttpPort for Records {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"records": self.rows})).expect("rows serialize"),
        })
    }
}

struct FixedTime;

impl Clock for FixedTime {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-10T12:00:00Z")
            .expect("a time")
            .with_timezone(&Utc)
    }

    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&mut self, _: Duration) {
        panic!("the origin fixture must not retry")
    }

    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(FixedTime))
    }
}
