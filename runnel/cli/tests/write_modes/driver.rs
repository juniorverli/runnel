//! What every destination of the suite shares: the documents of one pipeline, and the `runnel`
//! binary run over them. A destination supplies the lines of its destination document and how it
//! reads its committed view back; this file does the rest.

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

use crate::document_args;
use crate::suite::{PIPELINE_ID, Pair, RunReport, RunRequest, STREAM, Schema, Source};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// The base schema of the stream, as a flow-style YAML mapping. The cursor is typed as a date-time,
/// so a deduplicating mode accepts it.
const BASE_SCHEMA: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string, format: date-time}}}";
/// The base schema and an optional `region`.
const REGION_SCHEMA: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string, format: date-time}, region: {type: string}}}";

/// The text of a schema in a destination document.
fn schema_text(schema: Schema) -> &'static str {
    match schema {
        Schema::Base => BASE_SCHEMA,
        Schema::WithRegion => REGION_SCHEMA,
    }
}

/// A directory for one pipeline: its documents, and whatever a destination keeps under it.
pub struct Workspace {
    /// The `pipelines` folder of the bundle.
    pub dir: PathBuf,
    port: u16,
    pair: Pair,
    /// Environment variables every run of this workspace gets, such as the endpoint of an emulator.
    envs: Vec<(String, String)>,
}

impl Workspace {
    /// Documents for `pair` over `source`. `label` names the directory.
    pub fn new(label: &str, pair: Pair, source: &Source) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-write-modes-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `pipelines` folder of a bundle, beside its `manifests`.
        let dir = dir.join("pipelines");
        std::fs::create_dir_all(&dir).expect("create the workspace");
        let workspace = Self {
            dir: dir.canonicalize().expect("canonical workspace"),
            port: source.port(),
            pair,
            envs: Vec::new(),
        };
        workspace.write("source.yaml", &source_document(workspace.port));
        workspace.write("pipeline.yaml", &pipeline_document(workspace.port, pair));
        workspace
    }

    /// Every run of this workspace gets the variable `key` set to `value`.
    #[must_use]
    pub fn with_env(mut self, key: &str, value: &str) -> Self {
        self.envs.push((key.to_owned(), value.to_owned()));
        self
    }

    pub fn write(&self, name: &str, contents: &str) {
        std::fs::write(self.dir.join(name), contents).expect("write a document");
    }

    /// `runnel run` with the destination fields `fields` (YAML lines that start with `type:`), the
    /// write mode of the pair and the schema of the request.
    pub fn run(&self, fields: &str, request: &RunRequest) -> RunReport {
        self.execute(fields, request, false)
    }

    /// As [`Self::run`], with the process stopped dead after its first staged upload and before its
    /// commit (`RUNNEL_TEST_ABORT_AT=after_upload`, which the object run path reads).
    pub fn run_aborted_after_upload(&self, fields: &str, request: &RunRequest) -> RunReport {
        self.execute(fields, request, true)
    }

    fn execute(&self, fields: &str, request: &RunRequest, abort_after_upload: bool) -> RunReport {
        self.write(
            "destination.yaml",
            &format!(
                "{fields}write_mode: {}\nschema: {}\n",
                self.pair.write_mode,
                schema_text(request.schema)
            ),
        );
        let args = document_args::expand_in(
            &[
                "run".to_owned(),
                "--json".to_owned(),
                "--idempotency-key".to_owned(),
                request.key.clone(),
                "--source".to_owned(),
                "source.yaml".to_owned(),
                "--pipeline".to_owned(),
                "pipeline.yaml".to_owned(),
                "--destination".to_owned(),
                "destination.yaml".to_owned(),
            ],
            &self.dir,
        );
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
        command
            .args(args)
            .env_remove("RUNNEL_CONTROL_BUCKET")
            .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
            .env_remove("RUNNEL_TEST_EGRESS_STRICT")
            .env_remove("RUNNEL_TEST_ABORT_AT")
            .current_dir(&self.dir);
        for (key, value) in &self.envs {
            command.env(key, value);
        }
        if abort_after_upload {
            command.env("RUNNEL_TEST_ABORT_AT", "after_upload");
        }
        report(&command.output().expect("run runnel"))
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        // The bundle is the parent of the `pipelines` folder.
        if let Some(bundle) = self.dir.parent() {
            let _ = std::fs::remove_dir_all(bundle);
        }
    }
}

/// What a run printed: its exit code, the last JSON line of stdout and all the text.
fn report(output: &Output) -> RunReport {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let json = stdout
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .unwrap_or(Value::Null);
    RunReport {
        exit: output.status.code(),
        json,
        text: format!("{stdout}{}", String::from_utf8_lossy(&output.stderr)),
    }
}

/// The manifest of the source: one stream of items, keyed by `id`, read from the `since` bound of
/// its cursor `updated_at`.
fn source_document(port: u16) -> String {
    format!(
        "api_version: runnel/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: http://127.0.0.1:{port}/
check: {{stream_names: [{STREAM}]}}
streams:
  - name: {STREAM}
    path: items
    primary_key: [id]
    records_path: []
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%dT%H:%M:%SZ\"
      start: \"2026-01-01T00:00:00Z\"
      start_param: since
    schema: {{type: object, properties: {{id: {{type: integer}}, name: {{type: string}}, updated_at: {{type: string}}, region: {{type: string}}}}}}
"
    )
}

/// The Pipeline: the stream in the sync mode of the pair, with limits that end a failing run soon.
fn pipeline_document(port: u16, pair: Pair) -> String {
    format!(
        "id: {PIPELINE_ID}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\nlimits:\n  deadline_seconds: 30\n  max_retries: 1\n  max_retry_delay_seconds: 1\nstreams:\n  - name: {STREAM}\n    sync_mode: {}\n",
        pair.sync_mode
    )
}

/// The `Value` of a column as an integer, whether the file stored it as a number or as text.
pub fn integer(value: &Value) -> i64 {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
        .unwrap_or_else(|| panic!("a row has no integer id: {value}"))
}

/// The text of a column, `None` for a null or an absent one.
pub fn text(value: &Value) -> Option<String> {
    value.as_str().map(str::to_owned)
}
