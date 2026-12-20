#![cfg(feature = "local")]
//! `runnel-ops migrate` against a local destination, by exit code and output. The destination
//! holds a commit pointer that names one part and no identity record, as the earlier release
//! left it: no version is recorded, so it is read as version 2. The command refuses it before it
//! writes, a dry run writes nothing either, a destination at the current version is reported as
//! current, and a destination that holds nothing is not created. The rewrite of the parts, the
//! crash and the resume are pinned by the core tests over the same commit protocol, and the
//! rename of each format by the format tests.

#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;
// The loopback receiver of the one test that reads the exported telemetry; the rest of its
// methods belong to the other files that include it.
#[cfg(feature = "otel-otlp")]
#[allow(dead_code)]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;

use std::{
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitPointer, CommittedRun, ObjectRef, POINTER_SCHEMA_VERSION,
    SourceSyncMode, StreamView, WriteMode, pointer_path, record_version,
};
use runnel_core::mapping::OutputIdentity;
use runnel_local::LocalObjectStore;
use serde_json::Value;

const PIPELINE: &str = "survey-memos-example";
const STREAM: &str = "memo_files";
const T: Duration = Duration::from_secs(5);
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Workspace {
    dir: PathBuf,
}

impl Workspace {
    fn new() -> Self {
        let dir = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "runnel-ops-migrate-local-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let workspace = Self { dir };
        workspace.write("source.yaml", SOURCE);
        workspace.write("pipeline.yaml", PIPELINE_DOCUMENT);
        workspace.write(
            "destination.yaml",
            &format!(
                "type: local\npath: {}\nformat: parquet\nwrite_mode: append\nschema: {{type: object, properties: {{id: {{type: string}}, surveyId: {{type: string}}}}}}\n",
                workspace.store().display()
            ),
        );
        workspace
    }

    fn write(&self, name: &str, contents: &str) {
        std::fs::write(self.dir.join(name), contents).unwrap();
    }

    fn store(&self) -> PathBuf {
        self.dir.join("store")
    }

    fn open(&self) -> LocalObjectStore {
        LocalObjectStore::new(self.store()).unwrap()
    }

    /// A commit pointer that names one part of the stream, written as the release before the
    /// version record wrote it: no version record, no identity record of the stream.
    fn commit_unversioned(&self) {
        let mut store = self.open();
        let part = ObjectRef {
            path: format!("raw/{PIPELINE}/{STREAM}/part-0.parquet"),
            generation: 1,
            sha256: "3".repeat(64),
            bytes: 10,
            records: 1,
        };
        let pointer = CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            streams: [(
                STREAM.to_owned(),
                StreamView {
                    identity: OutputIdentity {
                        schema: "1".repeat(64),
                        format: "2".repeat(64),
                    },
                    objects: vec![part.clone()],
                    segments: Vec::new(),
                    previous_identities: Vec::new(),
                    identity_reset: false,
                },
            )]
            .into(),
            history: vec![CommittedRun {
                repair_id: None,
                source_schema_observation: None,
                run_id: "run-1".to_owned(),
                attempt_id: "a".to_owned(),
                stream: STREAM.to_owned(),
                mode: WriteMode::Append,
                source_mode: SourceSyncMode::FullRefresh,
                objects: vec![part],
                prepared_record: None,
            }],
            ..CommitPointer::default()
        };
        let written = CommitControlPort::compare_and_swap(
            &mut store,
            &pointer_path(PIPELINE),
            None,
            serde_json::to_vec(&pointer).unwrap(),
            T,
        )
        .unwrap();
        assert!(matches!(written, CasResult::Written { .. }));
    }

    fn record_current(&self) {
        record_version(&mut self.open(), PIPELINE, 3, T).unwrap();
    }

    /// Every file of the store with its size, in path order.
    fn listing(&self) -> Vec<(PathBuf, u64)> {
        fn walk(dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries {
                let entry = entry.unwrap();
                let meta = entry.metadata().unwrap();
                if meta.is_dir() {
                    walk(&entry.path(), out);
                } else {
                    out.push((entry.path(), meta.len()));
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.store(), &mut out);
        out.sort();
        out
    }

    fn migrate(&self, args: &[&str]) -> Output {
        self.migrate_configured(args, |_| {})
    }

    /// `migrate` with `configure` applied to the command before it runs (an environment, say).
    fn migrate_configured(&self, args: &[&str], configure: impl FnOnce(&mut Command)) -> Output {
        let documents = fixture_pipeline::PipelineFixture::new(
            &self.dir.join("source.yaml"),
            &self.dir.join("pipeline.yaml"),
            &self.dir.join("destination.yaml"),
        )
        .unwrap_or_else(|failure| panic!("the documents must convert: {failure:?}"));
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-ops"));
        command
            .arg("migrate")
            .arg("--pipeline")
            .arg(&documents.pipeline)
            .args(args)
            .arg("--json")
            .current_dir(&self.dir);
        configure(&mut command);
        command.output().expect("run runnel-ops migrate")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn json_of(output: &Output) -> Value {
    let text = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(text.trim()).unwrap_or_else(|error| {
        panic!(
            "no JSON on stdout ({error}): {text}{}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

#[test]
fn a_destination_that_holds_nothing_is_refused_and_not_created() {
    let workspace = Workspace::new();
    for args in [&[][..], &["--dry-run"][..]] {
        let output = workspace.migrate(args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert_eq!(json_of(&output)["code"], "pipeline_not_found");
        assert!(
            !workspace.store().exists(),
            "the migration created the destination"
        );
    }
}

#[test]
fn a_destination_without_identity_records_is_refused_before_any_write() {
    let workspace = Workspace::new();
    workspace.commit_unversioned();
    let before = workspace.listing();
    for args in [&[][..], &["--dry-run"][..]] {
        let output = workspace.migrate(args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let refusal = json_of(&output);
        assert_eq!(
            refusal["code"],
            "RNL-CONTRACT-MIGRATION-IDENTITY-UNAVAILABLE"
        );
        assert_eq!(refusal["streams"][0], STREAM);
        assert!(
            refusal["hint"]
                .as_str()
                .is_some_and(|hint| !hint.is_empty()),
            "the refusal names no hint: {refusal}"
        );
        assert_eq!(
            workspace.listing(),
            before,
            "a refused migration wrote to the destination"
        );
    }
}

#[test]
fn a_destination_at_the_current_version_is_reported_as_current_and_left_alone() {
    let workspace = Workspace::new();
    workspace.commit_unversioned();
    workspace.record_current();
    let before = workspace.listing();
    for args in [&[][..], &["--dry-run"][..]] {
        let output = workspace.migrate(args);
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let report = json_of(&output);
        assert_eq!(report["status"], "current");
        assert_eq!(report["from_version"], 3);
        assert_eq!(report["to_version"], 3);
        assert_eq!(report["steps"], serde_json::json!([]));
        assert_eq!(workspace.listing(), before);
    }
}

/// One migration is one command: the `runnel-ops.migrate` span is counted once, and the child span
/// `runnel.migrate` that carries the mode is a span only, not a second count of the same command.
#[cfg(feature = "otel-otlp")]
#[test]
fn a_migration_is_counted_once_and_keeps_its_child_span() {
    let workspace = Workspace::new();
    workspace.commit_unversioned();
    workspace.record_current();
    let receiver = otlp::Receiver::start();
    let output = workspace.migrate_configured(&[], |command| {
        otlp::clean_environment(command);
        command.env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint());
    });
    assert_eq!(output.status.code(), Some(0), "{output:?}");

    let counted = |label: Option<(&str, &str)>| {
        receiver.metric_total("runnel-ops", "runnel-ops.commands", label)
    };
    assert_eq!(counted(Some(("operation", "runnel-ops.migrate"))), 1);
    assert_eq!(counted(Some(("outcome", "succeeded"))), 1);
    assert_eq!(
        counted(Some(("operation", "runnel.migrate"))),
        0,
        "the child span counted the command a second time"
    );
    assert_eq!(counted(None), 1, "one command, one count");
    let spans = receiver.span_names("runnel-ops");
    assert!(
        spans.contains(&"runnel-ops.migrate".to_owned()),
        "{spans:?}"
    );
    assert!(spans.contains(&"runnel.migrate".to_owned()), "{spans:?}");
    let finished: Vec<_> = receiver
        .log_events()
        .into_iter()
        .filter(|event| {
            event["operation"] == "runnel-ops.migrate" || event["operation"] == "runnel.migrate"
        })
        .collect();
    assert_eq!(finished.len(), 1, "{finished:?}");
    assert_eq!(finished[0]["operation"], "runnel-ops.migrate");
}

#[test]
fn a_timeout_outside_its_range_is_refused() {
    let workspace = Workspace::new();
    for value in ["0", "604801"] {
        let output = workspace.migrate(&["--timeout-seconds", value]);
        assert_ne!(output.status.code(), Some(0), "{output:?}");
    }
}

const SOURCE: &str = "api_version: runnel/v1
kind: manifest
id: fixture-source
version: 0.1.0
base_url: http://127.0.0.1:9/
config_schema:
  type: object
  additionalProperties: false
  properties:
    tenant: {type: string, default: example}
check: {stream_names: [memo_files]}
streams:
  - name: memo_files
    path: survey_memos
    primary_key: [id]
    records_path: [entities]
    files:
      url_path: [memoUris, S, memoUri]
      filename: \"{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}.opus\"
    schema:
      type: object
      properties:
        id: {type: string}
        surveyId: {type: string}
      required: [id]
";

const PIPELINE_DOCUMENT: &str = "id: survey-memos-example
config: {tenant: example}
network:
  insecure_http_hosts: [\"127.0.0.1:9\"]
streams:
  - name: memo_files
    sync_mode: full_refresh
    files:
      allowed_origins: [\"https://127.0.0.1:9\"]
      content_types: [audio/ogg]
      max_file_bytes: 1048576
      max_run_bytes: 104857600
      max_files_per_run: 100
      concurrency: 1
      upload_chunk_bytes: 262144
      timeouts: {first_byte_seconds: 10, idle_seconds: 10, file_seconds: 60}
";
