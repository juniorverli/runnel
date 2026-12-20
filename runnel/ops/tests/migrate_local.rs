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
    ActiveRun, CasResult, CommitControlPort, CommitPointer, CommittedRun, DataVersion,
    ManifestInputs, ObjectRef, POINTER_SCHEMA_VERSION, SourceSyncMode, StreamView, WriteMode,
    pointer_path, read_data_version, read_pointer_snapshot, record_output_schema, record_version,
    stream_key,
};
use runnel_core::execution::ObjectPort;
use runnel_core::mapping::OutputIdentity;
use runnel_core::output_contract::RETIRED_PAYLOAD_COLUMN;
use runnel_local::LocalObjectStore;
use serde_json::Value;

const PIPELINE: &str = "survey-memos-example";
const STREAM: &str = "memo_files";
/// The stage the pipeline file declares, its output table, and the output pipeline `<stage>--<table>`.
const STAGE: &str = "memo-counts";
const TABLE: &str = "memo_summary";
const OUTPUT: &str = "memo-counts--memo_summary";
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
        self.commit_unversioned_holding(None);
    }

    /// [`Self::commit_unversioned`] with a run of an earlier process whose lease has expired.
    fn commit_unversioned_holding(&self, active_run: Option<ActiveRun>) {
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
            active_run,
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

    /// The Pipeline file with a Runnel Transform stage over the stream, whose one output table is
    /// written by the output pipeline `memo-counts--memo_summary`.
    fn with_stage() -> Self {
        let workspace = Self::new();
        workspace.write(
            "pipeline.yaml",
            &format!("{PIPELINE_DOCUMENT}{STAGE_BLOCK}"),
        );
        workspace
    }

    fn write_pointer(&self, pipeline: &str, pointer: &CommitPointer) {
        let written = CommitControlPort::compare_and_swap(
            &mut self.open(),
            &pointer_path(pipeline),
            None,
            serde_json::to_vec(pointer).unwrap(),
            T,
        )
        .unwrap();
        assert!(matches!(written, CasResult::Written { .. }));
    }

    /// The pipeline of the stage as the earlier release left it: its commit advanced the origin
    /// cursor and holds no view of its own, and no version is recorded.
    fn commit_stage_unversioned(&self) {
        let pointer = CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            history: vec![CommittedRun {
                repair_id: None,
                source_schema_observation: None,
                run_id: "run-1".to_owned(),
                attempt_id: "a".to_owned(),
                stream: STREAM.to_owned(),
                mode: WriteMode::Append,
                source_mode: SourceSyncMode::FullRefresh,
                objects: Vec::new(),
                prepared_record: None,
            }],
            ..CommitPointer::default()
        };
        self.write_pointer(STAGE, &pointer);
    }

    /// The output pipeline of the stage as the earlier release left it: one CSV part that holds the
    /// retired payload column, its identity record when `with_identity`, and no version record.
    fn commit_output_unversioned(&self, with_identity: bool) {
        let mut store = self.open();
        let step = &runnel_core::commit::STEPS[0];
        let document = serde_json::json!({
            "mapping_policy": format!("{}x-in-{RETIRED_PAYLOAD_COLUMN};y", step.policy.0),
            "columns": ["id"],
        });
        let identity = OutputIdentity {
            schema: runnel_core::mapping::schema_document_identity(&document).unwrap(),
            format: "csv".to_owned(),
        };
        if with_identity {
            record_output_schema(&mut store, OUTPUT, &identity, &document, T).unwrap();
        }
        let bytes = format!("id,{RETIRED_PAYLOAD_COLUMN}\r\n1,x\r\n").into_bytes();
        let path = format!("raw/{OUTPUT}/{TABLE}/part-0.csv");
        let generation = store.put(&path, bytes.clone(), T).unwrap();
        let part = ObjectRef {
            path,
            generation,
            sha256: runnel_core::digest::sha256_hex(&bytes),
            bytes: bytes.len() as u64,
            records: 1,
        };
        let pointer = CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            streams: [(
                stream_key(None, TABLE),
                StreamView {
                    identity,
                    objects: vec![part],
                    segments: Vec::new(),
                    previous_identities: Vec::new(),
                    identity_reset: false,
                },
            )]
            .into(),
            ..CommitPointer::default()
        };
        self.write_pointer(OUTPUT, &pointer);
    }

    /// The bytes of the one part the output pipeline's view holds now.
    fn output_part(&self) -> Vec<u8> {
        let mut store = self.open();
        let pointer = read_pointer_snapshot(&mut store, OUTPUT, T)
            .unwrap()
            .expect("the output has a pointer");
        let view = pointer.streams.values().next().expect("one stream");
        assert_eq!(view.objects.len(), 1);
        CommitControlPort::read_output(&mut store, &view.objects[0], 1 << 20, T).unwrap()
    }

    fn version_of(&self, pipeline: &str) -> DataVersion {
        read_data_version(&mut self.open(), pipeline, T).unwrap()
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

/// A run that stopped on a destination a newer build wrote.
fn expired_run() -> ActiveRun {
    ActiveRun {
        source_schema_observations: std::collections::BTreeMap::new(),
        run_id: "run-2".to_owned(),
        attempt_id: "a".to_owned(),
        owner: "a process of an earlier run".to_owned(),
        fence: 1,
        lease_deadline: chrono::Utc::now() - chrono::Duration::hours(1),
        created_at: None,
        manifest_inputs: ManifestInputs::default(),
        cursor_boundaries: std::collections::BTreeMap::new(),
        resolved_secret_versions: std::collections::BTreeMap::new(),
        repair_id: None,
    }
}

fn assert_refused_as_newer_and_unchanged(workspace: &Workspace) {
    let before = workspace.listing();
    for args in [&[][..], &["--dry-run"][..]] {
        let output = workspace.migrate(args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let refusal = json_of(&output);
        assert_eq!(refusal["code"], "RNL-CONTRACT-VERSION-NEWER", "{refusal}");
        assert_eq!(refusal["version"], 4, "{refusal}");
        assert_eq!(refusal["supported_version"], 3, "{refusal}");
        assert!(
            refusal["hint"]
                .as_str()
                .is_some_and(|hint| hint.contains("newer version") && hint.contains("upgrade")),
            "the refusal names no upgrade hint: {refusal}"
        );
        assert_eq!(
            workspace.listing(),
            before,
            "a migration wrote to a destination of a newer contract version"
        );
    }
}

/// A destination a newer build wrote (its version record is above this build's): this build never
/// migrates it down. Whatever the destination holds, nothing is written.
#[test]
fn a_destination_of_a_newer_contract_version_is_refused_and_left_alone() {
    let workspace = Workspace::new();
    workspace.commit_unversioned();
    record_version(&mut workspace.open(), PIPELINE, 4, T).unwrap();
    assert_eq!(
        read_data_version(&mut workspace.open(), PIPELINE, T).unwrap(),
        DataVersion::Version(4)
    );
    assert_refused_as_newer_and_unchanged(&workspace);
}

/// The recovery of an expired run is a write: it must not reach a destination of a newer version.
#[test]
fn an_expired_run_on_a_destination_of_a_newer_contract_version_is_not_recovered() {
    let workspace = Workspace::new();
    workspace.commit_unversioned_holding(Some(expired_run()));
    record_version(&mut workspace.open(), PIPELINE, 4, T).unwrap();
    assert_refused_as_newer_and_unchanged(&workspace);
}

/// The command was counted once whatever it moved: the `runnel-ops.migrate` span is the only count
/// and the only finish event, and the child span `runnel.migrate` keeps its `outcome` and `mode`
/// attributes and is a span only, not a second count of the same command.
#[cfg(feature = "otel-otlp")]
fn assert_counted_once_with_its_child_span(receiver: &otlp::Receiver) {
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
    let child = receiver.assert_span("runnel-ops", "runnel.migrate");
    for key in ["outcome", "mode"] {
        assert!(
            child
                .attributes
                .iter()
                .any(|attribute| attribute.key == key),
            "the child span lost its `{key}` attribute: {:?}",
            child.attributes
        );
    }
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
    assert_counted_once_with_its_child_span(&receiver);
}

/// The command moves three pipelines (the Pipeline's own, the stage, the stage's output) and is
/// still one command: one count, one finish event, one child span.
#[cfg(feature = "otel-otlp")]
#[test]
fn a_migration_of_a_stage_and_its_output_is_still_counted_once() {
    let workspace = Workspace::with_stage();
    workspace.commit_unversioned();
    workspace.record_current();
    workspace.commit_stage_unversioned();
    workspace.commit_output_unversioned(true);
    let receiver = otlp::Receiver::start();
    let output = workspace.migrate_configured(&[], |command| {
        otlp::clean_environment(command);
        command.env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint());
    });
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let report = json_of(&output);
    assert_eq!(stage_entry(&report, STAGE)["status"], "migrated");
    assert_eq!(stage_entry(&report, OUTPUT)["status"], "migrated");
    assert_counted_once_with_its_child_span(&receiver);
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

/// The stage of the Pipeline file: Runnel Transform over the stream, with one output table. Its SQL
/// file is not read by the migration: the file names the ids, and the ids name the state.
const STAGE_BLOCK: &str = "transform:
  memo-counts:
    inputs: [{stream: memo_files}]
    outputs:
      memo_summary:
        sql: sql/summary.sql
        primary_key: [id]
        schema:
          type: object
          required: [id]
          properties:
            id: {type: string}
";

/// The entry of `stages` in the report for the pipeline `pipeline_id`.
fn stage_entry<'a>(report: &'a Value, pipeline_id: &str) -> &'a Value {
    report["stages"]
        .as_array()
        .expect("the report lists stages")
        .iter()
        .find(|entry| entry["pipeline_id"] == pipeline_id)
        .unwrap_or_else(|| panic!("no entry for {pipeline_id} in {report}"))
}

#[test]
fn a_file_without_a_stage_reports_no_stage_pipelines() {
    let workspace = Workspace::new();
    workspace.commit_unversioned();
    workspace.record_current();
    let output = workspace.migrate(&[]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert_eq!(json_of(&output)["stages"], serde_json::json!([]));
}

#[test]
fn a_stage_and_its_output_that_the_earlier_release_wrote_are_migrated_and_a_second_run_changes_nothing()
 {
    let workspace = Workspace::with_stage();
    workspace.commit_unversioned();
    workspace.record_current();
    workspace.commit_stage_unversioned();
    workspace.commit_output_unversioned(true);
    assert_eq!(workspace.version_of(STAGE), DataVersion::Version(2));
    assert_eq!(workspace.version_of(OUTPUT), DataVersion::Version(2));
    let before = workspace.listing();

    // The dry run lists the stage's own pipeline and the output, and writes nothing.
    let output = workspace.migrate(&["--dry-run"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let report = json_of(&output);
    assert_eq!(report["status"], "current");
    let stage = stage_entry(&report, STAGE);
    assert_eq!(stage["status"], "planned");
    assert_eq!(stage["stage"], STAGE);
    assert_eq!(stage["tool"], "transform");
    assert_eq!(stage["table"], Value::Null);
    let table = stage_entry(&report, OUTPUT);
    assert_eq!(table["status"], "planned");
    assert_eq!(table["table"], TABLE);
    assert_eq!(table["steps"][0]["streams"][0]["parts"], 1);
    assert_eq!(table["steps"][0]["streams"][0]["parts_rewritten"], 0);
    assert_eq!(workspace.listing(), before, "a dry run wrote");
    assert_eq!(workspace.version_of(OUTPUT), DataVersion::Version(2));

    // The migration rewrites the output's part with the column renamed, and records version 3 for
    // the stage and for the output.
    let output = workspace.migrate(&[]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let report = json_of(&output);
    assert_eq!(stage_entry(&report, STAGE)["status"], "migrated");
    let table = stage_entry(&report, OUTPUT);
    assert_eq!(table["status"], "migrated");
    assert_eq!(table["steps"][0]["streams"][0]["parts_rewritten"], 1);
    assert_eq!(workspace.version_of(STAGE), DataVersion::Version(3));
    assert_eq!(workspace.version_of(OUTPUT), DataVersion::Version(3));
    assert_eq!(
        String::from_utf8(workspace.output_part()).unwrap(),
        "id,_runnel_record_json\r\n1,x\r\n"
    );

    // Run again, the command finds both current and changes nothing.
    let after = workspace.listing();
    let output = workspace.migrate(&[]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let report = json_of(&output);
    assert_eq!(stage_entry(&report, STAGE)["status"], "current");
    assert_eq!(stage_entry(&report, OUTPUT)["status"], "current");
    assert_eq!(workspace.listing(), after, "the second run wrote");
}

#[test]
fn a_stage_that_never_ran_is_reported_as_holding_nothing_and_a_dry_run_writes_nothing() {
    let workspace = Workspace::with_stage();
    workspace.commit_unversioned();
    workspace.record_current();
    let before = workspace.listing();
    for args in [&["--dry-run"][..], &[][..]] {
        let output = workspace.migrate(args);
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let report = json_of(&output);
        assert_eq!(report["status"], "current");
        assert_eq!(stage_entry(&report, STAGE)["status"], "new");
        assert_eq!(stage_entry(&report, OUTPUT)["status"], "new");
        if args.contains(&"--dry-run") {
            assert_eq!(workspace.listing(), before);
        }
    }
}

#[test]
fn a_stage_output_without_an_identity_record_stops_the_migration_and_names_its_pipeline() {
    let workspace = Workspace::with_stage();
    workspace.commit_unversioned();
    workspace.record_current();
    workspace.commit_output_unversioned(false);
    let before = workspace.listing();
    for args in [&["--dry-run"][..], &[][..]] {
        let output = workspace.migrate(args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let refusal = json_of(&output);
        assert_eq!(
            refusal["code"],
            "RNL-CONTRACT-MIGRATION-IDENTITY-UNAVAILABLE"
        );
        assert_eq!(refusal["pipeline_id"], OUTPUT);
        assert_eq!(
            workspace.listing(),
            before,
            "a refused migration wrote to the destination"
        );
    }
}
