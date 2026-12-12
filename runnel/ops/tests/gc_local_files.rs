#![cfg(feature = "local")]
//! `runnel-ops gc --files` against a local destination. The committed parts are REAL: the
//! production record sink writes them in Parquet and in Avro from the output schema the loaded
//! documents give the `files` stream, the local file sink lands the files, and the commit pointer
//! names the parts as a run's commit does. The binary reads them with the production column
//! reader. The age of a file is its modification time, which the test sets.

#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use std::{
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, SystemTime},
};

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitPointer, CommittedRun, ObjectRef, POINTER_SCHEMA_VERSION,
    SourceSyncMode, StreamView, WriteMode, parse_pointer_object, pointer_path,
};
use runnel_core::execution::{ObjectPort, RecordSink};
use runnel_core::file_download::{FileCreate, FileSink};
use runnel_core::mapping::OutputIdentity;
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use runnel_local::{LocalFileSink, LocalObjectStore};
use serde_json::{Value, json};

const CONNECTION: &str = "survey-memos-example";
const STREAM: &str = "memo_files";
const T: Duration = Duration::from_secs(5);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Workspace {
    dir: PathBuf,
}

impl Workspace {
    fn new(format: &str) -> Self {
        let dir = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "runnel-ops-gc-local-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let workspace = Self { dir };
        workspace.write("source.yaml", SOURCE);
        workspace.write("connection.yaml", CONNECTION_DOCUMENT);
        workspace.write(
            "destination.yaml",
            &format!(
                "type: local\npath: {}\nformat: {format}\nwrite_mode: append\nschema: {{type: object, properties: {{id: {{type: string}}, surveyId: {{type: string}}}}}}\n",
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

    fn file(&self, name: &str) -> PathBuf {
        self.store()
            .join(format!("raw/{CONNECTION}/_files/{STREAM}/{name}"))
    }

    /// Land a file as a run does and return the URI its row carries.
    fn land(&self, name: &str) -> String {
        std::fs::create_dir_all(self.store()).unwrap();
        let object = format!("raw/{CONNECTION}/_files/{STREAM}/{name}");
        let body = body_of(name);
        let created = LocalFileSink::new(&self.store())
            .create(
                &FileCreate {
                    name: &object,
                    content_type: "audio/ogg",
                    expected_bytes: None,
                    max_bytes: 1 << 20,
                    timeout: T,
                },
                &mut std::io::Cursor::new(body),
            )
            .unwrap();
        created.path
    }

    /// The file the object store keeps an object in: the digest of the object name.
    fn object_file(&self, name: &str) -> PathBuf {
        use sha2::Digest;
        self.store()
            .join("objects")
            .join(hex::encode(sha2::Sha256::digest(name.as_bytes())))
    }

    fn age_object(&self, name: &str, age: Duration) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(self.object_file(name))
            .unwrap()
            .set_modified(SystemTime::now() - age)
            .unwrap();
    }

    fn object_exists(&self, name: &str) -> bool {
        self.object_file(name).exists()
    }

    fn age(&self, name: &str, age: Duration) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(self.file(name))
            .unwrap()
            .set_modified(SystemTime::now() - age)
            .unwrap();
    }

    /// Commit one part whose rows name `files`, written by the production sink.
    fn commit(&self, run: &str, files: &[&str]) {
        crate::register();
        let loaded = fixture_connection::load(
            &self.dir.join("source.yaml"),
            &self.dir.join("connection.yaml"),
            &self.dir.join("destination.yaml"),
        )
        .unwrap_or_else(|failure| panic!("the documents must load: {failure:?}"));
        let destination = loaded.plan.destination().unwrap();
        let mut store = LocalObjectStore::new(self.store()).unwrap();
        let rows = files
            .iter()
            .map(|name| {
                let uri = format!("file://{}", self.file(name).display());
                let body = body_of(name);
                json!({
                    "id": name,
                    "surveyId": format!("conv-{name}"),
                    "_runnel_raw_id": format!("raw-{run}-{name}"),
                    "_runnel_extracted_at": "2026-01-01T00:00:00Z",
                    "_runnel_loaded_at": "2026-01-01T00:00:00Z",
                    "_runnel_metadata_json": "{}",
                    "_runnel_generation_id": null,
                    "_runnel_data_json": "{}",
                    "_runnel_file_path": uri,
                    "_runnel_file_generation": null,
                    "_runnel_file_bytes": body.len(),
                    "_runnel_file_sha256": runnel_core::digest::sha256_hex(&body),
                    "_runnel_file_content_type": "audio/ogg",
                    "_runnel_file_status": "stored",
                    "_runnel_file_reason": null,
                    "_runnel_file_http_status": null,
                })
            })
            .collect::<Vec<Value>>();
        let mut sink = ConfiguredRecordSink::new(
            store.clone(),
            destination,
            CONNECTION.to_owned(),
            run.to_owned(),
            "a".to_owned(),
            BatchLimits {
                records: 1_000,
                bytes: 1 << 20,
                upload_timeout: T,
            },
        )
        .unwrap();
        sink.page(0, &rows).unwrap();
        let part = ConfiguredRecordSink::finish(sink)
            .unwrap()
            .objects
            .into_iter()
            .next()
            .unwrap()
            .object_ref();
        let key = loaded.file_raw_names().into_keys().next().unwrap();
        commit(&mut store, run, &key, part);
    }

    fn gc(&self, args: &[&str]) -> Output {
        // The same documents the commit above loaded, as the linked form the command takes.
        let documents = fixture_connection::ConnectionFixture::new(
            &self.dir.join("source.yaml"),
            &self.dir.join("connection.yaml"),
            &self.dir.join("destination.yaml"),
        )
        .unwrap_or_else(|failure| panic!("the documents must convert: {failure:?}"));
        Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
            .arg("gc")
            .arg("--connection")
            .arg(&documents.connection)
            .args(args)
            .current_dir(&self.dir)
            .output()
            .expect("run runnel-ops gc")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn register() {
    runnel_local::register_local().unwrap();
}

fn body_of(name: &str) -> Vec<u8> {
    format!("audio-bytes-of-{name}").into_bytes()
}

fn commit(store: &mut LocalObjectStore, run: &str, key: &str, part: ObjectRef) {
    let path = pointer_path(CONNECTION);
    let current = CommitControlPort::read(store, &path, T).unwrap();
    let mut pointer = current
        .as_ref()
        .map(|stored| parse_pointer_object(stored).unwrap())
        .unwrap_or(CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            ..CommitPointer::default()
        });
    let view = pointer
        .streams
        .entry(key.to_owned())
        .or_insert_with(|| StreamView {
            identity: OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            objects: Vec::new(),
            segments: Vec::new(),
            previous_identities: Vec::new(),
            identity_reset: false,
        });
    view.objects.push(part.clone());
    pointer.history.push(CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run.to_owned(),
        attempt_id: "a".to_owned(),
        stream: key.to_owned(),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::FullRefresh,
        objects: vec![part],
        prepared_record: None,
    });
    let written = CommitControlPort::compare_and_swap(
        store,
        &path,
        current.map(|stored| stored.generation),
        serde_json::to_vec(&pointer).unwrap(),
        T,
    )
    .unwrap();
    assert!(matches!(written, CasResult::Written { .. }));
}

/// Two referenced files, one old orphan and one young orphan, committed in `format`.
fn story(format: &str) -> Workspace {
    let workspace = Workspace::new(format);
    for name in ["r1.opus", "r2.opus", "old.opus", "young.opus"] {
        workspace.land(name);
    }
    workspace.commit("run-1", &["r1.opus", "r2.opus"]);
    for name in ["r1.opus", "r2.opus", "old.opus"] {
        workspace.age(name, DAY * 30);
    }
    workspace
}

fn report(output: &Output) -> Value {
    let text = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(text.trim()).unwrap_or_else(|error| {
        panic!(
            "no JSON report ({error}): {text}{}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

fn names(files: &Value) -> Vec<String> {
    let mut names = files
        .as_array()
        .unwrap()
        .iter()
        .map(|file| {
            Path::new(file["path"].as_str().unwrap())
                .file_name()
                .unwrap()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn a_dry_run_lists_the_old_orphan_of_real_parts_and_deletes_nothing() {
    for format in ["parquet", "avro"] {
        let workspace = story(format);
        let output = workspace.gc(&["--files", "--json"]);
        assert_eq!(output.status.code(), Some(0), "{format}: {output:?}");
        let files = &report(&output)["files"];
        assert_eq!(files["listed"], 4, "{format}");
        assert_eq!(names(&files["found"]), ["old.opus"], "{format}");
        assert_eq!(names(&files["deleted"]), Vec::<String>::new(), "{format}");
        for name in ["r1.opus", "r2.opus", "old.opus", "young.opus"] {
            assert!(workspace.file(name).exists(), "{format}: {name}");
        }
    }
}

#[test]
fn delete_removes_only_the_old_orphan_and_the_committed_rows_still_resolve() {
    for format in ["parquet", "avro"] {
        let workspace = story(format);
        let output = workspace.gc(&["--files", "--delete", "--json"]);
        assert_eq!(output.status.code(), Some(0), "{format}: {output:?}");
        let files = &report(&output)["files"];
        assert_eq!(names(&files["deleted"]), ["old.opus"], "{format}");
        assert!(!workspace.file("old.opus").exists(), "{format}");
        for name in ["r1.opus", "r2.opus", "young.opus"] {
            assert!(workspace.file(name).exists(), "{format}: {name} stays");
        }
        for name in ["r1.opus", "r2.opus"] {
            assert_eq!(
                std::fs::read(workspace.file(name)).unwrap(),
                body_of(name),
                "{format}: {name}"
            );
        }
        // Nothing is left to do, and the young orphan waits for the floor.
        let again = workspace.gc(&["--files", "--delete", "--json"]);
        assert_eq!(again.status.code(), Some(0), "{format}");
        assert_eq!(
            names(&report(&again)["files"]["found"]),
            Vec::<String>::new()
        );
        assert_eq!(report(&again)["files"]["listed"], 3, "{format}");
    }
}

#[test]
fn a_young_orphan_survives_delete_until_the_floor_has_passed() {
    let workspace = Workspace::new("parquet");
    workspace.land("r1.opus");
    workspace.land("young.opus");
    workspace.commit("run-1", &["r1.opus"]);
    workspace.age("r1.opus", DAY * 30);
    workspace.age("young.opus", DAY * 6);
    let output = workspace.gc(&["--files", "--delete", "--json"]);
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        names(&report(&output)["files"]["deleted"]),
        Vec::<String>::new()
    );
    assert!(workspace.file("young.opus").exists());
    // `--min-age-hours` can only make the wait longer, never shorter than the floor.
    workspace.age("young.opus", DAY * 8);
    let longer = workspace.gc(&["--files", "--delete", "--min-age-hours", "240", "--json"]);
    assert_eq!(
        names(&report(&longer)["files"]["deleted"]),
        Vec::<String>::new()
    );
    assert!(workspace.file("young.opus").exists());
    let output = workspace.gc(&["--files", "--delete", "--json"]);
    assert_eq!(names(&report(&output)["files"]["deleted"]), ["young.opus"]);
}

#[test]
fn the_text_report_names_each_file_and_counts() {
    let workspace = story("parquet");
    let output = workspace.gc(&["--files"]);
    assert_eq!(output.status.code(), Some(0));
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("unreferenced file "), "{text}");
    assert!(text.contains("old.opus"), "{text}");
    assert!(
        text.contains(
            "4 files listed, 1 unreferenced, 0 deleted, 0 skipped (gone or changed), 0 failed."
        ),
        "{text}"
    );
}

#[test]
fn without_files_only_the_staging_of_dead_runs_is_collected() {
    let workspace = story("parquet");
    let dead =
        "_runnel/staging/survey-memos-example/dead-run/a/stream=memo_files/part-00000.parquet";
    let other =
        "_runnel/staging/another-connection/dead-run/a/stream=memo_files/part-00000.parquet";
    let mut store = LocalObjectStore::new(workspace.store()).unwrap();
    for name in [dead, other] {
        ObjectPort::put(&mut store, name, b"orphaned part".to_vec(), T).unwrap();
        workspace.age_object(name, DAY * 30);
    }
    drop(store);

    let listed = report(&workspace.gc(&["--json"]));
    assert_eq!(listed["staging"]["found"][0]["path"], dead, "{listed}");
    assert_eq!(listed["staging"]["found"].as_array().unwrap().len(), 1);
    assert!(listed["files"].is_null(), "{listed}");
    assert!(workspace.object_exists(dead));

    let output = workspace.gc(&["--delete", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let deleted = report(&output);
    assert_eq!(deleted["staging"]["deleted"][0]["path"], dead, "{deleted}");
    assert!(!workspace.object_exists(dead));
    assert!(workspace.object_exists(other));
    assert!(
        workspace.file("old.opus").exists(),
        "landed files need --files"
    );
}

#[test]
fn a_directory_without_the_connection_is_refused_before_any_deletion() {
    let workspace = Workspace::new("parquet");
    let orphan = workspace.land("old.opus");
    workspace.age("old.opus", DAY * 30);
    let output = workspace.gc(&["--files", "--delete", "--json"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"code\":\"connection_not_found\",\"hint\":\"Check the connection ID and control location and confirm the connection has run.\"}\n"
    );
    assert!(orphan.starts_with("file://") && workspace.file("old.opus").exists());
}

const SOURCE: &str = "type: DeclarativeSource
version: 0.1.0
spec:
  type: Spec
  connection_specification:
    type: object
    properties:
      tenant: {type: string, default: example}
check: {type: CheckStream, stream_names: [memo_files]}
streams:
  - type: DeclarativeStream
    name: memo_files
    primary_key: [id]
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: http://127.0.0.1:9/
        path: survey_memos
        http_method: GET
        authenticator: {type: NoAuth}
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: [entities]}
    file_uploader:
      type: FileUploader
      requester:
        type: HttpRequester
        url_base: \"{{ download_target }}\"
        http_method: GET
      download_target_extractor:
        type: DpathExtractor
        field_path: [memoUris, S, memoUri]
      filename_extractor: \"{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}.opus\"
    schema_loader:
      type: InlineSchemaLoader
      schema:
        type: object
        properties:
          id: {type: string}
          surveyId: {type: string}
        required: [id]
";

const CONNECTION_DOCUMENT: &str = "id: survey-memos-example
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
