#![cfg(feature = "local")]
//! End-to-end tests for `runnel-ops export` against a real local object store.
//!
//! Each fixture commits through `runnel_core::commit::run_object_with_ports` and
//! `runnel_formats::ConfiguredRecordSink`, so the store holds real commit pointers,
//! schema documents, and Parquet, Avro, CSV or ORC parts.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CommitControlPort, LeasePolicy, TerminalStatus, parse_pointer_object, pointer_path,
    run_object_with_ports,
};
use runnel_core::execution::{
    Clock, DestinationFormat, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits,
    NeverCancelled, ObjectPort, SecretPort, SecretValue,
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use runnel_local::LocalObjectStore;
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BYTES: usize = 4 * 1024 * 1024;
const PIPELINE_ID: &str = "sample-local";
static NEXT: AtomicUsize = AtomicUsize::new(0);

const MANIFEST_YAML: &str = r#"api_version: runnel/v1
kind: manifest
id: sample-api
version: 0.1.0
base_url: https://example.invalid/
auth:
  type: none
streams:
  - name: alpha
    path: alpha
    method: GET
    records_path: [items]
    pagination:
      type: none
    schema:
      type: object
      properties:
        id: {type: integer}
        label: {type: string}
        active: {type: boolean}
      required: [id, label, active]
  - name: beta
    path: beta
    method: GET
    records_path: [items]
    pagination:
      type: none
    schema:
      type: object
      properties:
        id: {type: integer}
        label: {type: string}
      required: [id, label]
"#;

struct Fixture {
    dir: PathBuf,
    format: DestinationFormat,
}

impl Fixture {
    fn new(name: &str, format: DestinationFormat, streams: &[&str]) -> Self {
        let dir = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "runnel-ops-export-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let format_name = match format {
            DestinationFormat::Parquet => "parquet",
            DestinationFormat::Avro => "avro",
            DestinationFormat::Csv => "csv",
            DestinationFormat::Orc => "orc",
            DestinationFormat::Jsonl => "jsonl",
        };
        let fixture = Self { dir, format };
        fixture.write("manifests/sample-source/manifest.yaml", MANIFEST_YAML);
        let mut pipeline = format!(
            "api_version: runnel/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: sample-source\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: {format_name}\nstreams:\n",
            fixture.store_dir().display()
        );
        for stream in streams {
            pipeline.push_str(&format!(
                "  - name: {stream}\n    sync_mode: full_refresh\n"
            ));
        }
        pipeline.push_str("output:\n  write_mode: overwrite\n");
        fixture.write("pipelines/pipeline.yaml", &pipeline);
        fixture
    }

    fn write(&self, name: &str, contents: &str) {
        let path = self.dir.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }

    fn pipeline_path(&self) -> PathBuf {
        self.dir.join("pipelines/pipeline.yaml")
    }

    fn store_dir(&self) -> PathBuf {
        self.dir.join("store")
    }

    fn out_dir(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    fn commit(&self, run_id: &str, replies: Vec<Value>, part_records: usize) {
        runnel_local::register_local().unwrap();
        let loaded =
            runnel_core::load_pipeline(&self.pipeline_path(), runnel_core::LoadScope::All, None)
                .unwrap_or_else(|failure| panic!("load pipeline: {failure:?}"));
        let mut store = LocalObjectStore::new(self.store_dir()).unwrap();
        let output = store.clone();
        let mut http = FakeHttp {
            replies: replies.into(),
        };
        let mut clock = FixedClock(
            DateTime::parse_from_rfc3339("2026-05-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        let (manifest, reused) = run_object_with_ports(
            &loaded,
            run_id,
            "attempt-1",
            "test-worker",
            &Limits {
                requests: 16,
                pages: 16,
                records: 100,
                response_bytes: MAX_BYTES,
                total_bytes: MAX_BYTES,
                retries: 0,
                ..Limits::default()
            },
            |destination| {
                ConfiguredRecordSink::new(
                    output,
                    destination,
                    loaded.pipeline_id.clone(),
                    run_id.to_owned(),
                    "attempt-1".to_owned(),
                    BatchLimits {
                        records: part_records,
                        bytes: MAX_BYTES,
                        upload_timeout: TIMEOUT,
                    },
                )
            },
            &mut store,
            &mut http,
            &mut NoSecrets,
            &mut clock,
            &NeverCancelled,
            LeasePolicy::new(
                Duration::from_secs(30),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(300),
                Duration::from_secs(10),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(!reused);
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
    }

    fn export(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
            .arg("export")
            .arg("--pipeline")
            .arg(self.pipeline_path())
            .args(args)
            .output()
            .expect("run runnel-ops export")
    }

    /// Decode one exported part. An ORC part carries no Runnel metadata, so its reader takes the
    /// format schema the runtime compiles for the stream, control columns included. Parquet and
    /// Avro parts carry their own.
    fn decode_file(&self, path: &Path, schema: &Value) -> Vec<Value> {
        let bytes = fs::read(path).unwrap();
        match self.format {
            DestinationFormat::Parquet => {
                runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 1_000).unwrap()
            }
            DestinationFormat::Avro => {
                runnel_formats::decode_avro_records(&bytes, MAX_BYTES, 1_000).unwrap()
            }
            DestinationFormat::Orc => {
                let mapper = runnel_core::mapping::Mapper::compile_with_metadata(schema, "orc");
                let format_schema = mapper.unwrap().format_schema().clone();
                runnel_formats::decode_orc_records(&bytes, &format_schema, MAX_BYTES, 1_000)
                    .unwrap()
            }
            DestinationFormat::Jsonl => {
                let mapper = runnel_core::mapping::Mapper::compile_with_metadata(schema, "jsonl");
                let format_schema = mapper.unwrap().format_schema().clone();
                runnel_formats::decode_jsonl_records(&bytes, &format_schema, MAX_BYTES, 1_000)
                    .unwrap()
            }
            DestinationFormat::Csv => {
                unreachable!("CSV parts are checked as text, not decoded here")
            }
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct FakeHttp {
    replies: VecDeque<Value>,
}

impl HttpPort for FakeHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let reply = self.replies.pop_front().expect("unexpected HTTP request");
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&reply).unwrap(),
        })
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("unexpected secret lookup")
    }
}

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }

    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&mut self, _: Duration) {
        panic!("unexpected sleep")
    }
}

/// Snapshot of every file path and its bytes in a directory tree.
fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let rel = path.strip_prefix(base).unwrap().to_path_buf();
                out.insert(rel, fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn project_alpha(rows: &[Value]) -> Vec<(i64, String, bool)> {
    rows.iter()
        .map(|row| {
            (
                row["id"].as_i64().unwrap(),
                row["label"].as_str().unwrap().to_owned(),
                row["active"].as_bool().unwrap(),
            )
        })
        .collect()
}

/// The schema of stream `alpha` in `MANIFEST_YAML`.
fn alpha_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "label": {"type": "string"}, "active": {"type": "boolean"}},
        "required": ["id", "label", "active"]
    })
}

/// The schema of stream `beta` in `MANIFEST_YAML`.
fn beta_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "label": {"type": "string"}},
        "required": ["id", "label"]
    })
}

fn project_beta(rows: &[Value]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|row| {
            (
                row["id"].as_i64().unwrap(),
                row["label"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[test]
fn exports_committed_records_for_every_format_without_mutating_store() {
    for (label, format, ext) in [
        ("parquet", DestinationFormat::Parquet, "parquet"),
        ("avro", DestinationFormat::Avro, "avro"),
        ("csv", DestinationFormat::Csv, "csv"),
        ("orc", DestinationFormat::Orc, "orc"),
        ("jsonl", DestinationFormat::Jsonl, "jsonl"),
    ] {
        let fixture = Fixture::new(label, format, &["alpha", "beta"]);
        fixture.commit(
            "run-1",
            vec![
                json!({"items": [
                    {"id": 1, "label": "one", "active": true},
                    {"id": 2, "label": "two", "active": false},
                    {"id": 3, "label": "three", "active": true},
                ]}),
                json!({"items": [
                    {"id": 10, "label": "ten"},
                    {"id": 20, "label": "twenty"},
                ]}),
            ],
            2,
        );

        // Add an unreferenced staging object; export must ignore it.
        let mut store = LocalObjectStore::new(fixture.store_dir()).unwrap();
        store
            .put(
                &format!("staging/{PIPELINE_ID}/uncommitted/a/part-00000000.{ext}"),
                b"not-committed".to_vec(),
                TIMEOUT,
            )
            .unwrap();

        let before = snapshot_tree(&fixture.store_dir());

        // 1. Export to directory (plain text summary).
        let out_text = fixture.out_dir("out-text");
        let output = fixture.export(&["--out", out_text.to_str().unwrap()]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{label}: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty(), "{label}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("alpha"), "{label}: {stdout}");
        assert!(stdout.contains("beta"), "{label}: {stdout}");
        assert!(stdout.contains("2 stream(s)"), "{label}: {stdout}");
        assert!(stdout.contains("3 part(s)"), "{label}: {stdout}");
        assert!(stdout.contains("5 record(s)"), "{label}: {stdout}");

        // Check files per stream. Parquet and Avro parts decode as plain files; a CSV part is text.
        let alpha_part_0 = out_text.join(format!("alpha/part-00000000.{ext}"));
        let alpha_part_1 = out_text.join(format!("alpha/part-00000001.{ext}"));
        let beta_part_0 = out_text.join(format!("beta/part-00000000.{ext}"));
        assert!(alpha_part_0.is_file(), "{label}");
        assert!(alpha_part_1.is_file(), "{label}");
        assert!(beta_part_0.is_file(), "{label}");

        if fixture.format == DestinationFormat::Csv {
            // A header naming the control columns and the declared ones, then the two records of the part.
            let text = fs::read_to_string(&alpha_part_0).unwrap();
            let header: Vec<&str> = text.lines().next().unwrap().split(',').collect();
            assert!(
                ["_runnel_raw_id", "id", "label", "active"]
                    .iter()
                    .all(|column| header.contains(column)),
                "{label}: {header:?}"
            );
            assert_eq!(header.last(), Some(&"_runnel_record_json"), "{label}");
            assert_eq!(text.lines().count(), 3, "{label}: a header and two records");
        } else {
            let mut exported_alpha = fixture.decode_file(&alpha_part_0, &alpha_schema());
            exported_alpha.extend(fixture.decode_file(&alpha_part_1, &alpha_schema()));
            assert_eq!(
                project_alpha(&exported_alpha),
                vec![
                    (1, "one".into(), true),
                    (2, "two".into(), false),
                    (3, "three".into(), true),
                ],
                "{label}"
            );
            let exported_beta = fixture.decode_file(&beta_part_0, &beta_schema());
            assert_eq!(
                project_beta(&exported_beta),
                vec![(10, "ten".into()), (20, "twenty".into())],
                "{label}"
            );
        }

        // 2. Export to directory with --json summary.
        let out_json = fixture.out_dir("out-json");
        let json_output = fixture.export(&["--out", out_json.to_str().unwrap(), "--json"]);
        assert_eq!(json_output.status.code(), Some(0), "{label}");
        assert!(json_output.stderr.is_empty(), "{label}");
        let report: Value = serde_json::from_slice(&json_output.stdout).unwrap();
        assert_eq!(report["totals"]["streams"], 2);
        assert_eq!(report["totals"]["parts"], 3);
        assert_eq!(report["totals"]["records"], 5);
        assert!(report["totals"]["bytes"].as_u64().unwrap() > 0);

        // 3. Export as JSONL (all streams, stable order).
        let jsonl_output = fixture.export(&["--jsonl"]);
        assert_eq!(
            jsonl_output.status.code(),
            Some(0),
            "{label}: stderr={}",
            String::from_utf8_lossy(&jsonl_output.stderr)
        );
        assert!(jsonl_output.stderr.is_empty(), "{label}");
        let lines: Vec<Value> = String::from_utf8(jsonl_output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 5, "{label}");
        assert_eq!(
            project_alpha(&lines[..3]),
            vec![
                (1, "one".into(), true),
                (2, "two".into(), false),
                (3, "three".into(), true),
            ]
        );
        assert_eq!(
            project_beta(&lines[3..]),
            vec![(10, "ten".into()), (20, "twenty".into())]
        );

        // 4. Filter to one stream by label and by raw stream key.
        for selector in ["beta", r#"[null,"beta"]"#] {
            let filtered = fixture.export(&["--stream", selector, "--jsonl"]);
            assert_eq!(filtered.status.code(), Some(0), "{label} {selector}");
            assert!(filtered.stderr.is_empty(), "{label} {selector}");
            let filtered_rows: Vec<Value> = String::from_utf8(filtered.stdout)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(
                project_beta(&filtered_rows),
                vec![(10, "ten".into()), (20, "twenty".into())],
                "{label} {selector}"
            );
        }

        // Verify the local store was not modified in any way.
        let after = snapshot_tree(&fixture.store_dir());
        assert_eq!(before, after, "{label}: export must not modify the store");
    }
}

#[test]
fn jsonl_max_records_returns_exact_count_in_stable_order() {
    let fixture = Fixture::new("max-records", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [
            {"id": 1, "label": "r1", "active": true},
            {"id": 2, "label": "r2", "active": false},
            {"id": 3, "label": "r3", "active": true},
            {"id": 4, "label": "r4", "active": false},
            {"id": 5, "label": "r5", "active": true},
        ]})],
        3,
    );

    for limit in [1usize, 3, 4] {
        let output = fixture.export(&["--jsonl", "--max-records", &limit.to_string()]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "limit={limit}, stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let rows: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), limit);
        let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        let expected: Vec<i64> = (1..=limit as i64).collect();
        assert_eq!(ids, expected);
    }

    let zero = fixture.export(&["--jsonl", "--max-records", "0"]);
    assert_eq!(zero.status.code(), Some(64));
    assert!(zero.stdout.is_empty());
}

#[test]
fn unknown_stream_exits_with_usage_code_and_lists_existing_streams() {
    let fixture = Fixture::new(
        "unknown-stream",
        DestinationFormat::Parquet,
        &["alpha", "beta"],
    );
    fixture.commit(
        "run-1",
        vec![
            json!({"items": [{"id": 1, "label": "one", "active": true}]}),
            json!({"items": [{"id": 2, "label": "two"}]}),
        ],
        10,
    );

    let out_dir = fixture.out_dir("unused-out");
    for args in [
        vec!["--stream", "gamma", "--jsonl"],
        vec!["--stream", "gamma", "--out", out_dir.to_str().unwrap()],
    ] {
        let output = fixture.export(&args);
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("gamma"), "{stderr}");
        assert!(stderr.contains("alpha"), "{stderr}");
        assert!(stderr.contains("beta"), "{stderr}");
    }
    assert!(!out_dir.exists());
}

#[test]
fn store_with_no_commit_reports_documented_condition() {
    let fixture = Fixture::new("no-commit", DestinationFormat::Parquet, &["alpha"]);

    // Case 1: store directory does not exist yet.
    let out_a = fixture.out_dir("out-a");
    for args in [vec!["--jsonl"], vec!["--out", out_a.to_str().unwrap()]] {
        let output = fixture.export(&args);
        assert_eq!(output.status.code(), Some(1), "missing dir: {args:?}");
        assert!(output.stdout.is_empty(), "missing dir: {args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("pipeline_not_found"), "{stderr}");
    }
    assert!(!out_a.exists());

    // Case 2: store directory exists, initialized, but no commit pointer yet.
    let _store = LocalObjectStore::new(fixture.store_dir()).unwrap();
    let output = fixture.export(&["--out", out_a.to_str().unwrap(), "--json"]);
    assert_eq!(output.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["code"], "pipeline_not_found");
    assert!(!out_a.exists());
}

#[test]
fn existing_output_file_is_not_overwritten() {
    let fixture = Fixture::new("no-overwrite", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [{"id": 1, "label": "one", "active": true}]})],
        10,
    );

    let out_dir = fixture.out_dir("out");
    let first = fixture.export(&["--out", out_dir.to_str().unwrap()]);
    assert_eq!(first.status.code(), Some(0));

    let part_file = out_dir.join("alpha/part-00000000.parquet");
    let sentinel = b"existing-file-must-stay-intact";
    fs::write(&part_file, sentinel).unwrap();

    let second = fixture.export(&["--out", out_dir.to_str().unwrap()]);
    assert_eq!(second.status.code(), Some(2));
    assert!(second.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("export_output_exists"), "{stderr}");
    assert_eq!(fs::read(&part_file).unwrap(), sentinel);
}

#[test]
fn rejects_output_inside_the_local_store() {
    let fixture = Fixture::new("store-output", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [{"id": 1, "label": "one", "active": true}]})],
        10,
    );
    let before = snapshot_tree(&fixture.store_dir());
    let out = fixture.store_dir().join("exported");
    let output = fixture.export(&["--out", out.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("export_output_path_invalid"));
    assert!(!out.exists());
    assert_eq!(snapshot_tree(&fixture.store_dir()), before);
}

#[test]
fn corrupted_object_is_detected_and_nothing_is_reported_exported() {
    let fixture = Fixture::new("corrupt", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [
            {"id": 1, "label": "one", "active": true},
            {"id": 2, "label": "two", "active": false},
        ]})],
        10,
    );

    // Flip one byte in the committed object file on disk.
    let mut store = LocalObjectStore::open_existing(fixture.store_dir()).unwrap();
    let pointer_obj = store
        .read(&pointer_path(PIPELINE_ID), TIMEOUT)
        .unwrap()
        .unwrap();
    let pointer = parse_pointer_object(&pointer_obj).unwrap();
    let object_ref = &pointer.streams[r#"[null,"alpha"]"#].objects[0];
    let object_file = fixture
        .store_dir()
        .join("objects")
        .join(runnel_core::digest::sha256_hex(&object_ref.path));
    let mut raw = fs::read(&object_file).unwrap();
    let last = raw.len() - 1;
    raw[last] ^= 0x01;
    fs::write(&object_file, raw).unwrap();

    // --out mode: detects corruption, writes no exported part, reports nothing exported.
    let out_dir = fixture.out_dir("out-corrupt");
    let out_res = fixture.export(&["--out", out_dir.to_str().unwrap()]);
    assert_eq!(out_res.status.code(), Some(1));
    assert!(
        out_res.stdout.is_empty(),
        "stdout must stay empty on corruption: {}",
        String::from_utf8_lossy(&out_res.stdout)
    );
    let stderr = String::from_utf8_lossy(&out_res.stderr);
    assert!(stderr.contains("export_object_corrupt"), "{stderr}");
    assert!(!out_dir.join("alpha/part-00000000.parquet").exists());

    // --jsonl mode: detects corruption, emits no JSONL lines on stdout.
    let jsonl_res = fixture.export(&["--jsonl"]);
    assert_eq!(jsonl_res.status.code(), Some(1));
    assert!(
        jsonl_res.stdout.is_empty(),
        "stdout must stay empty on corruption: {}",
        String::from_utf8_lossy(&jsonl_res.stdout)
    );
    let stderr = String::from_utf8_lossy(&jsonl_res.stderr);
    assert!(stderr.contains("export_object_corrupt"), "{stderr}");
}

#[test]
fn mode_conflicts_and_missing_flags_exit_with_usage_code() {
    let fixture = Fixture::new("usage", DestinationFormat::Parquet, &["alpha"]);
    let out_dir = fixture.out_dir("out");

    for args in [
        vec![],
        vec!["--out", out_dir.to_str().unwrap(), "--jsonl"],
        vec!["--out", out_dir.to_str().unwrap(), "--max-records", "5"],
    ] {
        let output = fixture.export(&args);
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
}

/// Whether this build has a writer for the `duckdb` destination. The feature of this package is not the
/// only way to it: a workspace build can turn on `duckdb` of `runnel-destinations` for another package.
/// The `runnel-ops` binary of this package is built in the same Cargo invocation as this test
/// executable, so both have the same answer, provided no test replaces the binary (the nested builds of
/// the tests of other packages go to a target directory of their own).
fn duckdb_compiled() -> bool {
    runnel_destinations::register().expect("destination registration");
    runnel_core::destinations::runtime("duckdb").is_some()
}

#[test]
fn unsupported_destination_is_refused_with_supported_types() {
    let fixture = Fixture::new("unsupported-dest", DestinationFormat::Parquet, &["alpha"]);
    fixture.write(
        "pipelines/pipeline.yaml",
        &format!(
            "api_version: runnel/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: sample-source\ndestination:\n  manifest: duckdb\n  config:\n    path: sample.duckdb\nstreams:\n  - name: alpha\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  table_prefix: runnel\n"
        ),
    );
    let output = fixture.export(&["--jsonl"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    if duckdb_compiled() {
        assert!(
            stderr.contains("RNL-DESTINATION-OPERATION-UNSUPPORTED"),
            "{stderr}"
        );
        assert!(stderr.contains("local"), "{stderr}");
    } else {
        assert!(stderr.contains("RNL-TYPE-NOT-COMPILED"), "{stderr}");
        assert!(stderr.contains("feature `duckdb`"), "{stderr}");
    }
}
