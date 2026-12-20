#![allow(dead_code, unused_imports)]
#![cfg(all(feature = "http", feature = "localfs"))]
//! The output contract migration through the binaries, on a local destination. A destination
//! written under contract version 2 is refused by `runnel run` before anything is written, a dry run
//! of `runnel-ops migrate` writes nothing, the migration moves it to the current version, a second
//! migration finds nothing to do, and `runnel run` then appends rows with the current column next to
//! the migrated ones.
//!
//! The version 2 destination is made from a real run of the current build: its parts are written
//! again under the retired column name, its schema document and identity are the ones the retired
//! mapping policy hashes to, every record that names a part names it as the version 2 release wrote
//! it, and its version record is removed, which is what a destination of the earlier release looks
//! like (`support/contract_version_two.rs`).
//!
//! What happens after the migration is proven here too, each through the binaries: the overwrite and
//! both deduplicating modes write on a migrated view and `runnel-ops gc` keeps everything a view or
//! the history names and collects what nothing names; a destination with an archive of older history
//! releases its superseded parts; a Runnel Transform stage over a migrated origin reads only the
//! records written after the migration, and its own pipeline and output are migrated by the same
//! command; the runs of before the migration are listed and replayed. The scenario that needs a
//! store this machine cannot run without a service (a repartition, which only Cloud Storage
//! supports) is in `object_store_emulators/migration.rs`.

#[path = "support/companion_binary.rs"]
mod companion_binary;
#[path = "support/contract_version_two.rs"]
mod contract_version_two;
#[path = "support/document_args.rs"]
mod document_args;
use std::{
    collections::BTreeSet,
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, SystemTime},
};

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitPointer, DataVersion, ObjectRef, POINTER_SCHEMA_VERSION,
    StateResetAudit, ViewCursor, archive_overflow, parse_pointer_object, pointer_path,
    read_data_version, read_schema_document, read_view_increment, record_version,
};
use runnel_core::execution::{Compression, DestinationFormat, ObjectPort};
use runnel_core::output_contract::{CONTRACT_VERSION, PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
use runnel_local::LocalObjectStore;
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(30);
const PIPELINE: &str = "contract-items";
/// The Runnel Transform stage of the derived pipeline, and the pipeline of its one output table.
const STAGE: &str = "derived-items";
const OUTPUT: &str = "derived-items--items_clean";

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-contract-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `pipelines` folder of a bundle, beside its `manifests`.
        let dir = dir.join("pipelines");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) {
        let path = self.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn store(&self) -> PathBuf {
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

/// A plain HTTP server over rows it can be told to change. `GET /items?since=T` answers the rows
/// whose `updated_at` is at or after T (every row when there is no `since`).
struct Api {
    port: u16,
    rows: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    fn start(rows: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let rows = Arc::new(Mutex::new(rows));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (stop, rows) = (stop.clone(), rows.clone());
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
            stop,
            handle: Some(handle),
        }
    }

    /// What the API answers from now on.
    fn set_rows(&self, rows: Vec<Value>) {
        *self.rows.lock().unwrap() = rows;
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

const ITEM_SCHEMA: &str = "{type: object, properties: {id: {type: integer}, name: {type: string}}}";
const DATED_SCHEMA: &str = "{type: object, properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string, format: date-time}}}";

fn item(id: i64, name: &str) -> Value {
    json!({"id": id, "name": name})
}

/// A row of day `day` of January 2026, the cursor of an incremental stream.
fn dated(id: i64, name: &str, day: u32) -> Value {
    json!({"id": id, "name": name, "updated_at": format!("2026-01-{day:02}T00:00:00Z")})
}

fn write_documents(workspace: &Workspace, port: u16) {
    write_documents_with(workspace, port, "full_refresh", "append", ITEM_SCHEMA);
}

/// The three documents of the raw destination: a stream of `sync_mode` written in `write_mode` to
/// `workspace.store()` as Parquet.
fn write_documents_with(
    workspace: &Workspace,
    port: u16,
    sync_mode: &str,
    write_mode: &str,
    schema: &str,
) {
    let incremental = if sync_mode == "incremental" {
        "    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%dT%H:%M:%SZ\"
      start: \"2026-01-01T00:00:00Z\"
      start_param: since
"
    } else {
        ""
    };
    workspace.write(
        "raw-source.yaml",
        &format!(
            "api_version: runnel/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: http://127.0.0.1:{port}/
check: {{stream_names: [items]}}
streams:
  - name: items
    path: items
    primary_key: [id]
    records_path: []
{incremental}    schema: {schema}
"
        ),
    );
    workspace.write(
        "raw-pipeline.yaml",
        &format!(
            "id: {PIPELINE}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\nstreams:\n  - name: items\n    sync_mode: {sync_mode}\n"
        ),
    );
    workspace.write(
        "raw-destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: parquet\nwrite_mode: {write_mode}\nschema: {schema}\n",
            workspace.store().display()
        ),
    );
}

fn run_args(workspace: &Workspace, command: &[&str]) -> Vec<String> {
    let mut args: Vec<String> = command.iter().map(|part| (*part).to_owned()).collect();
    args.extend(
        ["--source", "raw-source.yaml"]
            .into_iter()
            .chain(["--pipeline", "raw-pipeline.yaml"])
            .chain(["--destination", "raw-destination.yaml"])
            .map(str::to_owned),
    );
    document_args::expand_in(&args, &workspace.0)
}

fn runnel_run(workspace: &Workspace, key: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(run_args(
            workspace,
            &["run", "--json", "--idempotency-key", key],
        ))
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .env_remove("RUNNEL_TEST_EGRESS_STRICT")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel")
}

/// The Pipeline document the bundle composed for the three settings files, which `runnel-ops`
/// takes with `--pipeline`.
fn bundle_pipeline(workspace: &Workspace) -> String {
    let args = run_args(workspace, &["validate"]);
    let at = args
        .iter()
        .position(|arg| arg == "--pipeline")
        .expect("the bundle names its pipeline");
    args[at + 1].clone()
}

/// The `runnel-ops` binary of the same build profile, built with its default features into a
/// directory of its own (`support/companion_binary.rs` says why), so the `runnel-ops` of the test
/// run that the `runnel-ops` integration tests execute is never replaced.
fn ops_binary() -> PathBuf {
    companion_binary::companion_binary("runnel-ops", "runnel-ops")
}

/// The `runnel-transform` binary, built the same way.
fn transform_binary() -> PathBuf {
    companion_binary::companion_binary("runnel-transform-cli", "runnel-transform")
}

fn migrate(workspace: &Workspace, binary: &Path, extra: &[&str]) -> Output {
    migrate_pipeline(
        workspace,
        binary,
        Path::new(&bundle_pipeline(workspace)),
        extra,
    )
}

/// `runnel-ops migrate` of the Pipeline document `pipeline`.
fn migrate_pipeline(
    workspace: &Workspace,
    binary: &Path,
    pipeline: &Path,
    extra: &[&str],
) -> Output {
    Command::new(binary)
        .args(["migrate", "--json", "--pipeline"])
        .arg(pipeline)
        .args(extra)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel-ops")
}

/// `runnel-ops migrate`, which succeeded with `status`.
fn migrated_with(output: &Output, status: &str) -> Value {
    assert_eq!(output.status.code(), Some(0), "{}", rendered(output));
    let report = json_of(output);
    assert_eq!(report["status"], status, "{report}");
    report
}

/// The entry of `stages` of a migration report for the pipeline `pipeline_id`.
fn stage_entry<'a>(report: &'a Value, pipeline_id: &str) -> &'a Value {
    report["stages"]
        .as_array()
        .expect("the report lists stages")
        .iter()
        .find(|entry| entry["pipeline_id"] == pipeline_id)
        .unwrap_or_else(|| panic!("no entry for {pipeline_id} in {report}"))
}

/// `runnel-ops gc` of the raw destination: staged objects older than an hour, listed or deleted.
fn gc(workspace: &Workspace, binary: &Path, extra: &[&str]) -> Value {
    let output = Command::new(binary)
        .args(["gc", "--json", "--min-age-hours", "1", "--pipeline"])
        .arg(bundle_pipeline(workspace))
        .args(extra)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel-ops gc");
    assert_eq!(output.status.code(), Some(0), "{}", rendered(&output));
    json_of(&output)
}

/// The paths of the objects `report` lists under `staging.<field>`.
fn staged_paths(report: &Value, field: &str) -> BTreeSet<String> {
    report["staging"][field]
        .as_array()
        .unwrap_or_else(|| panic!("no staging.{field} in {report}"))
        .iter()
        .map(|object| object["path"].as_str().expect("a path").to_owned())
        .collect()
}

fn json_of(output: &Output) -> Value {
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("no JSON on stdout: {}", rendered(output)))
}

fn succeeded(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0), "{}", rendered(output));
    let result = json_of(output);
    assert_eq!(result["status"], "succeeded", "{result}");
    result
}

/// Every file of the store with its size, in path order.
fn listing(root: &Path) -> Vec<(PathBuf, u64)> {
    fn walk(dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let entry = entry.unwrap();
            if entry.metadata().unwrap().is_dir() {
                walk(&entry.path(), out);
            } else {
                out.push((entry.path(), entry.metadata().unwrap().len()));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, &mut out);
    out.sort();
    out
}

/// Makes the destination at `root` what the earlier release left (`support/contract_version_two.rs`).
/// Returns each part as the run wrote it and as the earlier release did.
fn make_version_2(root: &Path) -> Vec<(ObjectRef, ObjectRef)> {
    make_version_2_of(root, &[PIPELINE], &[])
}

/// The same for the pipelines `pipelines` of the store at `root`, whose cursors were taken over the
/// view `origin` of another pipeline.
fn make_version_2_of(
    root: &Path,
    pipelines: &[&str],
    origin: &[ObjectRef],
) -> Vec<(ObjectRef, ObjectRef)> {
    let mut store = LocalObjectStore::open_existing_writable(root.to_owned())
        .unwrap()
        .expect("the destination holds a store");
    contract_version_two::make_version_two(&mut store, pipelines, origin, TIMEOUT)
}

/// The commit pointer of `pipeline` in the store at `root`.
fn pointer_of(root: &Path, pipeline: &str) -> CommitPointer {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let current = store
        .read(&pointer_path(pipeline), TIMEOUT)
        .unwrap()
        .expect("the pipeline has a pointer");
    parse_pointer_object(&current).unwrap()
}

/// The parts the pointer's views name, in view order.
fn view_parts(root: &Path, pipeline: &str) -> Vec<ObjectRef> {
    pointer_of(root, pipeline)
        .streams
        .values()
        .flat_map(|view| view.objects.clone())
        .collect()
}

/// The parts the pointer's views name, in view order.
fn view_objects_of(root: &Path) -> Vec<ObjectRef> {
    view_parts(root, PIPELINE)
}

/// Every part a view or an inline history entry of `pipeline` names.
fn named_parts(root: &Path, pipeline: &str) -> Vec<ObjectRef> {
    let pointer = pointer_of(root, pipeline);
    let mut parts: Vec<ObjectRef> = pointer
        .streams
        .values()
        .flat_map(|view| view.objects.clone())
        .collect();
    parts.extend(pointer.history.iter().flat_map(|run| run.objects.clone()));
    parts
}

/// The version the data of `pipeline` in the store at `root` has.
fn version_of(root: &Path, pipeline: &str) -> DataVersion {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    read_data_version(&mut store, pipeline, TIMEOUT).unwrap()
}

/// Every row of the committed view of `stream` of `pipeline` in the store at `root`, decoded as
/// the readers decode it.
fn rows_of(root: &Path, pipeline: &str, stream: &str) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, stream)).unwrap();
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        pipeline,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = read_schema_document(store, pipeline, &identity.schema, TIMEOUT)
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

/// Every row of the stream's committed view, decoded as the readers decode it.
fn view_rows(root: &Path) -> Vec<Value> {
    rows_of(root, PIPELINE, "items")
}

/// The rows of `rows` by id, each as `(id, name)`.
fn by_id(rows: &[Value]) -> Vec<(i64, String)> {
    let mut found: Vec<(i64, String)> = rows
        .iter()
        .map(|row| {
            (
                row["id"].as_i64().expect("an id"),
                row["name"].as_str().expect("a name").to_owned(),
            )
        })
        .collect();
    found.sort();
    found
}

/// Every row carries the current payload column and not the retired one.
fn assert_current_columns(rows: &[Value]) {
    for row in rows {
        assert!(row.get(PAYLOAD_COLUMN).is_some(), "{row}");
        assert!(row.get(RETIRED_PAYLOAD_COLUMN).is_none(), "{row}");
    }
}

/// Every object file of the store last written `age` ago, as the age of a staged object is its
/// modification time.
fn age_objects(root: &Path, age: Duration) {
    let old = SystemTime::now() - age;
    for entry in std::fs::read_dir(root.join("objects")).unwrap() {
        let entry = entry.unwrap();
        if entry.metadata().unwrap().is_file() {
            std::fs::OpenOptions::new()
                .write(true)
                .open(entry.path())
                .unwrap()
                .set_modified(old)
                .unwrap();
        }
    }
}

/// Gives the pointer of `pipeline` in the store at `root` an archive, as a pointer that has run for
/// long has: more state reset audits than the window of the pointer holds are moved into a segment.
/// The segment holds no part, so it is not rewritten by the version 2 fake (its path is the
/// digest of its content).
fn archive_audits(root: &Path, pipeline: &str, count: usize) {
    let mut store = LocalObjectStore::open_existing_writable(root.to_owned())
        .unwrap()
        .expect("the destination holds a store");
    let current = store
        .read(&pointer_path(pipeline), TIMEOUT)
        .unwrap()
        .expect("the pipeline has a pointer");
    let mut pointer = parse_pointer_object(&current).unwrap();
    for number in 0..count {
        pointer.state_reset_audits.push(StateResetAudit {
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: pipeline.to_owned(),
            stream_key: serde_json::to_string(&(None::<&str>, "items")).unwrap(),
            reset_id: format!("reset-{number:04}"),
            reset_at: chrono::Utc::now(),
        });
    }
    archive_overflow(&mut store, pipeline, &mut pointer, TIMEOUT).unwrap();
    assert!(
        pointer.archive_head.is_some(),
        "{count} audits did not overflow the window of the pointer"
    );
    let swapped = store
        .compare_and_swap(
            &pointer_path(pipeline),
            Some(current.generation),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    assert!(matches!(swapped, CasResult::Written { .. }));
}

#[test]
fn a_version_2_destination_is_refused_migrated_and_then_written_by_a_run() {
    let workspace = Workspace::new();
    let api = Api::start(vec![item(1, "alpha"), item(2, "beta")]);
    write_documents(&workspace, api.port);

    // 1. A run of the current build writes version 3, which the test turns into version 2.
    succeeded(&runnel_run(&workspace, "first"));
    make_version_2(&workspace.store());
    let version_2 = listing(&workspace.store());
    let parts_of_version_2 = view_objects_of(&workspace.store());
    assert!(!parts_of_version_2.is_empty());

    // 2. A run against it refuses with the migration code and writes nothing.
    let refused = runnel_run(&workspace, "second");
    assert_ne!(refused.status.code(), Some(0), "{}", rendered(&refused));
    assert!(
        rendered(&refused).contains("RNL-CONTRACT-MIGRATION-REQUIRED"),
        "{}",
        rendered(&refused)
    );
    assert!(
        rendered(&refused).contains("runnel-ops migrate"),
        "the refusal names the command: {}",
        rendered(&refused)
    );
    assert_eq!(
        listing(&workspace.store()),
        version_2,
        "a refused run wrote"
    );

    // 3. A dry run reports the plan and writes nothing.
    let ops = ops_binary();
    let planned = migrate(&workspace, &ops, &["--dry-run"]);
    assert_eq!(planned.status.code(), Some(0), "{}", rendered(&planned));
    let plan = json_of(&planned);
    assert_eq!(plan["status"], "planned", "{plan}");
    assert_eq!(plan["from_version"], 2);
    assert_eq!(plan["to_version"], 3);
    assert_eq!(listing(&workspace.store()), version_2, "a dry run wrote");

    // 4. The migration moves the destination to version 3, and a second one finds nothing to do.
    let migrated = migrate(&workspace, &ops, &[]);
    assert_eq!(migrated.status.code(), Some(0), "{}", rendered(&migrated));
    let report = json_of(&migrated);
    assert_eq!(report["status"], "migrated", "{report}");
    assert_eq!(report["steps"][0]["from"], 2);
    assert_eq!(report["steps"][0]["to"], 3);
    let again = migrate(&workspace, &ops, &[]);
    assert_eq!(again.status.code(), Some(0), "{}", rendered(&again));
    assert_eq!(json_of(&again)["status"], "current");

    // The parts the version 2 release wrote are gone, and the view names their replacements, which
    // are stored; the records of the run still name the old ones.
    let mut check = LocalObjectStore::open_existing(workspace.store()).unwrap();
    for old in &parts_of_version_2 {
        assert!(
            check.verify_output(old, TIMEOUT).is_err(),
            "{} outlived the migration",
            old.path
        );
    }
    let moved = view_objects_of(&workspace.store());
    assert_eq!(moved.len(), parts_of_version_2.len());
    for part in &moved {
        assert!(part.path.contains("contract-3-"), "{}", part.path);
        check.verify_output(part, TIMEOUT).unwrap();
    }

    // A run id that succeeded before the migration is replayed, and writes nothing: its records
    // name parts that no longer exist, and the migration recorded where they went.
    let replayed = runnel_run(&workspace, "first");
    assert_eq!(replayed.status.code(), Some(0), "{}", rendered(&replayed));
    assert_eq!(view_rows(&workspace.store()).len(), 2, "a replay wrote");

    // 5. The migrated rows carry the current column.
    let migrated_rows = view_rows(&workspace.store());
    assert_eq!(migrated_rows.len(), 2, "{migrated_rows:?}");
    assert_current_columns(&migrated_rows);

    // 6. A run now succeeds and appends rows with the current column next to the migrated ones.
    succeeded(&runnel_run(&workspace, "third"));
    let rows = view_rows(&workspace.store());
    assert_eq!(rows.len(), 4, "append keeps the migrated rows: {rows:?}");
    assert_current_columns(&rows);

    // 7. Both runs are replayed after a run of the current build, and a second migration still
    // finds nothing to do.
    for key in ["first", "third"] {
        let replayed = runnel_run(&workspace, key);
        assert_eq!(replayed.status.code(), Some(0), "{}", rendered(&replayed));
    }
    assert_eq!(view_rows(&workspace.store()).len(), 4, "a replay wrote");
    let last = migrate(&workspace, &ops, &[]);
    assert_eq!(last.status.code(), Some(0), "{}", rendered(&last));
    assert_eq!(json_of(&last)["status"], "current");
}

/// What a migrated view does under one write mode: a run overwrites it or merges into it by key,
/// the runs of before the migration are listed with when their stream last made progress, and
/// `runnel-ops gc` collects what nothing names (a staged part under a migrated name too) and none
/// of what a view or the history names.
fn a_migrated_destination_takes_a_run_in_mode(sync_mode: &str, write_mode: &str) {
    let workspace = Workspace::new();
    let api = Api::start(vec![dated(1, "alpha", 1), dated(2, "beta", 2)]);
    write_documents_with(&workspace, api.port, sync_mode, write_mode, DATED_SCHEMA);
    let first = succeeded(&runnel_run(&workspace, "first"));
    make_version_2(&workspace.store());
    let ops = ops_binary();
    let report = migrated_with(&migrate(&workspace, &ops, &[]), "migrated");
    let stream = &report["steps"][0]["streams"][0];
    assert_eq!(stream["parts_deleted"], stream["parts"], "{report}");
    assert_eq!(stream["parts_kept"], 0, "{report}");
    let migrated_parts = view_objects_of(&workspace.store());
    assert!(!migrated_parts.is_empty());

    // 1. A run writes on the migrated view: the row of an id that came again is the newest one,
    // and the row that is new is there; no key is twice in the view of a mode that merges by key.
    api.set_rows(vec![
        dated(1, "alpha", 1),
        dated(2, "beta-2", 3),
        dated(3, "gamma", 4),
    ]);
    let second = succeeded(&runnel_run(&workspace, "second"));
    let rows = view_rows(&workspace.store());
    assert_eq!(
        by_id(&rows),
        [
            (1, "alpha".to_owned()),
            (2, "beta-2".to_owned()),
            (3, "gamma".to_owned())
        ],
        "{write_mode}: {rows:?}"
    );
    assert_current_columns(&rows);
    assert_eq!(
        version_of(&workspace.store(), PIPELINE),
        DataVersion::Version(3)
    );

    // 2. The two runs of before and after the migration are listed, and the stream's last progress
    // is the run after it.
    let status = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["status", "--json", "--pipeline"])
        .arg(bundle_pipeline(&workspace))
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel status");
    assert_eq!(status.status.code(), Some(0), "{}", rendered(&status));
    let listed = json_of(&status);
    let runs = listed["runs"].as_array().expect("the runs are listed");
    assert_eq!(runs.len(), 2, "{listed}");
    for run in runs {
        assert_eq!(run["state"], "succeeded", "{listed}");
    }
    let progress = &listed["streams"][0];
    assert_eq!(
        progress["last_progress_run_id"], second["run_id"],
        "{listed}"
    );
    assert!(
        progress["last_progress_at"].is_string(),
        "no time for the last progress: {listed}"
    );

    // 3. A part nothing names is collected, under a migrated name or not, and nothing a view or
    // the history names is: the parts the first run's history names stay although the view no
    // longer holds them.
    let root = workspace.store();
    let sample = named_parts(&root, PIPELINE)
        .into_iter()
        .next()
        .expect("a part is named");
    let directory = sample
        .path
        .rsplit_once('/')
        .expect("a staged path")
        .0
        .to_owned();
    let orphans: BTreeSet<String> = [
        format!("{directory}/contract-3-part-00042.parquet"),
        format!("{directory}/part-00043.parquet"),
    ]
    .into();
    {
        let mut store = LocalObjectStore::open_existing_writable(root.clone())
            .unwrap()
            .expect("the destination holds a store");
        for orphan in &orphans {
            store
                .put(orphan, b"left by a run that stopped".to_vec(), TIMEOUT)
                .unwrap();
        }
    }
    age_objects(&root, Duration::from_secs(2 * 3600));
    let named: BTreeSet<String> = named_parts(&root, PIPELINE)
        .into_iter()
        .map(|part| part.path)
        .collect();
    let before = listing(&root);
    let found = gc(&workspace, &ops, &[]);
    let listed_paths = staged_paths(&found, "found");
    assert!(
        orphans.is_subset(&listed_paths),
        "{write_mode}: gc did not find the parts nothing names: {found}"
    );
    assert!(
        listed_paths.is_disjoint(&named),
        "{write_mode}: gc lists a part a view or the history names: {found}"
    );
    assert_eq!(listing(&root), before, "a listing deleted");
    let deleted = gc(&workspace, &ops, &["--delete"]);
    assert!(
        orphans.is_subset(&staged_paths(&deleted, "deleted")),
        "{write_mode}: {deleted}"
    );
    let mut check = LocalObjectStore::open_existing(root.clone()).unwrap();
    for orphan in &orphans {
        assert!(
            check.read(orphan, TIMEOUT).unwrap().is_none(),
            "{orphan} was not collected"
        );
    }
    for part in named_parts(&root, PIPELINE)
        .iter()
        .chain(migrated_parts.iter())
    {
        check
            .verify_output(part, TIMEOUT)
            .unwrap_or_else(|error| panic!("{} was collected: {error:?}", part.path));
    }

    // 4. Every record still reads: both runs replay, and the rows stay.
    let rows_before = view_rows(&root);
    for key in ["first", "second"] {
        let replayed = runnel_run(&workspace, key);
        assert_eq!(replayed.status.code(), Some(0), "{}", rendered(&replayed));
    }
    assert_eq!(view_rows(&root), rows_before, "a replay changed the rows");
    assert_eq!(
        succeeded(&runnel_run(&workspace, "first"))["run_id"],
        first["run_id"]
    );
    let last = migrate(&workspace, &ops, &[]);
    assert_eq!(json_of(&last)["status"], "current");
}

#[test]
fn an_overwrite_on_a_migrated_view_replaces_it_and_gc_keeps_what_the_history_names() {
    a_migrated_destination_takes_a_run_in_mode("full_refresh", "overwrite");
}

#[test]
fn an_overwrite_deduped_run_on_a_migrated_view_keeps_one_row_per_key_and_gc_keeps_what_the_history_names()
 {
    a_migrated_destination_takes_a_run_in_mode("full_refresh", "overwrite_deduped");
}

#[test]
fn an_append_deduped_run_on_a_migrated_view_merges_by_key_and_gc_keeps_what_the_history_names() {
    a_migrated_destination_takes_a_run_in_mode("incremental", "append_deduped");
}

/// A pointer that has an archive of older history used to keep every part a migration superseded
/// for ever. Its parts are released, and every reader still works.
#[test]
fn a_destination_with_an_archive_is_migrated_its_superseded_parts_are_released_and_every_reader_works()
 {
    let workspace = Workspace::new();
    let api = Api::start(vec![item(1, "alpha"), item(2, "beta")]);
    write_documents(&workspace, api.port);
    succeeded(&runnel_run(&workspace, "first"));
    succeeded(&runnel_run(&workspace, "second"));
    // More audits than the pointer's window holds: the oldest move into an archive segment.
    archive_audits(&workspace.store(), PIPELINE, 70);
    make_version_2(&workspace.store());
    assert!(
        pointer_of(&workspace.store(), PIPELINE)
            .archive_head
            .is_some(),
        "the fake lost the archive"
    );
    let parts_of_version_2 = view_objects_of(&workspace.store());
    assert_eq!(parts_of_version_2.len(), 2);

    let ops = ops_binary();
    let report = migrated_with(&migrate(&workspace, &ops, &[]), "migrated");
    let stream = &report["steps"][0]["streams"][0];
    assert_eq!(stream["parts_rewritten"], 2, "{report}");
    assert_eq!(stream["parts_deleted"], 2, "{report}");
    assert_eq!(stream["parts_kept"], 0, "{report}");
    let mut check = LocalObjectStore::open_existing(workspace.store()).unwrap();
    for old in &parts_of_version_2 {
        assert!(
            check.verify_output(old, TIMEOUT).is_err(),
            "{} outlived the migration",
            old.path
        );
    }
    assert!(
        pointer_of(&workspace.store(), PIPELINE)
            .archive_head
            .is_some(),
        "the migration lost the archive"
    );

    // Every reader: the view, the listing of the runs, the replay of both runs, a new run, the
    // collection of garbage, and a second migration.
    let rows = view_rows(&workspace.store());
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_current_columns(&rows);
    let status = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["status", "--json", "--pipeline"])
        .arg(bundle_pipeline(&workspace))
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel status");
    assert_eq!(status.status.code(), Some(0), "{}", rendered(&status));
    let listed = json_of(&status);
    assert_eq!(listed["runs"].as_array().map(Vec::len), Some(2), "{listed}");
    // Nothing has run since the migration: the stream's last progress is a run of before it, whose
    // manifest names parts that are gone.
    assert_eq!(
        listed["streams"][0]["last_progress_run_id"],
        listed["runs"]
            .as_array()
            .and_then(|runs| runs
                .iter()
                .find(|run| run["run_id"] == listed["streams"][0]["last_progress_run_id"]))
            .map_or(Value::Null, |run| run["run_id"].clone()),
        "{listed}"
    );
    assert!(
        listed["streams"][0]["last_progress_at"].is_string(),
        "no time for the last progress of before the migration: {listed}"
    );
    for key in ["first", "second"] {
        let replayed = runnel_run(&workspace, key);
        assert_eq!(replayed.status.code(), Some(0), "{}", rendered(&replayed));
    }
    succeeded(&runnel_run(&workspace, "third"));
    assert_eq!(view_rows(&workspace.store()).len(), 6);
    age_objects(&workspace.store(), Duration::from_secs(2 * 3600));
    let found = gc(&workspace, &ops, &[]);
    let named: BTreeSet<String> = named_parts(&workspace.store(), PIPELINE)
        .into_iter()
        .map(|part| part.path)
        .collect();
    assert!(
        staged_paths(&found, "found").is_disjoint(&named),
        "gc lists a part a view or the history names: {found}"
    );
    assert_eq!(
        json_of(&migrate(&workspace, &ops, &[]))["status"],
        "current"
    );
}

/// The derived pipeline of a Runnel Transform stage over the raw destination: its own destination
/// is `workspace.derived()`, its source the `runnel-view` document of the raw pipeline.
fn write_derived(workspace: &Workspace) {
    workspace.write(
        "../manifests/derived-origin/manifest.yaml",
        &format!(
            "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: {PIPELINE}\n  path: {}\n  format: parquet\nstreams:\n  - name: items\n",
            workspace.store().display()
        ),
    );
    workspace.write(
        "derived-pipeline.yaml",
        &format!(
            "api_version: runnel/v1\nkind: pipeline\nid: {STAGE}\nsource:\n  manifest: derived-origin\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: items\n    sync_mode: incremental\ntransform:\n  {STAGE}:\n    inputs: [{{stream: items}}]\n    outputs:\n      items_clean:\n        sql: items_clean.sql\n        primary_key: [id]\n        schema:\n          type: object\n          properties:\n            id: {{type: integer}}\n            name: {{type: string}}\n",
            workspace.derived().display()
        ),
    );
    workspace.write("items_clean.sql", "SELECT id, name FROM items");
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

/// The files of `parts` moved out of the store at `root`, with where they went. A part is the file
/// named by the digest of its path (`adapters/local`), so a part put back under that name has the
/// generation and the digest the records name.
fn hide_parts(root: &Path, parts: &[ObjectRef]) -> Vec<(PathBuf, PathBuf)> {
    parts
        .iter()
        .map(|part| {
            let file = root
                .join("objects")
                .join(runnel_core::digest::sha256_hex(&part.path));
            let hidden = file.with_extension("hidden");
            std::fs::rename(&file, &hidden)
                .unwrap_or_else(|error| panic!("hide {}: {error}", part.path));
            (file, hidden)
        })
        .collect()
}

/// Puts back what [`hide_parts`] moved.
fn restore_parts(hidden: Vec<(PathBuf, PathBuf)>) {
    for (file, hidden) in hidden {
        std::fs::rename(&hidden, &file).expect("put a part back");
    }
}

/// A Runnel Transform stage reads the origin through its view. After the origin is migrated, the
/// stage reads only the records written after the migration (the cursor it took over the parts of
/// before follows them as they are named now), and `runnel-ops migrate` moves the stage's own
/// pipeline and its output with it. The stage is refused before the migration, writing nothing.
#[test]
fn a_transform_stage_over_a_migrated_origin_reads_only_new_records_and_its_outputs_are_migrated() {
    let workspace = Workspace::new();
    let api = Api::start(vec![item(1, "alpha"), item(2, "beta")]);
    write_documents(&workspace, api.port);
    write_derived(&workspace);
    let transform = transform_binary();

    // 1. The origin is written and the stage reads it, under version 3.
    let first = succeeded(&runnel_run(&workspace, "raw-1"));
    let derived_first = succeeded(&transform_run(&workspace, &transform, "derived-1"));
    let output_rows = rows_of(&workspace.derived(), OUTPUT, "items_clean");
    assert_eq!(by_id(&output_rows).len(), 2, "{output_rows:?}");

    // 2. Everything becomes what the earlier release left: the origin, the stage's own pipeline (its
    // cursor over the origin's parts) and the output.
    let parts = make_version_2(&workspace.store());
    let origin: Vec<ObjectRef> = parts.iter().map(|(_, written)| written.clone()).collect();
    make_version_2_of(&workspace.derived(), &[STAGE, OUTPUT], &origin);
    assert_eq!(
        version_of(&workspace.derived(), STAGE),
        DataVersion::Version(2)
    );
    assert_eq!(
        version_of(&workspace.derived(), OUTPUT),
        DataVersion::Version(2)
    );

    // 3. The stage is refused before it reads, and writes nothing.
    let raw_before = listing(&workspace.store());
    let derived_before = listing(&workspace.derived());
    let refused = transform_run(&workspace, &transform, "derived-2");
    assert_ne!(refused.status.code(), Some(0), "{}", rendered(&refused));
    assert!(
        rendered(&refused).contains("RNL-CONTRACT-MIGRATION-REQUIRED"),
        "{}",
        rendered(&refused)
    );
    assert_eq!(listing(&workspace.store()), raw_before, "a refusal wrote");
    assert_eq!(
        listing(&workspace.derived()),
        derived_before,
        "a refusal wrote"
    );

    // 4. The origin is migrated by its own file, the stage and its output by the file that declares
    // the stage; the dry run of the second writes nothing.
    let ops = ops_binary();
    migrated_with(&migrate(&workspace, &ops, &[]), "migrated");
    let derived_file = workspace.0.join("derived-pipeline.yaml");
    let planned = migrated_with(
        &migrate_pipeline(&workspace, &ops, &derived_file, &["--dry-run"]),
        "planned",
    );
    assert_eq!(
        stage_entry(&planned, OUTPUT)["status"],
        "planned",
        "{planned}"
    );
    assert_eq!(
        listing(&workspace.derived()),
        derived_before,
        "a dry run wrote"
    );
    let report = migrated_with(
        &migrate_pipeline(&workspace, &ops, &derived_file, &[]),
        "migrated",
    );
    let output_entry = stage_entry(&report, OUTPUT);
    assert_eq!(output_entry["status"], "migrated", "{report}");
    assert_eq!(
        output_entry["steps"][0]["streams"][0]["parts_rewritten"],
        output_entry["steps"][0]["streams"][0]["parts"],
        "{report}"
    );
    for (root, id) in [
        (workspace.store(), PIPELINE),
        (workspace.derived(), STAGE),
        (workspace.derived(), OUTPUT),
    ] {
        assert_eq!(version_of(&root, id), DataVersion::Version(3), "{id}");
    }
    let output_rows = rows_of(&workspace.derived(), OUTPUT, "items_clean");
    assert_eq!(by_id(&output_rows).len(), 2, "{output_rows:?}");
    assert_current_columns(&output_rows);

    // 5. Nothing new in the origin: the stage is idle. It did not read the migrated parts again.
    let idle = succeeded(&transform_run(&workspace, &transform, "derived-3"));
    // The result of the binary carries `idle` only when an idle run published something, so the
    // evidence is that it wrote no object and the output keeps its two rows.
    assert_eq!(
        idle["outputs"],
        json!([]),
        "the stage read the migrated view again: {idle}"
    );
    assert_eq!(
        by_id(&rows_of(&workspace.derived(), OUTPUT, "items_clean")).len(),
        2
    );

    // 6. The origin gets one new record. The stage reads that record alone, and the output holds
    // one row for each key. The proof that it reads nothing else: the parts of before are out of
    // the store while the stage runs, so a read of the whole view fails on the first of them. (The
    // rows of the stage's newest output run do not say how much it read: the output merges by key
    // and rewrites its whole view.)
    let migrated_origin = view_objects_of(&workspace.store());
    assert!(!migrated_origin.is_empty());
    api.set_rows(vec![item(3, "gamma")]);
    succeeded(&runnel_run(&workspace, "raw-2"));
    let runs_before = pointer_of(&workspace.derived(), OUTPUT).history.len();
    let hidden = hide_parts(&workspace.store(), &migrated_origin);
    let read_new = transform_run(&workspace, &transform, "derived-4");
    restore_parts(hidden);
    succeeded(&read_new);
    assert_eq!(
        pointer_of(&workspace.derived(), OUTPUT).history.len(),
        runs_before + 1,
        "the stage committed no run of its output"
    );
    let output_rows = rows_of(&workspace.derived(), OUTPUT, "items_clean");
    assert_eq!(
        by_id(&output_rows),
        [
            (1, "alpha".to_owned()),
            (2, "beta".to_owned()),
            (3, "gamma".to_owned())
        ],
        "{output_rows:?}"
    );
    assert_current_columns(&output_rows);

    // 7. The ids of before the migration are replayed, for the origin and for the stage, and
    // write nothing.
    let raw_rows = view_rows(&workspace.store());
    let replayed_origin = runnel_run(&workspace, "raw-1");
    assert_eq!(
        replayed_origin.status.code(),
        Some(0),
        "{}",
        rendered(&replayed_origin)
    );
    assert_eq!(json_of(&replayed_origin)["run_id"], first["run_id"]);
    let replayed_stage = succeeded(&transform_run(&workspace, &transform, "derived-1"));
    assert_eq!(replayed_stage["reused"], true, "{replayed_stage}");
    assert_eq!(replayed_stage["run_id"], derived_first["run_id"]);
    assert_eq!(view_rows(&workspace.store()), raw_rows, "a replay wrote");
    assert_eq!(
        by_id(&rows_of(&workspace.derived(), OUTPUT, "items_clean")).len(),
        3,
        "a replay wrote"
    );

    // 8. A second migration of both files finds nothing to do.
    migrated_with(&migrate(&workspace, &ops, &[]), "current");
    let again = migrated_with(
        &migrate_pipeline(&workspace, &ops, &derived_file, &[]),
        "current",
    );
    assert_eq!(stage_entry(&again, OUTPUT)["status"], "current", "{again}");
}

/// A destination a newer build wrote (a version record above this build's) is read by a mixed
/// fleet: a run, a Runnel Transform stage over it and `runnel-ops migrate` refuse it, none of them
/// writes anything, and none of them sends the operator to `runnel-ops migrate`, which would only
/// make a newer destination look older. What the refusal says is the product's to word; what it
/// does is asserted here.
#[test]
fn a_destination_of_a_newer_contract_version_is_refused_by_a_run_a_stage_and_the_migration_and_nothing_is_written()
 {
    let workspace = Workspace::new();
    let api = Api::start(vec![item(1, "alpha"), item(2, "beta")]);
    write_documents(&workspace, api.port);
    write_derived(&workspace);
    let transform = transform_binary();
    succeeded(&runnel_run(&workspace, "raw-1"));
    succeeded(&transform_run(&workspace, &transform, "derived-1"));

    // The build after this one records its version beside the one this build recorded.
    for (root, pipelines) in [
        (workspace.store(), vec![PIPELINE]),
        (workspace.derived(), vec![STAGE, OUTPUT]),
    ] {
        let mut store = LocalObjectStore::open_existing_writable(root)
            .unwrap()
            .expect("the destination holds a store");
        for pipeline in pipelines {
            record_version(&mut store, pipeline, CONTRACT_VERSION + 1, TIMEOUT).unwrap();
            assert_eq!(
                read_data_version(&mut store, pipeline, TIMEOUT).unwrap(),
                DataVersion::Version(CONTRACT_VERSION + 1)
            );
        }
    }
    let raw_before = listing(&workspace.store());
    let derived_before = listing(&workspace.derived());
    let refused = |output: &Output| {
        assert_ne!(output.status.code(), Some(0), "{}", rendered(output));
        assert!(
            !rendered(output).contains("RNL-CONTRACT-MIGRATION-REQUIRED"),
            "a newer destination is not an older one that needs a migration: {}",
            rendered(output)
        );
    };

    // A run, and its replay, a stage, and the migration, which is run on both documents.
    refused(&runnel_run(&workspace, "raw-2"));
    refused(&transform_run(&workspace, &transform, "derived-2"));
    let ops = ops_binary();
    for extra in [&[][..], &["--dry-run"][..]] {
        let output = migrate(&workspace, &ops, extra);
        refused(&output);
        assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
        assert_eq!(json_of(&output)["code"], "RNL-CONTRACT-VERSION-NEWER");
    }
    let derived_file = workspace.0.join("derived-pipeline.yaml");
    let output = migrate_pipeline(&workspace, &ops, &derived_file, &[]);
    refused(&output);
    assert_eq!(
        listing(&workspace.store()),
        raw_before,
        "something wrote to the destination of a newer version"
    );
    assert_eq!(
        listing(&workspace.derived()),
        derived_before,
        "something wrote to the stage of a newer version"
    );
    // The rows are still the ones of before, for any reader that can read them.
    assert_eq!(view_rows(&workspace.store()).len(), 2);
}
