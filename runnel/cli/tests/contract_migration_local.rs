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
//! mapping policy hashes to, and its version record is removed, which is what a destination of the
//! earlier release looks like.

#[path = "support/companion_binary.rs"]
mod companion_binary;
#[path = "support/document_args.rs"]
mod document_args;
use std::{
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitPointer, ObjectRef, RunManifest, STEPS, ViewCursor,
    output_contract_version_path, parse_pointer_object, pointer_path, read_schema_document,
    read_view_increment, record_output_schema, run_manifest_path,
};
use runnel_core::execution::{Compression, DestinationFormat, ObjectPort};
use runnel_core::mapping::{OutputIdentity, schema_document_identity};
use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
use runnel_local::LocalObjectStore;
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(30);
const PIPELINE: &str = "contract-items";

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
        std::fs::write(self.0.join(name), contents).unwrap();
    }

    fn store(&self) -> PathBuf {
        self.0.join("raw")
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

/// A plain HTTP server that answers every request with the same rows.
struct Api {
    port: u16,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    fn start(rows: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let stop = stop.clone();
            let body = serde_json::to_vec(&rows).unwrap();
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
            stop,
            handle: Some(handle),
        }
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

fn write_documents(workspace: &Workspace, port: u16) {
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
    schema: {ITEM_SCHEMA}
"
        ),
    );
    workspace.write(
        "raw-pipeline.yaml",
        &format!(
            "id: {PIPELINE}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\nstreams:\n  - name: items\n    sync_mode: full_refresh\n"
        ),
    );
    workspace.write(
        "raw-destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: parquet\nwrite_mode: append\nschema: {ITEM_SCHEMA}\n",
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

fn migrate(workspace: &Workspace, binary: &Path, extra: &[&str]) -> Output {
    Command::new(binary)
        .args(["migrate", "--json", "--pipeline"])
        .arg(bundle_pipeline(workspace))
        .args(extra)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .current_dir(&workspace.0)
        .output()
        .expect("run runnel-ops")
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

/// The same text with every `from` of `renames` replaced, in the policy of an identity document.
fn retire(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, inner) in map.iter_mut() {
                if key == "mapping_policy"
                    && let Some(policy) = inner.as_str()
                    && let Some(rest) = policy.strip_prefix(STEPS[0].policy.1)
                {
                    let (old, new) = STEPS[0].renames[0];
                    *inner =
                        Value::String(format!("{}{}", STEPS[0].policy.0, rest.replace(new, old)));
                } else {
                    retire(inner);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(retire),
        _ => {}
    }
}

/// In `value`, every reference that names `old` (by path and generation, or by the uri a manifest
/// gives it and its generation) names `new` instead.
fn rename_references(value: &mut Value, old: &ObjectRef, new: &ObjectRef) {
    match value {
        Value::Object(map) => {
            let generation = map.get("generation").and_then(Value::as_u64);
            let named = map.get("path").and_then(Value::as_str) == Some(old.path.as_str())
                || map
                    .get("uri")
                    .and_then(Value::as_str)
                    .is_some_and(|uri| uri.ends_with(&old.path));
            if named && generation == Some(old.generation) {
                map.insert("generation".into(), json!(new.generation));
                map.insert("sha256".into(), json!(new.sha256));
                map.insert("bytes".into(), json!(new.bytes));
            } else {
                map.values_mut()
                    .for_each(|inner| rename_references(inner, old, new));
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| rename_references(item, old, new)),
        _ => {}
    }
}

/// In `value`, every output identity `old` is `new`.
fn rename_identity(value: &mut Value, old: &Value, new: &Value) {
    if value == old {
        *value = new.clone();
        return;
    }
    match value {
        Value::Object(map) => map
            .values_mut()
            .for_each(|inner| rename_identity(inner, old, new)),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| rename_identity(item, old, new)),
        _ => {}
    }
}

/// Makes the destination at `root` what the earlier release left: parts under the retired column at
/// the paths the run wrote them to, the retired identity and schema document, the commit records
/// and run manifests that name those parts as they were, and no version record.
///
/// A release that wrote version 2 recorded the part it wrote, with its generation, digest and size,
/// in the commit record, the pointer and the manifest alike, so each is rewritten here to name the
/// part as it was. The migration then leaves, as it does in a real destination, records that name
/// parts that no longer exist.
fn make_version_2(root: &Path) {
    let mut store = LocalObjectStore::open_existing_writable(root.to_owned())
        .unwrap()
        .expect("the destination holds a store");
    let current = store
        .read(&pointer_path(PIPELINE), TIMEOUT)
        .unwrap()
        .expect("the run wrote a pointer");
    let pointer: CommitPointer = parse_pointer_object(&current).unwrap();
    let mut document_of_pointer: Value = serde_json::from_slice(&current.bytes).unwrap();
    let mut replaced: Vec<(ObjectRef, ObjectRef)> = Vec::new();
    let mut identities: Vec<(Value, Value)> = Vec::new();
    for view in pointer.streams.values() {
        let mut document =
            read_schema_document(&mut store, PIPELINE, &view.identity.schema, TIMEOUT)
                .unwrap()
                .expect("the schema document is recorded");
        retire(&mut document);
        let identity = OutputIdentity {
            schema: schema_document_identity(&document).unwrap(),
            format: view.identity.format.clone(),
        };
        record_output_schema(&mut store, PIPELINE, &identity, &document, TIMEOUT).unwrap();
        identities.push((
            serde_json::to_value(&view.identity).unwrap(),
            serde_json::to_value(&identity).unwrap(),
        ));
        for object in &view.objects {
            let bytes = store.read_output(object, 64 << 20, TIMEOUT).unwrap();
            let (old, new) = STEPS[0].renames[0];
            let (rewritten, records) = runnel_formats::rename_columns(
                &object.path,
                &bytes,
                &[(new, old)],
                STEPS[0].from,
                Compression::Default,
            )
            .unwrap();
            // The release wrote the part once, under the name the run gave it.
            assert!(
                store
                    .delete_object_generation(&object.path, object.generation, TIMEOUT)
                    .unwrap()
            );
            let generation = store.put(&object.path, rewritten.clone(), TIMEOUT).unwrap();
            replaced.push((
                object.clone(),
                ObjectRef {
                    path: object.path.clone(),
                    generation,
                    sha256: runnel_core::digest::sha256_hex(&rewritten),
                    bytes: rewritten.len() as u64,
                    records,
                },
            ));
        }
    }
    assert!(!replaced.is_empty(), "the run wrote no part");
    let rewrite = |value: &mut Value| {
        for (old, new) in &replaced {
            rename_references(value, old, new);
        }
        for (old, new) in &identities {
            rename_identity(value, old, new);
        }
    };

    // The commit record of each run names its parts and the identity of the view, and the pointer
    // holds the digest of the record: the record is written again and the pointer names it.
    for reference in &pointer.terminal_outcomes {
        let object = store
            .read(&reference.path, TIMEOUT)
            .unwrap()
            .expect("the pointer's record is stored");
        let mut record: Value = serde_json::from_slice(&object.bytes).unwrap();
        rewrite(&mut record);
        let bytes = serde_json::to_vec(&record).unwrap();
        assert!(
            store
                .delete_object_generation(&reference.path, object.generation, TIMEOUT)
                .unwrap()
        );
        let generation = store
            .create_immutable(&reference.path, bytes.clone(), TIMEOUT)
            .unwrap();
        let written = ObjectRef {
            path: reference.path.clone(),
            generation,
            sha256: runnel_core::digest::sha256_hex(&bytes),
            bytes: bytes.len() as u64,
            records: reference.records,
        };
        rename_references(&mut document_of_pointer, reference, &written);
        // The manifest of the run names the same parts, and is a projection of the record.
        let run = reference.path.split('/').nth(2).expect("a record path");
        let path = run_manifest_path(PIPELINE, run);
        if let Some(manifest) = store.read(&path, TIMEOUT).unwrap() {
            let mut manifest: RunManifest = serde_json::from_slice(&manifest.bytes).unwrap();
            for output in manifest
                .outputs
                .iter_mut()
                .chain(manifest.checkpoint_outputs.iter_mut())
            {
                if let Some((_, new)) = replaced.iter().find(|(old, _)| {
                    output.generation == old.generation
                        && output.sha256 == old.sha256
                        && output.uri.ends_with(&old.path)
                }) {
                    output.generation = new.generation;
                    output.sha256 = new.sha256.clone();
                    output.bytes = new.bytes;
                }
            }
            let stored = store.read(&path, TIMEOUT).unwrap().unwrap();
            let written = store
                .compare_and_swap(
                    &path,
                    Some(stored.generation),
                    serde_json::to_vec(&manifest).unwrap(),
                    TIMEOUT,
                )
                .unwrap();
            assert!(matches!(written, CasResult::Written { .. }));
        }
    }
    rewrite(&mut document_of_pointer);
    // The pointer is rewritten last: until then it names records that no longer hold their digest.
    let written = store
        .compare_and_swap(
            &pointer_path(PIPELINE),
            Some(current.generation),
            serde_json::to_vec(&document_of_pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    assert!(matches!(written, CasResult::Written { .. }));
    // The release before the version record kept none: remove the one the run wrote.
    use sha2::Digest;
    let marker = root.join("objects").join(hex::encode(sha2::Sha256::digest(
        output_contract_version_path(PIPELINE, 3).as_bytes(),
    )));
    assert!(marker.is_file(), "the run recorded no version: {marker:?}");
    std::fs::remove_file(marker).unwrap();
}

/// The parts the pointer's views name, in view order.
fn view_objects(root: &Path) -> Vec<ObjectRef> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let current = store
        .read(&pointer_path(PIPELINE), TIMEOUT)
        .unwrap()
        .unwrap();
    let pointer: CommitPointer = parse_pointer_object(&current).unwrap();
    pointer
        .streams
        .values()
        .flat_map(|view| view.objects.clone())
        .collect()
}

/// Every row of the stream's committed view, decoded as the readers decode it.
fn view_rows(root: &Path) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, "items")).unwrap();
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        PIPELINE,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = read_schema_document(store, PIPELINE, &identity.schema, TIMEOUT)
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

#[test]
fn a_version_2_destination_is_refused_migrated_and_then_written_by_a_run() {
    let workspace = Workspace::new();
    let api = Api::start(vec![
        json!({"id": 1, "name": "alpha"}),
        json!({"id": 2, "name": "beta"}),
    ]);
    write_documents(&workspace, api.port);

    // 1. A run of the current build writes version 3, which the test turns into version 2.
    succeeded(&runnel_run(&workspace, "first"));
    make_version_2(&workspace.store());
    let version_2 = listing(&workspace.store());
    let parts_of_version_2 = view_objects(&workspace.store());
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
    let moved = view_objects(&workspace.store());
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
    for row in &migrated_rows {
        assert!(row.get(PAYLOAD_COLUMN).is_some(), "{row}");
        assert!(row.get(RETIRED_PAYLOAD_COLUMN).is_none(), "{row}");
    }

    // 6. A run now succeeds and appends rows with the current column next to the migrated ones.
    succeeded(&runnel_run(&workspace, "third"));
    let rows = view_rows(&workspace.store());
    assert_eq!(rows.len(), 4, "append keeps the migrated rows: {rows:?}");
    for row in &rows {
        assert!(row.get(PAYLOAD_COLUMN).is_some(), "{row}");
        assert!(row.get(RETIRED_PAYLOAD_COLUMN).is_none(), "{row}");
    }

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
