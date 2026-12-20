//! The output contract migration (`runnel-ops migrate`, contract version 2 to 3) against the
//! object-store emulators, through the shipped binaries.
//!
//! One destination is written by real `runnel run`s of this build (two runs, so the view holds two
//! committed parts and the history two entries) and then made into what the release before the
//! version record left: every part written again, at the path the run gave it, under the retired
//! payload column (`_runnel_data_json`), the schema document and identity of the retired mapping
//! policy, the commit records, the pointer and the run manifests naming those parts as they were
//! written, and no version record. The migration deletes those parts, so every later read of a
//! record of the earlier runs goes through the record the migration keeps of where each part went.
//! The same fake is used by `contract_migration_local.rs` on a local directory.
//!
//! Two destinations per store and format:
//!
//! - **binary**: `runnel run` is refused with `RNL-CONTRACT-MIGRATION-REQUIRED` and writes nothing
//!   (the listing of the whole bucket, with every generation, is the same before and after);
//!   `runnel-ops migrate --dry-run` reports the plan and writes nothing; `runnel-ops migrate`
//!   rewrites every part under a new name, publishes the commit pointer, records the version and
//!   deletes the superseded parts; the rows read back through `_runnel_record_json` are the rows
//!   of before; a second migration changes nothing and a following `runnel run` appends.
//! - **interrupted**: the same state is migrated in this process by the library function the
//!   binary calls (`migrate_object_streams`), over the same real client, through a store that
//!   writes down every conditional write and stops the first swap of the commit pointer, as a
//!   process killed between the rewrite and the swap. The pointer, the old parts and the version
//!   are as they were, a run is still refused, and the resumed migration converges with exactly one
//!   swap of the pointer, made against the generation it read.
//!
//! What this cannot show, and says so: the emulator is a black box, so "the pointer was written
//! once" is shown only in the interrupted destination, where this process holds the store; for the
//! `runnel-ops` process the test shows the result (the pointer moved to a new generation, the old
//! generation is refused by the emulator, a second migration leaves every generation alone). A
//! failure cannot be injected into the `runnel-ops` process, so the resume is shown with the
//! library function.
//!
//! The formats are Parquet, Avro and CSV. A rewrite of a part is the same bytes every time
//! (`runnel_formats::rename_columns`), because the migration, resumed after a stop, writes a part
//! a second time and the store accepts a part that exists already only when it holds exactly those
//! bytes; the interrupted destination of each format is that resume. ORC is not run here.
//!
//! **repartition** (Cloud Storage only, the one store `runnel-ops repartition` supports; the other
//! two refuse it with `RNL-DESTINATION-OPERATION-UNSUPPORTED`): two runs, a repartition into date
//! partitions as the newest record, the destination made version 2 by the generic fake of
//! `support/contract_version_two.rs`, the migration, a run, a second repartition of the migrated view
//! (its plan proves each migrated part by the record of the run or repartition that wrote it), and
//! the replay of every run id. A plan made before the migration names the identity of before; it is
//! applied and only the absence of a write is asserted, because whether the answer is "stale" or
//! "reused" is the repartition command's to say.
//!
//! Every test is `#[ignore]`d and returns early unless its emulator variable is set, as the other
//! proofs in this file are.
use super::*;
use runnel_core::commit::{
    DataVersion, ObjectMigration, RunManifest, STEPS, Step, ViewCursor, migrate_object_streams,
    output_contract_version_path, parse_pointer_object, read_data_version, read_schema_document,
    read_view_increment, record_output_schema, record_version, run_manifest_path, step_from,
};
use runnel_core::execution::{Compression, DestinationFormat};
use runnel_core::mapping::{OutputIdentity, schema_document_identity};
use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};

const STREAM: &str = r#"[null,"items"]"#;

fn item(id: i64) -> Value {
    json!({"id": id, "name": format!("a{id}"), "updated_at": format!("2026-01-{:02}", id + 1)})
}

/// A conditional write the store saw: the path and the generation the caller expected.
type Swap = (String, Option<u64>);

/// What one attempt of the migration came to, and the conditional writes it made.
type Attempt = (Result<ObjectMigration, CommitError>, Vec<Swap>);

/// A store that forwards to the emulator and writes down every conditional write. The first `fail`
/// swaps of the commit pointer are not made and end in a store failure: the process stopped right
/// before them.
struct SwapLog<S> {
    inner: S,
    pointer: String,
    fail: usize,
    swaps: Vec<Swap>,
}

impl<S: CommitControlPort> CommitControlPort for SwapLog<S> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.swaps.push((path.to_owned(), expected_generation));
        if path == self.pointer && self.fail > 0 {
            self.fail -= 1;
            return Err(CommitError::StoreFailure);
        }
        self.inner
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.inner.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.inner.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner
            .delete_object_generation(path, generation, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.inner.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.inner.verify_outputs(objects, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.inner.read_output(object, max_bytes, timeout)
    }
}

/// The same text with the policy of every identity document in it the retired one.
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

/// What the destination held when it was made version 2.
struct Seeded {
    /// The rows of the view, in the order of their ids, as the current build reads them.
    rows: Vec<Value>,
    records: u64,
    /// The parts the view named as version 2, which the commit records and the manifests of the
    /// runs name too, and which the migration deletes.
    old_parts: Vec<ObjectRef>,
    /// The generation of the commit pointer as version 2.
    generation: u64,
    /// The bucket as version 2: every object with its generation.
    objects: Vec<(String, u64)>,
}

/// One destination: its pipeline, its prefix and the store it lives in.
struct Proof<'a, S> {
    workspace: &'a Workspace,
    source: &'a LocalHttpSource,
    envs: &'a [(&'a str, &'a str)],
    ops: &'a Path,
    make_store: &'a mut dyn FnMut(&str) -> S,
    name: String,
    pipeline_id: String,
    prefix: String,
    pipeline: PathBuf,
    format: DestinationFormat,
}

impl<S: ProofStore + 'static> Proof<'_, S> {
    /// The store of the destination's control records.
    fn control(&mut self) -> S {
        (self.make_store)(&self.prefix)
    }

    /// The store of the whole bucket, which writes data objects by their full names.
    fn bucket(&mut self) -> S {
        (self.make_store)("")
    }

    fn run_with(&mut self, key: &str) -> (Output, Value) {
        let key = format!("{}-{key}", self.name);
        run_sync(
            self.workspace,
            &[
                "run",
                "--json",
                "--idempotency-key",
                key.as_str(),
                "--pipeline",
                self.pipeline.to_str().unwrap(),
            ],
            self.envs,
        )
    }

    fn run_succeeds(&mut self, key: &str) {
        let (out, res) = self.run_with(key);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{}: run {key}: {res} {}",
            self.name,
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            res["status"], "succeeded",
            "{}: run {key}: {res}",
            self.name
        );
    }

    /// A run that the migration check refuses, naming the command that migrates.
    fn run_is_refused(&mut self, key: &str) {
        let (out, _) = self.run_with(key);
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert_ne!(
            out.status.code(),
            Some(0),
            "{}: run {key}: {text}",
            self.name
        );
        assert!(
            text.contains("RNL-CONTRACT-MIGRATION-REQUIRED"),
            "{}: run {key} is refused with the migration code: {text}",
            self.name
        );
        assert!(
            text.contains("runnel-ops migrate"),
            "{}: the refusal names the command: {text}",
            self.name
        );
    }

    /// `runnel-ops migrate --json` for this destination.
    fn migrate(&mut self, extra: &[&str]) -> Value {
        let mut cmd = Command::new(self.ops);
        cmd.current_dir(self.workspace.path())
            .args(["migrate", "--json", "--pipeline"])
            .arg(&self.pipeline)
            .args(extra)
            .stdin(Stdio::null())
            .env_remove("RUNNEL_CONTROL_BUCKET")
            .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT")
            .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env_remove("AWS_SESSION_TOKEN");
        for (key, value) in self.envs {
            cmd.env(key, value);
        }
        let child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn runnel-ops");
        let output = wait_output(child, CHILD_LIMIT);
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}: runnel-ops migrate {extra:?}: {stdout}{}",
            self.name,
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_str::<Value>(&stdout)
            .ok()
            .or_else(|| {
                stdout
                    .lines()
                    .rev()
                    .find_map(|line| serde_json::from_str::<Value>(line).ok())
            })
            .unwrap_or_else(|| panic!("{}: no JSON from runnel-ops: {stdout}", self.name))
    }

    /// Every object of the bucket with its generation, in path order.
    fn objects(&mut self) -> Vec<(String, u64)> {
        let mut found: Vec<(String, u64)> = self
            .bucket()
            .list_objects("", 100_000, TIMEOUT)
            .expect("list the bucket")
            .into_iter()
            .map(|object| (object.path, object.generation))
            .collect();
        found.sort();
        found
    }

    /// The commit pointer and the generation it has in the store.
    fn pointer(&mut self) -> (CommitPointer, u64) {
        let id = self.pipeline_id.clone();
        let object = self
            .control()
            .read(&pointer_path(&id), TIMEOUT)
            .expect("read the commit pointer")
            .expect("the commit pointer exists");
        (
            parse_pointer_object(&object).expect("decode the commit pointer"),
            object.generation,
        )
    }

    /// Every row of the stream's committed view, decoded as the readers decode it, by id.
    fn rows(&mut self) -> Vec<Value> {
        let id = self.pipeline_id.clone();
        let format = self.format;
        let mut store = self.control();
        let mut rows = Vec::new();
        let _: Option<_> = read_view_increment(
            &mut store,
            &id,
            STREAM,
            TIMEOUT,
            None::<&ViewCursor>,
            |store, identity, batch: &[ObjectRef]| {
                let schema = read_schema_document(store, &id, &identity.schema, TIMEOUT)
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
        .expect("read the committed view");
        rows.sort_by_key(|row| row["id"].as_i64().unwrap_or(0));
        rows
    }

    /// Two real runs, then the destination made version 2.
    fn seed(&mut self) -> Seeded {
        self.source.set_rows(vec![item(1), item(2), item(3)]);
        self.run_succeeds("first");
        self.source.set_rows(vec![item(4), item(5)]);
        self.run_succeeds("second");
        let rows = self.rows();
        assert_eq!(rows.len(), 5, "{}: {rows:?}", self.name);
        for row in &rows {
            assert!(row.get(PAYLOAD_COLUMN).is_some(), "{row}");
            assert!(row.get(RETIRED_PAYLOAD_COLUMN).is_none(), "{row}");
        }
        let current_parts = self.pointer().0.streams[STREAM].objects.clone();
        assert!(
            current_parts.len() >= 2,
            "{}: two runs commit more than one part: {current_parts:?}",
            self.name
        );
        let records: u64 = current_parts.iter().map(|part| part.records).sum();
        assert_eq!(records, 5);

        let old_parts = self.make_version_2();
        assert!(
            old_parts.iter().all(|part| {
                part.path
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| !name.starts_with("contract-"))
            }),
            "{old_parts:?}"
        );
        let id = self.pipeline_id.clone();
        assert_eq!(
            read_data_version(&mut self.control(), &id, TIMEOUT).expect("read the version"),
            DataVersion::Version(2),
            "{}: the fake is version 2",
            self.name
        );
        let (_, generation) = self.pointer();
        let objects = self.objects();
        Seeded {
            rows,
            records,
            old_parts,
            generation,
            objects,
        }
    }

    /// Makes the destination what the release before the version record left: parts under the
    /// retired column at the paths the runs wrote them to, the retired identity and schema
    /// document, the commit records, the pointer and the run manifests naming those parts as they
    /// were written, no version record. Returns the parts the view names now.
    ///
    /// The release recorded each part it wrote, with its generation, digest and size, in the
    /// commit record, the pointer and the manifest alike. The migration deletes those parts and
    /// leaves the records: a destination of the earlier release holds records that name parts that
    /// no longer exist, and so does this one once it is migrated.
    fn make_version_2(&mut self) -> Vec<ObjectRef> {
        let id = self.pipeline_id.clone();
        let mut store = self.control();
        let current = store
            .read(&pointer_path(&id), TIMEOUT)
            .expect("read the commit pointer")
            .expect("the runs wrote a pointer");
        let pointer = parse_pointer_object(&current).expect("decode the commit pointer");
        let mut pointer_document: Value =
            serde_json::from_slice(&current.bytes).expect("the pointer is JSON");
        let mut replaced: Vec<(ObjectRef, ObjectRef)> = Vec::new();
        let mut identities: Vec<(Value, Value)> = Vec::new();
        for view in pointer.streams.values() {
            let mut document =
                read_schema_document(&mut store, &id, &view.identity.schema, TIMEOUT)
                    .expect("read the schema document")
                    .expect("the schema document is recorded");
            retire(&mut document);
            let identity = OutputIdentity {
                schema: schema_document_identity(&document).expect("the identity of the document"),
                format: view.identity.format.clone(),
            };
            record_output_schema(&mut store, &id, &identity, &document, TIMEOUT)
                .expect("record the retired schema document");
            identities.push((
                serde_json::to_value(&view.identity).expect("encode the identity"),
                serde_json::to_value(&identity).expect("encode the identity"),
            ));
            for object in &view.objects {
                let bytes = store
                    .read_output(object, 64 << 20, TIMEOUT)
                    .expect("read a part");
                let (old, new) = STEPS[0].renames[0];
                let (rewritten, records) = runnel_formats::rename_columns(
                    &object.path,
                    &bytes,
                    &[(new, old)],
                    STEPS[0].from,
                    Compression::Default,
                )
                .expect("write the part under the retired column");
                // The release wrote the part once, under the name the run gave it.
                assert!(
                    store
                        .delete_object_generation(&object.path, object.generation, TIMEOUT)
                        .expect("delete the part of the run"),
                    "the part {} is gone already",
                    object.path
                );
                let generation = store
                    .put(&object.path, rewritten.clone(), TIMEOUT)
                    .expect("store the version 2 part");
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
        assert!(!replaced.is_empty(), "the runs wrote no part");
        let rewrite = |value: &mut Value| {
            for (old, new) in &replaced {
                rename_references(value, old, new);
            }
            for (old, new) in &identities {
                rename_identity(value, old, new);
            }
        };
        // The commit record of each run names its parts and the identity of the view, and the
        // pointer holds the digest of the record: the record is written again and the pointer
        // names the new one. The manifest of the run is a projection of the record.
        for reference in &pointer.terminal_outcomes {
            let object = store
                .read(&reference.path, TIMEOUT)
                .expect("read a commit record")
                .expect("the pointer's record is stored");
            let mut record: Value =
                serde_json::from_slice(&object.bytes).expect("the record is JSON");
            rewrite(&mut record);
            let bytes = serde_json::to_vec(&record).expect("encode the record");
            assert!(
                store
                    .delete_object_generation(&reference.path, object.generation, TIMEOUT)
                    .expect("delete a commit record"),
                "the record {} is gone already",
                reference.path
            );
            let generation = store
                .create_immutable(&reference.path, bytes.clone(), TIMEOUT)
                .expect("write the commit record again");
            let written = ObjectRef {
                path: reference.path.clone(),
                generation,
                sha256: runnel_core::digest::sha256_hex(&bytes),
                bytes: bytes.len() as u64,
                records: reference.records,
            };
            rename_references(&mut pointer_document, reference, &written);
            let run = reference.path.split('/').nth(2).expect("a record path");
            let path = run_manifest_path(&id, run);
            if let Some(stored) = store.read(&path, TIMEOUT).expect("read a run manifest") {
                let mut manifest: RunManifest =
                    serde_json::from_slice(&stored.bytes).expect("the manifest is JSON");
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
                let swapped = store
                    .compare_and_swap(
                        &path,
                        Some(stored.generation),
                        serde_json::to_vec(&manifest).expect("encode the manifest"),
                        TIMEOUT,
                    )
                    .expect("write the manifest again");
                assert!(matches!(swapped, CasResult::Written { .. }), "{swapped:?}");
            }
        }
        rewrite(&mut pointer_document);
        // The pointer is rewritten last: until then it names records that no longer hold their
        // digest.
        let written = store
            .compare_and_swap(
                &pointer_path(&id),
                Some(current.generation),
                serde_json::to_vec(&pointer_document).expect("encode the commit pointer"),
                TIMEOUT,
            )
            .expect("swap the commit pointer");
        assert!(matches!(written, CasResult::Written { .. }), "{written:?}");
        // The release before the version record kept none: remove the one the runs wrote.
        let marker_path = output_contract_version_path(&id, 3);
        let marker = store
            .read(&marker_path, TIMEOUT)
            .expect("read the version record")
            .expect("the runs recorded the version");
        assert!(
            store
                .delete_object_generation(&marker_path, marker.generation, TIMEOUT)
                .expect("delete the version record"),
            "the version record is gone already"
        );
        replaced.into_iter().map(|(_, written)| written).collect()
    }

    /// The destination as the migration leaves it: the pointer on a new generation naming the
    /// rewritten parts (every one stored as the pointer says), the superseded parts deleted, the
    /// history naming no superseded part, the version recorded, and the rows of before. Returns the
    /// generation of the pointer.
    fn assert_migrated(&mut self, seeded: &Seeded) -> u64 {
        let name = self.name.clone();
        let id = self.pipeline_id.clone();
        let (pointer, generation) = self.pointer();
        assert_ne!(
            generation, seeded.generation,
            "{name}: the pointer is on a new generation"
        );
        let parts = pointer.streams[STREAM].objects.clone();
        assert_eq!(parts.len(), seeded.old_parts.len(), "{name}: {parts:?}");
        for part in &parts {
            assert!(
                part.path
                    .rsplit('/')
                    .next()
                    .is_some_and(|file| file.starts_with("contract-3-")),
                "{name}: a rewritten part keeps its directory and takes the version prefix: {}",
                part.path
            );
        }
        assert_eq!(
            parts.iter().map(|part| part.records).sum::<u64>(),
            seeded.records,
            "{name}: the rewritten parts hold the rows of before"
        );
        self.control()
            .verify_outputs(&parts, TIMEOUT)
            .unwrap_or_else(|e| panic!("{name}: a part is not stored as the pointer says: {e:?}"));
        let listed = self.objects();
        for old in &seeded.old_parts {
            assert!(
                !listed.iter().any(|(path, _)| *path == old.path),
                "{name}: the superseded part {} is deleted",
                old.path
            );
        }
        for part in &parts {
            assert!(
                listed.iter().any(|(path, _)| *path == part.path),
                "{name}: the rewritten part {} is stored",
                part.path
            );
        }
        for run in &pointer.history {
            for object in &run.objects {
                assert!(
                    !seeded.old_parts.iter().any(|old| old.path == object.path),
                    "{name}: the history names the superseded part {}",
                    object.path
                );
            }
        }
        assert_eq!(
            read_data_version(&mut self.control(), &id, TIMEOUT).expect("read the version"),
            DataVersion::Version(3),
            "{name}: the version is recorded"
        );
        let rows = self.rows();
        assert_eq!(
            rows, seeded.rows,
            "{name}: the rows read back are the rows of before"
        );
        for row in &rows {
            assert!(row.get(PAYLOAD_COLUMN).is_some(), "{row}");
            assert!(row.get(RETIRED_PAYLOAD_COLUMN).is_none(), "{row}");
        }
        generation
    }

    /// A run on the migrated destination appends next to the rows of before.
    fn assert_appends(&mut self, seeded: &Seeded, generation: u64) {
        self.source.set_rows(vec![item(6)]);
        self.run_succeeds("after");
        let rows = self.rows();
        assert_eq!(rows.len(), seeded.rows.len() + 1, "{}: {rows:?}", self.name);
        assert_eq!(
            rows[..seeded.rows.len()],
            seeded.rows[..],
            "{}: append keeps the migrated rows",
            self.name
        );
        for row in &rows {
            assert!(row.get(PAYLOAD_COLUMN).is_some(), "{row}");
            assert!(row.get(RETIRED_PAYLOAD_COLUMN).is_none(), "{row}");
        }
        assert_ne!(
            self.pointer().1,
            generation,
            "{}: the run published its commit",
            self.name
        );
    }

    /// Runs whose id succeeded are run again: each is replayed and the rows stay. The records of
    /// the runs of before the migration name parts the migration deleted, and are read through the
    /// record it keeps of where each part went.
    fn assert_replays(&mut self, keys: &[&str]) {
        let rows = self.rows();
        for key in keys {
            let (out, res) = self.run_with(key);
            assert_eq!(
                out.status.code(),
                Some(0),
                "{}: replay of {key}: {res} {}",
                self.name,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        assert_eq!(
            self.rows(),
            rows,
            "{}: a replay changed the rows",
            self.name
        );
    }

    /// The migration through the shipped binaries.
    fn through_the_binary(&mut self) {
        let name = self.name.clone();
        let seeded = self.seed();

        // A run is refused and writes nothing.
        self.run_is_refused("refused");
        assert_eq!(
            self.objects(),
            seeded.objects,
            "{name}: a refused run wrote"
        );

        // A dry run reports the plan and writes nothing.
        let plan = self.migrate(&["--dry-run"]);
        assert_eq!(plan["status"], "planned", "{plan}");
        assert_eq!(plan["from_version"], 2, "{plan}");
        assert_eq!(plan["to_version"], 3, "{plan}");
        let stream = &plan["steps"][0]["streams"][0];
        assert_eq!(stream["already_current"], false, "{plan}");
        assert_eq!(stream["parts"], seeded.old_parts.len(), "{plan}");
        assert_eq!(stream["records"], seeded.records, "{plan}");
        assert_eq!(stream["parts_rewritten"], 0, "{plan}");
        assert_eq!(self.objects(), seeded.objects, "{name}: a dry run wrote");

        // The migration rewrites every part, publishes the pointer and deletes the old parts.
        let report = self.migrate(&[]);
        assert_eq!(report["status"], "migrated", "{report}");
        assert_eq!(report["steps"][0]["from"], 2, "{report}");
        assert_eq!(report["steps"][0]["to"], 3, "{report}");
        let stream = &report["steps"][0]["streams"][0];
        assert_eq!(stream["parts"], seeded.old_parts.len(), "{report}");
        assert_eq!(stream["records"], seeded.records, "{report}");
        assert_eq!(
            stream["parts_rewritten"],
            seeded.old_parts.len(),
            "{report}"
        );
        assert_eq!(stream["parts_deleted"], seeded.old_parts.len(), "{report}");
        assert_eq!(stream["parts_kept"], 0, "{report}");
        let generation = self.assert_migrated(&seeded);

        // The emulator refuses the generation the pointer had before the migration: a write that
        // matched on it is a write over the state the migration replaced, and it does not land.
        let id = self.pipeline_id.clone();
        let current = self
            .control()
            .read(&pointer_path(&id), TIMEOUT)
            .expect("read the commit pointer")
            .expect("the commit pointer exists");
        let stale = self
            .control()
            .compare_and_swap(
                &pointer_path(&id),
                Some(seeded.generation),
                current.bytes.clone(),
                TIMEOUT,
            )
            .expect("a stale swap is answered");
        assert!(
            matches!(stale, CasResult::Conflict),
            "{name}: the emulator accepted the old generation: {stale:?}"
        );
        assert_eq!(self.pointer().1, generation, "{name}: the stale swap wrote");

        // A second migration finds nothing to do and writes nothing.
        let settled = self.objects();
        let again = self.migrate(&[]);
        assert_eq!(again["status"], "current", "{again}");
        assert_eq!(self.objects(), settled, "{name}: a second migration wrote");
        assert_eq!(self.pointer().1, generation);

        self.assert_replays(&["first", "second"]);
        self.assert_appends(&seeded, generation);
        self.assert_replays(&["first", "second", "after"]);
    }

    /// One attempt of the migration in this process, with the first `fail` swaps of the pointer
    /// stopped. The conditional writes it made, in order.
    fn migrate_in_process(&mut self, fail: usize) -> Attempt {
        let id = self.pipeline_id.clone();
        let mut control = SwapLog {
            inner: self.control(),
            pointer: pointer_path(&id),
            fail,
            swaps: Vec::new(),
        };
        let mut objects = self.bucket();
        let step = step_from(2).expect("a step from version 2");
        let mut rewrite = |path: &str, bytes: &[u8], step: &Step| {
            runnel_formats::rename_columns(path, bytes, step.renames, step.to, Compression::Default)
                .map_err(|_| CommitError::InvalidPreparedOutput)
        };
        let result = migrate_object_streams(
            &mut control,
            &mut objects,
            &id,
            step,
            &mut rewrite,
            false,
            TIMEOUT,
        );
        (result, control.swaps)
    }

    /// The swaps of the commit pointer among `swaps`.
    fn pointer_swaps(&self, swaps: &[Swap]) -> Vec<Option<u64>> {
        let pointer = pointer_path(&self.pipeline_id);
        swaps
            .iter()
            .filter(|(path, _)| *path == pointer)
            .map(|(_, expected)| *expected)
            .collect()
    }

    /// The migration stopped before the swap of the pointer, then resumed.
    fn interrupted_and_resumed(&mut self) {
        let name = self.name.clone();
        let id = self.pipeline_id.clone();
        let seeded = self.seed();
        self.run_is_refused("refused");
        assert_eq!(
            self.objects(),
            seeded.objects,
            "{name}: a refused run wrote"
        );

        // The process stops right before the swap: the parts are rewritten, the pointer is not.
        let (stopped, swaps) = self.migrate_in_process(1);
        assert!(
            matches!(stopped, Err(CommitError::StoreFailure)),
            "{name}: the migration ends where the swap was stopped: {stopped:?}"
        );
        assert_eq!(
            self.pointer_swaps(&swaps),
            vec![Some(seeded.generation)],
            "{name}: one swap was tried, against the generation read: {swaps:?}"
        );
        assert_eq!(
            self.pointer().1,
            seeded.generation,
            "{name}: the pointer moved"
        );
        let stopped_at = self.objects();
        for entry in &seeded.objects {
            assert!(
                stopped_at.contains(entry),
                "{name}: {entry:?} changed before the swap"
            );
        }
        // The bucket holds the destination of the other flow of this format too, with its own
        // rewritten parts: only the objects under this destination's prefix are counted.
        let mine = format!("{}/", self.prefix);
        let here: Vec<&(String, u64)> = stopped_at
            .iter()
            .filter(|(path, _)| path.starts_with(&mine))
            .collect();
        let new_parts = here
            .iter()
            .filter(|(path, _)| {
                path.rsplit('/')
                    .next()
                    .is_some_and(|file| file.starts_with("contract-3-"))
            })
            .count();
        assert_eq!(
            new_parts,
            seeded.old_parts.len(),
            "{name}: the rewritten parts are stored: {here:?}"
        );
        let moved_records = here
            .iter()
            .filter(|(path, _)| path.contains("/contract-moved-v3/"))
            .count();
        assert_eq!(
            moved_records,
            seeded.old_parts.len(),
            "{name}: where each part went is written down before the swap: {here:?}"
        );
        assert!(
            here.iter()
                .any(|(path, _)| path.ends_with("contract-migration-v3-superseded.json")),
            "{name}: the superseded parts are written down before the swap: {here:?}"
        );
        assert_eq!(
            read_data_version(&mut self.control(), &id, TIMEOUT).expect("read the version"),
            DataVersion::Version(2),
            "{name}: the version is not recorded"
        );
        self.run_is_refused("refused-after-the-stop");

        // The resumed migration reuses the rewritten parts, swaps the pointer once against the
        // generation it read, and deletes the superseded parts last.
        let (resumed, swaps) = self.migrate_in_process(0);
        let migrated = resumed.unwrap_or_else(|e| panic!("{name}: the resumed migration: {e:?}"));
        assert_eq!(
            self.pointer_swaps(&swaps),
            vec![Some(seeded.generation)],
            "{name}: one swap of the pointer, matched on its generation: {swaps:?}"
        );
        let generation = migrated
            .pointer_generation
            .expect("the resumed migration swapped the pointer");
        assert_eq!(
            self.pointer().1,
            generation,
            "{name}: the swap made the pointer the emulator holds"
        );
        let stream = &migrated.streams[0];
        assert!(!stream.already_current, "{name}: {stream:?}");
        assert_eq!(stream.parts_rewritten, seeded.old_parts.len() as u64);
        assert_eq!(stream.parts_deleted, seeded.old_parts.len() as u64);
        assert_eq!(stream.parts_kept, 0);
        record_version(&mut self.control(), &id, STEPS[0].to, TIMEOUT).expect("record the version");
        let generation = self.assert_migrated(&seeded);

        // The binary finds the destination current and writes nothing.
        let settled = self.objects();
        let again = self.migrate(&[]);
        assert_eq!(again["status"], "current", "{again}");
        assert_eq!(self.objects(), settled, "{name}: a second migration wrote");
        self.assert_replays(&["first", "second"]);
        self.assert_appends(&seeded, generation);
    }

    /// `runnel-ops <args>`: its output and the JSON it printed (null when it printed none).
    fn ops(&mut self, args: &[&str]) -> (Output, Value) {
        let mut cmd = Command::new(self.ops);
        cmd.current_dir(self.workspace.path())
            .args(args)
            .stdin(Stdio::null())
            .env_remove("RUNNEL_CONTROL_BUCKET")
            .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT")
            .env_remove("GOOGLE_APPLICATION_CREDENTIALS");
        for (key, value) in self.envs {
            cmd.env(key, value);
        }
        let child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn runnel-ops");
        let output = wait_output(child, CHILD_LIMIT);
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let json = stdout
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str::<Value>(line).ok())
            .unwrap_or(Value::Null);
        (output, json)
    }

    /// `runnel-ops repartition plan` and `apply` of `pipeline`, which must both succeed. The plan
    /// file is named `label`. Returns the plan's JSON, the apply's JSON and the plan file.
    fn repartition(&mut self, pipeline: &Path, label: &str) -> (Value, Value, PathBuf) {
        let name = self.name.clone();
        let plan_file = self
            .workspace
            .path()
            .join(format!("{name}-repartition-{label}.json"));
        let (planned, plan) = self.ops(&[
            "repartition",
            "plan",
            "--pipeline",
            pipeline.to_str().unwrap(),
            "--plan",
            plan_file.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(
            planned.status.code(),
            Some(0),
            "{name}: repartition plan {label}: {plan} {}",
            String::from_utf8_lossy(&planned.stderr)
        );
        assert_eq!(plan["status"], "planned", "{name}: {plan}");
        let (applied, apply) = self.ops(&[
            "repartition",
            "apply",
            "--pipeline",
            pipeline.to_str().unwrap(),
            "--plan",
            plan_file.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(
            applied.status.code(),
            Some(0),
            "{name}: repartition apply {label}: {apply} {}",
            String::from_utf8_lossy(&applied.stderr)
        );
        assert_eq!(apply["status"], "succeeded", "{name}: {apply}");
        (plan, apply, plan_file)
    }

    /// The rows of the view as `(id, name)`, and the check that each has the current payload column.
    fn people(&mut self) -> Vec<(i64, String)> {
        let rows = self.rows();
        for row in &rows {
            assert!(row.get(PAYLOAD_COLUMN).is_some(), "{row}");
            assert!(row.get(RETIRED_PAYLOAD_COLUMN).is_none(), "{row}");
        }
        rows.iter()
            .map(|row| {
                (
                    row["id"].as_i64().expect("an id"),
                    row["name"].as_str().expect("a name").to_owned(),
                )
            })
            .collect()
    }

    /// A repartition is the newest record of the destination when it becomes version 2 (Cloud
    /// Storage is the only store that repartitions). Then: the migration, a run, a second
    /// repartition of the migrated view, and the replay of every run id. `partitioned` is the
    /// pipeline file of the same pipeline with `date_partitioning`.
    fn repartition_around_migration(&mut self, partitioned: &Path) {
        let name = self.name.clone();
        let id = self.pipeline_id.clone();
        self.source.set_rows(vec![item(1), item(2), item(3)]);
        self.run_succeeds("first");
        self.source.set_rows(vec![item(4), item(5)]);
        self.run_succeeds("second");
        let (_, _, first_plan) = self.repartition(partitioned, "before");
        // The view is the partitioned view now: its runs use the partitioned pipeline file.
        self.pipeline = partitioned.to_path_buf();
        let before = self.people();
        assert_eq!(before.len(), 5, "{name}: {before:?}");

        // The destination of the earlier release, whose newest record is the repartition.
        let parts = {
            let mut store = self.control();
            crate::contract_version_two::make_version_two(&mut store, &[id.as_str()], &[], TIMEOUT)
        };
        assert!(!parts.is_empty(), "{name}: the view holds parts");
        assert_eq!(
            read_data_version(&mut self.control(), &id, TIMEOUT).expect("read the version"),
            DataVersion::Version(2),
            "{name}: the fake is version 2"
        );
        self.run_is_refused("refused");
        let version_2 = self.objects();

        // The migration moves the parts the repartition wrote and keeps what its record proves.
        let report = self.migrate(&[]);
        assert_eq!(report["status"], "migrated", "{name}: {report}");
        let stream = &report["steps"][0]["streams"][0];
        assert_eq!(stream["parts_deleted"], stream["parts"], "{name}: {report}");
        assert_eq!(stream["parts_kept"], 0, "{name}: {report}");
        assert_eq!(self.people(), before, "{name}: the rows of before");
        let listed = self.objects();
        for (old, _) in &parts {
            assert!(
                !listed.iter().any(|(path, _)| *path == old.path),
                "{name}: the superseded part {} is deleted",
                old.path
            );
        }
        assert_ne!(listed, version_2, "{name}: the migration wrote");

        // A plan of before the migration names the identity of before: it is stale, and nothing
        // of the destination changes whatever the answer is.
        let (stale, _) = self.ops(&[
            "repartition",
            "apply",
            "--pipeline",
            partitioned.to_str().unwrap(),
            "--plan",
            first_plan.to_str().unwrap(),
            "--json",
        ]);
        let _ = stale;
        assert_eq!(
            self.objects(),
            listed,
            "{name}: applying a plan of before the migration wrote"
        );

        // A run on the migrated, repartitioned view, and a second repartition of it: the plan
        // proves each migrated part by the record of the run (or repartition) that wrote it.
        self.source.set_rows(vec![item(6)]);
        self.run_succeeds("after");
        let with_new_row = self.people();
        assert_eq!(with_new_row.len(), 6, "{name}: {with_new_row:?}");
        let (plan, apply, _) = self.repartition(partitioned, "after");
        assert_eq!(plan["records"], 6, "{name}: {plan}");
        assert_eq!(apply["records"], 6, "{name}: {apply}");
        assert_eq!(
            self.people(),
            with_new_row,
            "{name}: a repartition of the migrated view keeps its rows"
        );
        self.assert_replays(&["first", "second", "after"]);
        let settled = self.objects();
        let again = self.migrate(&[]);
        assert_eq!(again["status"], "current", "{name}: {again}");
        assert_eq!(self.objects(), settled, "{name}: a second migration wrote");
    }
}

/// Both flows for one format. `destination_yaml` is the destination block of the pipeline with
/// `format`, `ops_features` the features `runnel-ops` needs to open the store.
pub(crate) fn migration_battery<S, F>(
    label: &str,
    format: &str,
    destination_yaml: &str,
    envs: &[(&str, &str)],
    ops_features: &[&str],
    mut make_store: F,
) where
    S: ProofStore + 'static,
    F: FnMut(&str) -> S,
{
    let decoded = match format {
        "parquet" => DestinationFormat::Parquet,
        "avro" => DestinationFormat::Avro,
        "csv" => DestinationFormat::Csv,
        "jsonl" => DestinationFormat::Jsonl,
        other => panic!("the proof reads no {other} part"),
    };
    let ops =
        crate::companion_binary::companion_binary_with("runnel-ops", "runnel-ops", ops_features);
    let source = LocalHttpSource::start(vec![]);
    let workspace = Workspace::new(&format!("{label}-migrate-{format}"));
    write_manifest(&workspace, &source.authority);
    for flow in ["bin", "lib"] {
        let name = format!("{label}-{format}-{flow}");
        let prefix = format!("migrate-{format}-{flow}");
        let pipeline = write_pipeline(
            &workspace,
            &name,
            &source.authority,
            destination_yaml,
            &prefix,
            "full_refresh",
            "append",
        );
        let mut proof = Proof {
            workspace: &workspace,
            source: &source,
            envs,
            ops: &ops,
            make_store: &mut make_store,
            name: name.clone(),
            pipeline_id: name,
            prefix,
            pipeline,
            format: decoded,
        };
        if flow == "bin" {
            proof.through_the_binary();
        } else {
            proof.interrupted_and_resumed();
        }
    }
}

/// The repartition scenario, for the one store that supports `runnel-ops repartition`: the
/// pipeline file of the destination and the same file with `date_partitioning` on the date column.
pub(crate) fn repartition_battery<S, F>(
    label: &str,
    destination_yaml: &str,
    envs: &[(&str, &str)],
    ops_features: &[&str],
    mut make_store: F,
) where
    S: ProofStore + 'static,
    F: FnMut(&str) -> S,
{
    let ops =
        crate::companion_binary::companion_binary_with("runnel-ops", "runnel-ops", ops_features);
    let source = LocalHttpSource::start(vec![]);
    let workspace = Workspace::new(&format!("{label}-migrate-repartition"));
    write_manifest(&workspace, &source.authority);
    let name = format!("{label}-parquet-repartition");
    let prefix = "migrate-parquet-repartition".to_owned();
    let pipeline = write_pipeline(
        &workspace,
        &name,
        &source.authority,
        destination_yaml,
        &prefix,
        "full_refresh",
        "append",
    );
    let text = std::fs::read_to_string(&pipeline).expect("read the pipeline file");
    let with_policy = text.replacen(
        "  write_mode: append\n",
        "  write_mode: append\n  date_partitioning:\n    source_path: [updated_at]\n    source_type: date\n",
        1,
    );
    assert_ne!(with_policy, text, "the pipeline file has a write mode");
    let partitioned = workspace.write(&format!("pipelines/{name}-partitioned.yaml"), &with_policy);
    let mut proof = Proof {
        workspace: &workspace,
        source: &source,
        envs,
        ops: &ops,
        make_store: &mut make_store,
        name: name.clone(),
        pipeline_id: name,
        prefix,
        pipeline,
        format: DestinationFormat::Parquet,
    };
    proof.repartition_around_migration(&partitioned);
}

mod gcs {
    use super::*;
    use runnel_gcs_client::GoogleStorageClient;

    #[test]
    #[ignore = "needs the floci-gcp emulator"]
    fn gcs_contract_migration_proof() {
        if std::env::var_os("RUNNEL_TEST_FLOCI_GCP").is_none() {
            eprintln!("gcs_contract_migration_proof: skipped, no floci-gcp emulator");
            return;
        }
        let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
        for format in ["parquet", "avro", "csv", "jsonl"] {
            let bucket = crate::gcs_proof::create_bucket(&endpoint);
            let dest = format!(
                "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: {format}\n"
            );
            migration_battery(
                "gcs",
                format,
                &dest,
                &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &endpoint)],
                &[],
                |prefix: &str| {
                    ObjectStore::new(
                        bucket.clone(),
                        GoogleStorageClient::loopback(&endpoint).expect("loopback gcs"),
                    )
                    .in_prefix(prefix)
                },
            );
        }
        // Only Cloud Storage repartitions: the migration of a destination whose newest record is
        // a repartition, and the repartition of the migrated view.
        let bucket = crate::gcs_proof::create_bucket(&endpoint);
        let dest = format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        );
        repartition_battery(
            "gcs",
            &dest,
            &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &endpoint)],
            &[],
            |prefix: &str| {
                ObjectStore::new(
                    bucket.clone(),
                    GoogleStorageClient::loopback(&endpoint).expect("loopback gcs"),
                )
                .in_prefix(prefix)
            },
        );
    }
}

#[cfg(feature = "s3")]
mod s3 {
    use super::*;
    use runnel_s3::S3StorageClient;

    #[test]
    #[ignore = "needs the floci AWS emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
    fn s3_contract_migration_proof() {
        if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
            eprintln!("s3_contract_migration_proof: skipped, no floci AWS emulator");
            return;
        }
        let endpoint = std::env::var("FLOCI_AWS_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
        for format in ["parquet", "avro", "csv", "jsonl"] {
            let bucket = crate::s3_proof::create_bucket(&endpoint);
            let dest = format!(
                "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: {format}\n"
            );
            migration_battery(
                "s3",
                format,
                &dest,
                &[
                    ("AWS_ACCESS_KEY_ID", "test"),
                    ("AWS_SECRET_ACCESS_KEY", "test"),
                ],
                &["s3"],
                |prefix: &str| {
                    ObjectStore::new(
                        bucket.clone(),
                        S3StorageClient::loopback(&endpoint).expect("loopback s3"),
                    )
                    .in_prefix(prefix)
                },
            );
        }
    }
}

#[cfg(feature = "azure")]
mod azure {
    use super::*;
    use crate::azure_proof::{ACCOUNT, KEY_DEFAULT, KEY_ENV};
    use runnel_azure_blob::AzureBlobConfig;

    #[test]
    #[ignore = "needs the floci-az emulator (RUNNEL_TEST_FLOCI_AZ)"]
    fn azure_contract_migration_proof() {
        let Ok(base) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
            eprintln!("azure_contract_migration_proof: skipped, no floci-az emulator");
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        runnel_azure_blob::register_azure_blob().unwrap();
        runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
        for format in ["parquet", "avro", "csv", "jsonl"] {
            let container = crate::azure_proof::create_container(&base);
            let dest = format!(
                "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {container}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: {format}\n  secrets:\n    secret: env:{KEY_ENV}\n"
            );
            let config_doc = json!({
                "type": "azure_blob",
                "account": ACCOUNT,
                "container": container,
                "endpoint": base,
                "allow_insecure_loopback": true,
                "auth": "shared_key",
                "secret": format!("env:{KEY_ENV}"),
                "format": format,
                "write_mode": "overwrite",
                "schema": {"type": "object"}
            });
            let config = AzureBlobConfig::parse(&config_doc).expect("parse azure config");
            migration_battery(
                "azure",
                format,
                &dest,
                &[(KEY_ENV, &key)],
                &["azure"],
                |prefix: &str| {
                    let client = config
                        .build_client(Some(&key), runnel_http::current_egress_policy)
                        .expect("build azure client");
                    ObjectStore::new(container.clone(), client).in_prefix(prefix)
                },
            );
        }
    }
}
