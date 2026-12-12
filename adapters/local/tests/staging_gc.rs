//! Collection of staged objects left by runs that died, on a real directory: the object store of
//! a local destination, its commit pointer and objects aged through their modification time.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use chrono::Utc;
use runnel_core::commit::{
    ActiveRun, CasResult, CommitControlPort, CommitPointer, CommittedRun, ManifestInputs,
    ObjectRef, POINTER_SCHEMA_VERSION, SourceSyncMode, StreamView, WriteMode, parse_pointer_object,
    pointer_path,
};
use runnel_core::execution::ObjectPort;
use runnel_core::mapping::OutputIdentity;
use runnel_local::{LocalObjectStore, LocalStagingGarbage, LocalStagingGcOptions};
use sha2::Digest;

const CONN: &str = "conn";
const KEY: &str = "[null,\"items\"]";
const T: Duration = Duration::from_secs(5);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);
static CASE: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    store: LocalObjectStore,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn fixture() -> Fixture {
    let root = std::env::temp_dir().canonicalize().unwrap().join(format!(
        "runnel-local-staging-gc-{}-{}",
        std::process::id(),
        CASE.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let store = LocalObjectStore::new(root.clone()).unwrap();
    Fixture { root, store }
}

fn part(connection: &str, run: &str, attempt: &str) -> String {
    format!("_runnel/staging/{connection}/{run}/{attempt}/stream=items/part-00000.parquet")
}

impl Fixture {
    /// Writes an object and gives it an age by setting the modification time of its file.
    fn put_aged(&mut self, name: &str, age: Duration) -> u64 {
        let generation =
            ObjectPort::put(&mut self.store, name, name.as_bytes().to_vec(), T).unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(object_file(&self.root, name))
            .unwrap()
            .set_modified(SystemTime::now() - age)
            .unwrap();
        generation
    }

    fn pointer(&mut self, edit: impl FnOnce(&mut CommitPointer)) {
        let current = CommitControlPort::read(&mut self.store, &pointer_path(CONN), T).unwrap();
        let mut pointer = current
            .as_ref()
            .map(|stored| parse_pointer_object(stored).unwrap())
            .unwrap_or(CommitPointer {
                schema_version: POINTER_SCHEMA_VERSION,
                ..CommitPointer::default()
            });
        edit(&mut pointer);
        let written = CommitControlPort::compare_and_swap(
            &mut self.store,
            &pointer_path(CONN),
            current.map(|stored| stored.generation),
            serde_json::to_vec(&pointer).unwrap(),
            T,
        )
        .unwrap();
        assert!(matches!(written, CasResult::Written { .. }));
    }

    /// Commits `name` as part of a published run, so that a view and the history name it.
    fn commit(&mut self, name: &str, generation: u64) {
        let object = ObjectRef {
            path: name.to_owned(),
            generation,
            sha256: hex::encode(sha2::Sha256::digest(name.as_bytes())),
            bytes: name.len() as u64,
            records: 1,
        };
        self.pointer(|pointer| {
            pointer.streams.insert(
                KEY.to_owned(),
                StreamView {
                    identity: OutputIdentity {
                        schema: "1".repeat(64),
                        format: "2".repeat(64),
                    },
                    objects: vec![object.clone()],
                    segments: Vec::new(),
                    previous_identities: Vec::new(),
                    identity_reset: false,
                },
            );
            pointer.history.push(CommittedRun {
                repair_id: None,
                source_schema_observation: None,
                run_id: "published".to_owned(),
                attempt_id: "a".to_owned(),
                stream: KEY.to_owned(),
                mode: WriteMode::Append,
                source_mode: SourceSyncMode::FullRefresh,
                objects: vec![object],
                prepared_record: None,
            });
        });
    }

    fn activate(&mut self, run: &str, attempt: &str) {
        self.pointer(|pointer| {
            pointer.active_run = Some(ActiveRun {
                repair_id: None,
                source_schema_observations: Default::default(),
                run_id: run.to_owned(),
                attempt_id: attempt.to_owned(),
                owner: "owner".to_owned(),
                fence: 1,
                lease_deadline: Utc::now() + chrono::Duration::minutes(5),
                created_at: Some(Utc::now()),
                manifest_inputs: ManifestInputs::default(),
                cursor_boundaries: Default::default(),
                resolved_secret_versions: Default::default(),
            });
        });
    }

    fn collect(&mut self, delete: bool) -> LocalStagingGarbage {
        self.store
            .collect_staging_garbage(
                CONN,
                Utc::now(),
                &LocalStagingGcOptions {
                    min_age: Duration::from_secs(3600),
                    delete,
                    timeout: Duration::from_secs(30),
                    max_listed_objects: 1_000,
                    cancellation: None,
                },
            )
            .unwrap()
    }

    fn exists(&mut self, name: &str) -> bool {
        self.store
            .list(name, T)
            .unwrap()
            .iter()
            .any(|object| object.path == name)
    }
}

/// The file that holds an object: the store names it by the digest of the object name.
fn object_file(root: &Path, name: &str) -> PathBuf {
    root.join("objects")
        .join(hex::encode(sha2::Sha256::digest(name.as_bytes())))
}

fn paths(objects: &[runnel_core::commit::StagedListing]) -> Vec<&str> {
    objects.iter().map(|object| object.path.as_str()).collect()
}

#[test]
fn an_orphaned_part_is_collected_and_a_committed_one_is_kept() {
    let mut fixture = fixture();
    let orphan = part(CONN, "dead-run", "a");
    let kept = part(CONN, "published-run", "a");
    fixture.put_aged(&orphan, 2 * DAY);
    let generation = fixture.put_aged(&kept, 2 * DAY);
    fixture.commit(&kept, generation);

    let report = fixture.collect(true);

    assert_eq!(paths(&report.deleted), [orphan.as_str()]);
    assert!(report.failed.is_empty() && report.stopped.is_none());
    assert!(!fixture.exists(&orphan));
    assert!(fixture.exists(&kept));
}

#[test]
fn the_staging_of_a_live_run_and_of_a_young_run_is_untouched() {
    let mut fixture = fixture();
    let live = part(CONN, "live-run", "a");
    let young = part(CONN, "young-run", "a");
    fixture.put_aged(&live, 2 * DAY);
    fixture.put_aged(&young, Duration::from_secs(60));
    fixture.activate("live-run", "a");

    let report = fixture.collect(true);

    assert_eq!(report.listed, 2);
    assert!(report.deleted.is_empty() && report.found.is_empty());
    assert!(fixture.exists(&live));
    assert!(fixture.exists(&young));
}

#[test]
fn a_dry_run_lists_the_orphans_and_deletes_nothing() {
    let mut fixture = fixture();
    let orphan = part(CONN, "dead-run", "a");
    fixture.put_aged(&orphan, 2 * DAY);
    fixture.pointer(|_| {});

    let report = fixture.collect(false);

    assert_eq!(paths(&report.found), [orphan.as_str()]);
    assert!(report.deleted.is_empty());
    assert!(fixture.exists(&orphan));
}

#[test]
fn nothing_outside_the_staging_folder_of_the_connection_is_removed() {
    let mut fixture = fixture();
    let orphan = part(CONN, "dead-run", "a");
    let other_connection = part("other", "dead-run", "a");
    let raw = format!("raw/{CONN}/stream=items/part-00000.parquet");
    let control = format!("_runnel/other/{CONN}/part-00000.parquet");
    let stray = format!("_runnel/staging/{CONN}/notes.txt");
    for name in [&orphan, &other_connection, &raw, &control, &stray] {
        fixture.put_aged(name, 2 * DAY);
    }
    fixture.pointer(|_| {});

    let report = fixture.collect(true);

    assert_eq!(paths(&report.deleted), [orphan.as_str()]);
    for name in [&other_connection, &raw, &control, &stray] {
        assert!(fixture.exists(name), "{name} must stay");
    }
    assert!(
        CommitControlPort::read(&mut fixture.store, &pointer_path(CONN), T)
            .unwrap()
            .is_some()
    );
}

#[cfg(unix)]
#[test]
fn a_link_in_the_store_directory_is_not_followed() {
    let mut fixture = fixture();
    let orphan = part(CONN, "dead-run", "a");
    let outside = part(CONN, "linked-run", "a");
    fixture.put_aged(&orphan, 2 * DAY);
    fixture.put_aged(&outside, 2 * DAY);
    fixture.pointer(|_| {});
    // Replace the second object's file by a link to a file that lives outside the store.
    let path = object_file(&fixture.root, &outside);
    let target = fixture.root.parent().unwrap().join(format!(
        "runnel-local-staging-gc-target-{}",
        std::process::id()
    ));
    fs::rename(&path, &target).unwrap();
    std::os::unix::fs::symlink(&target, &path).unwrap();

    let report = fixture.collect(true);

    assert_eq!(paths(&report.deleted), [orphan.as_str()]);
    assert!(target.exists(), "the file behind the link stays");
    assert!(fs::symlink_metadata(&path).unwrap().is_symlink());
    let _ = fs::remove_file(&target);
}

#[test]
fn collection_without_a_commit_pointer_deletes_nothing() {
    let mut fixture = fixture();
    let orphan = part(CONN, "dead-run", "a");
    fixture.put_aged(&orphan, 2 * DAY);

    let report = fixture.collect(true);

    assert!(report.deleted.is_empty());
    assert!(fixture.exists(&orphan));
}
