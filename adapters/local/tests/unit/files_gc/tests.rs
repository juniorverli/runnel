//! The local files collector over a temporary directory: the rules of the Cloud Storage collector,
//! by modification time.
use super::*;
use crate::LocalFileSink;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitPointer, CommittedRun, ObjectRef, POINTER_SCHEMA_VERSION,
    SourceSyncMode, StreamView, WriteMode, parse_pointer_object, pointer_path,
};
use runnel_core::execution::{CancellationPort, ObjectPort};
use runnel_core::file_download::{FileCreate, FileSink};
use runnel_core::mapping::OutputIdentity;
use sha2::Digest;
use std::io::Cursor;
use std::sync::atomic::{AtomicUsize, Ordering};

const CONN: &str = "conn";
const KEY: &str = "[null,\"items\"]";
const T: Duration = Duration::from_secs(5);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const BUDGET: Duration = Duration::from_secs(30);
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
        "runnel-local-files-gc-{}-{}",
        std::process::id(),
        CASE.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let store = LocalObjectStore::new(root.clone()).unwrap();
    Fixture { root, store }
}

fn request(name: &str) -> FileCreate<'_> {
    FileCreate {
        name,
        content_type: "audio/ogg",
        expected_bytes: None,
        max_bytes: 1 << 20,
        timeout: T,
    }
}

fn name(file: &str) -> String {
    format!("raw/{CONN}/_files/memos/{file}")
}

impl Fixture {
    fn land(&self, file: &str) -> PathBuf {
        LocalFileSink::new(&self.root)
            .create(
                &request(&name(file)),
                &mut Cursor::new(file.as_bytes().to_vec()),
            )
            .unwrap();
        self.root.join(name(file))
    }

    fn set_age(&self, path: &Path, age: Duration) {
        fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - age)
            .unwrap();
    }

    fn uri(&self, file: &str) -> String {
        format!("file://{}", self.root.join(name(file)).display())
    }

    /// A committed part whose bytes are one referenced path per line.
    fn commit_part(&mut self, run: &str, files: &[&str]) {
        let path = format!("staging/{CONN}/{run}/a/stream=items/part-00000.parquet");
        let bytes = files
            .iter()
            .map(|file| self.uri(file))
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes();
        let generation = ObjectPort::put(&mut self.store, &path, bytes.clone(), T).unwrap();
        let object = ObjectRef {
            path,
            generation,
            sha256: hex::encode(sha2::Sha256::digest(&bytes)),
            bytes: bytes.len() as u64,
            records: files.len() as u64,
        };
        let current = CommitControlPort::read(&mut self.store, &pointer_path(CONN), T).unwrap();
        let mut pointer = current
            .as_ref()
            .map(|stored| parse_pointer_object(stored).unwrap())
            .unwrap_or(CommitPointer {
                schema_version: POINTER_SCHEMA_VERSION,
                ..CommitPointer::default()
            });
        let view = pointer
            .streams
            .entry(KEY.to_owned())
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
        view.objects.push(object.clone());
        pointer.history.push(CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: run.to_owned(),
            attempt_id: "a".to_owned(),
            stream: KEY.to_owned(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::FullRefresh,
            objects: vec![object],
            prepared_record: None,
        });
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

    fn collect(&mut self, delete: bool) -> LocalFilesGarbage {
        self.collect_with(delete, &lines, None, BUDGET).unwrap()
    }

    fn collect_with(
        &mut self,
        delete: bool,
        reader: &PathColumnReader<'_>,
        cancellation: Option<&dyn CancellationPort>,
        timeout: Duration,
    ) -> Result<LocalFilesGarbage, CommitError> {
        let streams = [LocalFileStream {
            key: KEY.to_owned(),
            dir: "memos".to_owned(),
        }];
        let selected = [KEY.to_owned()];
        let target = LocalFilesTarget {
            connection_id: CONN,
            raw_path: CONN,
            file_streams: &streams,
            selected_keys: &selected,
        };
        self.store.collect_file_garbage(
            target,
            Utc::now(),
            &LocalFilesGcOptions {
                min_age: Duration::from_secs(1800),
                delete,
                timeout,
                max_listed_files: 1_000,
                cancellation,
                read_paths: reader,
            },
        )
    }
}

fn lines(_: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    Ok(String::from_utf8_lossy(bytes)
        .lines()
        .map(str::to_owned)
        .collect())
}

#[test]
fn a_referenced_file_is_kept_and_an_old_orphan_is_deleted() {
    let mut fixture = fixture();
    let kept = fixture.land("kept.opus");
    let orphan = fixture.land("orphan.opus");
    for path in [&kept, &orphan] {
        fixture.set_age(path, DAY * 30);
    }
    fixture.commit_part("r1", &["kept.opus"]);
    let report = fixture.collect(true);
    assert_eq!(report.listed, 2);
    assert_eq!(
        report.deleted.iter().map(|f| &f.path).collect::<Vec<_>>(),
        [&orphan]
    );
    assert!(kept.exists() && !orphan.exists());
}

#[test]
fn a_dry_run_deletes_nothing_and_a_young_file_stays() {
    let mut fixture = fixture();
    let old = fixture.land("old.opus");
    let young = fixture.land("young.opus");
    let three_days = fixture.land("three-days.opus");
    fixture.set_age(&old, DAY * 30);
    fixture.set_age(&three_days, DAY * 3);
    fixture.commit_part("r1", &[]);
    let dry = fixture.collect(false);
    assert_eq!(dry.found.len(), 1);
    assert!(old.exists());
    let report = fixture.collect(true);
    assert_eq!(report.deleted.len(), 1);
    assert!(!old.exists());
    assert!(young.exists(), "younger than min age");
    assert!(three_days.exists(), "inside the seven day floor");
}

#[test]
fn a_reused_file_is_young_again_and_so_is_one_touched() {
    let mut fixture = fixture();
    let reused = fixture.land("reused.opus");
    let touched = fixture.land("touched.opus");
    for path in [&reused, &touched] {
        fixture.set_age(path, DAY * 30);
    }
    fixture.commit_part("r1", &[]);
    let mut sink = LocalFileSink::new(&fixture.root);
    let existing = sink.existing(&name("reused.opus")).unwrap().unwrap();
    // The rerun finds the file, hashes it and reports it reused: that is the adoption.
    sink.adopt(&existing, 1 << 20).unwrap();
    let existing = sink.existing(&name("touched.opus")).unwrap().unwrap();
    sink.touch(&existing).unwrap();
    let report = fixture.collect(true);
    assert!(report.deleted.is_empty(), "{report:?}");
    assert!(reused.exists() && touched.exists());
}

#[test]
fn a_leftover_temporary_file_goes_by_the_same_age_rule() {
    let mut fixture = fixture();
    fixture.land("kept.opus");
    let directory = fixture.root.join(name("kept.opus"));
    let leftover = directory.parent().unwrap().join(".runnel-file-4242-0");
    fs::write(&leftover, b"half").unwrap();
    fixture.commit_part("r1", &["kept.opus"]);
    assert!(fixture.collect(true).deleted.is_empty());
    fixture.set_age(&leftover, DAY * 30);
    let report = fixture.collect(true);
    assert_eq!(report.deleted.len(), 1);
    assert!(!leftover.exists());
}

#[test]
fn a_file_that_changed_after_it_was_listed_is_kept() {
    let mut fixture = fixture();
    let orphan = fixture.land("orphan.opus");
    fixture.set_age(&orphan, DAY * 30);
    fixture.commit_part("r1", &[]);
    let rewrite = |name: &str, bytes: &[u8]| {
        fs::write(&orphan, b"changed in between").unwrap();
        lines(name, bytes)
    };
    let report = fixture.collect_with(true, &rewrite, None, BUDGET).unwrap();
    assert!(report.deleted.is_empty(), "{report:?}");
    assert_eq!(report.skipped.len(), 1);
    assert!(orphan.exists());
}

struct CancelAfter {
    after: usize,
    seen: AtomicUsize,
}

impl CancellationPort for CancelAfter {
    fn is_cancelled(&self) -> bool {
        self.seen.fetch_add(1, Ordering::SeqCst) >= self.after
    }
}

#[test]
fn nothing_is_deleted_when_the_traversal_is_cut_short_or_a_part_is_unreadable() {
    for after in 0..40 {
        let mut fixture = fixture();
        let kept = fixture.land("kept.opus");
        let orphan = fixture.land("orphan.opus");
        for path in [&kept, &orphan] {
            fixture.set_age(path, DAY * 30);
        }
        fixture.commit_part("r1", &[]);
        fixture.commit_part("r2", &["kept.opus"]);
        let signal = CancelAfter {
            after,
            seen: AtomicUsize::new(0),
        };
        match fixture.collect_with(true, &lines, Some(&signal), BUDGET) {
            Ok(report) => assert!(report.deleted.len() <= 1, "{after}: {report:?}"),
            Err(CommitError::HistoryRead(_)) => {}
            Err(other) => panic!("{after}: {other:?}"),
        }
        assert!(kept.exists(), "{after}");
    }
    let mut fixture = fixture();
    let orphan = fixture.land("orphan.opus");
    fixture.set_age(&orphan, DAY * 30);
    fixture.commit_part("r1", &[]);
    let broken = |_: &str, _: &[u8]| Err(());
    assert!(fixture.collect_with(true, &broken, None, BUDGET).is_err());
    assert!(
        fixture
            .collect_with(true, &lines, None, Duration::ZERO)
            .is_err()
    );
    assert!(orphan.exists());
}

#[test]
fn without_a_commit_pointer_nothing_is_deleted() {
    let mut fixture = fixture();
    let orphan = fixture.land("orphan.opus");
    fixture.set_age(&orphan, DAY * 30);
    let report = fixture.collect(true);
    assert_eq!(report.listed, 1);
    assert!(report.deleted.is_empty() && report.found.is_empty());
    assert!(orphan.exists());
}
