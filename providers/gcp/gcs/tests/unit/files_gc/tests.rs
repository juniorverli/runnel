//! The files collector over the in-memory Cloud Storage fake: what it deletes, and every case in
//! which it must not.
use super::*;
use crate::flat_parts::tests::{BUCKET, CONN, KEY, PREFIX, Store, T, commit};
use chrono::{DateTime, Utc};
use runnel_core::commit::ObjectRef;
use runnel_core::execution::ObjectPort;
use sha2::Digest;
use std::sync::atomic::{AtomicUsize, Ordering};

fn store() -> Store {
    crate::flat_parts::tests::store().in_prefix(PREFIX)
}

const DAY: chrono::Duration = chrono::Duration::days(1);
const MIN_AGE: Duration = Duration::from_secs(1800);
const BUDGET: Duration = Duration::from_secs(30);

fn name(file: &str) -> String {
    format!("{PREFIX}/raw/{CONN}/_files/memos/{file}")
}

fn uri(file: &str) -> String {
    format!("gs://{BUCKET}/{}", name(file))
}

fn land(store: &mut Store, file: &str) -> u64 {
    ObjectPort::put(store, &name(file), file.as_bytes().to_vec(), T).unwrap()
}

fn age(store: &Store, file: &str, at: DateTime<Utc>) {
    store.client().fake().updated_at.insert(name(file), at);
}

fn exists(store: &Store, file: &str) -> bool {
    store
        .client()
        .fake()
        .output
        .contains_key(&format!("{BUCKET}/{}", name(file)))
}

/// A committed part whose rows reference `files`: its bytes are one referenced path per line, which
/// the tests' reader returns as the column. The real column readers are tested with the formats.
fn commit_part(store: &mut Store, run: &str, part: usize, files: &[&str]) {
    let path =
        format!("{PREFIX}/_runnel/staging/{CONN}/{run}/a/stream=items/part-{part:05}.parquet");
    let bytes = files
        .iter()
        .map(|file| uri(file))
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes();
    let generation = ObjectPort::put(store, &path, bytes.clone(), T).unwrap();
    let object = ObjectRef {
        path,
        generation,
        sha256: hex::encode(sha2::Sha256::digest(&bytes)),
        bytes: bytes.len() as u64,
        records: files.len() as u64,
    };
    commit(store, run, vec![object], false);
}

fn lines(_: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    Ok(String::from_utf8_lossy(bytes)
        .lines()
        .map(str::to_owned)
        .collect())
}

fn folders() -> Vec<FlatStream> {
    vec![FlatStream {
        key: KEY.to_owned(),
        dir: "memos".to_owned(),
        empty_part: None,
    }]
}

fn target<'a>(file_streams: &'a [FlatStream], selected: &'a [String]) -> FilesTarget<'a> {
    FilesTarget {
        connection_id: CONN,
        prefix: PREFIX,
        raw_path: CONN,
        file_streams,
        selected_keys: selected,
    }
}

fn options<'a>(
    delete: bool,
    reader: &'a PathColumnReader<'a>,
    cancellation: Option<&'a dyn CancellationPort>,
    timeout: Duration,
) -> FilesGcOptions<'a> {
    FilesGcOptions {
        min_age: MIN_AGE,
        delete,
        timeout,
        max_listed_objects: 1_000,
        cancellation,
        read_paths: reader,
    }
}

fn collect(store: &mut Store, delete: bool) -> FilesGarbage {
    let (streams, selected) = (folders(), vec![KEY.to_owned()]);
    store
        .collect_file_garbage(
            target(&streams, &selected),
            Utc::now(),
            &options(delete, &lines, None, BUDGET),
        )
        .unwrap()
}

fn paths(objects: &[StagedListing]) -> Vec<&str> {
    objects.iter().map(|object| object.path.as_str()).collect()
}

fn old(store: &Store, file: &str) {
    age(store, file, Utc::now() - DAY * 30);
}

#[test]
fn a_referenced_file_is_kept_and_an_old_orphan_is_deleted() {
    let mut store = store();
    land(&mut store, "kept.opus");
    land(&mut store, "orphan.opus");
    for file in ["kept.opus", "orphan.opus"] {
        old(&store, file);
    }
    commit_part(&mut store, "r1", 0, &["kept.opus"]);
    let report = collect(&mut store, true);
    assert_eq!(report.listed, 2);
    assert_eq!(paths(&report.deleted), [name("orphan.opus")]);
    assert!(exists(&store, "kept.opus"));
    assert!(!exists(&store, "orphan.opus"));
}

#[test]
fn a_dry_run_names_the_orphans_and_deletes_nothing() {
    let mut store = store();
    land(&mut store, "orphan.opus");
    old(&store, "orphan.opus");
    commit_part(&mut store, "r1", 0, &[]);
    let report = collect(&mut store, false);
    assert_eq!(paths(&report.found), [name("orphan.opus")]);
    assert!(report.deleted.is_empty());
    assert!(exists(&store, "orphan.opus"));
}

#[test]
fn a_young_orphan_stays_and_so_does_a_file_a_reuse_touched() {
    let mut store = store();
    for file in ["young.opus", "reused.opus", "stale.opus"] {
        land(&mut store, file);
    }
    commit_part(&mut store, "r1", 0, &[]);
    let now = Utc::now();
    // A run is uploading it right now.
    age(&store, "young.opus", now - chrono::Duration::minutes(5));
    // A reuse patched `runnel-last-run` six days ago, which set its update time; the object itself
    // was created a month back.
    age(&store, "reused.opus", now - DAY * 6);
    age(&store, "stale.opus", now - DAY * 8);
    let report = collect(&mut store, true);
    assert_eq!(paths(&report.deleted), [name("stale.opus")]);
    assert!(exists(&store, "young.opus"));
    assert!(exists(&store, "reused.opus"));
}

#[test]
fn the_seven_day_floor_holds_even_when_min_age_is_shorter() {
    let mut store = store();
    land(&mut store, "three-days.opus");
    commit_part(&mut store, "r1", 0, &[]);
    age(&store, "three-days.opus", Utc::now() - DAY * 3);
    assert_eq!(files_min_age(Duration::from_secs(60)), FILES_MIN_AGE_FLOOR);
    assert_eq!(
        files_min_age(Duration::from_secs(30 * 24 * 3600)),
        Duration::from_secs(30 * 24 * 3600)
    );
    let report = collect(&mut store, true);
    assert!(report.deleted.is_empty(), "{report:?}");
    assert!(exists(&store, "three-days.opus"));
}

#[test]
fn an_object_rewritten_after_it_was_listed_is_kept() {
    let mut store = store();
    land(&mut store, "orphan.opus");
    old(&store, "orphan.opus");
    commit_part(&mut store, "r1", 0, &[]);
    let (streams, selected) = (folders(), vec![KEY.to_owned()]);
    let shared = store.client().clone();
    // The traversal runs after the listing and before the deletion; a writer replaces the object
    // in between, as a rerun that re-landed the file would.
    let rewrite = |name_: &str, bytes: &[u8]| {
        let mut fake = shared.fake();
        fake.next_generation += 1;
        let generation = fake.next_generation;
        fake.output.insert(
            format!("{BUCKET}/{}", name("orphan.opus")),
            runnel_core::commit::VersionedObject {
                bytes: b"new".to_vec(),
                generation,
            },
        );
        drop(fake);
        lines(name_, bytes)
    };
    let report = store
        .collect_file_garbage(
            target(&streams, &selected),
            Utc::now(),
            &options(true, &rewrite, None, BUDGET),
        )
        .unwrap();
    assert!(report.deleted.is_empty(), "{report:?}");
    assert_eq!(paths(&report.skipped), [name("orphan.opus")]);
    assert!(exists(&store, "orphan.opus"));
}

/// Cancelled after `after` checks of the signal.
struct CancelAfter {
    after: usize,
    seen: AtomicUsize,
}

impl CancellationPort for CancelAfter {
    fn is_cancelled(&self) -> bool {
        self.seen.fetch_add(1, Ordering::SeqCst) >= self.after
    }
}

fn two_parts_with_an_orphan() -> Store {
    let mut store = store();
    land(&mut store, "kept.opus");
    land(&mut store, "orphan.opus");
    for file in ["kept.opus", "orphan.opus"] {
        old(&store, file);
    }
    // The reference to `kept.opus` lies in the second part, so a traversal cut short after the
    // first would wrongly call it an orphan.
    commit_part(&mut store, "r1", 0, &[]);
    commit_part(&mut store, "r2", 0, &["kept.opus"]);
    store
}

#[test]
fn nothing_is_deleted_when_cancellation_cuts_the_reference_traversal_short() {
    let (streams, selected) = (folders(), vec![KEY.to_owned()]);
    // Every number of checks that lets some reads happen and stops before the end.
    for after in 0..40 {
        let mut store = two_parts_with_an_orphan();
        let signal = CancelAfter {
            after,
            seen: AtomicUsize::new(0),
        };
        let result = store.collect_file_garbage(
            target(&streams, &selected),
            Utc::now(),
            &options(true, &lines, Some(&signal), BUDGET),
        );
        match result {
            Ok(report) => {
                // Only a run that read every reference may delete, and then only the orphan.
                assert!(
                    report.deleted.len() + report.not_attempted.len() <= 1,
                    "{after}: {report:?}"
                );
            }
            Err(CommitError::HistoryRead(_)) => {}
            Err(other) => panic!("{after}: {other:?}"),
        }
        assert!(exists(&store, "kept.opus"), "{after}");
    }
}

#[test]
fn nothing_is_deleted_when_the_budget_ends_the_traversal() {
    let mut store = two_parts_with_an_orphan();
    let (streams, selected) = (folders(), vec![KEY.to_owned()]);
    let slow = |name: &str, bytes: &[u8]| {
        std::thread::sleep(Duration::from_millis(150));
        lines(name, bytes)
    };
    let result = store.collect_file_garbage(
        target(&streams, &selected),
        Utc::now(),
        &options(true, &slow, None, Duration::from_millis(100)),
    );
    assert!(
        matches!(result, Err(CommitError::HistoryRead(_))),
        "{result:?}"
    );
    assert!(exists(&store, "kept.opus"));
    assert!(exists(&store, "orphan.opus"));
    let zero = store.collect_file_garbage(
        target(&streams, &selected),
        Utc::now(),
        &options(true, &lines, None, Duration::ZERO),
    );
    assert!(matches!(zero, Err(CommitError::HistoryRead(_))));
    assert!(exists(&store, "orphan.opus"));
}

#[test]
fn a_part_that_cannot_be_read_stops_the_collection_before_any_deletion() {
    let mut store = two_parts_with_an_orphan();
    let (streams, selected) = (folders(), vec![KEY.to_owned()]);
    let broken = |_: &str, _: &[u8]| Err(());
    let result = store.collect_file_garbage(
        target(&streams, &selected),
        Utc::now(),
        &options(true, &broken, None, BUDGET),
    );
    assert!(result.is_err());
    assert!(exists(&store, "orphan.opus"));
}

#[test]
fn without_a_commit_pointer_nothing_is_known_and_nothing_is_deleted() {
    let mut store = store();
    land(&mut store, "orphan.opus");
    old(&store, "orphan.opus");
    let report = collect(&mut store, true);
    assert_eq!(report.listed, 1);
    assert!(
        report.deleted.is_empty() && report.found.is_empty(),
        "{report:?}"
    );
    assert!(exists(&store, "orphan.opus"));
}

#[test]
fn a_stream_the_configuration_does_not_name_is_read_for_references() {
    let mut store = store();
    land(&mut store, "kept.opus");
    old(&store, "kept.opus");
    commit_part(&mut store, "r1", 0, &["kept.opus"]);
    // The pointer's stream is in neither list, as after a configuration change: it may hold
    // references, so it is read.
    let streams = vec![FlatStream {
        key: "[null,\"other\"]".to_owned(),
        dir: "memos".to_owned(),
        empty_part: None,
    }];
    let report = store
        .collect_file_garbage(
            target(&streams, &[]),
            Utc::now(),
            &options(true, &lines, None, BUDGET),
        )
        .unwrap();
    assert!(report.deleted.is_empty(), "{report:?}");
    assert!(exists(&store, "kept.opus"));
}

#[test]
fn too_many_listed_objects_fail_before_any_deletion() {
    let mut store = two_parts_with_an_orphan();
    let (streams, selected) = (folders(), vec![KEY.to_owned()]);
    let mut limited = options(true, &lines, None, BUDGET);
    limited.max_listed_objects = 1;
    let result = store.collect_file_garbage(target(&streams, &selected), Utc::now(), &limited);
    assert!(matches!(result, Err(CommitError::StagingLimitExceeded)));
    assert!(exists(&store, "orphan.opus"));
}

// The fixture connection of these tests is written in the Airbyte format; the importer converts it.
#[cfg(feature = "airbyte-import")]
#[path = "real_parts.rs"]
mod real_parts;
