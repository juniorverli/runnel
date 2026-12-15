//! `layout: flat_parts` over the in-memory Cloud Storage fake: names, idempotence, completion after a
//! crash, replaced views and the committed-only guarantee.
use super::*;
use crate::GcsObjectStore;
use crate::tests::FakeStorage;
use runnel_core::commit::{
    CommittedRun, POINTER_SCHEMA_VERSION, SourceSyncMode, VersionedObject, WriteMode,
};
use runnel_core::execution::ObjectPort;
use runnel_core::mapping::OutputIdentity;
use serde_json::json;
use sha2::Digest;

pub(crate) const T: Duration = Duration::from_secs(5);
pub(crate) const BUCKET: &str = "example-bucket";
pub(crate) const CONN: &str = "conn";
pub(crate) const PREFIX: &str = "pre";
pub(crate) const KEY: &str = "[null,\"items\"]";

/// One fake bucket shared by the control store and the data store, as a default run has them.
#[derive(Clone, Default)]
pub(crate) struct Shared(std::sync::Arc<std::sync::Mutex<FakeStorage>>);

impl Shared {
    pub(crate) fn fake(&self) -> std::sync::MutexGuard<'_, FakeStorage> {
        self.0.lock().unwrap()
    }
}

impl runnel_gcs_client::StorageClient for Shared {
    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), runnel_core::execution::ExecutionError> {
        self.fake().check_write_access(bucket, timeout)
    }
    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, runnel_core::execution::ExecutionError> {
        self.fake().put(bucket, object, data, timeout)
    }
    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.fake().read_control(bucket, object, timeout)
    }
    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.fake()
            .compare_exchange_control(bucket, object, expected, data, timeout)
    }
    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.fake().verify_output_control(bucket, object, timeout)
    }
    fn read_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.fake()
            .read_output_control(bucket, object, max_bytes, timeout)
    }
    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.fake().list_objects(bucket, prefix, timeout)
    }
    fn list_objects_limited_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, runnel_gcs_client::ListingFailure> {
        self.fake()
            .list_objects_limited_counted(bucket, prefix, max_objects, timeout)
    }
    fn list_sized_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, CommitError> {
        self.fake()
            .list_sized_objects(bucket, prefix, max_objects, timeout)
    }
    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.fake()
            .delete_generation(bucket, object, generation, timeout)
    }
    fn existing_object(
        &mut self,
        bucket: &str,
        object: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.fake()
            .existing_object(bucket, object, bytes, sha256, timeout)
    }
    fn read_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        self.fake()
            .read_generation(bucket, object, generation, max_bytes, timeout)
    }
    fn copy_object_create_only(
        &mut self,
        bucket: &str,
        source: &str,
        source_generation: u64,
        destination: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.fake()
            .copy_object_create_only(bucket, source, source_generation, destination, timeout)
    }
}

pub(crate) type Store = GcsObjectStore<Shared>;

pub(crate) fn store() -> Store {
    GcsObjectStore::new(BUCKET.to_owned(), Shared::default())
}

pub(crate) fn streams() -> Vec<FlatStream> {
    vec![FlatStream {
        key: KEY.to_owned(),
        dir: raw_stream_dir(None, "items"),
        empty_part: None,
    }]
}

pub(crate) fn target(streams: &[FlatStream]) -> FlatPartsTarget<'_> {
    FlatPartsTarget {
        pipeline_id: CONN,
        prefix: PREFIX,
        raw_path: CONN,
        streams,
    }
}

/// Stage one part of a run as the writer does, under the hidden area.
pub(crate) fn stage(store: &mut Store, run: &str, part: usize, day: Option<&str>) -> ObjectRef {
    let day = day
        .map(|day| format!("partition_date={day}/"))
        .unwrap_or_default();
    let path =
        format!("{PREFIX}/_runnel/staging/{CONN}/{run}/a/stream=items/{day}part-{part:05}.parquet");
    let bytes = format!("{run}-{part}").into_bytes();
    let generation = ObjectPort::put(store, &path, bytes.clone(), T).unwrap();
    ObjectRef {
        path,
        generation,
        sha256: hex::encode(sha2::Sha256::digest(&bytes)),
        bytes: bytes.len() as u64,
        records: 1,
    }
}

/// Commit `objects` as the stream's whole view (`replace`) or appended to it, as run `run`.
pub(crate) fn commit(store: &mut Store, run: &str, objects: Vec<ObjectRef>, replace: bool) {
    commit_as(store, CONN, KEY, run, objects, replace);
}

/// As [`commit`], for the pipeline `pipeline` and the pointer key `key` of its stream.
pub(crate) fn commit_as(
    store: &mut Store,
    pipeline: &str,
    key: &str,
    run: &str,
    objects: Vec<ObjectRef>,
    replace: bool,
) {
    let path = pointer_path(pipeline);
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
    if replace {
        view.objects.clear();
    }
    view.objects.extend(objects.iter().cloned());
    pointer.history.push(CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run.to_owned(),
        attempt_id: "a".to_owned(),
        stream: key.to_owned(),
        mode: if replace {
            WriteMode::Overwrite
        } else {
            WriteMode::Append
        },
        source_mode: SourceSyncMode::FullRefresh,
        objects,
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

pub(crate) fn publish(store: &mut Store) -> Result<FlatPartsOutcome, &'static str> {
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let mut published = publish_flat_parts(store, &mut data, target(&streams), T).unwrap();
    assert_eq!(published.len(), 1);
    published.remove(0).outcome
}

/// The published objects under the raw area, by name, with their bytes.
pub(crate) fn raw(store: &Store) -> Vec<(String, Vec<u8>)> {
    let fake = store.client().fake();
    let mut found = fake
        .output
        .iter()
        .filter_map(|(key, object)| {
            key.strip_prefix(&format!("{BUCKET}/{PREFIX}/raw/"))
                .map(|name| (name.to_owned(), object.bytes.clone()))
        })
        .collect::<Vec<_>>();
    found.sort();
    found
}

pub(crate) fn names(store: &Store) -> Vec<String> {
    raw(store).into_iter().map(|(name, _)| name).collect()
}

#[test]
fn only_committed_objects_are_published_with_sequential_deterministic_names() {
    let mut store = store();
    let first = vec![
        stage(&mut store, "r1", 0, None),
        stage(&mut store, "r1", 1, None),
    ];
    commit(&mut store, "r1", first.clone(), false);
    // A run that staged its part and failed before its commit.
    stage(&mut store, "r2", 0, None);
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 0,
            retired: 0
        })
    );
    assert_eq!(
        raw(&store),
        vec![
            (
                "conn/items/part-00000000.parquet".to_owned(),
                b"r1-0".to_vec()
            ),
            (
                "conn/items/part-00000001.parquet".to_owned(),
                b"r1-1".to_vec()
            ),
        ]
    );
    // The next committed run continues the sequence.
    let third = stage(&mut store, "r3", 0, None);
    commit(&mut store, "r3", vec![third], false);
    publish(&mut store).unwrap();
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet",
            "conn/items/part-00000002.parquet"
        ]
    );
    assert_eq!(raw(&store)[2].1, b"r3-0");
    // The record lives in the hidden area, never under the raw prefix.
    assert!(store.client().fake().control.contains_key(&format!(
        "{BUCKET}/_runnel/control/pipelines/{CONN}/flat-parts/items.json"
    )));
}

#[test]
fn a_rerun_publishes_nothing_twice() {
    let mut store = store();
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    let copies = store.client().fake().copy_calls;
    let cas = store.client().fake().cas_calls;
    assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
    assert_eq!(store.client().fake().copy_calls, copies);
    assert_eq!(store.client().fake().cas_calls, cas, "nothing is written");
}

#[test]
fn a_publication_cut_short_after_the_commit_is_finished_by_the_next_one_under_the_same_names() {
    let mut store = store();
    let objects = (0..3)
        .map(|part| stage(&mut store, "r1", part, None))
        .collect();
    commit(&mut store, "r1", objects, false);
    // The process dies after its first copy: the second never happens.
    store.client().fake().fail_copy_on = Some(2);
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let cut = publish_flat_parts(&mut store, &mut data, target(&streams), T).unwrap();
    assert_eq!(cut[0].outcome, Err("storage_failed"));
    assert_eq!(names(&store), ["conn/items/part-00000000.parquet"]);
    assert!(flat_parts_pending(
        &mut store,
        target(&streams),
        Some("r1"),
        T
    ));
    // The next run (or `runnel-ops flat-parts`) finishes it: the first name is checked, not copied again.
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 1,
            retired: 0
        })
    );
    assert_eq!(
        raw(&store),
        (0..3)
            .map(|part| (
                format!("conn/items/part-{part:08}.parquet"),
                format!("r1-{part}").into_bytes()
            ))
            .collect::<Vec<_>>()
    );
    assert!(!flat_parts_pending(
        &mut store,
        target(&streams),
        Some("r1"),
        T
    ));
    assert!(flat_parts_pending(
        &mut store,
        target(&streams),
        Some("r2"),
        T
    ));
}

#[test]
fn a_replaced_view_takes_new_names_and_the_old_ones_go_after_it_is_complete() {
    let mut store = store();
    let objects = (0..2)
        .map(|part| stage(&mut store, "r1", part, None))
        .collect();
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    let replacement = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", replacement, true);
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 2
        })
    );
    assert_eq!(
        raw(&store),
        vec![(
            "conn/items/part-00000002.parquet".to_owned(),
            b"r2-0".to_vec()
        )]
    );
    // An empty overwrite empties the prefix and keeps the sequence moving.
    commit(&mut store, "r3", Vec::new(), true);
    publish(&mut store).unwrap();
    assert!(raw(&store).is_empty());
    let next = vec![stage(&mut store, "r4", 0, None)];
    commit(&mut store, "r4", next, false);
    publish(&mut store).unwrap();
    assert_eq!(names(&store), ["conn/items/part-00000003.parquet"]);
}

#[test]
fn a_date_partitioned_object_is_published_under_its_hive_day() {
    let mut store = store();
    let objects = vec![
        stage(&mut store, "r1", 0, Some("2026-11-19")),
        stage(&mut store, "r1", 0, Some("2026-11-20")),
    ];
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    assert_eq!(
        names(&store),
        [
            "conn/items/dt=2026-11-19/part-00000000.parquet",
            "conn/items/dt=2026-11-20/part-00000000.parquet"
        ]
    );
}

#[test]
fn a_name_held_by_other_bytes_is_never_overwritten() {
    let mut store = store();
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    ObjectPort::put(
        &mut store,
        &format!("{PREFIX}/raw/{CONN}/items/part-00000000.parquet"),
        b"foreign".to_vec(),
        T,
    )
    .unwrap();
    assert_eq!(publish(&mut store), Err(NAME_TAKEN));
    assert_eq!(raw(&store)[0].1, b"foreign");
}

#[test]
fn a_publisher_behind_a_newer_record_writes_nothing() {
    let mut store = store();
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    let mut ahead = FlatPartsState::empty(CONN, KEY);
    ahead.pointer_generation = u64::MAX;
    CommitControlPort::compare_and_swap(
        &mut store,
        &state_path(CONN, "items"),
        None,
        serde_json::to_vec(&ahead).unwrap(),
        T,
    )
    .unwrap();
    assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::Stale));
    assert!(raw(&store).is_empty());
}

#[test]
fn prune_removes_names_outside_the_current_list_and_leaves_foreign_objects() {
    let mut store = store();
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    for name in ["part-00000007.parquet", "notes.txt"] {
        ObjectPort::put(
            &mut store,
            &format!("{PREFIX}/raw/{CONN}/items/{name}"),
            b"x".to_vec(),
            T,
        )
        .unwrap();
    }
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    assert_eq!(
        prune_flat_parts(&mut store, &mut data, target(&streams), &streams[0], T),
        Ok(1)
    );
    assert_eq!(
        names(&store),
        ["conn/items/notes.txt", "conn/items/part-00000000.parquet"]
    );
}

/// The data store of a publication or a prune that runs a hook at one point of its calls: after the
/// first copy it applies, or before it lists. The hook stands for the other process working on the
/// same bucket at that moment.
struct Beside<'a> {
    inner: GcsObjectStore<Shared>,
    after_first_copy: Option<Box<dyn FnOnce() + 'a>>,
    before_first_list: Option<Box<dyn FnOnce() + 'a>>,
    after_first_list: Option<Box<dyn FnOnce() + 'a>>,
}

impl<'a> Beside<'a> {
    fn new(store: &Store) -> Self {
        Self {
            inner: GcsObjectStore::new(BUCKET.to_owned(), store.client().clone()),
            after_first_copy: None,
            before_first_list: None,
            after_first_list: None,
        }
    }
}

impl PublishedObjectPort for Beside<'_> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        let copied = self.inner.copy_create_only(source, name, timeout)?;
        if let Some(hook) = self.after_first_copy.take() {
            hook();
        }
        Ok(copied)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        if let Some(hook) = self.before_first_list.take() {
            hook();
        }
        let listed = self.inner.list_published(prefix, max_objects, timeout)?;
        if let Some(hook) = self.after_first_list.take() {
            hook();
        }
        Ok(listed)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.delete_published(name, generation, timeout)
    }
}

/// Another handle on the bucket of `store`, as another process opens it.
fn handle(store: &Store) -> Store {
    GcsObjectStore::new(BUCKET.to_owned(), store.client().clone())
}

/// Prune with the record and the listing of `store`, as `runnel-ops flat-parts --prune` runs it.
fn prune_beside(store: &Store) -> Result<u64, CommitError> {
    let streams = streams();
    let mut control = handle(store);
    let mut data = Beside::new(store);
    prune_flat_parts(&mut control, &mut data, target(&streams), &streams[0], T)
}

/// Finding R7-3 (found by reading): a prune that runs while an append is being published deleted the
/// part the append had copied and not yet recorded as verified. The numbers of the new positions are
/// recorded before the first copy, so the prune finds them in the record and keeps them.
#[test]
fn a_prune_beside_an_append_keeps_the_part_that_append_has_copied() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, false);

    let pruned = std::cell::Cell::new(None);
    let streams = streams();
    let beside = handle(&store);
    let mut data = Beside::new(&store);
    data.after_first_copy = Some(Box::new(|| pruned.set(Some(prune_beside(&beside)))));
    let outcome = publish_flat_parts(&mut store, &mut data, target(&streams), T).unwrap();

    assert_eq!(
        pruned.get(),
        Some(Ok(0)),
        "the prune found nothing outside the list"
    );
    assert!(outcome[0].outcome.is_ok(), "{:?}", outcome[0].outcome);
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet"
        ]
    );
}

/// A publication of a later run finishes before the prune lists. The record is read after the
/// listing, so what the listing holds of that publication is in it. (The interleavings after the
/// listing are the next tests.)
#[test]
fn a_prune_that_lists_after_a_publication_finished_keeps_its_part() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, false);

    let streams = streams();
    let mut control = handle(&store);
    let mut other = handle(&store);
    let mut data = Beside::new(&store);
    data.before_first_list = Some(Box::new(|| {
        publish(&mut other).unwrap();
    }));
    let pruned = prune_flat_parts(&mut control, &mut data, target(&streams), &streams[0], T);

    assert_eq!(pruned, Ok(0));
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet"
        ]
    );
}

/// The stream is pending for `run`: its record is incomplete or from another run, as an idle run
/// asks.
fn pending_for(store: &mut Store, run: &str) -> bool {
    let streams = streams();
    flat_parts_pending(store, target(&streams), Some(run), T)
}

/// Review findings 2 and 4: a copy a deadline cut that the store carried out after the replacement
/// of its list had settled leaves a name below the new list's first number, with no listing left to
/// meet it. The replacement records the numbers the cut publication had reserved; the next
/// publication, idle or not, probes those names, deletes what it finds with the generation it
/// probed, keeps the list's names, a compacted file and a foreign object, and the stream is pending
/// until then.
#[test]
fn a_late_copy_after_a_settled_replacement_is_swept_by_the_next_publication() {
    let mut store = store();
    let one = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", one, true);
    assert!(
        publish_cut(&mut store, 1).is_err(),
        "the copy of list 1 is cut"
    );
    let two = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", two, true);
    publish(&mut store).unwrap();
    assert_eq!(names(&store), ["conn/items/part-00000001.parquet"]);
    assert!(
        pending_for(&mut store, "r2"),
        "the numbers list 1 reserved are still to be probed"
    );

    // The cut copy reaches the store after the replacement settled.
    let prefix = format!("{PREFIX}/raw/{CONN}/items/");
    let compacted =
        crate::flat_parts::compaction::compacted_name(&prefix, "2026-11-13", &"ab".repeat(32));
    for name in [
        format!("{prefix}part-00000000.parquet"),
        format!("{prefix}notes.txt"),
        compacted.clone(),
    ] {
        ObjectPort::put(&mut store, &name, b"late".to_vec(), T).unwrap();
    }

    assert!(matches!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published { retired: 1, .. })
    ));

    let mut expected = vec![
        "conn/items/dt=2026-11-13/".to_owned() + compacted.rsplit('/').next().unwrap(),
        "conn/items/notes.txt".to_owned(),
        "conn/items/part-00000001.parquet".to_owned(),
    ];
    expected.sort();
    assert_eq!(
        names(&store),
        expected,
        "the late copy is gone, nothing else"
    );
    assert!(
        !pending_for(&mut store, "r2"),
        "the stream is complete again"
    );
    assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
}

/// Review findings 1 and 11: a publication runs between the prune's listing and its read of the
/// record. An append that finishes there is in the record the prune reads, and the part it added is
/// not in the listing, so nothing is deleted.
#[test]
fn an_append_that_finishes_between_the_prune_listing_and_its_record_read_loses_nothing() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, false);

    let streams = streams();
    let mut control = handle(&store);
    let mut other = handle(&store);
    let mut data = Beside::new(&store);
    data.after_first_list = Some(Box::new(|| {
        publish(&mut other).unwrap();
    }));
    let pruned =
        prune_flat_parts_counted(&mut control, &mut data, target(&streams), &streams[0], T)
            .unwrap();

    assert_eq!(pruned.deleted, 0);
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet"
        ]
    );
}

/// Review findings 1 and 11: a replacement reserves its range between the prune's listing and its
/// read of the record, and stops before it copies anything. The record is incomplete, so the prune
/// deletes nothing and reports the publication as pending: the list the raw readers see is the last
/// complete one.
#[test]
fn a_replacement_that_reserves_between_the_prune_listing_and_its_record_read_deletes_nothing() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, true);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, true);

    let streams = streams();
    let mut control = handle(&store);
    let mut other = handle(&store);
    let mut data = Beside::new(&store);
    data.after_first_list = Some(Box::new(|| {
        assert!(
            publish_cut(&mut other, 1).is_err(),
            "the replacement stops at its copy"
        );
    }));
    let pruned =
        prune_flat_parts_counted(&mut control, &mut data, target(&streams), &streams[0], T)
            .unwrap();

    assert!(pruned.publication_pending);
    assert_eq!(pruned.deleted, 0);
    assert_eq!(names(&store), ["conn/items/part-00000000.parquet"]);
}

/// Review finding 1 without a race: a prune after a replacement that reserved its range and
/// stopped deletes nothing; once the publication is finished, the same prune finds nothing left,
/// and a stream with no record at all is left alone.
#[test]
fn prune_never_acts_on_an_absent_or_incomplete_record() {
    let mut store = store();
    let streams = streams();
    let raw = format!("{PREFIX}/raw/{CONN}/items/part-00000003.parquet");
    ObjectPort::put(&mut store, &raw, b"x".to_vec(), T).unwrap();
    let mut data = handle(&store);
    let pruned =
        prune_flat_parts_counted(&mut store, &mut data, target(&streams), &streams[0], T).unwrap();
    assert!(pruned.publication_pending, "no record, no list to keep");
    assert_eq!(names(&store), ["conn/items/part-00000003.parquet"]);

    let mut store = self::store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, true);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, true);
    assert!(publish_cut(&mut store, 1).is_err());
    let mut data = handle(&store);
    let pruned =
        prune_flat_parts_counted(&mut store, &mut data, target(&streams), &streams[0], T).unwrap();
    assert!(pruned.publication_pending);
    assert_eq!(names(&store), ["conn/items/part-00000000.parquet"]);

    publish(&mut store).unwrap();
    assert_eq!(names(&store), ["conn/items/part-00000001.parquet"]);
}

/// Review finding 4: an interrupted append is verified without any listing of the stream, so a
/// stream too large to list is not kept pending by cleanup. The publication runs over a store that
/// refuses every listing.
#[test]
fn an_interrupted_append_is_verified_without_listing_the_stream() {
    let mut store = store();
    let one = vec![
        stage(&mut store, "r1", 0, None),
        stage(&mut store, "r1", 1, None),
    ];
    commit(&mut store, "r1", one, false);
    assert!(
        publish_cut(&mut store, 2).is_err(),
        "the second copy is cut"
    );
    let streams = streams();
    let mut data = Unlisted {
        inner: &mut handle(&store),
    };
    let outcome = publish_flat_parts(&mut store, &mut data, target(&streams), T).unwrap();
    assert_eq!(
        outcome[0].outcome,
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 1,
            retired: 0
        })
    );
    assert!(!pending_for(&mut store, "r1"));
}

fn published_sequence(prefix: &str, name: &str) -> Option<u64> {
    published_name(prefix, name).map(|name| name.first)
}

#[test]
fn names_parse_back_to_their_sequence_and_refuse_other_shapes() {
    let prefix = raw_stream_prefix("pre/", "conn", "items");
    assert_eq!(prefix, "pre/raw/conn/items/");
    assert_eq!(raw_stream_prefix("", "conn", "a.b"), "raw/conn/a.b/");
    assert_eq!(
        raw_stream_dir(Some("sales"), "orders v2"),
        "sales.orders%20v2"
    );
    let staged =
        "pre/_runnel/staging/conn/r/a/stream=items/partition_date=2026-11-20/part-00003.avro";
    let name = part_name(&prefix, staged, 12).unwrap();
    assert_eq!(name, "pre/raw/conn/items/dt=2026-11-20/part-00000012.avro");
    assert_eq!(published_sequence(&prefix, &name), Some(12));
    assert_eq!(
        published_sequence(&prefix, "pre/raw/conn/items/part-123456789.parquet"),
        Some(123_456_789)
    );
    // A compacted file of the earlier form is still a published name, so a replaced list retires it.
    assert_eq!(
        published_name(
            &prefix,
            "pre/raw/conn/items/dt=2026-11-19/part-00000003-00000040.parquet"
        ),
        Some(PublishedName {
            day: Some("2026-11-19".into()),
            first: 3,
            last: 40,
            extension: "parquet".into()
        })
    );
    // The current compacted name is not one, and neither is a file with another writer's name.
    for other in [
        "pre/raw/conn/items/dt=2026-11-19/compacted-0123456789abcdef0123456789abcdef.parquet",
        "pre/raw/conn/items/dt=2026-11-19/backfill-part-00000001.parquet",
        "pre/raw/conn/items/part-3f9a2c1d-00000002.parquet",
        "pre/raw/conn/items/part-00000009-00000002.parquet",
        "pre/raw/conn/items/part-1.parquet",
        "pre/raw/conn/items/part-00000001.json",
        "pre/raw/conn/items/x/part-00000001.parquet",
        "pre/raw/conn/other/part-00000001.parquet",
    ] {
        assert_eq!(published_sequence(&prefix, other), None, "{other}");
    }
    for refused in [
        "pre/_runnel/staging/conn/r/a/stream=items/part-00000.json",
        "pre/_runnel/staging/conn/r/a/stream=items/partition_date=26-11-20/part-00000.avro",
    ] {
        assert_eq!(
            part_name(&prefix, refused, 0),
            Err(CommitError::InvalidPointer)
        );
    }
}

#[test]
fn the_layout_is_off_by_default_validated_and_refused_with_iceberg() {
    let base = json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"}});
    assert!(!declares_flat_parts(&base));
    assert!(validate_layout(&base).is_empty());
    let codes = |document: &Value| {
        validate_layout(document)
            .iter()
            .map(|error| error.code)
            .collect::<Vec<_>>()
    };
    let mut flat = base.clone();
    flat["layout"] = json!("flat_parts");
    assert!(declares_flat_parts(&flat));
    assert!(codes(&flat).is_empty());
    let mut staging = base.clone();
    staging["layout"] = json!("staging");
    assert!(!declares_flat_parts(&staging));
    assert!(codes(&staging).is_empty());
    for value in [json!("flat"), json!(true), json!(null)] {
        let mut wrong = base.clone();
        wrong["layout"] = value;
        assert_eq!(codes(&wrong), ["RNL-DESTINATION-LAYOUT-INVALID"]);
    }
    let mut iceberg = flat.clone();
    iceberg["table"] = json!("iceberg");
    assert_eq!(codes(&iceberg), ["RNL-DESTINATION-LAYOUT-WITH-ICEBERG"]);
    for prefix in ["_runnel", "_runnel/x"] {
        let mut reserved = base.clone();
        reserved["prefix"] = json!(prefix);
        assert_eq!(codes(&reserved), ["RNL-DESTINATION-PREFIX-RESERVED"]);
    }
    // The hidden area's directories are inside it; naming a prefix after one cannot collide.
    for prefix in [
        "pipelines/x",
        "commits",
        "control",
        "config",
        "staging",
        "enrich",
    ] {
        let mut accepted = base.clone();
        accepted["prefix"] = json!(prefix);
        assert!(codes(&accepted).is_empty(), "{prefix}");
    }
    assert!(!declares_empty_part(&flat));
    let mut empty_flat = flat.clone();
    empty_flat["empty_part"] = json!(true);
    assert!(declares_empty_part(&empty_flat));
    assert!(codes(&empty_flat).is_empty());
    let mut empty_false = base.clone();
    empty_false["empty_part"] = json!(false);
    assert!(!declares_empty_part(&empty_false));
    assert!(codes(&empty_false).is_empty());
    for invalid in [
        json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"},"empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"},"layout":"staging","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"csv","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"orc","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":"yes"}),
    ] {
        assert_eq!(
            codes(&invalid),
            ["RNL-DESTINATION-EMPTY-PART-INVALID"],
            "{invalid}"
        );
    }
}

struct NoMerge;

impl crate::flat_parts::compaction::DayMerge for NoMerge {
    fn merge(&mut self, inputs: &[Vec<u8>]) -> Result<(Vec<u8>, u64), &'static str> {
        Ok((inputs.join(&b'|'), 0))
    }

    fn rows(&mut self, _file: &[u8]) -> Result<u64, &'static str> {
        Ok(0)
    }
}

fn empty_streams(partitioned: bool, bytes: &[u8]) -> Vec<FlatStream> {
    vec![FlatStream {
        key: KEY.to_owned(),
        dir: raw_stream_dir(None, "items"),
        empty_part: Some(EmptyPart {
            partitioned,
            bytes: bytes.to_vec(),
        }),
    }]
}

fn publish_with(
    store: &mut Store,
    streams: &[FlatStream],
) -> Result<FlatPartsOutcome, &'static str> {
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let mut published = publish_flat_parts(store, &mut data, target(streams), T).unwrap();
    assert_eq!(published.len(), 1);
    published.remove(0).outcome
}

#[test]
fn empty_part_publishes_only_when_committed_and_handles_retire_prune_and_name_taken() {
    let empty_bytes = b"PAR1empty".to_vec();
    let streams = empty_streams(false, &empty_bytes);

    // Uncommitted stream (other stream committed, this one absent from pointer): nothing published.
    let mut store_a = store();
    let other_ref = stage(&mut store_a, "r0", 0, None);
    commit_as(
        &mut store_a,
        CONN,
        "[null,\"other\"]",
        "r0",
        vec![other_ref],
        true,
    );
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 0,
            reused: 0,
            retired: 0
        })
    );
    assert!(raw(&store_a).is_empty());

    // Committed empty view publishes one zero-row part; re-run is idempotent.
    commit(&mut store_a, "r1", Vec::new(), true);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 0
        })
    );
    assert_eq!(
        raw(&store_a),
        vec![(
            "conn/items/part-00000000.parquet".to_owned(),
            empty_bytes.clone()
        )]
    );
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::AlreadyPublished)
    );

    // Prune keeps the active empty part and removes stray names.
    ObjectPort::put(
        &mut store_a,
        &format!("{PREFIX}/raw/{CONN}/items/part-00000007.parquet"),
        b"stray".to_vec(),
        T,
    )
    .unwrap();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store_a.client().clone());
    assert_eq!(
        prune_flat_parts(&mut store_a, &mut data, target(&streams), &streams[0], T),
        Ok(1)
    );
    assert_eq!(names(&store_a), ["conn/items/part-00000000.parquet"]);

    // Subsequent rows (even append) retire the empty part and move the sequence forward.
    let real = vec![stage(&mut store_a, "r2", 0, None)];
    commit(&mut store_a, "r2", real, false);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 1
        })
    );
    assert_eq!(
        raw(&store_a),
        vec![(
            "conn/items/part-00000001.parquet".to_owned(),
            b"r2-0".to_vec()
        )]
    );

    // Subsequent empty overwrite replaces the real part with a new empty part.
    commit(&mut store_a, "r3", Vec::new(), true);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 1
        })
    );
    assert_eq!(
        raw(&store_a),
        vec![(
            "conn/items/part-00000002.parquet".to_owned(),
            empty_bytes.clone()
        )]
    );

    // Foreign object at the empty part name is never overwritten.
    let mut taken_store = store();
    commit(&mut taken_store, "r1", Vec::new(), true);
    ObjectPort::put(
        &mut taken_store,
        &format!("{PREFIX}/raw/{CONN}/items/part-00000000.parquet"),
        b"foreign".to_vec(),
        T,
    )
    .unwrap();
    assert_eq!(publish_with(&mut taken_store, &streams), Err(NAME_TAKEN));
    assert_eq!(raw(&taken_store)[0].1, b"foreign");
}

#[test]
fn partitioned_empty_part_publishes_under_epoch_day_and_compaction_keeps_it() {
    let empty_bytes = b"PAR1empty".to_vec();
    let streams = empty_streams(true, &empty_bytes);
    let mut store_a = store();
    commit(&mut store_a, "r1", Vec::new(), true);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 0
        })
    );
    assert_eq!(
        names(&store_a),
        ["conn/items/dt=1970-01-01/part-00000000.parquet"]
    );
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store_a.client().clone());
    let compacted = crate::flat_parts::compaction::compact_closed_days(
        &mut store_a,
        &mut data,
        target(&streams),
        &streams[0],
        crate::flat_parts::compaction::CompactionLimits {
            closed_before: "2026-11-20",
            max_day_bytes: 1 << 20,
            timeout: T,
        },
        &mut NoMerge,
    )
    .unwrap();
    assert!(compacted.is_empty());
    assert_eq!(
        names(&store_a),
        ["conn/items/dt=1970-01-01/part-00000000.parquet"]
    );
}

mod compaction_tests {
    use super::*;
    use crate::flat_parts::compaction::{
        CompactionError, CompactionLimits, DayCompaction, DayMerge, compact_closed_days,
        record_path,
    };

    /// A stand-in merge: a file holds one row per `|`-separated piece, and the merge joins its inputs.
    /// `lie` makes it report one row too many, as a broken merge would.
    #[derive(Default)]
    struct Join {
        lie: bool,
    }

    fn pieces(file: &[u8]) -> u64 {
        file.split(|byte| *byte == b'|').count() as u64
    }

    impl DayMerge for Join {
        fn merge(&mut self, inputs: &[Vec<u8>]) -> Result<(Vec<u8>, u64), &'static str> {
            let rows: u64 = inputs.iter().map(|input| pieces(input)).sum();
            Ok((inputs.join(&b'|'), rows + u64::from(self.lie)))
        }

        fn rows(&mut self, file: &[u8]) -> Result<u64, &'static str> {
            Ok(pieces(file))
        }
    }

    type Data = GcsObjectStore<Shared>;

    /// A data port a crash or a failed check cuts short: deletions stop after `deletes` succeed,
    /// the write of the merged file can fail, and the check of a stored file can report a mismatch.
    struct Crash<'a> {
        inner: &'a mut Data,
        deletes: Option<usize>,
        fail_put: bool,
        unverified: bool,
    }

    impl<'a> Crash<'a> {
        fn after_deletes(inner: &'a mut Data, deletes: usize) -> Self {
            Self {
                inner,
                deletes: Some(deletes),
                fail_put: false,
                unverified: false,
            }
        }
    }

    impl PublishedObjectPort for Crash<'_> {
        fn copy_create_only(
            &mut self,
            source: &ObjectRef,
            name: &str,
            timeout: Duration,
        ) -> Result<Option<u64>, CommitError> {
            self.inner.copy_create_only(source, name, timeout)
        }

        fn holds_exactly(
            &mut self,
            name: &str,
            bytes: u64,
            sha256: &str,
            timeout: Duration,
        ) -> Result<bool, CommitError> {
            if self.unverified {
                return Ok(false);
            }
            self.inner.holds_exactly(name, bytes, sha256, timeout)
        }

        fn list_published(
            &mut self,
            prefix: &str,
            max_objects: usize,
            timeout: Duration,
        ) -> Result<Vec<StagedListing>, CommitError> {
            self.inner.list_published(prefix, max_objects, timeout)
        }

        fn delete_published(
            &mut self,
            name: &str,
            generation: u64,
            timeout: Duration,
        ) -> Result<bool, CommitError> {
            if let Some(left) = self.deletes.as_mut() {
                if *left == 0 {
                    return Err(CommitError::StoreFailure);
                }
                *left -= 1;
            }
            self.inner.delete_published(name, generation, timeout)
        }

        fn read_published(
            &mut self,
            name: &str,
            generation: u64,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<Option<Vec<u8>>, CommitError> {
            self.inner
                .read_published(name, generation, max_bytes, timeout)
        }

        fn put_create_only(
            &mut self,
            name: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            if self.fail_put {
                return Err(CommitError::StoreFailure);
            }
            self.inner.put_create_only(name, bytes, timeout)
        }
    }

    fn sha(bytes: &[u8]) -> String {
        runnel_core::digest::sha256_hex(bytes)
    }

    /// The compacted file of day `day` holding `bytes`, relative to `raw/`.
    fn compacted(day: &str, bytes: &[u8]) -> String {
        format!(
            "{CONN}/items/dt={day}/compacted-{}.parquet",
            &sha(bytes)[..32]
        )
    }

    /// The same file's full object name.
    fn compacted_object(day: &str, bytes: &[u8]) -> String {
        format!("{PREFIX}/raw/{}", compacted(day, bytes))
    }

    fn compact(
        store: &mut Store,
        closed_before: &str,
    ) -> Result<Vec<DayCompaction>, CompactionError> {
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        compact_with(store, &mut data, closed_before, &mut Join::default())
    }

    fn compact_with<D: PublishedObjectPort + ?Sized>(
        store: &mut Store,
        data: &mut D,
        closed_before: &str,
        merge: &mut dyn DayMerge,
    ) -> Result<Vec<DayCompaction>, CompactionError> {
        let streams = streams();
        compact_closed_days(
            store,
            data,
            target(&streams),
            &streams[0],
            CompactionLimits {
                closed_before,
                max_day_bytes: 1 << 20,
                timeout: T,
            },
            merge,
        )
    }

    fn snapshot(store: &Store) -> (Vec<u8>, Vec<u8>) {
        let fake = store.client().fake();
        let pointer = fake.control[&format!("{BUCKET}/_runnel/control/{}", pointer_path(CONN))]
            .bytes
            .clone();
        let state = fake.control
            [&format!("{BUCKET}/_runnel/control/{}", state_path(CONN, "items"))]
            .bytes
            .clone();
        (pointer, state)
    }

    /// Two published parts of day `day` from run `run`, and the publication.
    fn two_parts(store: &mut Store, run: &str, day: &str) {
        let objects = vec![
            stage(store, run, 0, Some(day)),
            stage(store, run, 1, Some(day)),
        ];
        commit(store, run, objects, false);
        publish(store).unwrap();
    }

    #[test]
    fn a_closed_day_becomes_one_file_and_the_open_day_and_the_view_are_untouched() {
        let mut store = store();
        let objects = vec![
            stage(&mut store, "r1", 0, Some("2026-11-18")),
            stage(&mut store, "r1", 0, Some("2026-11-19")),
            stage(&mut store, "r1", 0, Some("2026-11-20")),
        ];
        commit(&mut store, "r1", objects, false);
        let later = vec![
            stage(&mut store, "r2", 0, Some("2026-11-18")),
            stage(&mut store, "r2", 0, Some("2026-11-20")),
        ];
        commit(&mut store, "r2", later, false);
        publish(&mut store).unwrap();
        let before = snapshot(&store);
        let done = compact(&mut store, "2026-11-20").unwrap();
        assert_eq!(
            done,
            [DayCompaction {
                day: "2026-11-18".into(),
                name: compacted_object("2026-11-18", b"r1-0|r2-0"),
                merged: 2,
                rows: 2,
                deleted: 2,
            }]
        );
        assert_eq!(
            raw(&store),
            vec![
                (compacted("2026-11-18", b"r1-0|r2-0"), b"r1-0|r2-0".to_vec()),
                (
                    "conn/items/dt=2026-11-19/part-00000000.parquet".to_owned(),
                    b"r1-0".to_vec()
                ),
                (
                    "conn/items/dt=2026-11-20/part-00000000.parquet".to_owned(),
                    b"r1-0".to_vec()
                ),
                (
                    "conn/items/dt=2026-11-20/part-00000001.parquet".to_owned(),
                    b"r2-0".to_vec()
                ),
            ]
        );
        // The pointer and the publication record are the same objects: a reader through the
        // pointer sees the same rows, and the collector has nothing new to consider.
        assert_eq!(snapshot(&store), before);
        // A re-run finds nothing to do and writes nothing.
        let after = names(&store);
        assert!(compact(&mut store, "2026-11-20").unwrap().is_empty());
        assert_eq!(names(&store), after);
        assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
    }

    #[test]
    fn a_crash_after_the_output_is_finished_by_the_next_run_without_merging_a_source_twice() {
        let mut store = store();
        let objects = vec![
            stage(&mut store, "r1", 0, Some("2026-11-18")),
            stage(&mut store, "r1", 1, Some("2026-11-18")),
            stage(&mut store, "r1", 2, Some("2026-11-18")),
        ];
        commit(&mut store, "r1", objects, false);
        publish(&mut store).unwrap();
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        // The process dies after the first source is deleted.
        let crashed = compact_with(
            &mut store,
            &mut Crash::after_deletes(&mut data, 1),
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            crashed,
            Err(CompactionError::Store(CommitError::StoreFailure))
        );
        assert_eq!(names(&store).len(), 3, "the output and two sources remain");
        // The next run deletes what is left of the sources and merges nothing again.
        assert!(compact(&mut store, "2026-11-19").unwrap().is_empty());
        assert_eq!(
            raw(&store),
            vec![(
                compacted("2026-11-18", b"r1-0|r1-1|r1-2"),
                b"r1-0|r1-1|r1-2".to_vec()
            )]
        );
    }

    #[test]
    fn a_crash_before_the_output_is_undone_and_the_next_run_merges_the_sources() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        let crashed = compact_with(
            &mut store,
            &mut Crash {
                inner: &mut data,
                deletes: None,
                fail_put: true,
                unverified: false,
            },
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            crashed,
            Err(CompactionError::Store(CommitError::StoreFailure))
        );
        assert_eq!(names(&store).len(), 2, "no output, both sources kept");
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].merged, 2);
        assert_eq!(names(&store), [compacted("2026-11-18", b"r1-0|r1-1")]);
    }

    #[test]
    fn a_refused_merge_deletes_nothing() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        let refused = compact_with(&mut store, &mut data, "2026-11-19", &mut Join { lie: true });
        assert_eq!(refused, Err(CompactionError::Verification("rows_mismatch")));
        assert_eq!(names(&store).len(), 2, "both sources kept, no output");
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!(done.len(), 1);
    }

    #[test]
    fn an_output_that_does_not_read_back_is_removed_and_the_sources_are_kept() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        let refused = compact_with(
            &mut store,
            &mut Crash {
                inner: &mut data,
                deletes: None,
                fail_put: false,
                unverified: true,
            },
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            refused,
            Err(CompactionError::Verification("output_not_stored"))
        );
        assert_eq!(
            names(&store).len(),
            2,
            "the output is gone, the sources stay"
        );
        assert_eq!(compact(&mut store, "2026-11-19").unwrap().len(), 1);
    }

    #[test]
    fn every_parquet_file_of_a_closed_day_is_merged_whatever_its_name() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let raw_day = |day: &str, file: &str| format!("{PREFIX}/raw/{CONN}/items/dt={day}/{file}");
        for (object, bytes) in [
            (
                raw_day("2026-11-18", "backfill-part-00000001.parquet"),
                &b"backfill-1"[..],
            ),
            (
                raw_day("2026-11-18", "part-3f9a2c1d-00000002.parquet"),
                b"hashed-2",
            ),
            // Not Parquet, a deeper folder, and an open day: all left alone.
            (raw_day("2026-11-18", "part-00000009.avro"), b"avro-9"),
            (raw_day("2026-11-18", "nested/x.parquet"), b"nested-x"),
            (
                raw_day("2026-11-20", "backfill-part-00000001.parquet"),
                b"open-day",
            ),
        ] {
            ObjectPort::put(&mut store, &object, bytes.to_vec(), T).unwrap();
        }
        let merged = b"backfill-1|r1-0|r1-1|hashed-2";
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!(
            done,
            [DayCompaction {
                day: "2026-11-18".into(),
                name: compacted_object("2026-11-18", merged),
                merged: 4,
                rows: 4,
                deleted: 4,
            }]
        );
        assert_eq!(
            names(&store),
            [
                compacted("2026-11-18", merged),
                "conn/items/dt=2026-11-18/nested/x.parquet".to_owned(),
                "conn/items/dt=2026-11-18/part-00000009.avro".to_owned(),
                "conn/items/dt=2026-11-20/backfill-part-00000001.parquet".to_owned(),
            ]
        );
    }

    #[test]
    fn a_late_file_of_a_compacted_day_is_merged_with_its_output() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        compact(&mut store, "2026-11-19").unwrap();
        let late = vec![stage(&mut store, "r2", 0, Some("2026-11-18"))];
        commit(&mut store, "r2", late, false);
        publish(&mut store).unwrap();
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!((done[0].merged, done[0].deleted), (2, 2));
        assert_eq!(
            raw(&store),
            vec![(
                compacted("2026-11-18", b"r1-0|r1-1|r2-0"),
                b"r1-0|r1-1|r2-0".to_vec()
            )]
        );
    }

    #[test]
    fn a_replaced_view_retires_its_compacted_files() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        compact(&mut store, "2026-11-19").unwrap();
        let replacement = vec![stage(&mut store, "r2", 0, Some("2026-11-19"))];
        commit(&mut store, "r2", replacement, true);
        assert_eq!(
            publish(&mut store),
            Ok(FlatPartsOutcome::Published {
                copied: 1,
                reused: 0,
                retired: 1
            })
        );
        assert_eq!(
            names(&store),
            ["conn/items/dt=2026-11-19/part-00000000.parquet"]
        );
    }

    #[test]
    fn a_replaced_view_retires_the_output_of_a_compaction_that_was_cut_short() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        // The output is written and recorded; the process dies before any source is deleted.
        let crashed = compact_with(
            &mut store,
            &mut Crash::after_deletes(&mut data, 0),
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            crashed,
            Err(CompactionError::Store(CommitError::StoreFailure))
        );
        assert_eq!(names(&store).len(), 3);
        let replacement = vec![stage(&mut store, "r2", 0, Some("2026-11-19"))];
        commit(&mut store, "r2", replacement, true);
        // Two sources by name, and the output by the record.
        assert_eq!(
            publish(&mut store),
            Ok(FlatPartsOutcome::Published {
                copied: 1,
                reused: 0,
                retired: 3
            })
        );
        assert_eq!(
            names(&store),
            ["conn/items/dt=2026-11-19/part-00000000.parquet"]
        );
    }

    #[test]
    fn a_day_of_earlier_and_numbered_parts_compacts_into_one_file() {
        let mut store = store();
        legacy_list(
            &mut store,
            &["2026-07-13", "2026-07-24", "2026-07-13", "2026-07-24"],
        );
        let appended = vec![
            stage(&mut store, "r2", 0, Some("2026-07-13")),
            stage(&mut store, "r2", 1, Some("2026-07-25")),
        ];
        commit(&mut store, "r2", appended, false);
        publish(&mut store).unwrap();
        let done = compact(&mut store, "2026-07-20").unwrap();
        assert_eq!(
            done,
            [DayCompaction {
                day: "2026-07-13".into(),
                name: compacted_object("2026-07-13", b"r1-0|r1-2|r2-0"),
                merged: 3,
                rows: 3,
                deleted: 3,
            }]
        );
        // The open-looking July 24 folder and the new July 25 folder are not compacted.
        assert_eq!(
            names(&store),
            [
                compacted("2026-07-13", b"r1-0|r1-2|r2-0"),
                "conn/items/dt=2026-07-24/part-00000001.parquet".to_owned(),
                "conn/items/dt=2026-07-24/part-00000003.parquet".to_owned(),
                "conn/items/dt=2026-07-25/part-00000000.parquet".to_owned(),
            ]
        );
    }

    #[test]
    fn a_late_part_of_a_compacted_day_takes_a_number_never_used_before() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        compact(&mut store, "2026-11-19").unwrap();
        let late = vec![stage(&mut store, "r2", 0, Some("2026-11-18"))];
        commit(&mut store, "r2", late, false);
        publish(&mut store).unwrap();
        assert_eq!(
            names(&store),
            [
                compacted("2026-11-18", b"r1-0|r1-1"),
                "conn/items/dt=2026-11-18/part-00000002.parquet".to_owned(),
            ]
        );
    }

    #[test]
    fn an_incomplete_publication_is_not_compacted() {
        let mut store = store();
        let objects = vec![
            stage(&mut store, "r1", 0, Some("2026-11-18")),
            stage(&mut store, "r1", 1, Some("2026-11-18")),
        ];
        commit(&mut store, "r1", objects, false);
        // Nothing published yet: nothing to compact.
        assert_eq!(compact(&mut store, "2026-11-19"), Ok(Vec::new()));
        publish(&mut store).unwrap();
        // A record whose copies are not all done refuses the compaction.
        let path = state_path(CONN, "items");
        let stored = CommitControlPort::read(&mut store, &path, T)
            .unwrap()
            .unwrap();
        let mut incomplete: FlatPartsState = serde_json::from_slice(&stored.bytes).unwrap();
        incomplete.verified = 1;
        CommitControlPort::compare_and_swap(
            &mut store,
            &path,
            Some(stored.generation),
            serde_json::to_vec(&incomplete).unwrap(),
            T,
        )
        .unwrap();
        assert_eq!(
            compact(&mut store, "2026-11-19"),
            Err(CompactionError::PublicationPending)
        );
        assert_eq!(names(&store).len(), 2);
        assert_eq!(
            record_path(CONN, "items"),
            "pipelines/conn/flat-parts-compaction/items.json"
        );
    }
}

/// Publishes `objects` of day-keyed parts as the earlier numbering named them: each object at its
/// position `i` under `part-<i>` in its own day folder, with the record of the earlier numbering
/// (`schema_version` 1). Returns the objects, in view order.
fn legacy_list(store: &mut Store, days: &[&str]) -> Vec<ObjectRef> {
    let objects: Vec<ObjectRef> = days
        .iter()
        .enumerate()
        .map(|(part, day)| stage(store, "r1", part, Some(*day)))
        .collect();
    commit(store, "r1", objects.clone(), false);
    for (position, day) in days.iter().enumerate() {
        let name = format!("{PREFIX}/raw/{CONN}/items/dt={day}/part-{position:08}.parquet");
        let bytes = format!("r1-{position}").into_bytes();
        ObjectPort::put(store, &name, bytes, T).unwrap();
    }
    let generation = CommitControlPort::read(store, &pointer_path(CONN), T)
        .unwrap()
        .unwrap()
        .generation;
    let last = PublishedIdentity::from(objects.last().unwrap());
    let record = json!({
        "schema_version": 1,
        "pipeline_id": CONN,
        "stream": KEY,
        "pointer_generation": generation,
        "run_id": "r1",
        "base": 0,
        "count": objects.len(),
        "verified": objects.len(),
        "last": last,
        "retire": false,
    });
    CommitControlPort::compare_and_swap(
        store,
        &state_path(CONN, "items"),
        None,
        serde_json::to_vec(&record).unwrap(),
        T,
    )
    .unwrap();
    objects
}

/// A publication cut short: the copy after the `after`-th copy from now fails, as a crash would.
fn publish_cut(store: &mut Store, after: usize) -> Result<FlatPartsOutcome, &'static str> {
    let copies = store.client().fake().copy_calls;
    store.client().fake().fail_copy_on = Some(copies + after);
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let mut published = publish_flat_parts(store, &mut data, target(&streams), T).unwrap();
    store.client().fake().fail_copy_on = None;
    published.remove(0).outcome
}

#[test]
fn a_new_part_starts_at_zero_and_the_next_one_in_its_folder_takes_one() {
    let mut store = store();
    let first = vec![
        stage(&mut store, "r1", 0, Some("2026-11-13")),
        stage(&mut store, "r1", 1, Some("2026-11-24")),
    ];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    assert_eq!(
        names(&store),
        [
            "conn/items/dt=2026-11-13/part-00000000.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
    let second = vec![stage(&mut store, "r2", 0, Some("2026-11-13"))];
    commit(&mut store, "r2", second, false);
    publish(&mut store).unwrap();
    assert_eq!(
        raw(&store)[1],
        (
            "conn/items/dt=2026-11-13/part-00000001.parquet".to_owned(),
            b"r2-0".to_vec()
        )
    );
    assert_eq!(names(&store).len(), 3);
}

#[test]
fn a_replay_of_a_cut_publication_names_what_an_uncut_one_names() {
    let commits = |store: &mut Store| {
        let first = vec![
            stage(store, "r1", 0, Some("2026-11-13")),
            stage(store, "r1", 1, Some("2026-11-13")),
        ];
        commit(store, "r1", first, false);
        publish(store).unwrap();
        let second = vec![
            stage(store, "r2", 0, Some("2026-11-13")),
            stage(store, "r2", 1, Some("2026-11-24")),
            stage(store, "r2", 2, Some("2026-11-13")),
        ];
        commit(store, "r2", second, false);
    };
    let mut straight = store();
    commits(&mut straight);
    assert!(matches!(
        publish(&mut straight),
        Ok(FlatPartsOutcome::Published { copied: 3, .. })
    ));
    // The same commits, the second publication cut after its first copy and replayed.
    let mut replayed = store();
    commits(&mut replayed);
    let copies = replayed.client().fake().copy_calls;
    replayed.client().fake().fail_copy_on = Some(copies + 2);
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), replayed.client().clone());
    let cut = publish_flat_parts(&mut replayed, &mut data, target(&streams), T).unwrap();
    assert_eq!(cut[0].outcome, Err("storage_failed"));
    assert_eq!(
        names(&replayed),
        [
            "conn/items/dt=2026-11-13/part-00000000.parquet",
            "conn/items/dt=2026-11-13/part-00000001.parquet",
            "conn/items/dt=2026-11-13/part-00000002.parquet"
        ]
    );
    replayed.client().fake().fail_copy_on = None;
    assert_eq!(
        publish(&mut replayed),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 1,
            retired: 0
        })
    );
    assert_eq!(raw(&replayed), raw(&straight));
    assert_eq!(
        names(&straight),
        [
            "conn/items/dt=2026-11-13/part-00000000.parquet",
            "conn/items/dt=2026-11-13/part-00000001.parquet",
            "conn/items/dt=2026-11-13/part-00000002.parquet",
            "conn/items/dt=2026-11-13/part-00000003.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
}

#[test]
fn a_replaced_list_cut_short_replays_under_the_names_of_an_uncut_one() {
    let mut straight = store();
    let objects = (0..2)
        .map(|part| stage(&mut straight, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut straight, "r1", objects, false);
    publish(&mut straight).unwrap();
    let replacement = vec![
        stage(&mut straight, "r2", 0, Some("2026-11-13")),
        stage(&mut straight, "r2", 1, Some("2026-11-24")),
    ];
    commit(&mut straight, "r2", replacement, true);
    assert_eq!(
        publish(&mut straight),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 0,
            retired: 2
        })
    );
    let mut replayed = store();
    let objects = (0..2)
        .map(|part| stage(&mut replayed, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut replayed, "r1", objects, false);
    publish(&mut replayed).unwrap();
    let replacement = vec![
        stage(&mut replayed, "r2", 0, Some("2026-11-13")),
        stage(&mut replayed, "r2", 1, Some("2026-11-24")),
    ];
    commit(&mut replayed, "r2", replacement, true);
    // The first copy of the new list lands; the second is cut short.
    assert_eq!(publish_cut(&mut replayed, 2), Err("storage_failed"));
    assert_eq!(
        publish(&mut replayed),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 1,
            retired: 2
        })
    );
    assert_eq!(raw(&replayed), raw(&straight));
    assert_eq!(
        names(&straight),
        [
            "conn/items/dt=2026-11-13/part-00000002.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
}

#[test]
fn a_replaced_list_cut_short_and_appended_to_is_finished_under_the_names_it_began_with() {
    let replacement = |store: &mut Store| {
        vec![
            stage(store, "r2", 0, Some("2026-11-13")),
            stage(store, "r2", 1, Some("2026-11-24")),
        ]
    };
    let mut straight = store();
    let objects = (0..2)
        .map(|part| stage(&mut straight, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut straight, "r1", objects, false);
    publish(&mut straight).unwrap();
    let objects = replacement(&mut straight);
    commit(&mut straight, "r2", objects, true);
    let appended = vec![stage(&mut straight, "r3", 0, Some("2026-11-13"))];
    commit(&mut straight, "r3", appended, false);
    assert_eq!(
        publish(&mut straight),
        Ok(FlatPartsOutcome::Published {
            copied: 3,
            reused: 0,
            retired: 2
        })
    );
    let mut cut = store();
    let objects = (0..2)
        .map(|part| stage(&mut cut, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut cut, "r1", objects, false);
    publish(&mut cut).unwrap();
    let objects = replacement(&mut cut);
    commit(&mut cut, "r2", objects, true);
    assert_eq!(publish_cut(&mut cut, 2), Err("storage_failed"));
    let appended = vec![stage(&mut cut, "r3", 0, Some("2026-11-13"))];
    commit(&mut cut, "r3", appended, false);
    assert_eq!(
        publish(&mut cut),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 1,
            retired: 2
        })
    );
    assert_eq!(raw(&cut), raw(&straight));
    assert_eq!(
        names(&cut),
        [
            "conn/items/dt=2026-11-13/part-00000002.parquet",
            "conn/items/dt=2026-11-13/part-00000003.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
}

#[test]
fn numbered_parts_and_the_earlier_sequence_coexist_and_a_part_continues_its_own_folder() {
    let mut store = store();
    legacy_list(
        &mut store,
        &["2026-07-13", "2026-07-24", "2026-07-13", "2026-07-24"],
    );
    // The record of the earlier numbering is adopted without moving a name.
    assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
    assert_eq!(names(&store).len(), 4);
    let appended = vec![
        stage(&mut store, "r2", 0, Some("2026-07-13")),
        stage(&mut store, "r2", 1, Some("2026-07-24")),
        stage(&mut store, "r2", 2, Some("2026-07-25")),
    ];
    commit(&mut store, "r2", appended, false);
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 3,
            reused: 0,
            retired: 0
        })
    );
    assert_eq!(
        names(&store),
        [
            "conn/items/dt=2026-07-13/part-00000000.parquet",
            "conn/items/dt=2026-07-13/part-00000002.parquet",
            "conn/items/dt=2026-07-13/part-00000003.parquet",
            "conn/items/dt=2026-07-24/part-00000001.parquet",
            "conn/items/dt=2026-07-24/part-00000003.parquet",
            "conn/items/dt=2026-07-24/part-00000004.parquet",
            "conn/items/dt=2026-07-25/part-00000000.parquet"
        ]
    );
    assert_eq!(
        raw(&store)
            .into_iter()
            .find(|(name, _)| name.ends_with("dt=2026-07-24/part-00000004.parquet"))
            .unwrap()
            .1,
        b"r2-1"
    );
    // The earlier names were never renamed.
    assert_eq!(
        raw(&store)
            .into_iter()
            .find(|(name, _)| name.ends_with("dt=2026-07-13/part-00000002.parquet"))
            .unwrap()
            .1,
        b"r1-2"
    );
}

#[test]
fn a_replaced_list_after_the_earlier_numbering_takes_numbers_above_its_names_and_retires_them() {
    let mut store = store();
    legacy_list(
        &mut store,
        &["2026-07-13", "2026-07-24", "2026-07-13", "2026-07-24"],
    );
    publish(&mut store).unwrap();
    let replacement = vec![
        stage(&mut store, "r2", 0, Some("2026-07-13")),
        stage(&mut store, "r2", 1, Some("2026-07-24")),
    ];
    commit(&mut store, "r2", replacement, true);
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 0,
            retired: 4
        })
    );
    assert_eq!(
        names(&store),
        [
            "conn/items/dt=2026-07-13/part-00000003.parquet",
            "conn/items/dt=2026-07-24/part-00000004.parquet"
        ]
    );
}

#[test]
fn a_stray_name_of_the_earlier_numbering_is_pruned_and_its_current_parts_stay() {
    let mut store = store();
    legacy_list(&mut store, &["2026-07-13", "2026-07-24"]);
    ObjectPort::put(
        &mut store,
        &format!("{PREFIX}/raw/{CONN}/items/dt=2026-07-13/part-00000007.parquet"),
        b"stray".to_vec(),
        T,
    )
    .unwrap();
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    assert_eq!(
        prune_flat_parts(&mut store, &mut data, target(&streams), &streams[0], T),
        Ok(1)
    );
    assert_eq!(names(&store).len(), 2);
}

/// A data port whose listings fail as a stream past the listing bound does.
struct Unlisted<'a> {
    inner: &'a mut Store,
}

impl PublishedObjectPort for Unlisted<'_> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.inner.copy_create_only(source, name, timeout)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        _prefix: &str,
        _max_objects: usize,
        _timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        Err(CommitError::StagingLimitExceeded)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.delete_published(name, generation, timeout)
    }
}

#[test]
fn a_listing_past_its_bound_starts_every_folder_above_the_earlier_sequence() {
    let mut store = store();
    legacy_list(
        &mut store,
        &["2026-07-13", "2026-07-24", "2026-07-13", "2026-07-24"],
    );
    let appended = vec![
        stage(&mut store, "r2", 0, Some("2026-07-13")),
        stage(&mut store, "r2", 1, Some("2026-07-25")),
    ];
    commit(&mut store, "r2", appended, false);
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let outcome = publish_flat_parts(
        &mut store,
        &mut Unlisted { inner: &mut data },
        target(&streams),
        T,
    )
    .unwrap();
    assert_eq!(
        outcome[0].outcome,
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 0,
            retired: 0
        })
    );
    // Every folder without a listed counter starts at the end of the earlier sequence (four).
    let listed = names(&store);
    assert!(listed.contains(&"conn/items/dt=2026-07-13/part-00000004.parquet".to_owned()));
    assert!(listed.contains(&"conn/items/dt=2026-07-25/part-00000004.parquet".to_owned()));
    assert_eq!(listed.len(), 6);
}
