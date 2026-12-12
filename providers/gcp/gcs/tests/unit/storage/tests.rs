use super::*;
use crate::tests::*;
use sha2::{Digest, Sha256};

#[test]
fn object_store_delegates_to_an_injectable_storage_client() {
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    store
        .put(
            "staging/connection/run/attempt/stream-00000/part-00000.avro",
            vec![1],
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(
        store.client.requests,
        vec![(
            "example-bucket".into(),
            "staging/connection/run/attempt/stream-00000/part-00000.avro".into(),
            vec![1],
        )]
    );
}

#[test]
fn commit_control_adapter_writes_record_before_pointer_cas() {
    use runnel_core::{
        commit::{
            ObjectRef, PreparedStream, SourceSyncMode, WriteMode, claim_run_with_manifest_inputs,
            commit_selected_streams,
        },
        mapping::OutputIdentity,
    };

    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let now = chrono::DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc();
    let policy = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker",
        now,
        policy,
        Duration::from_secs(2),
        test_manifest_inputs(),
    )
    .unwrap();
    let output_path = "staging/conn/run-1/attempt-1/data.avro";
    let output_bytes = vec![b'x'; 20];
    let output_sha256 = hex::encode(Sha256::digest(&output_bytes));
    store.client.output.insert(
        format!("example-bucket/{output_path}"),
        VersionedObject {
            bytes: output_bytes,
            generation: 7,
        },
    );
    let receipt = commit_selected_streams(
        &mut store,
        vec![PreparedStream {
            source_schema_observation: None,
            connection_id: "conn".into(),
            run_id: "run-1".into(),
            attempt_id: "attempt-1".into(),
            stream: "items".into(),
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "b".repeat(64),
            },
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: Some(generation),
            objects: vec![ObjectRef {
                path: output_path.into(),
                generation: 7,
                sha256: output_sha256,
                bytes: 20,
                records: 2,
            }],
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        }],
        "worker",
        fence,
        now,
        Duration::from_secs(2),
    )
    .unwrap();
    assert_eq!(receipt.pointer_path, "connections/conn/commit-pointer.json");
    assert_eq!(receipt.prepared_path, "commits/conn/run-1/attempt-1.json");
    assert_eq!(store.client.requests.len(), 3);
    // The control records lie in the hidden area of the bucket.
    let hidden = |path: &str| format!("_runnel/control/{path}");
    assert_eq!(store.client.requests[0].1, hidden(&receipt.pointer_path));
    assert_eq!(store.client.requests[1].1, hidden(&receipt.prepared_path));
    assert_eq!(store.client.requests[2].1, hidden(&receipt.pointer_path));
}

#[test]
fn a_first_claim_reads_the_pointer_at_its_one_path_and_nothing_outside_the_prefix() {
    use runnel_core::commit::{LeasePolicy, claim_run_with_manifest_inputs, pointer_path};

    let timeout = Duration::from_secs(2);
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store =
        GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("prefix");
    // Objects with the pointer's name outside the control area of this prefix belong to someone
    // else: the claim neither reads nor refuses them.
    for name in [
        "prefix/_runnel/connections/conn/commit-pointer.json",
        "prefix/_runnel/control/connection-state/conn/commit-pointer.json",
        "connections/conn/commit-pointer.json",
    ] {
        store.client.control.insert(
            format!("bucket/{name}"),
            VersionedObject {
                bytes: vec![1],
                generation: 17,
            },
        );
    }
    claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run",
        "attempt",
        "worker",
        chrono::DateTime::UNIX_EPOCH,
        policy,
        timeout,
        test_manifest_inputs(),
    )
    .unwrap();
    assert!(
        store
            .read(&pointer_path("conn"), timeout)
            .unwrap()
            .is_some()
    );
    assert!(!store.client.requests.is_empty());
    for (_, name, ..) in &store.client.requests {
        assert!(
            name.starts_with("prefix/_runnel/control/"),
            "the claim touched {name}"
        );
    }
}

#[test]
fn recovery_control_records_use_create_only_and_generation_cas() {
    use runnel_core::commit::{CasResult, CommitControlPort};
    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let path = "runs/conn/run.json";
    let bytes = b"canonical manifest".to_vec();
    let generation = store
        .create_immutable(path, bytes.clone(), timeout)
        .unwrap();
    assert_eq!(store.read(path, timeout).unwrap().unwrap().bytes, bytes);
    assert_eq!(
        store.create_immutable(path, b"overwrite".to_vec(), timeout),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        store.compare_and_swap(path, Some(generation + 1), b"bad".to_vec(), timeout),
        Ok(CasResult::Conflict)
    );
    assert_eq!(store.read(path, timeout).unwrap().unwrap().bytes, bytes);
}

#[test]
fn pointer_reader_verifies_referenced_output_generation_and_digest() {
    use runnel_core::commit::{
        ObjectRef, PreparedStream, SourceSyncMode, WriteMode, claim_run_with_manifest_inputs,
        commit_selected_streams, resolve_stream_view,
    };
    use runnel_core::mapping::OutputIdentity;

    let timeout = Duration::from_secs(2);
    let now = chrono::DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc();
    let policy = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let path = "staging/conn/r1/a1/stream-00000/file.avro";
    let bytes = b"immutable-output".to_vec();
    let output_generation = store.put(path, bytes.clone(), timeout).unwrap();
    let (pointer_generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker",
        now,
        policy,
        timeout,
        test_manifest_inputs(),
    )
    .unwrap();
    commit_selected_streams(
        &mut store,
        vec![PreparedStream {
            source_schema_observation: None,
            connection_id: "conn".into(),
            run_id: "r1".into(),
            attempt_id: "a1".into(),
            stream: "items".into(),
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "b".repeat(64),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: Some(pointer_generation),
            objects: vec![ObjectRef {
                path: path.into(),
                generation: output_generation,
                sha256: hex::encode(sha2::Sha256::digest(&bytes)),
                bytes: bytes.len() as u64,
                records: 1,
            }],
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        }],
        "worker",
        fence,
        now,
        timeout,
    )
    .unwrap();
    let visible = resolve_stream_view(&mut store, "conn", "items", timeout)
        .unwrap()
        .unwrap();
    assert_eq!(visible.objects.len(), 1);
    assert_eq!(visible.objects[0].generation, output_generation);
    let stored = store
        .client
        .output
        .get_mut(&format!("example-bucket/{path}"))
        .unwrap();
    stored.bytes[0] ^= 0xff;
    assert_eq!(
        resolve_stream_view(&mut store, "conn", "items", timeout),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn output_reader_requires_exact_generation_integrity_and_size_budget() {
    use runnel_core::commit::{CommitControlPort, ObjectRef};

    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let path = "staging/conn/run/attempt/stream-00000/part.avro";
    let bytes = b"bounded immutable output".to_vec();
    let generation = store.put(path, bytes.clone(), timeout).unwrap();
    let object = ObjectRef {
        path: path.into(),
        generation,
        sha256: hex::encode(sha2::Sha256::digest(&bytes)),
        bytes: bytes.len() as u64,
        records: 1,
    };

    assert_eq!(
        store.read_output(&object, bytes.len(), timeout),
        Ok(bytes.clone())
    );
    assert_eq!(
        store.read_output(&object, bytes.len() - 1, timeout),
        Err(CommitError::InvalidPreparedOutput)
    );

    let mut wrong_generation = object.clone();
    wrong_generation.generation += 1;
    assert_eq!(
        store.read_output(&wrong_generation, bytes.len(), timeout),
        Err(CommitError::InvalidPreparedOutput)
    );

    let mut wrong_digest = object;
    wrong_digest.sha256 = "0".repeat(64);
    assert_eq!(
        store.read_output(&wrong_digest, bytes.len(), timeout),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn an_upload_whose_response_was_lost_returns_the_object_it_created() {
    let mut store = GcsObjectStore::new(
        "bucket".into(),
        FakeStorage {
            lose_put_response: true,
            ..FakeStorage::default()
        },
    );
    let generation = store
        .put(
            "staging/part-00000.avro",
            b"data".to_vec(),
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(generation, 1);
    // A different object already at the path is still a failure.
    store.client.lose_put_response = true;
    assert!(
        store
            .put(
                "staging/part-00000.avro",
                b"other".to_vec(),
                Duration::from_secs(1)
            )
            .is_err()
    );
}

#[test]
fn staging_garbage_is_listed_and_deleted_only_when_nothing_references_it() {
    use runnel_core::commit::CommitControlPort;
    let part =
        |run: &str| format!("base/_runnel/staging/conn/{run}/attempt/stream-00000/part-00000.avro");
    let mut store = GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("base");
    for run in ["r1", "r2", "r3", "r5"] {
        store
            .put(&part(run), b"x".to_vec(), Duration::from_secs(1))
            .unwrap();
    }
    // r3 was written a minute ago; r5 belongs to the run in progress.
    store.client.updated_at.insert(
        part("r3"),
        chrono::Utc::now() - chrono::Duration::minutes(1),
    );
    let pointer = serde_json::json!({
        "schema_version": runnel_core::commit::POINTER_SCHEMA_VERSION,
        "active_run": {
            "run_id": "r5", "attempt_id": "attempt", "owner": "o", "fence": 1,
            "lease_deadline": "2999-01-01T00:00:00Z"
        },
        "streams": {"[null,\"items\"]": {
            "identity": {"schema": "a".repeat(64), "format": "b".repeat(64)},
            "objects": [{
                "path": part("r1"), "generation": 1, "sha256": "c".repeat(64), "bytes": 1, "records": 1
            }]
        }}
    });
    store
        .compare_and_swap(
            "connections/conn/commit-pointer.json",
            None,
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
    let now = chrono::Utc::now();
    let hour = Duration::from_secs(3600);
    let found = store
        .collect_staging_garbage("conn", "base", now, &options(hour, false))
        .unwrap();
    assert_eq!(
        found
            .found
            .iter()
            .map(|object| object.path.clone())
            .collect::<Vec<_>>(),
        [part("r2")]
    );
    // Listing deletes nothing; `delete` removes exactly the unreferenced part.
    assert_eq!(store.client.output.len(), 4);
    let report = store
        .collect_staging_garbage("conn", "base", now, &options(hour, true))
        .unwrap();
    assert_eq!(report.deleted.len(), 1);
    assert!(
        !store
            .client
            .output
            .contains_key(&format!("bucket/{}", part("r2")))
    );
    for kept in ["r1", "r3", "r5"] {
        assert!(
            store
                .client
                .output
                .contains_key(&format!("bucket/{}", part(kept))),
            "{kept}"
        );
    }
}

#[test]
fn a_part_rewritten_or_gone_since_it_was_listed_is_skipped_not_failed() {
    let path = "base/_runnel/staging/conn/r2/attempt/stream-00000/part-00000.avro";
    let mut client = FakeStorage::default();
    client
        .put("bucket", path, b"x".to_vec(), Duration::from_secs(1))
        .unwrap();
    // Generation 2 is not the object's (1): skipped, as a rewrite or a concurrent gc would be.
    assert_eq!(
        client.delete_generation("bucket", path, 2, Duration::from_secs(1)),
        Ok(false)
    );
}

fn options(min_age: Duration, delete: bool) -> StagingGcOptions<'static> {
    StagingGcOptions {
        min_age,
        delete,
        timeout: Duration::from_secs(1),
        max_listed_objects: 1000,
        cancellation: None,
    }
}

/// A store with `parts` unpublished, old staged parts and an idle commit pointer.
fn garbage_store(parts: usize) -> GcsObjectStore<Spy> {
    use runnel_core::commit::CommitControlPort;
    // The pointer lies under the hidden root of the destination prefix the collection names.
    let mut store = GcsObjectStore::new("bucket".into(), Spy::default()).in_prefix("base");
    for index in 0..parts {
        store
            .put(
                &format!(
                    "base/_runnel/staging/conn/r{index:03}/attempt/stream-00000/part-00000.avro"
                ),
                b"x".to_vec(),
                Duration::from_secs(1),
            )
            .unwrap();
    }
    store
        .compare_and_swap(
            "connections/conn/commit-pointer.json",
            None,
            serde_json::to_vec(&serde_json::json!({
                "schema_version": runnel_core::commit::POINTER_SCHEMA_VERSION
            }))
            .unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
    store
}

/// `FakeStorage` that records each call's timeout and can slow deletions or raise a
/// cancellation signal after a call, as the real storage client's effects would.
#[derive(Default)]
struct Spy {
    inner: FakeStorage,
    delete_timeouts: Vec<Duration>,
    delete_delay: Duration,
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    cancel_after_list: bool,
    cancel_after_deletes: Option<usize>,
    cancel_after_control_reads: Option<usize>,
    control_reads: usize,
}

struct Signal(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl runnel_core::execution::CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl StorageClient for Spy {
    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        self.inner.check_write_access(bucket, timeout)
    }

    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.inner.put(bucket, object, data, timeout)
    }

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.control_reads += 1;
        let read = self.inner.read_control(bucket, object, timeout);
        if self.cancel_after_control_reads == Some(self.control_reads) {
            self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        read
    }

    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner
            .compare_exchange_control(bucket, object, expected_generation, data, timeout)
    }

    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &runnel_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.inner.verify_output_control(bucket, object, timeout)
    }

    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, CommitError> {
        let listed = self.inner.list_objects(bucket, prefix, timeout);
        if self.cancel_after_list {
            self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        listed
    }

    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.delete_timeouts.push(timeout);
        std::thread::sleep(self.delete_delay);
        let deleted = self
            .inner
            .delete_generation(bucket, object, generation, timeout);
        if self.cancel_after_deletes == Some(self.delete_timeouts.len()) {
            self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        deleted
    }
}

#[test]
fn a_listing_past_the_object_limit_fails_before_any_deletion() {
    let mut store = garbage_store(5);
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &StagingGcOptions {
            max_listed_objects: 4,
            ..options(Duration::from_secs(3600), true)
        },
    );
    assert_eq!(report.err(), Some(CommitError::StagingLimitExceeded));
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(store.client.inner.output.len(), 5);
    // At the limit it still runs.
    let report = store
        .collect_staging_garbage(
            "conn",
            "base",
            chrono::Utc::now(),
            &StagingGcOptions {
                max_listed_objects: 5,
                ..options(Duration::from_secs(3600), true)
            },
        )
        .unwrap();
    assert_eq!(report.deleted.len(), 5);
}

#[test]
fn cancellation_after_a_successful_listing_deletes_nothing() {
    let mut store = garbage_store(3);
    store.client.cancel_after_list = true;
    let signal = Signal(store.client.cancel.clone());
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &StagingGcOptions {
            cancellation: Some(&signal),
            ..options(Duration::from_secs(3600), true)
        },
    );
    assert!(matches!(
        report,
        Err(CommitError::HistoryRead(
            runnel_core::commit::HistoryReadDiagnostic {
                failure: runnel_core::commit::HistoryReadFailure::Cancelled,
                ..
            }
        ))
    ));
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(store.client.inner.output.len(), 3);
}

/// `garbage_store` whose commit pointer lists one view segment that names none of the staged
/// parts, so collecting garbage must enter the view-segment phase and read it before reaching a
/// verdict. With `segment_exists` false the segment the pointer names is not stored.
fn garbage_store_with_a_view_segment(parts: usize, segment_exists: bool) -> GcsObjectStore<Spy> {
    use runnel_core::commit::CommitControlPort;
    use sha2::Digest;
    let mut store = garbage_store(parts);
    let segment = serde_json::to_vec(&runnel_core::commit::ViewSegment {
        schema_version: runnel_core::commit::VIEW_SEGMENT_SCHEMA_VERSION,
        connection_id: "conn".into(),
        stream: "items".into(),
        objects: vec![runnel_core::commit::ObjectRef {
            path: "base/_runnel/staging/conn/published/attempt/stream-00000/part-00000.avro".into(),
            generation: 1,
            sha256: "c".repeat(64),
            bytes: 1,
            records: 1,
        }],
    })
    .unwrap();
    let sha256 = hex::encode(sha2::Sha256::digest(&segment));
    let path = runnel_core::commit::view_segment_path("conn", &sha256);
    let generation = if segment_exists {
        store
            .create_immutable(&path, segment.clone(), Duration::from_secs(1))
            .unwrap()
    } else {
        1
    };
    let pointer = serde_json::json!({
        "schema_version": runnel_core::commit::POINTER_SCHEMA_VERSION_VIEW_SEGMENTS,
        "streams": {"items": {
            "identity": {"schema": "a".repeat(64), "format": "b".repeat(64)},
            "objects": [],
            "segments": [{
                "path": path, "generation": generation, "sha256": sha256,
                "bytes": segment.len(), "objects": 1
            }]
        }}
    });
    let pointer_generation = store
        .read(
            "connections/conn/commit-pointer.json",
            Duration::from_secs(1),
        )
        .unwrap()
        .unwrap()
        .generation;
    store
        .compare_and_swap(
            "connections/conn/commit-pointer.json",
            Some(pointer_generation),
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
    // The setup reads and writes are not part of the collection under test.
    store.client.control_reads = 0;
    store
}

#[test]
fn cancellation_while_visiting_view_segments_deletes_nothing() {
    let mut store = garbage_store_with_a_view_segment(3, true);
    // Cancelled right after the view segment was read (the second control read, after the
    // pointer): the scan ends incomplete, so none of the unreferenced-looking parts may be
    // deleted.
    store.client.cancel_after_control_reads = Some(2);
    let signal = Signal(store.client.cancel.clone());
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &StagingGcOptions {
            cancellation: Some(&signal),
            ..options(Duration::from_secs(3600), true)
        },
    );
    assert!(matches!(
        report,
        Err(CommitError::HistoryRead(
            runnel_core::commit::HistoryReadDiagnostic {
                failure: runnel_core::commit::HistoryReadFailure::Cancelled,
                ..
            }
        ))
    ));
    assert_eq!(
        store.client.control_reads, 2,
        "the pointer and the view segment, then the scan stopped"
    );
    assert!(store.client.delete_timeouts.is_empty());
    let staged = |store: &GcsObjectStore<Spy>| {
        store
            .client
            .inner
            .output
            .keys()
            .filter(|path| path.contains("/staging/conn/"))
            .count()
    };
    assert_eq!(staged(&store), 3, "every staged part is still stored");
}

#[test]
fn an_unreadable_view_segment_deletes_nothing() {
    // Not cancelled: the segment the pointer names does not exist, so the scan cannot finish.
    let mut store = garbage_store_with_a_view_segment(3, false);
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &options(Duration::from_secs(3600), true),
    );
    assert!(report.is_err(), "{report:?}");
    assert_eq!(
        store.client.control_reads, 2,
        "the pointer, then the segment"
    );
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(
        store
            .client
            .inner
            .output
            .keys()
            .filter(|path| path.contains("/staging/conn/"))
            .count(),
        3
    );
}

#[test]
fn cancellation_between_deletions_leaves_the_rest_untouched_and_reported() {
    let mut store = garbage_store(4);
    store.client.cancel_after_deletes = Some(2);
    let signal = Signal(store.client.cancel.clone());
    let report = store
        .collect_staging_garbage(
            "conn",
            "base",
            chrono::Utc::now(),
            &StagingGcOptions {
                cancellation: Some(&signal),
                ..options(Duration::from_secs(3600), true)
            },
        )
        .unwrap();
    assert_eq!(report.deleted.len(), 2);
    assert_eq!(report.not_attempted.len(), 2);
    assert!(report.failed.is_empty() && report.skipped.is_empty());
    assert_eq!(
        report.stopped.map(|stopped| stopped.failure),
        Some(runnel_core::commit::HistoryReadFailure::Cancelled)
    );
    assert_eq!(
        store.client.delete_timeouts.len(),
        2,
        "no third deletion began"
    );
    // What was not attempted is still stored, at the generation it was listed.
    for object in &report.not_attempted {
        assert!(
            store
                .client
                .inner
                .output
                .contains_key(&format!("bucket/{}", object.path))
        );
    }
}

#[test]
fn one_deadline_bounds_every_deletion_not_each_deletion() {
    let mut store = garbage_store(10);
    store.client.delete_delay = Duration::from_millis(60);
    let budget = Duration::from_millis(200);
    let report = store
        .collect_staging_garbage(
            "conn",
            "base",
            chrono::Utc::now(),
            &StagingGcOptions {
                timeout: budget,
                ..options(Duration::from_secs(3600), true)
            },
        )
        .unwrap();
    // Each deletion alone is far inside the budget; ten of them are not.
    assert!(report.deleted.len() < 10);
    assert!(!report.not_attempted.is_empty());
    assert_eq!(
        report.deleted.len() + report.failed.len() + report.not_attempted.len(),
        10
    );
    assert_eq!(
        report.stopped.map(|stopped| stopped.failure),
        Some(runnel_core::commit::HistoryReadFailure::DeadlineExceeded)
    );
    // Each call received at most what was left, so the timeouts only shrink.
    let timeouts = &store.client.delete_timeouts;
    assert!(timeouts.iter().all(|timeout| *timeout <= budget));
    assert!(timeouts.windows(2).all(|pair| pair[1] <= pair[0]));
    assert_eq!(timeouts.len(), report.deleted.len() + report.failed.len());
}

#[test]
fn an_unreadable_history_deletes_nothing() {
    let mut store = garbage_store(3);
    // A pointer that names an archive segment nobody stored: the references are unknowable.
    store.client.inner.control.insert(
        "bucket/base/_runnel/control/connections/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&serde_json::json!({
                "schema_version": runnel_core::commit::POINTER_SCHEMA_VERSION_ARCHIVED,
                "archive_head": {
                    "path": format!("connections/conn/pointer-archive/1-{}.json", "a".repeat(64)),
                    "generation": 1,
                    "sha256": "a".repeat(64),
                    "bytes": 10,
                    "sequence": 1
                }
            }))
            .unwrap(),
            generation: 9,
        },
    );
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &options(Duration::from_secs(3600), true),
    );
    assert!(report.is_err());
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(store.client.inner.output.len(), 3);
}

#[test]
fn the_control_store_lists_with_sizes_and_deletes_one_exact_generation() {
    use runnel_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("bucket".into(), FakeStorage::default());
    assert!(store.collects_objects());
    let first = store
        .create_immutable(
            "connections/conn/run-index/root-1-a.json",
            b"12345".to_vec(),
            timeout,
        )
        .unwrap();
    store
        .create_immutable(
            "connections/conn/run-index/page-16-0-b.json",
            b"123".to_vec(),
            timeout,
        )
        .unwrap();
    store
        .create_immutable(
            "connections/other/run-index/root-1-c.json",
            b"1".to_vec(),
            timeout,
        )
        .unwrap();
    let listed = store
        .list_objects("connections/conn/run-index/", 10, timeout)
        .unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|object| (object.path.as_str(), object.bytes))
            .collect::<Vec<_>>(),
        vec![
            ("connections/conn/run-index/page-16-0-b.json", 3),
            ("connections/conn/run-index/root-1-a.json", 5)
        ]
    );
    assert!(
        store
            .client
            .output
            .contains_key("bucket/_runnel/control/connections/conn/run-index/root-1-a.json"),
        "a control record is an object of the hidden area"
    );
    assert_eq!(
        store.list_objects("connections/conn/run-index/", 1, timeout),
        Err(CommitError::StagingLimitExceeded)
    );
    // A stale generation deletes nothing; the exact one deletes the object.
    let path = "connections/conn/run-index/root-1-a.json";
    assert_eq!(
        store.delete_object_generation(path, first + 100, timeout),
        Ok(false)
    );
    assert_eq!(
        store.delete_object_generation(path, first, timeout),
        Ok(true)
    );
    assert_eq!(
        store.delete_object_generation(path, first, timeout),
        Ok(false)
    );
    assert_eq!(
        store
            .list_objects("connections/conn/run-index/", 10, timeout)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn control_records_lie_under_the_prefix_and_another_prefix_does_not_find_the_connection() {
    use runnel_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let mut store =
        GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("herbarium/");
    assert_eq!(store.control_root(), "herbarium/_runnel");
    assert_eq!(store.control_location(), "gs://bucket/herbarium/_runnel/");
    store
        .create_immutable(
            &runnel_core::commit::pointer_path("conn"),
            b"{}".to_vec(),
            timeout,
        )
        .unwrap();
    assert!(
        store
            .client
            .output
            .contains_key("bucket/herbarium/_runnel/control/connections/conn/commit-pointer.json")
    );
    let location = store.control_location();
    assert_eq!(
        crate::require_connection(&mut store, &location, "conn", timeout),
        Ok(())
    );
    // The same bucket opened without the prefix, or under another one, has no such connection: a
    // tool refuses instead of treating it as new.
    let fake = std::mem::take(&mut store.client);
    let mut elsewhere = GcsObjectStore::new("bucket".into(), fake).in_prefix("other");
    let location = elsewhere.control_location();
    assert_eq!(
        crate::require_connection(&mut elsewhere, &location, "conn", timeout),
        Err(crate::ConnectionLookup::NotFound {
            location: "gs://bucket/other/_runnel/".into()
        })
    );
    let refusal = crate::require_connection(&mut elsewhere, &location, "conn", timeout)
        .unwrap_err()
        .to_string();
    assert!(refusal.starts_with("connection_not_found"), "{refusal}");
}

#[test]
fn control_records_use_the_one_canonical_control_directory() {
    let timeout = Duration::from_secs(1);
    let mut store =
        GcsObjectStore::new("example-bucket".into(), FakeStorage::default()).in_prefix("warehouse");
    let path = "owners/raw/trailers.json";
    let bytes = b"table claim".to_vec();
    let result = store.compare_and_swap(path, None, bytes.clone(), timeout);
    assert!(matches!(result, Ok(CasResult::Written { .. })));
    assert_eq!(store.read(path, timeout).unwrap().unwrap().bytes, bytes);
    assert!(
        store
            .client
            .control
            .contains_key("example-bucket/warehouse/_runnel/control/owners/raw/trailers.json")
    );
}

#[test]
fn the_hidden_area_writes_only_staging_and_control() {
    use runnel_core::commit::CommitControlPort;
    use runnel_core::commit::hidden_area::CONTROL_ROOTS;
    use runnel_core::execution::ObjectPort;
    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("pre");
    store
        .put(
            "pre/_runnel/staging/conn/run/attempt/part.avro",
            b"x".to_vec(),
            timeout,
        )
        .unwrap();
    for root in CONTROL_ROOTS {
        store
            .create_immutable(&format!("{root}/conn/record.json"), b"{}".to_vec(), timeout)
            .unwrap();
    }
    let mut top = std::collections::BTreeSet::new();
    for key in store.client.control.keys() {
        let rest = key
            .strip_prefix("bucket/pre/_runnel/")
            .expect("every record lies under the hidden root");
        top.insert(rest.split('/').next().unwrap().to_owned());
    }
    assert_eq!(
        top,
        std::collections::BTreeSet::from(["control".to_owned(), "staging".to_owned()]),
        "the hidden area holds staging and control and nothing else"
    );
    for legacy in [
        "connections/",
        "runs/",
        "commits/",
        "outcomes/",
        "maintenance/",
        "raw-owners/",
        "_runnel_enrich/",
    ] {
        assert!(
            !store
                .client
                .control
                .keys()
                .any(|key| key.contains(&format!("_runnel/{legacy}"))),
            "no record is written under the legacy name {legacy}"
        );
    }
}

/// An upload whose response never comes ends at its timeout, and the check of whether it landed
/// anyway used to get ten fresh seconds on top, past the lease the caller bounded the upload by.
/// The upload and the check now share the one timeout.
#[test]
fn an_upload_and_the_check_that_follows_it_end_together_by_the_timeout_the_upload_was_given() {
    let storage = FakeStorage {
        put_delay: Duration::from_secs(60),
        ..FakeStorage::default()
    };
    let mut store = GcsObjectStore::new("example-bucket".into(), storage);
    let timeout = Duration::from_millis(400);
    let started = std::time::Instant::now();
    let result = store.put("staging/c/r/a/part.avro", vec![1], timeout);
    let took = started.elapsed();
    assert!(result.is_err(), "the upload never answers");
    let given: Duration = store
        .client
        .put_timeouts
        .iter()
        .chain(&store.client.verify_timeouts)
        .sum();
    assert!(
        given <= timeout,
        "the upload and its check were given {given:?} of a timeout of {timeout:?}"
    );
    assert!(
        took < timeout + Duration::from_millis(100),
        "the call ran {took:?}"
    );
}
