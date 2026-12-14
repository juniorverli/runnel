//! Object runs with nothing new, end to end through `run_object_with_ports`: what each run reads
//! and writes in the control store, and that a run with data still commits exactly as before.
//! See `docs/architecture/idle-run-note.md`.
//!
//! A run that reserved record metadata is never idle (condition 4 of the note). The run's control
//! reserves when the first record asks for its context, so a run that reads no record, or only
//! records it already published, reserves nothing. The fixture of this file maps the declared
//! columns alone; the test that pins the deferred reservation loads its own, with the control
//! columns.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;
use crate::commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject};
use crate::destinations::{DestinationFlags, DestinationRegistration, ObjectDestinationContract};
use crate::fixture_pipeline;
use sha2::Digest;
use std::sync::atomic::AtomicBool;

const POINTER: &str = "pipelines/test/commit-pointer.json";

/// Control operations, as a provider bills them: object reads, object writes (creates and
/// conditional replaces) and reads of staged output objects.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Ops {
    reads: usize,
    writes: usize,
    output_reads: usize,
}

/// An in-memory control store that counts operations. A generation advances only on a write
/// that lands, as on an object store: a refused create leaves no generation behind.
#[derive(Default)]
struct Counting {
    objects: HashMap<String, VersionedObject>,
    next_generation: u64,
    ops: Ops,
}

impl Counting {
    fn take(&mut self) -> Ops {
        std::mem::take(&mut self.ops)
    }

    fn pointer(&self) -> crate::commit::CommitPointer {
        crate::commit::decode_pointer(&self.objects[POINTER].bytes).unwrap()
    }

    /// Every stored object's path with the SHA-256 of its bytes and its generation.
    fn digests(&self) -> BTreeMap<String, (String, u64)> {
        self.objects
            .iter()
            .map(|(path, object)| {
                (
                    path.clone(),
                    (
                        hex::encode(sha2::Sha256::digest(&object.bytes)),
                        object.generation,
                    ),
                )
            })
            .collect()
    }

    fn records_of(&self, run: &str) -> Vec<String> {
        let mut paths: Vec<_> = self
            .objects
            .keys()
            .filter(|path| {
                path.starts_with(&format!("commits/test/{run}/"))
                    || path.starts_with(&format!("outcomes/test/{run}/"))
                    || *path == &format!("runs/test/{run}.json")
            })
            .cloned()
            .collect();
        paths.sort();
        paths
    }
}

impl CommitControlPort for Counting {
    fn read(
        &mut self,
        path: &str,
        _: Duration,
    ) -> std::result::Result<Option<VersionedObject>, CommitError> {
        self.ops.reads += 1;
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> std::result::Result<u64, CommitError> {
        self.ops.writes += 1;
        if self.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> std::result::Result<CasResult, CommitError> {
        self.ops.writes += 1;
        if self.objects.get(path).map(|object| object.generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(
        &mut self,
        _: &ObjectRef,
        _: Duration,
    ) -> std::result::Result<(), CommitError> {
        self.ops.output_reads += 1;
        Ok(())
    }
}

/// One store shared by two runs, as two instances share a bucket.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Counting>>);

impl CommitControlPort for Shared {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> std::result::Result<Option<VersionedObject>, CommitError> {
        self.0.lock().unwrap().read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<u64, CommitError> {
        self.0
            .lock()
            .unwrap()
            .create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<CasResult, CommitError> {
        self.0
            .lock()
            .unwrap()
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }
    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: Duration,
    ) -> std::result::Result<(), CommitError> {
        self.0.lock().unwrap().verify_output(object, timeout)
    }
}

/// A sink that stages one object when it received records and none otherwise, as the format
/// writers do.
struct ObjectSink {
    run_id: String,
    attempt_id: String,
    /// The staging directory the destination names for a stream, when it names one.
    dirs: BTreeMap<usize, String>,
    /// The records of each stream, by its index in the source.
    records: BTreeMap<usize, Vec<Value>>,
}
impl RecordSink for ObjectSink {
    fn page(&mut self, index: usize, records: &[Value]) -> Result<()> {
        if !records.is_empty() {
            self.records
                .entry(index)
                .or_default()
                .extend_from_slice(records);
        }
        Ok(())
    }
}

impl CompletingRecordSink for ObjectSink {
    fn finish(self) -> Result<Vec<ObjectRef>> {
        Ok(self
            .records
            .iter()
            .map(|(index, records)| {
                let bytes = serde_json::to_vec(records).unwrap();
                ObjectRef {
                    path: format!(
                        "staging/test/{}/{}/{}/part.avro",
                        self.run_id,
                        self.attempt_id,
                        crate::execution::stream_dir(&self.dirs, *index)
                    ),
                    generation: 7,
                    sha256: hex::encode(sha2::Sha256::digest(&bytes)),
                    bytes: bytes.len() as u64,
                    records: records.len() as u64,
                }
            })
            .collect())
    }
}

/// A clock fixed at one instant.
struct At(DateTime<Utc>);
impl Clock for At {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

fn start() -> DateTime<Utc> {
    parse_datetime("2026-09-27T00:00:00Z").unwrap()
}

/// An HTTP fake that may do something while the source request is in flight.
struct During<'a> {
    inner: Http,
    action: Option<Box<dyn FnOnce() + 'a>>,
}
impl HttpPort for During<'_> {
    fn send(
        &mut self,
        request: &HttpRequest,
        max: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        if let Some(action) = self.action.take() {
            action();
        }
        self.inner.send(request, max, timeout)
    }
}

/// Cancelled once the source has sent its request.
#[derive(Default)]
struct CancelOnRequest(Arc<AtomicBool>);
impl CancellationPort for CancelOnRequest {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// One incremental `append` stream with a date cursor, loaded as the CLI loads it.
fn loaded(name: &str) -> crate::ValidatedConfiguration {
    loaded_streams(name, &["items"])
}

/// As [`loaded`], with one such stream for each name.
fn loaded_streams(name: &str, streams: &[&str]) -> crate::ValidatedConfiguration {
    let (mut source, mut pipeline) = documents();
    source["version"] = json!("7.28.0");
    source["streams"] = streams
        .iter()
        .map(|name| {
            let mut stream = stream(name);
            stream["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
            stream["incremental_sync"] = json!({
                "type":"DatetimeBasedCursor", "cursor_field":"date",
                "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01",
                "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
            });
            stream
        })
        .collect();
    pipeline["streams"] = streams
        .iter()
        .map(|name| json!({"name": name, "sync_mode": "incremental"}))
        .collect();
    load_documents(name, source, pipeline, streams.len())
}

/// As [`loaded`], for a Runnel manifest: one incremental `append` stream `items` with a date cursor.
fn loaded_native(name: &str) -> crate::ValidatedConfiguration {
    let source = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "idle-runs", "version": "0.1.0",
        "base_url": "https://example.invalid/", "check": {"stream_names": ["items"]},
        "streams": [{
            "name": "items", "path": "items", "records_path": ["items"],
            "incremental": {
                "cursor_field": "date", "format": "%Y-%m-%d", "start": "2026-09-01",
                "start_param": "start", "inject_into": "request_parameter"
            },
            "schema": {
                "type": "object", "required": ["id"],
                "properties": {"id": {"type": "integer"}, "date": {"type": "string"}}
            }
        }]
    });
    let pipeline =
        json!({"id": "test", "streams": [{"name": "items", "sync_mode": "incremental"}]});
    load_documents(name, source, pipeline, 1)
}

/// Load a source and a pipeline document with the `memory-objects` destination, as the CLI does.
fn load_documents(
    name: &str,
    source: Value,
    pipeline: Value,
    stream_count: usize,
) -> crate::ValidatedConfiguration {
    crate::destinations::register(DestinationRegistration {
        destination_type: "memory-objects",
        contract: Arc::new(ObjectDestinationContract::new("memory-objects")),
        flags: DestinationFlags {
            retries_expired_runs: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    })
    .unwrap();
    let directory =
        std::env::temp_dir().join(format!("runnel-idle-runs-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let destination = json!({
        "type":"memory-objects", "bucket":"memory://fixture/data", "format":"avro",
        "write_mode":"append",
        "schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}
    });
    for (file, value) in [
        ("source.json", source),
        ("pipeline.json", pipeline),
        ("destination.json", destination),
    ] {
        std::fs::write(directory.join(file), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_pipeline::load(
        &directory.join("source.json"),
        &directory.join("pipeline.json"),
        &directory.join("destination.json"),
    )
    .unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    // Several streams keep the mapping the loader compiled for each, with the control columns.
    if stream_count > 1 {
        return loaded;
    }
    // No control columns, so the run reserves no record metadata.
    let mut loaded = loaded;
    let mapper = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}),
        "avro",
    )
    .unwrap();
    loaded.output_identity = mapper.identity().clone();
    loaded.plan.destination_identity = Some(mapper.identity().clone());
    loaded.plan.mapper = Some(mapper);
    loaded
}

type Outcome = std::result::Result<(crate::commit::RunManifest, bool), crate::commit::RunFailure>;

fn run_with(
    loaded: &crate::ValidatedConfiguration,
    store: &mut impl CommitControlPort,
    run_id: &str,
    http: &mut impl HttpPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
) -> Outcome {
    let attempt_id = format!("{run_id}-attempt");
    crate::commit::run_object_with_ports(
        loaded,
        run_id,
        &attempt_id,
        "worker",
        &Limits::default(),
        |_| {
            Ok(ObjectSink {
                run_id: run_id.into(),
                attempt_id: attempt_id.clone(),
                // One stream keeps the index form its recorded digests were taken with.
                dirs: loaded
                    .plan
                    .destination
                    .as_ref()
                    .filter(|_| loaded.plan.selected_stream_keys().len() > 1)
                    .map(|destination| destination.stream_dirs.clone())
                    .unwrap_or_default(),
                records: BTreeMap::new(),
            })
        },
        store,
        http,
        &mut Secrets::default(),
        clock,
        cancellation,
        crate::commit::object_run_lease_policy(60).unwrap(),
    )
}

/// A run whose source returns `items`.
fn run(
    loaded: &crate::ValidatedConfiguration,
    store: &mut impl CommitControlPort,
    run_id: &str,
    items: Value,
) -> Outcome {
    run_with(
        loaded,
        store,
        run_id,
        &mut Http::new(vec![(200, json!({ "items": items }))]),
        &mut At(start()),
        &NeverCancelled,
    )
}

fn data(date: &str) -> Value {
    json!([{"id": 1, "date": date}])
}

/// The pointer as it would be without its fencing epoch, which every claim advances.
fn without_epoch(mut pointer: crate::commit::CommitPointer) -> crate::commit::CommitPointer {
    pointer.fencing_epoch = 0;
    pointer
}

/// A store holding one committed data run, with `segments` archive segments behind it.
fn seeded(loaded: &crate::ValidatedConfiguration, segments: u64) -> Counting {
    let mut store = Counting::default();
    let mut inputs = loaded.plan.manifest_inputs.clone();
    inputs.selected_stream_names = loaded.plan.selected_stream_keys().to_vec();
    let policy = crate::commit::object_run_lease_policy(60).unwrap();
    let mut filler = 0;
    while store
        .objects
        .get(POINTER)
        .map(|_| store.pointer().archive_head.map_or(0, |head| head.sequence))
        .unwrap_or(0)
        < segments
    {
        let run_id = format!("filler-{filler}");
        filler += 1;
        let (_, fence) = crate::commit::claim_run_with_manifest_inputs(
            &mut store,
            "test",
            &run_id,
            "attempt",
            "worker",
            start(),
            policy,
            Duration::from_secs(10),
            inputs.clone(),
        )
        .unwrap();
        crate::commit::finish_failed_run(
            &mut store,
            "test",
            &run_id,
            "attempt",
            "worker",
            fence,
            start(),
            crate::commit::TerminalStatus::Failed,
            Some("execution_failed"),
            Duration::from_secs(10),
        )
        .unwrap();
    }
    run(loaded, &mut store, "seed", data("2026-09-05")).unwrap();
    assert_eq!(
        store.pointer().archive_head.map_or(0, |head| head.sequence),
        segments
    );
    store.take();
    store
}

fn assert_left_no_record(store: &Counting, run: &str) {
    assert_eq!(
        store.records_of(run),
        Vec::<String>::new(),
        "{run} left a record"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_with_nothing_new_only_claims_and_releases_the_lease() {
    let loaded = loaded("counts");
    for segments in [0, 3, 10] {
        let mut store = seeded(&loaded, segments);
        let before = store.pointer();
        let objects_before = store.digests();
        let (manifest, reused) = run(&loaded, &mut store, "empty", json!([])).unwrap();
        // The lookup reads the pointer and hands it to recovery and the claim (option E of the run
        // index note), which proves the run ID fresh through the run index: its root and one
        // page, whatever the chain's length. 7 + 2S before both. The schema drift check reads the
        // pointer and the stream's definition record once more, constant reads whatever the
        // chain's length.
        let index = if segments > 0 { 2 } else { 0 };
        assert_eq!(
            store.take(),
            Ops {
                reads: 7 + index,
                writes: 2,
                output_reads: 0
            },
            "S = {segments}"
        );
        assert!(!reused);
        assert!(manifest.idle.is_some());
        assert_eq!(manifest.status, crate::commit::TerminalStatus::Succeeded);
        assert!(manifest.outputs.is_empty());
        assert_eq!(manifest.attempt_id, "empty-attempt");
        assert_eq!(
            crate::commit::run_outcome_state(&Ok((manifest, false))),
            ("idle", None)
        );
        assert_left_no_record(&store, "empty");
        let after = store.pointer();
        assert_eq!(after.fencing_epoch, before.fencing_epoch + 1);
        assert_eq!(without_epoch(after), without_epoch(before));
        // Only the pointer changed.
        let mut changed: Vec<_> = store
            .digests()
            .into_iter()
            .filter(|(path, digest)| objects_before.get(path) != Some(digest))
            .map(|(path, _)| path)
            .collect();
        changed.sort();
        assert_eq!(changed, vec![POINTER.to_owned()]);
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_hundred_idle_runs_leave_the_pointer_as_it_was_but_for_its_fencing_epoch() {
    let loaded = loaded("hundred");
    let mut store = seeded(&loaded, 0);
    let before = store.objects[POINTER].bytes.clone();
    let epoch = store.pointer().fencing_epoch;
    for index in 0..100 {
        run(&loaded, &mut store, &format!("idle-{index}"), json!([])).unwrap();
    }
    let mut after = store.pointer();
    assert_eq!(after.fencing_epoch, epoch + 100);
    after.fencing_epoch = epoch;
    assert_eq!(serde_json::to_vec(&after).unwrap(), before);
    // Only the epoch's digits may lengthen it.
    assert!(store.objects[POINTER].bytes.len() <= before.len() + 3);
}

#[test]
fn a_run_with_data_writes_what_it_wrote_before_the_idle_path() {
    let loaded = loaded_native("golden");
    let mut store = Counting::default();
    run(&loaded, &mut store, "first", data("2026-09-05")).unwrap();
    store.take();
    let (manifest, reused) = run(&loaded, &mut store, "second", data("2026-09-10")).unwrap();
    assert!(!reused);
    assert!(manifest.idle.is_none());
    assert_eq!(manifest.counts.records, 1);
    let digests = store.digests();
    // 9 before the lookup handed its pointer on (option E of the run index note).
    assert_eq!(
        store.take(),
        Ops {
            reads: 9,
            writes: 4,
            output_reads: 2
        }
    );
    assert_eq!(digests, golden_digests());
}

/// The objects of `a_run_with_data_writes_what_it_wrote_before_the_idle_path`, recorded with per-stream
/// `CursorIdentity` (`manifest_sha256` scoped to the stream's resolved definition), under mapping
/// policy v8, with the source recorded as `source_type` and the pipeline document naming itself
/// with `id`, and with the cursor of the second run carrying the count of the record at its
/// value (`boundary_records`), as every incremental `append` cursor does. Recorded again when the
/// fixture became a Pipeline with `source` and `destination` blocks: the records carry the digest
/// of the Pipeline document's bytes and of the merged destination, which are other bytes by
/// construction (design 2026-12-05, section E), and the schema object, which carries neither, kept
/// its digest. Recorded again when the fixture became a Runnel manifest (`loaded_native`): the
/// commit, run and pointer records changed, and the object paths, the generations, the
/// definition object and the schema object did not. Recorded again when the control record field
/// `connection_id` became `pipeline_id` and the object paths moved from `connections/` to
/// `pipelines/`: the same two kinds of record changed, and the definition and schema objects did not.
fn golden_digests() -> BTreeMap<String, (String, u64)> {
    [
        (
            "commits/test/first/first-attempt.json",
            "e8c03d34509dd10f80413471f46b0b0aa88a21f73917b1cba2cbd1c760d00f69",
            4,
        ),
        (
            "commits/test/second/second-attempt.json",
            "82f51cc5ee68185a424b69b2928a39eb2d5b3a23463e0649e240f0dbc7148b30",
            8,
        ),
        (
            POINTER,
            "d39a4ee635570304735008629e9b50ab99878da49cff1aa366ae1125600b6ba4",
            9,
        ),
        (
            "pipelines/test/definitions/ed02f73435070b85b4a166dd714ab679abd7f0f905f519300f44991cb4a3bbc6.json",
            "6fe3d219a0310b2c44525021b589804477b6b76f14191f8f57200acff79126e6",
            3,
        ),
        (
            "pipelines/test/schemas/3b1dee959efc05ed80b344e41722d66154f5e94881f78f57ddcbfb955064b0a4.json",
            "3b1dee959efc05ed80b344e41722d66154f5e94881f78f57ddcbfb955064b0a4",
            2,
        ),
        (
            "runs/test/first.json",
            "3c7f672dcf32364b376850041618c734fd985829ec89765aa0c2ba4763dbb249",
            6,
        ),
        (
            "runs/test/second.json",
            "a28d3ece8d323249db80c45ba55afbedbe17d31b11625df0e4a8c4df7f7874a2",
            10,
        ),
    ]
    .into_iter()
    .map(|(path, digest, generation)| (path.to_owned(), (digest.to_owned(), generation)))
    .collect()
}

#[cfg(feature = "airbyte-import")]
#[test]
fn an_idle_run_after_a_failed_run_still_leaves_the_failure_as_the_last_outcome() {
    let loaded = loaded("after-failure");
    let mut store = seeded(&loaded, 0);
    let failed = run_with(
        &loaded,
        &mut store,
        "broken",
        &mut Http::new(vec![(500, json!({}))]),
        &mut At(start()),
        &NeverCancelled,
    );
    assert!(
        failed.is_err()
            || failed.as_ref().unwrap().0.status != crate::commit::TerminalStatus::Succeeded
    );
    assert_eq!(
        store.records_of("broken").len(),
        2,
        "its outcome and manifest"
    );
    let before = store.pointer();
    store.take();
    run(&loaded, &mut store, "empty", json!([])).unwrap();
    assert_eq!(
        store.take(),
        Ops {
            reads: 7,
            writes: 2,
            output_reads: 0
        }
    );
    assert_left_no_record(&store, "empty");
    assert_eq!(without_epoch(store.pointer()), without_epoch(before));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_cancelled_run_with_nothing_new_still_records_its_cancellation() {
    let loaded = loaded("cancelled");
    let mut store = seeded(&loaded, 0);
    let cancellation = CancelOnRequest::default();
    let flag = cancellation.0.clone();
    let result = run_with(
        &loaded,
        &mut store,
        "stopped",
        &mut During {
            inner: Http::new(vec![(200, json!({"items": []}))]),
            action: Some(Box::new(move || flag.store(true, Ordering::SeqCst))),
        },
        &mut At(start()),
        &cancellation,
    );
    let (manifest, reused) = result.unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, crate::commit::TerminalStatus::Cancelled);
    let outcome: crate::commit::TerminalOutcome =
        serde_json::from_slice(&store.objects["outcomes/test/stopped/stopped-attempt.json"].bytes)
            .unwrap();
    assert_eq!(outcome.status, crate::commit::TerminalStatus::Cancelled);
    assert!(store.pointer().active_run.is_none());
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_crash_between_claim_and_release_is_recovered_and_the_run_id_runs_again() {
    let loaded = loaded("crash");
    let mut store = seeded(&loaded, 0);
    let mut inputs = loaded.plan.manifest_inputs.clone();
    inputs.selected_stream_names = loaded.plan.selected_stream_keys().to_vec();
    // The instance stopped after its claim: nothing released the lease.
    crate::commit::claim_run_with_manifest_inputs(
        &mut store,
        "test",
        "crashed",
        "crashed-attempt",
        "dead-worker",
        start(),
        crate::commit::object_run_lease_policy(60).unwrap(),
        Duration::from_secs(10),
        inputs,
    )
    .unwrap();
    let later = start() + chrono::Duration::minutes(10);
    run_with(
        &loaded,
        &mut store,
        "next",
        &mut Http::new(vec![(200, json!({"items": []}))]),
        &mut At(later),
        &NeverCancelled,
    )
    .unwrap();
    let outcome: crate::commit::TerminalOutcome =
        serde_json::from_slice(&store.objects["outcomes/test/crashed/crashed-attempt.json"].bytes)
            .unwrap();
    assert!(outcome.ended_by_expiry);
    assert!(store.pointer().active_run.is_none());
    assert_left_no_record(&store, "next");
    // The same run ID runs again as a new attempt, and finds nothing either.
    let (manifest, reused) = run_with(
        &loaded,
        &mut store,
        "crashed",
        &mut Http::new(vec![(200, json!({"items": []}))]),
        &mut At(later),
        &NeverCancelled,
    )
    .unwrap();
    assert!(!reused);
    assert!(manifest.idle.is_some());
    assert_eq!(manifest.attempt_id, "crashed-attempt");
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_repeated_invocation_of_an_idle_run_runs_again_and_may_commit() {
    let loaded = loaded("repeat");
    let mut store = seeded(&loaded, 0);
    for _ in 0..2 {
        let (manifest, reused) = run(&loaded, &mut store, "same", json!([])).unwrap();
        assert!(!reused);
        assert!(manifest.idle.is_some());
        assert_left_no_record(&store, "same");
    }
    let (manifest, reused) = run(&loaded, &mut store, "same", data("2026-09-20")).unwrap();
    assert!(!reused);
    assert!(manifest.idle.is_none());
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(
        store.records_of("same").len(),
        2,
        "its commit record and manifest"
    );
    let (again, reused) = run(&loaded, &mut store, "same", json!([])).unwrap();
    assert!(reused, "a committed run is returned, not run again");
    assert_eq!(again, manifest);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn two_concurrent_runs_with_nothing_new_one_runs_and_the_other_is_refused() {
    let loaded = loaded("concurrent");
    let shared = Shared::default();
    *shared.0.lock().unwrap() = seeded(&loaded, 0);
    let before = shared.0.lock().unwrap().pointer();
    let second = Rc::new(std::cell::RefCell::new(None));
    let (inner_loaded, mut inner_store, inner_result) = (&loaded, shared.clone(), second.clone());
    let mut first_store = shared.clone();
    let first = run_with(
        &loaded,
        &mut first_store,
        "first",
        &mut During {
            inner: Http::new(vec![(200, json!({"items": []}))]),
            // While the first run holds the lease, a second instance starts.
            action: Some(Box::new(move || {
                *inner_result.borrow_mut() =
                    Some(run(inner_loaded, &mut inner_store, "second", json!([])));
            })),
        },
        &mut At(start()),
        &NeverCancelled,
    );
    let second = second.borrow_mut().take().unwrap();
    assert_eq!(second.unwrap_err().safe_code(), "pipeline_active");
    let (manifest, _) = first.unwrap();
    assert!(manifest.idle.is_some());
    let store = shared.0.lock().unwrap();
    assert_left_no_record(&store, "first");
    assert_left_no_record(&store, "second");
    assert_eq!(without_epoch(store.pointer()), without_epoch(before));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_with_no_record_reserves_no_record_metadata_and_is_idle() {
    crate::destinations::register(DestinationRegistration {
        destination_type: "memory-objects",
        contract: Arc::new(ObjectDestinationContract::new("memory-objects")),
        flags: DestinationFlags {
            retries_expired_runs: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    })
    .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "runnel-idle-reserves-default-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let (mut source, mut pipeline) = documents();
    source["version"] = json!("7.28.0");
    source["streams"][0]["schema_loader"]["schema"]["properties"]["date"] =
        json!({"type": "string"});
    source["streams"][0]["incremental_sync"] = json!({
        "type": "DatetimeBasedCursor",
        "cursor_field": "date",
        "datetime_format": "%Y-%m-%d",
        "start_datetime": "2026-09-01",
        "start_time_option": {
            "type": "RequestOption",
            "inject_into": "request_parameter",
            "field_name": "start"
        }
    });
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let destination = json!({
        "type": "memory-objects",
        "bucket": "memory://fixture/data",
        "format": "avro",
        "write_mode": "append",
        "schema": {
            "type": "object",
            "properties": {"id": {"type": "integer"}, "date": {"type": "string"}}
        }
    });
    for (file, value) in [
        ("source.json", source),
        ("pipeline.json", pipeline),
        ("destination.json", destination),
    ] {
        std::fs::write(dir.join(file), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_pipeline::load(
        &dir.join("source.json"),
        &dir.join("pipeline.json"),
        &dir.join("destination.json"),
    )
    .unwrap();
    std::fs::remove_dir_all(dir).unwrap();

    let default_sink = ObjectSink {
        run_id: "probe".into(),
        attempt_id: "probe-attempt".into(),
        dirs: BTreeMap::new(),
        records: BTreeMap::new(),
    };
    assert!(
        RecordSink::reserves_record_metadata(&default_sink),
        "default RecordSink::reserves_record_metadata must remain true"
    );

    let mut store = Counting::default();
    run(&loaded, &mut store, "seed", data("2026-09-05")).unwrap();
    let before = store.pointer();
    let records_before = store
        .objects
        .keys()
        .filter(|path| path.contains("/record-metadata/"))
        .count();
    assert_eq!(records_before, 1, "the run with a record reserved once");
    let (empty, reused) = run(&loaded, &mut store, "empty-default", json!([])).unwrap();
    assert!(!reused);
    assert!(
        empty.idle.is_some(),
        "a run that reads no record reserves nothing and is idle: {empty:?}"
    );
    let pointer = store.pointer();
    assert_eq!(pointer.metadata_generations, before.metadata_generations);
    assert_eq!(without_epoch(pointer), without_epoch(before.clone()));
    assert_eq!(
        store
            .objects
            .keys()
            .filter(|path| path.contains("/record-metadata/"))
            .count(),
        records_before,
        "no allocation record for the idle run"
    );
    assert_left_no_record(&store, "empty-default");

    // The record at the cursor value comes back, as an inclusive lower bound returns it: it
    // was published, so it is not written again, and the run is idle too.
    let (replayed, _) = run(&loaded, &mut store, "replayed", data("2026-09-05")).unwrap();
    assert!(replayed.idle.is_some(), "{replayed:?}");
    assert_eq!(without_epoch(store.pointer()), without_epoch(before));

    // A new record reserves, and commits.
    let (next, _) = run(&loaded, &mut store, "next", data("2026-09-06")).unwrap();
    assert!(next.idle.is_none());
    assert_eq!(next.counts.records, 1);
    assert!(
        store
            .pointer()
            .metadata_generations
            .values()
            .all(|generation| generation.reservation.run_id == "next")
    );
}

#[test]
fn record_sink_not_reserving_metadata_idles_when_empty_and_commits_on_cursor_change() {
    struct NonReservingSink;
    impl RecordSink for NonReservingSink {
        fn page(&mut self, _: usize, _: &[Value]) -> Result<()> {
            Ok(())
        }
        fn reserves_record_metadata(&self) -> bool {
            false
        }
    }
    impl CompletingRecordSink for NonReservingSink {
        fn finish(self) -> Result<Vec<ObjectRef>> {
            Ok(Vec::new())
        }
    }

    struct NonReservingSourceAdapter;
    impl crate::sources::SourceAdapter for NonReservingSourceAdapter {
        fn source_type(&self) -> &'static str {
            "test-nonreserving-idle"
        }

        fn specification(&self) -> Option<Value> {
            Some(json!({
                "type": "Spec",
                "connection_specification": {"type": "object"}
            }))
        }

        fn compile_source_document(
            &self,
            _source_document: &Value,
            _pipeline: &Value,
        ) -> std::result::Result<crate::sources::SourceDocumentPlan, crate::Diagnostic> {
            Ok(crate::sources::SourceDocumentPlan {
                streams: vec![crate::sources::SourceStreamDefinition {
                    name: "items".into(),
                    namespace: None,
                    json_schema: Some(json!({
                        "type": "object",
                        "properties": {"id": {"type": "integer"}, "date": {"type": "string"}}
                    })),
                    supported_sync_modes: vec![
                        crate::execution::SyncMode::FullRefresh,
                        crate::execution::SyncMode::Incremental,
                    ],
                    primary_key: vec![vec!["id".into()]],
                    cursor_field: Some("date".into()),
                    cursor_kind: Some(crate::sources::SourceCursorKind::Datetime),
                    partitioned_cursor_state: false,
                }],
                selected_streams: vec![crate::sources::SelectedSourceStream {
                    source_index: 0,
                    sync_mode: crate::execution::SyncMode::Incremental,
                }],
                adapter_plan: json!({"native_nonreserving": true}),
            })
        }

        fn execute(
            &self,
            context: crate::sources::SourceRunContext<'_>,
        ) -> std::result::Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError>
        {
            let stream_index = context
                .selected_streams
                .first()
                .ok_or(crate::execution::ExecutionError::Configuration)?
                .source_index;
            let response = context.http.send(
                &crate::execution::HttpRequest {
                    url: "https://api.example.invalid/items".into(),
                    method: crate::execution::HttpMethod::Get,
                    headers: BTreeMap::new(),
                    body: None,
                    json_rpc_id: None,
                    transport: Default::default(),
                },
                1024 * 1024,
                std::time::Duration::from_secs(5),
            )?;
            let body: Value = serde_json::from_slice(&response.body)
                .map_err(|_| crate::execution::ExecutionError::Configuration)?;
            let items = body
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if !items.is_empty() {
                context.sink.page(stream_index, &items)?;
            }
            let mut outcome = crate::execution::ExecutionOutcome::new();
            if let Some(cursor) = body.get("cursor").cloned() {
                outcome.set_cursor_candidate(
                    stream_index,
                    crate::commit::CursorStateKind::Datetime,
                    cursor,
                )?;
            }
            Ok(outcome)
        }
    }

    crate::sources::register(Arc::new(NonReservingSourceAdapter)).unwrap();
    crate::destinations::register(DestinationRegistration {
        destination_type: "memory-objects",
        contract: Arc::new(ObjectDestinationContract::new("memory-objects")),
        flags: DestinationFlags {
            retries_expired_runs: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    })
    .unwrap();
    let dir = std::env::temp_dir().join(format!("runnel-idle-nonreserving-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("manifests/nonreserving")).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    // The manifest's kind selects the registered family.
    let manifest = json!({"kind": "test-nonreserving-idle"});
    let pipeline = json!({
        "api_version": "runnel/v1",
        "kind": "pipeline",
        "id": "test",
        "source": {"manifest": "nonreserving", "config": {}},
        "destination": {
            "manifest": "memory-objects",
            "config": {"bucket": "memory://fixture/data", "format": "avro"}
        },
        "streams": [{"name": "items", "sync_mode": "incremental"}],
        "output": {
            "write_mode": "append",
            "schema": {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "date": {"type": "string"}}
            }
        }
    });
    for (file, value) in [
        ("manifests/nonreserving/manifest.yaml", manifest),
        ("pipelines/pipeline.json", pipeline),
    ] {
        std::fs::write(dir.join(file), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = crate::load_pipeline(
        &dir.join("pipelines/pipeline.json"),
        crate::LoadScope::All,
        None,
    )
    .unwrap();
    std::fs::remove_dir_all(dir).unwrap();

    let mut store = Counting::default();
    let (seeded, _) = crate::commit::run_object_with_ports(
        &loaded,
        "seed",
        "seed-attempt",
        "worker",
        &Limits::default(),
        |_| {
            Ok(ObjectSink {
                run_id: "seed".into(),
                attempt_id: "seed-attempt".into(),
                dirs: BTreeMap::new(),
                records: BTreeMap::new(),
            })
        },
        &mut store,
        &mut Http::new(vec![(
            200,
            json!({"items": [{"id": 1, "date": "2026-09-05"}], "cursor": "2026-09-05"}),
        )]),
        &mut Secrets::default(),
        &mut At(start()),
        &NeverCancelled,
        crate::commit::object_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert!(seeded.idle.is_none());

    // Run with no objects and no cursor change takes the idle release path even with metadata mapping.
    let (idle, reused) = crate::commit::run_object_with_ports(
        &loaded,
        "idle-run",
        "idle-attempt",
        "worker",
        &Limits::default(),
        |_| Ok(NonReservingSink),
        &mut store,
        &mut Http::new(vec![(200, json!({"items": []}))]),
        &mut Secrets::default(),
        &mut At(start()),
        &NeverCancelled,
        crate::commit::object_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert!(!reused);
    let ptr_after_idle = store.pointer();
    assert!(
        idle.idle.is_some(),
        "sink opting out of metadata reservation must release idle when nothing changed; manifest={idle:?}, pointer={ptr_after_idle:?}"
    );
    assert_left_no_record(&store, "idle-run");

    // Any cursor or state change still forces a commit even when no objects were written.
    let (committed, reused) = crate::commit::run_object_with_ports(
        &loaded,
        "cursor-run",
        "cursor-attempt",
        "worker",
        &Limits::default(),
        |_| Ok(NonReservingSink),
        &mut store,
        &mut Http::new(vec![(200, json!({"items": [], "cursor": "2026-09-21"}))]),
        &mut Secrets::default(),
        &mut At(start()),
        &NeverCancelled,
        crate::commit::object_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert!(!reused);
    assert!(
        committed.idle.is_none(),
        "cursor advance must still force a commit even when zero objects are staged"
    );
    assert_eq!(store.records_of("cursor-run").len(), 2);
}

/// A run against `store` whose sink, built between the lookup and the claim, first lets `between`
/// act on the shared store, as a second instance would while this one starts.
fn run_with_change_before_claim(
    loaded: &crate::ValidatedConfiguration,
    store: &Shared,
    run_id: &str,
    items: Value,
    between: impl FnOnce(),
) -> Outcome {
    let attempt_id = format!("{run_id}-attempt");
    let mut between = Some(between);
    crate::commit::run_object_with_ports(
        loaded,
        run_id,
        &attempt_id,
        "worker",
        &Limits::default(),
        |_| {
            between.take().unwrap()();
            Ok(ObjectSink {
                run_id: run_id.into(),
                attempt_id: attempt_id.clone(),
                dirs: BTreeMap::new(),
                records: BTreeMap::new(),
            })
        },
        &mut store.clone(),
        &mut Http::new(vec![(200, json!({ "items": items }))]),
        &mut Secrets::default(),
        &mut At(start()),
        &NeverCancelled,
        crate::commit::object_run_lease_policy(60).unwrap(),
    )
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_pointer_changed_between_the_lookup_and_the_claim_loses_the_swap_and_the_claim_starts_over() {
    let loaded = loaded("stale-observation");
    let shared = Shared::default();
    *shared.0.lock().unwrap() = seeded(&loaded, 0);
    let mut other_store = shared.clone();
    let other_loaded = &loaded;
    let (manifest, reused) =
        run_with_change_before_claim(&loaded, &shared, "late", data("2026-09-10"), || {
            run(other_loaded, &mut other_store, "early", data("2026-09-08")).unwrap();
        })
        .unwrap();
    assert!(!reused);
    assert!(manifest.idle.is_none());
    assert_eq!(manifest.counts.records, 1);
    let store = shared.0.lock().unwrap();
    let pointer = store.pointer();
    assert!(pointer.active_run.is_none());
    let runs: Vec<_> = pointer
        .history
        .iter()
        .map(|entry| entry.run_id.as_str())
        .collect();
    assert_eq!(runs, ["seed", "early", "late"]);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_id_that_became_terminal_after_the_lookup_is_refused_by_the_claim_and_reused() {
    let loaded = loaded("stale-terminal");
    let shared = Shared::default();
    *shared.0.lock().unwrap() = seeded(&loaded, 0);
    let mut other_store = shared.clone();
    let other_loaded = &loaded;
    let other = Rc::new(std::cell::RefCell::new(None));
    let other_result = other.clone();
    // The lookup saw a fresh ID; another instance then ran the same ID to its end.
    let (manifest, reused) =
        run_with_change_before_claim(&loaded, &shared, "same", json!([]), move || {
            *other_result.borrow_mut() =
                Some(run(other_loaded, &mut other_store, "same", data("2026-09-08")).unwrap());
        })
        .unwrap();
    let (first, first_reused) = other.borrow_mut().take().unwrap();
    assert!(!first_reused);
    assert!(
        reused,
        "the claim on a fresh read finds the terminal record"
    );
    assert_eq!(manifest, first);
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_run_id_found_only_in_the_archive_is_answered_by_the_claim_as_before() {
    let loaded = loaded("archived-hit");
    let mut store = seeded(&loaded, 3);
    let expected = crate::commit::prior_terminal(&mut store, "test", "filler-0", start()).unwrap();
    let Some(crate::commit::PriorRun::Terminal(expected)) = expected else {
        panic!("filler-0 is terminal");
    };
    let before = store.pointer();
    let (manifest, reused) = run(&loaded, &mut store, "filler-0", data("2026-09-20")).unwrap();
    assert!(reused, "an archived outcome is returned, not run again");
    assert_eq!(manifest, *expected);
    assert_eq!(store.pointer(), before, "nothing was claimed");
}

#[cfg(feature = "airbyte-import")]
#[test]
fn freshness_committed_and_idle_runs_report_the_stored_cursor() {
    let mut loaded = loaded("freshness");
    let observer = Arc::new(super::freshness::Freshness::default());
    loaded.plan.set_freshness_observer(Some(observer.clone()));
    let mut store = Counting::default();
    let first = run(&loaded, &mut store, "freshness-first", data("2026-09-26")).unwrap();
    assert!(!first.1);
    let idle = run_with(
        &loaded,
        &mut store,
        "freshness-idle",
        &mut Http::new(vec![(200, json!({"items":[]}))]),
        &mut At(start() + chrono::Duration::hours(1)),
        &NeverCancelled,
    )
    .unwrap();
    assert!(idle.0.idle.is_some());
    let samples = observer.0.lock().unwrap();
    assert_eq!(samples.len(), 2);
    assert_eq!(
        samples[0],
        (
            loaded.pipeline_id.clone(),
            "items".into(),
            Duration::from_secs(86400)
        )
    );
    assert_eq!(samples[1].2, Duration::from_secs(90000));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn freshness_failed_run_has_no_sample() {
    let mut loaded = loaded("freshness-failure");
    let observer = Arc::new(super::freshness::Freshness::default());
    loaded.plan.set_freshness_observer(Some(observer.clone()));
    let result = run_with(
        &loaded,
        &mut Counting::default(),
        "freshness-failed",
        &mut Http::new(vec![(400, json!({}))]),
        &mut At(start()),
        &NeverCancelled,
    );
    assert_eq!(
        result.unwrap().0.status,
        crate::commit::TerminalStatus::Failed
    );
    assert!(observer.0.lock().unwrap().is_empty());
}

/// The counts of the records at the cursor value of the stream at `position`, in order.
fn boundary_counts(
    store: &Counting,
    loaded: &crate::ValidatedConfiguration,
    position: usize,
) -> Vec<u32> {
    let key = &loaded.plan.selected_stream_keys()[position];
    store.pointer().cursor_states[key]
        .boundary_records
        .values()
        .copied()
        .collect()
}

/// The delivery guarantee: the source asks again for the committed cursor value, so the
/// records at that value come back on every run. Each is written once, and a record that shares
/// the value but was not published before is written, never taken for one of them.
#[cfg(feature = "airbyte-import")]
#[test]
fn records_that_share_the_cursor_value_are_each_written_once_across_runs() {
    let loaded = loaded("shared-boundary");
    let key = loaded.plan.selected_stream_keys()[0].clone();
    let mut store = Counting::default();
    let one = json!({"id": 1, "date": "2026-09-05"});
    let two = json!({"id": 2, "date": "2026-09-05"});
    let three = json!({"id": 3, "date": "2026-09-05"});
    let four = json!({"id": 4, "date": "2026-09-06"});

    let (first, _) = run(&loaded, &mut store, "first", json!([one, two])).unwrap();
    assert_eq!(first.counts.records, 2);
    assert_eq!(boundary_counts(&store, &loaded, 0), [1, 1]);

    // Both come back, with a third record that carries the same cursor value: only it is new.
    let (second, _) = run(&loaded, &mut store, "second", json!([one, three, two])).unwrap();
    assert!(second.idle.is_none());
    assert_eq!(second.counts.records, 1, "{second:?}");
    assert_eq!(
        store.pointer().cursor_states[&key].value,
        json!("2026-09-05")
    );
    assert_eq!(boundary_counts(&store, &loaded, 0), [1, 1, 1]);
    let view = store.pointer().streams[&key].objects.clone();
    assert_eq!(view.iter().map(|object| object.records).sum::<u64>(), 3);

    // Nothing new: the three come back and the run is idle.
    let before = store.pointer();
    let (third, _) = run(&loaded, &mut store, "third", json!([one, two, three])).unwrap();
    assert!(third.idle.is_some(), "{third:?}");
    assert_eq!(without_epoch(store.pointer()), without_epoch(before));

    // A second copy of a published record is one more than was published, so it is written,
    // with the record that moves the cursor. The replays stand after the newer record.
    let (fourth, _) = run(
        &loaded,
        &mut store,
        "fourth",
        json!([four, one, two, three, three]),
    )
    .unwrap();
    assert_eq!(fourth.counts.records, 2, "{fourth:?}");
    assert_eq!(
        store.pointer().cursor_states[&key].value,
        json!("2026-09-06")
    );
    assert_eq!(boundary_counts(&store, &loaded, 0), [1]);
    let view = store.pointer().streams[&key].objects.clone();
    assert_eq!(view.iter().map(|object| object.records).sum::<u64>(), 5);

    let before = store.pointer();
    let (fifth, _) = run(&loaded, &mut store, "fifth", json!([four])).unwrap();
    assert!(fifth.idle.is_some(), "{fifth:?}");
    assert_eq!(without_epoch(store.pointer()), without_epoch(before));
}

/// A failed run publishes nothing and counts nothing: the run after it writes every record the
/// failed one read, as at-least-once delivery requires.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_failed_run_leaves_the_boundary_of_the_last_commit() {
    let loaded = loaded("failed-boundary");
    let mut store = Counting::default();
    let one = json!({"id": 1, "date": "2026-09-05"});
    let two = json!({"id": 2, "date": "2026-09-07"});
    run(&loaded, &mut store, "first", json!([one])).unwrap();
    let before = store.pointer();
    let cancelled = CancelOnRequest::default();
    let flag = cancelled.0.clone();
    let failed = run_with(
        &loaded,
        &mut store,
        "cancelled",
        &mut During {
            inner: Http::new(vec![(200, json!({"items": [one, two]}))]),
            action: Some(Box::new(move || flag.store(true, Ordering::SeqCst))),
        },
        &mut At(start()),
        &cancelled,
    );
    assert!(
        failed.is_err()
            || failed.as_ref().unwrap().0.status != crate::commit::TerminalStatus::Succeeded
    );
    let after = store.pointer();
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.streams, before.streams);
    let (next, _) = run(&loaded, &mut store, "next", json!([one, two])).unwrap();
    assert_eq!(next.counts.records, 1, "{next:?}");
    assert_eq!(boundary_counts(&store, &loaded, 0), [1]);
}

/// Every selected incremental `append` stream keeps its own boundary: with two streams, a run
/// with nothing new is idle, and new records of one stream do not write the other's again.
#[cfg(feature = "airbyte-import")]
#[test]
fn each_selected_stream_keeps_its_own_boundary() {
    let loaded = loaded_streams("two-streams", &["items", "other"]);
    let keys = loaded.plan.selected_stream_keys().to_vec();
    let mut store = Counting::default();
    let one = json!({"id": 1, "date": "2026-09-05"});
    let two = json!({"id": 2, "date": "2026-09-08"});
    let three = json!({"id": 3, "date": "2026-09-09"});
    let run_two = |store: &mut Counting, run_id: &str, items: Value, other: Value| {
        run_with(
            &loaded,
            store,
            run_id,
            &mut Http::new(vec![
                (200, json!({ "items": items })),
                (200, json!({ "items": other })),
            ]),
            &mut At(start()),
            &NeverCancelled,
        )
        .unwrap()
        .0
    };
    let first = run_two(&mut store, "first", json!([one]), json!([two]));
    assert_eq!(first.counts.records, 2, "{first:?}");
    assert_eq!(boundary_counts(&store, &loaded, 0), [1]);
    assert_eq!(boundary_counts(&store, &loaded, 1), [1]);

    let before = store.pointer();
    let second = run_two(&mut store, "second", json!([one]), json!([two]));
    assert!(second.idle.is_some(), "{second:?}");
    assert_eq!(without_epoch(store.pointer()), without_epoch(before));

    let third = run_two(&mut store, "third", json!([one]), json!([two, three]));
    assert_eq!(third.counts.records, 1, "{third:?}");
    let pointer = store.pointer();
    assert_eq!(pointer.cursor_states[&keys[0]].value, json!("2026-09-05"));
    assert_eq!(pointer.cursor_states[&keys[1]].value, json!("2026-09-09"));
    assert_eq!(boundary_counts(&store, &loaded, 0), [1]);
    assert_eq!(boundary_counts(&store, &loaded, 1), [1]);
    let rows = |key: &String| -> u64 {
        pointer.streams[key]
            .objects
            .iter()
            .map(|object| object.records)
            .sum()
    };
    assert_eq!((rows(&keys[0]), rows(&keys[1])), (1, 2));
}
