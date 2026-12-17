//! Object runs with nothing new, end to end through `run_object_with_ports`: what each run reads
//! and writes in the control store, and that a run with data still commits exactly as before.
//! See `docs/architecture/idle-run-note.md`.
//!
//! A run that reserved record metadata is never idle (condition 4 of the note). The run's control
//! reserves when the first record asks for its context, so a run that reads no record, or only
//! records it already published, reserves nothing. The fixture of this file maps the declared
//! columns alone; the test that pins the deferred reservation loads its own, with the control
//! columns.
use super::*;
use crate::commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject};
use crate::destinations::{DestinationFlags, DestinationRegistration, ObjectDestinationContract};
use crate::fixture_pipeline;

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
