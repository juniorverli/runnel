//! Committed maintenance through real codecs and the shared publication coordinator.
//!
//! One genuinely encoded source object is shared by many exact, immutable fixture
//! references. Repeated physical rows are intentional. Output is decoded and checked
//! as each object is uploaded, then discarded; no output view is retained in memory.
use super::*;
use runnel_core::commit::{self, PreparedStream, SourceSyncMode, WriteMode};
use runnel_core::execution::{DeduplicationProgress, DestinationFormat};
use std::time::Instant;

const TIMEOUT: Duration = Duration::from_secs(900);
const MEMORY_LIMIT: usize = 128 * MIB;
const OBJECT_LIMIT: usize = 32 * MIB;
const MAX_OBJECTS: usize = 4096;

pub(super) struct OutputValidation {
    format: DestinationFormat,
    expected: Vec<Value>,
    records: usize,
    elapsed: Duration,
    paths: Sha256,
    max_records: usize,
}

impl OutputValidation {
    pub(super) fn check(&mut self, path: &str, bytes: &[u8]) {
        let start = Instant::now();
        self.paths.update((path.len() as u64).to_be_bytes());
        self.paths.update(path.as_bytes());
        let rows = match self.format {
            DestinationFormat::Avro => {
                runnel_formats::decode_avro_records(bytes, OBJECT_LIMIT, self.max_records)
            }
            DestinationFormat::Parquet => {
                runnel_formats::decode_parquet_records(bytes, OBJECT_LIMIT, self.max_records)
            }
            DestinationFormat::Csv => {
                unreachable!("the maintenance gate covers Avro and Parquet only")
            }
            DestinationFormat::Orc => {
                unreachable!("the maintenance gate covers Avro and Parquet only")
            }
            DestinationFormat::Jsonl => {
                unreachable!("the maintenance gate covers Avro and Parquet only")
            }
        }
        .expect("output must decode");
        for mut row in rows {
            let object = row.as_object_mut().expect("output row is an object");
            assert_eq!(
                object.remove("_runnel_partition_date"),
                Some(Value::String("2026-10-01".into()))
            );
            assert_eq!(
                &row,
                &self.expected[self.records % self.expected.len()],
                "physical row order and metadata"
            );
            self.records += 1;
        }
        self.elapsed += start.elapsed();
    }
}

struct Progress;
impl DeduplicationProgress for Progress {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }
    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

fn policy() -> commit::LeasePolicy {
    commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        TIMEOUT,
        Duration::from_secs(10),
    )
    .unwrap()
}

fn load_pair(
    name: &str,
    format: &str,
) -> (
    runnel_core::ValidatedConfiguration,
    runnel_core::ValidatedConfiguration,
) {
    // Use the same source and pipeline bytes for both configurations.
    drop(load(name, "full_refresh", format, "append"));
    let dir = scenario_dir(name);
    let destination = dir.join("destination.yaml");
    let original = std::fs::read_to_string(&destination).unwrap();
    let load = || {
        fixture_pipeline::load(
            &dir.join("manifest.json"),
            &dir.join("pipeline.yaml"),
            &destination,
        )
        .unwrap()
    };
    let source = load();
    // Every input row lacks this member, selecting its stored extraction date.
    std::fs::write(&destination, format!("{original}date_partitioning:\n  source_path: [missing_partition_date]\n  source_type: date\n")).unwrap();
    let target = load();
    (source, target)
}

fn seed(
    store: &MemoryStore,
    source: &runnel_core::ValidatedConfiguration,
    pages: usize,
) -> (String, ObjectRef) {
    // Keep this host/cgroup workload within the CLI's default input-object budget.
    assert!((1..=MAX_OBJECTS).contains(&pages));
    assert!(
        pages
            .checked_mul(PAGE_SIZE)
            .is_some_and(|rows| rows <= 1_000_000)
    );
    store.retain_output_bytes(true);
    let rows = Rows::unique(PAGE_SIZE);
    let result = try_commit_run(
        "maintenance-seed",
        source,
        store,
        &mut SyntheticApi::new(rows),
        &gate_limits(),
    )
    .unwrap();
    assert_eq!(result.records, PAGE_SIZE);
    store.retain_output_bytes(false);
    let stream = source.plan.selected_stream_descriptors()[0]
        .stream_key
        .clone();
    let pointer = store.pointer(PIPELINE_ID);
    let template = pointer.streams[&stream].objects[0].clone();
    assert_eq!(pointer.streams[&stream].objects.len(), 1);
    assert_eq!(template.records, PAGE_SIZE as u64);
    if pages == 1 {
        return (stream, template);
    }

    let run = "alias-run";
    let attempt = "alias-attempt";
    let owner = "fixture-worker";
    let now = FixedClock.now();
    let mut control = store.clone();
    let mut manifest = source.plan.manifest_inputs().clone();
    manifest.selected_streams = 1;
    manifest.selected_stream_names = vec![stream.clone()];
    let (_, fence) = commit::claim_run_with_manifest_inputs(
        &mut control,
        PIPELINE_ID,
        run,
        attempt,
        owner,
        now,
        policy(),
        TIMEOUT,
        manifest,
    )
    .unwrap();
    let (generation, _) = commit::reserve_record_metadata(
        &mut control,
        PIPELINE_ID,
        run,
        attempt,
        owner,
        fence,
        now,
        TIMEOUT,
        BTreeMap::from([(stream.clone(), true)]),
    )
    .unwrap();
    let aliases = {
        let mut state = store.0.lock().unwrap();
        let shared = state.outputs[&template.path]
            .bytes
            .as_ref()
            .unwrap()
            .clone();
        assert_eq!(runnel_core::digest::sha256_hex(&shared), template.sha256);
        (1..pages)
            .map(|i| {
                state.next_generation += 1;
                let generation = state.next_generation;
                let path = format!("_runnel/staging/{PIPELINE_ID}/{run}/{attempt}/copy-{i:05}");
                assert!(
                    state
                        .outputs
                        .insert(
                            path.clone(),
                            StoredOutput {
                                generation,
                                sha256: template.sha256.clone(),
                                len: shared.len(),
                                bytes: Some(shared.clone())
                            }
                        )
                        .is_none()
                );
                ObjectRef {
                    path,
                    generation,
                    sha256: template.sha256.clone(),
                    bytes: template.bytes,
                    records: template.records,
                }
            })
            .collect()
    };
    let prepared = PreparedStream {
        source_schema_observation: None,
        pipeline_id: PIPELINE_ID.into(),
        run_id: run.into(),
        attempt_id: attempt.into(),
        stream: stream.clone(),
        identity: source.plan.output_identity_of(0).unwrap().clone(),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::FullRefresh,
        cursor_checkpoint: None,
        expected_pointer_generation: Some(generation),
        kept_objects: Vec::new(),
        objects: aliases,
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
    };
    commit::commit_selected_streams(&mut control, vec![prepared], owner, fence, now, TIMEOUT)
        .unwrap();
    (stream, template)
}

fn run(format: &str, default_batch: bool) {
    let _serial = serial();
    let pages = gate_pages();
    let name = format!(
        "maintenance-{format}{}",
        if default_batch { "-default-batch" } else { "" }
    );
    let (source, target) = load_pair(&name, format);
    let store = MemoryStore::default();
    let (stream, template) = seed(&store, &source, pages);
    let destination = target.plan.destination().unwrap();
    let format = destination.format;
    let template_bytes = store
        .clone()
        .read_output(&template, OBJECT_LIMIT, TIMEOUT)
        .unwrap();
    let expected = match format {
        DestinationFormat::Avro => {
            runnel_formats::decode_avro_records(&template_bytes, OBJECT_LIMIT, PAGE_SIZE)
        }
        DestinationFormat::Parquet => {
            runnel_formats::decode_parquet_records(&template_bytes, OBJECT_LIMIT, PAGE_SIZE)
        }
        DestinationFormat::Csv => unreachable!("the maintenance gate covers Avro and Parquet only"),
        DestinationFormat::Orc => unreachable!("the maintenance gate covers Avro and Parquet only"),
        DestinationFormat::Jsonl => {
            unreachable!("the maintenance gate covers Avro and Parquet only")
        }
    }
    .unwrap();
    assert_eq!(expected.len(), PAGE_SIZE);
    drop(template_bytes);
    let batch = if default_batch {
        runnel_formats::BatchLimits::run_default()
    } else {
        // Bounded output objects keep the ordinary memory gate's verifier small.
        runnel_formats::BatchLimits {
            records: PAGE_SIZE,
            ..runnel_formats::BatchLimits::run_default()
        }
    };
    store.0.lock().unwrap().maintenance_validation = Some(OutputValidation {
        format,
        expected,
        records: 0,
        elapsed: Duration::ZERO,
        paths: Sha256::new(),
        max_records: batch.records,
    });
    let before = store.pointer(PIPELINE_ID);
    let inputs = target.plan.manifest_inputs();
    let plan = commit::plan_repartition_segmented(
        &mut store.clone(),
        PIPELINE_ID,
        &stream,
        &inputs.source_semantic_sha256,
        &inputs.pipeline_semantic_sha256,
        &inputs.destination_semantic_sha256,
        &target.destination_type,
        &destination.bucket,
        &destination.prefix,
        WriteMode::Append,
        target.plan.output_identity_of(0).unwrap().clone(),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(plan.source_object_count(), pages as u64);
    let input_bytes = plan.source_byte_count().unwrap();
    assert!(input_bytes <= 1_073_741_824);
    assert!(plan.source_record_count().unwrap() <= 1_000_000);
    assert!(plan.max_source_object_bytes() <= (MEMORY_LIMIT / 4 * 3 / 4) as u64);
    let snapshot = plan.snapshot.as_ref().unwrap();
    let reference_size = std::mem::size_of::<ObjectRef>();
    let index_bytes = snapshot
        .view
        .segments
        .len()
        .saturating_mul(std::mem::size_of::<u64>())
        .saturating_mul(4);
    let reference_batch_budget = (MEMORY_LIMIT / 4).saturating_sub(index_bytes) / 2;
    for segment in &snapshot.view.segments {
        let estimate = usize::try_from(segment.bytes)
            .unwrap_or(usize::MAX)
            .saturating_mul(4)
            .saturating_add(
                usize::try_from(segment.objects)
                    .unwrap_or(usize::MAX)
                    .saturating_mul(reference_size)
                    .saturating_mul(4),
            );
        assert!(estimate <= reference_batch_budget);
    }
    let inline_bytes = snapshot.view.objects.iter().fold(
        snapshot.view.objects.len().saturating_mul(reference_size),
        |total, object| {
            total
                .saturating_add(object.path.len())
                .saturating_add(object.sha256.len())
        },
    );
    assert!(inline_bytes <= reference_batch_budget);
    let source_document = commit::read_schema_document(
        &mut store.clone(),
        PIPELINE_ID,
        &plan.source_identity.schema,
        TIMEOUT,
    )
    .unwrap()
    .unwrap();
    let mapper = target.plan.mapper_of(0).unwrap();
    let mapping = runnel_formats::RepartitionMapping::new(
        &source_document,
        &plan.source_identity,
        mapper.identity_document(),
        &plan.target_identity,
        format,
        destination.date_partitioning.clone().unwrap(),
    )
    .unwrap();
    let mut manifest = inputs.clone();
    manifest.selected_streams = 1;
    manifest.selected_stream_names = vec![stream.clone()];
    let mut decoder_peak = 0;
    let mut writer_peak = 0;
    let mut output_bytes = 0u64;
    let mut output_files = 0usize;
    // Bind the fixture operation and its effective limits just as the saved CLI plan does.
    let binding = runnel_core::digest::sha256_hex(
        serde_json::to_vec(&(
            &plan,
            "maintenance",
            MEMORY_LIMIT,
            OBJECT_LIMIT,
            MAX_OBJECTS,
            1_073_741_824u64,
            1_000_000u64,
            batch.records,
            batch.bytes,
            TIMEOUT.as_secs(),
        ))
        .unwrap(),
    );
    let baseline = reset_peak();
    let started = Instant::now();
    let outcome = commit::run_repartition_resumable(
        &mut store.clone(),
        &plan,
        "maintenance",
        "attempt",
        "fixture-worker",
        &|| FixedClock.now(),
        &NeverCancelled,
        policy(),
        TIMEOUT,
        manifest,
        &binding,
        |control, snapshot, handle, mut position| {
            if position != commit::MaintenancePosition::default() {
                return Err(CommitError::InvalidPreparedOutput);
            }
            commit::record_output_schema(
                control,
                PIPELINE_ID,
                &snapshot.target_identity,
                mapper.identity_document(),
                TIMEOUT,
            )?;
            let mut writer = runnel_formats::RepartitionWriter::new(
                mapping,
                store.clone(),
                destination,
                PIPELINE_ID.into(),
                "maintenance".into(),
                "attempt".into(),
                batch,
                MEMORY_LIMIT / 4 * 3,
                0,
                MAX_OBJECTS,
            )
            .and_then(|writer| writer.with_confirmed_output_objects(position.output_objects))
            .and_then(|writer| {
                writer.with_boundary_object_limit(commit::MAX_CONTINUATION_PAGE_OBJECTS)
            })
            .map_err(|_| CommitError::InvalidPreparedOutput)?;
            let mut cursor = commit::RepartitionCursor::new(snapshot)?;
            cursor.seek(position.next_input)?;
            while position.next_input < snapshot.source_object_count() {
                let objects = cursor.next_batch(control, TIMEOUT)?;
                if objects.is_empty() {
                    return Err(CommitError::InvalidPointer);
                }
                let reference_bytes = objects.iter().fold(
                    objects.capacity().saturating_mul(reference_size),
                    |total, object| {
                        total
                            .saturating_add(object.path.capacity())
                            .saturating_add(object.sha256.capacity())
                    },
                );
                if reference_bytes > reference_batch_budget {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                for object in objects {
                    if object.bytes > OBJECT_LIMIT as u64
                        || object.bytes > (MEMORY_LIMIT / 4 * 3 / 4) as u64
                    {
                        return Err(CommitError::InvalidPreparedOutput);
                    }
                    let bytes = control.read_output(&object, OBJECT_LIMIT, TIMEOUT)?;
                    let count = writer
                        .rewrite_object(&bytes, PAGE_SIZE, &mut Progress)
                        .map_err(|_| CommitError::InvalidPreparedOutput)?;
                    drop(bytes);
                    if count as u64 != object.records {
                        return Err(CommitError::InvalidPreparedOutput);
                    }
                    let outputs = writer
                        .finish_input_object()
                        .map_err(|_| CommitError::InvalidPreparedOutput)?;
                    output_bytes = outputs
                        .iter()
                        .try_fold(output_bytes, |total: u64, object| {
                            total.checked_add(object.bytes)
                        })
                        .ok_or(CommitError::InvalidPreparedOutput)?;
                    output_files = output_files
                        .checked_add(outputs.len())
                        .ok_or(CommitError::InvalidPreparedOutput)?;
                    let next = commit::MaintenancePosition {
                        next_input: position
                            .next_input
                            .checked_add(1)
                            .ok_or(CommitError::InvalidPreparedOutput)?,
                        input_bytes: position
                            .input_bytes
                            .checked_add(object.bytes)
                            .ok_or(CommitError::InvalidPreparedOutput)?,
                        input_records: position
                            .input_records
                            .checked_add(object.records)
                            .ok_or(CommitError::InvalidPreparedOutput)?,
                        output_objects: position
                            .output_objects
                            .checked_add(outputs.len() as u64)
                            .ok_or(CommitError::InvalidPreparedOutput)?,
                    };
                    commit::confirm_repartition_input(
                        control,
                        handle,
                        next.clone(),
                        outputs,
                        &|| FixedClock.now(),
                        TIMEOUT,
                    )?;
                    position = next;
                }
            }
            decoder_peak = writer.decoder_peak_bytes();
            let output = writer
                .finish()
                .map_err(|_| CommitError::InvalidPreparedOutput)?;
            writer_peak = output.buffer_metrics.peak_buffered_bytes;
            if !output.objects.is_empty()
                || position.next_input != snapshot.source_object_count()
                || Some(position.input_bytes) != snapshot.source_byte_count()
                || Some(position.input_records) != snapshot.source_record_count()
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(())
        },
    )
    .unwrap();
    let elapsed = started.elapsed();
    let heap_peak = peak_since(baseline);
    assert!(!outcome.reused);
    let after = store.pointer(PIPELINE_ID);
    assert_eq!(after.cursor_states, before.cursor_states);
    assert_eq!(after.metadata_generations, before.metadata_generations);
    let (expected_paths, verification_duration) = {
        let state = store.0.lock().unwrap();
        let validation = state.maintenance_validation.as_ref().unwrap();
        assert_eq!(validation.records, pages * PAGE_SIZE);
        assert!(
            state
                .outputs
                .values()
                .filter(|o| o.bytes.is_some())
                .all(|o| Arc::ptr_eq(
                    o.bytes.as_ref().unwrap(),
                    state.outputs[&template.path].bytes.as_ref().unwrap()
                ))
        );
        (validation.paths.clone().finalize(), validation.elapsed)
    };
    let mut published_paths = Sha256::new();
    let mut published_files = 0usize;
    // The store validated each output's bytes and rows at upload, then discarded
    // them. Traverse every published segment to check the ordered exact refs;
    // verifying refs here does not pretend the discarded bytes can be reread.
    let found = commit::visit_stream_view_for_read(
        &mut store.clone(),
        PIPELINE_ID,
        &stream,
        TIMEOUT,
        |control, identity, objects, history| {
            if identity != &plan.target_identity {
                return Err(CommitError::InvalidPreparedOutput);
            }
            for object in objects {
                history.complete(control.verify_output(object, history.timeout(TIMEOUT)?))?;
                published_paths.update((object.path.len() as u64).to_be_bytes());
                published_paths.update(object.path.as_bytes());
                published_files += 1;
            }
            Ok(())
        },
    )
    .unwrap();
    assert!(found);
    assert_eq!(published_files, output_files);
    assert_eq!(
        output_files, pages,
        "each input boundary flushes its own output"
    );
    assert_eq!(
        published_paths.finalize(),
        expected_paths,
        "publication must retain upload order"
    );
    let elapsed_us = elapsed.as_micros().max(1);
    let rewrite_elapsed_us = elapsed
        .saturating_sub(verification_duration)
        .as_micros()
        .max(1);
    let verification_us = verification_duration.as_micros();
    println!(
        "\ngate-result case={name} outcome=extracted records={} heap_peak_bytes={heap_peak} process_peak_rss_kib={} input_bytes={input_bytes} input_files={pages} output_bytes={output_bytes} output_files={output_files} writer_batch_records={} writer_batch_bytes={} elapsed_us={elapsed_us} verification_us={verification_us} rewrite_elapsed_us={rewrite_elapsed_us} records_per_second={} decoder_estimate_peak_bytes={decoder_peak} writer_estimate_peak_bytes={writer_peak}",
        pages * PAGE_SIZE,
        peak_rss_kib().map_or_else(|| "na".into(), |v| v.to_string()),
        batch.records,
        batch.bytes,
        (pages as u128 * PAGE_SIZE as u128 * 1_000_000) / rewrite_elapsed_us
    );
}

#[test]
fn fixture_rejects_wrong_generation_and_changed_bytes() {
    let _serial = serial();
    let store = MemoryStore::default();
    store.retain_output_bytes(true);
    let path = "fixture-object";
    let bytes = b"encoded fixture".to_vec();
    let generation = store.clone().put(path, bytes.clone(), TIMEOUT).unwrap();
    let reference = ObjectRef {
        path: path.into(),
        generation,
        sha256: runnel_core::digest::sha256_hex(&bytes),
        bytes: bytes.len() as u64,
        records: 1,
    };
    assert_eq!(
        store
            .clone()
            .read_output(&reference, OBJECT_LIMIT, TIMEOUT)
            .unwrap(),
        bytes
    );
    let mut wrong_generation = reference.clone();
    wrong_generation.generation += 1;
    assert!(
        store
            .clone()
            .read_output(&wrong_generation, OBJECT_LIMIT, TIMEOUT)
            .is_err()
    );
    store.0.lock().unwrap().outputs.get_mut(path).unwrap().bytes =
        Some(Arc::from(&b"encoded fixturE"[..]));
    assert!(
        store
            .clone()
            .read_output(&reference, OBJECT_LIMIT, TIMEOUT)
            .is_err()
    );
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_repartition_avro() {
    run("avro", false);
}

#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_repartition_parquet() {
    run("parquet", false);
}

#[test]
#[ignore = "host qualification of the CLI default writer batch"]
fn qualify_repartition_avro_default_batch() {
    run("avro", true);
}

#[test]
#[ignore = "host qualification of the CLI default writer batch"]
fn qualify_repartition_parquet_default_batch() {
    run("parquet", true);
}
