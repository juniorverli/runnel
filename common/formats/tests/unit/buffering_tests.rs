use super::*;
use runnel_core::execution::{DeduplicationInput, StreamDestinationOverride, WriteMode};
use std::sync::Mutex;

#[derive(Clone, Default)]
struct Store(Arc<Mutex<StoredObjects>>);

type StoredObjects = Vec<(String, Vec<u8>)>;

impl ObjectPort for Store {
    fn put(&mut self, path: &str, bytes: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push((path.to_owned(), bytes));
        Ok(objects.len() as u64)
    }
}

fn destination(format: DestinationFormat, write_mode: WriteMode) -> DestinationConfig {
    DestinationConfig {
        date_partitioning: None,
        bucket: "bucket".into(),
        prefix: "base".into(),
        format,
        write_mode,
        schema: json!({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}}}),
        stream_schemas: BTreeMap::new(),
        stream_overrides: Default::default(),
        stream_dirs: BTreeMap::new(),
        compact_every_runs: 1,
        incremental_merge: false,
        compression: runnel_core::execution::Compression::Default,
        reject_empty_overwrite: false,
    }
}

fn writer<O: ObjectPort>(
    store: O,
    format: DestinationFormat,
    mode: WriteMode,
    cap: usize,
) -> ConfiguredRecordSink<O> {
    ConfiguredRecordSink::new(
        store,
        &destination(format, mode),
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits {
            records: 1_000_000,
            bytes: 16 * 1024 * 1024,
            upload_timeout: Duration::from_secs(1),
        },
    )
    .unwrap()
    .with_buffer_limit(cap)
    .unwrap()
}

fn row(id: usize, bytes: usize) -> Value {
    // Vary bytes to exercise encoded capacity as well as JSON admission.
    let mut state = id as u64 + 123;
    let name: String = (0..bytes)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'!' + (state % 90) as u8)
        })
        .collect();
    json!({"id":id,"name":name,"_runnel_record_json":"{}"})
}

#[test]
fn destination_reservation_is_held_through_final_upload_and_released_on_success_or_failure() {
    struct CheckingStore {
        budget: Arc<runnel_core::execution::MemoryBudget>,
        fail: bool,
    }
    impl ObjectPort for CheckingStore {
        fn put(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
            assert_eq!(self.budget.used(), 1_048_576);
            if self.fail {
                Err(ExecutionError::Sink)
            } else {
                Ok(1)
            }
        }
    }
    // Parquet 59 retains more writer memory before the final upload.
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        for fail in [false, true] {
            let budget = runnel_core::execution::MemoryBudget::new(2_097_152);
            let store = CheckingStore {
                budget: Arc::clone(&budget),
                fail,
            };
            let mut sink = writer(store, format, WriteMode::Overwrite, 1_048_576);
            let permit = budget.reserve_or_fail(1_048_576).unwrap();
            assert!(sink.retain_destination_reservation(permit).is_none());
            let replacement = budget.reserve_or_fail(1_048_576).unwrap();
            let previous = sink.retain_destination_reservation(replacement).unwrap();
            assert_eq!(budget.used(), 2_097_152);
            drop(previous);
            sink.page(0, &[row(1, 20)]).unwrap();
            assert_eq!(budget.used(), 1_048_576);
            assert_eq!(sink.finish().is_err(), fail);
            assert_eq!(budget.used(), 0);
        }
    }
}

#[test]
fn mixed_modes_share_one_store_and_route_only_the_deduplicated_stream_by_date() {
    use runnel_core::date_partitioning::{DateFieldKind, DatePartitionPolicy};

    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let store = Store::default();
        let mut destination = destination(format, WriteMode::Overwrite);
        let policy = DatePartitionPolicy::new(vec!["at".into()], DateFieldKind::DateTime).unwrap();
        destination
            .stream_schemas
            .insert(1, policy.output_schema(&destination.schema).unwrap());
        destination.stream_overrides.insert(
            1,
            StreamDestinationOverride {
                write_mode: Some(WriteMode::AppendDeduped),
                date_partitioning: Some(Some(policy)),
            },
        );
        let mut sink = ConfiguredRecordSink::new(
            store.clone(),
            &destination,
            "conn".into(),
            "run".into(),
            "attempt".into(),
            BatchLimits::run_default(),
        )
        .unwrap();
        let snapshot = vec![row(1, 20), row(1, 21)];
        let mut first = row(3, 20);
        first["_runnel_partition_date"] = json!("2026-01-01");
        let mut second = row(3, 21);
        second["_runnel_partition_date"] = json!("2026-01-02");
        sink.page(0, &snapshot).unwrap();
        sink.owned_page(1, vec![first, second.clone()]).unwrap();
        let completed = sink
            .finish_deduplicated_supervised_with_metrics(
                DeduplicationInput {
                    committed_objects: BTreeMap::new(),
                    primary_keys: BTreeMap::from([(1, vec![vec!["id".into()]])]),
                    cursors: BTreeMap::new(),
                    max_records: 100,
                    max_bytes: 65536,
                },
                &mut NoopDeduplicationProgress,
            )
            .unwrap();
        let stored = store.0.lock().unwrap();
        let mut actual = BTreeMap::<usize, Vec<Value>>::new();
        for object in &completed.objects {
            let stream = if object.path.contains("/stream-00000/") {
                0
            } else {
                1
            };
            if stream == 0 {
                assert!(!object.path.contains("partition_date="));
            } else {
                assert!(object.path.contains("partition_date=2026-01-02"));
            }
            let (_, bytes) = stored
                .iter()
                .find(|(path, _)| path == &object.path)
                .unwrap();
            let rows = match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 10).unwrap(),
                DestinationFormat::Parquet => {
                    decode_parquet_records(bytes, bytes.len(), 10).unwrap()
                }
            };
            actual.entry(stream).or_default().extend(rows);
        }
        assert_eq!(actual[&0], snapshot);
        assert_eq!(actual[&1], vec![second]);
    }
}

#[test]
fn an_unselected_dedup_override_allows_regular_completion() {
    let store = Store::default();
    let mut destination = destination(DestinationFormat::Avro, WriteMode::Overwrite);
    destination.stream_overrides.insert(
        9,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::AppendDeduped),
            ..Default::default()
        },
    );
    let mut sink = ConfiguredRecordSink::new(
        store,
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    sink.page(0, &[row(1, 20)]).unwrap();
    let completion = sink.finish_with_metrics().unwrap();
    assert_eq!(completion.objects.len(), 1);
    assert_eq!(completion.objects[0].records, 1);
}

#[test]
fn selected_unpartitioned_regular_stream_supports_checkpoints_and_page_confirmation() {
    use runnel_core::date_partitioning::{DateFieldKind, DatePartitionPolicy};

    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let mut destination = destination(format, WriteMode::Append);
        let policy = DatePartitionPolicy::new(vec!["at".into()], DateFieldKind::DateTime).unwrap();
        destination
            .stream_schemas
            .insert(0, destination.schema.clone());
        destination.schema = policy.output_schema(&destination.schema).unwrap();
        destination.date_partitioning = Some(policy);
        destination.stream_overrides.insert(
            0,
            StreamDestinationOverride {
                date_partitioning: Some(None),
                ..Default::default()
            },
        );
        // An unselected stream has a different mode and inherits the global date rule.
        destination.stream_overrides.insert(
            9,
            StreamDestinationOverride {
                write_mode: Some(WriteMode::AppendDeduped),
                ..Default::default()
            },
        );
        let make = || {
            ConfiguredRecordSink::new_for_selection(
                Store::default(),
                &destination,
                "conn".into(),
                "run".into(),
                "attempt".into(),
                BatchLimits::run_default(),
                &[0],
            )
            .unwrap()
        };
        let mut checkpointed = make().with_checkpoints(true).unwrap();
        checkpointed.page(0, &[row(1, 10)]).unwrap();
        assert!(checkpointed.wants_checkpoints());
        assert_eq!(
            checkpointed
                .take_checkpoint_objects(0)
                .unwrap()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            checkpointed.page(9, &[row(2, 10)]),
            Err(ExecutionError::Configuration)
        );

        let mut resumed = make().with_page_confirmation(true).unwrap();
        resumed.page(0, &[row(1, 10)]).unwrap();
        assert!(resumed.confirms_pages());
        assert_eq!(
            resumed
                .take_confirmed_page_objects(0)
                .unwrap()
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn a_stream_can_disable_the_default_partition_rule_and_use_overwrite() {
    use runnel_core::date_partitioning::{DateFieldKind, DatePartitionPolicy};

    let mut destination = destination(DestinationFormat::Avro, WriteMode::AppendDeduped);
    let policy = DatePartitionPolicy::new(vec!["at".into()], DateFieldKind::DateTime).unwrap();
    destination
        .stream_schemas
        .insert(0, destination.schema.clone());
    destination.schema = policy.output_schema(&destination.schema).unwrap();
    destination.date_partitioning = Some(policy);
    destination.stream_overrides.insert(
        0,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::Overwrite),
            date_partitioning: Some(None),
        },
    );
    let mut sink = ConfiguredRecordSink::new(
        Store::default(),
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    sink.page(0, &[row(1, 10), row(1, 11)]).unwrap();
    let mut increment = row(2, 10);
    increment["_runnel_partition_date"] = json!("2026-02-01");
    sink.page(1, &[increment]).unwrap();
    let result = sink
        .finish_deduplicated_supervised_with_metrics(
            DeduplicationInput {
                committed_objects: BTreeMap::new(),
                primary_keys: BTreeMap::from([(1, vec![vec!["id".into()]])]),
                cursors: BTreeMap::new(),
                max_records: 10,
                max_bytes: 65536,
            },
            &mut NoopDeduplicationProgress,
        )
        .unwrap();
    assert!(result.objects.iter().any(|object| {
        object.path.contains("/stream-00000/")
            && !object.path.contains("partition_date=")
            && object.records == 2
    }));
    assert!(result.objects.iter().any(|object| {
        object
            .path
            .contains("/stream-00001/partition_date=2026-02-01/")
            && object.records == 1
    }));
}

#[test]
fn mixed_sink_enforces_one_retained_budget_across_both_writers() {
    let cap = 32 * 1024;
    let mut destination = destination(DestinationFormat::Avro, WriteMode::Overwrite);
    destination.stream_overrides.insert(
        1,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::AppendDeduped),
            ..Default::default()
        },
    );
    let mut sink = ConfiguredRecordSink::new(
        Store::default(),
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap()
    .with_buffer_limit(cap)
    .unwrap();
    sink.page(0, &[row(1, 10_000)]).unwrap();
    let used = sink.destination_buffer_metrics().buffered_bytes;
    assert!(used > 1024 && used < cap);
    let candidate = row(2, cap - used + 256);
    let candidate_bytes = runnel_core::execution::retained_value_bytes(&candidate);
    assert!(candidate_bytes > cap - used && candidate_bytes < cap);
    // Without a spill directory the in-memory buffer budget is the refusal: it has its own registered code.
    assert_eq!(
        sink.page(1, &[candidate]),
        Err(ExecutionError::DedupBufferExceeded)
    );
    assert!(sink.destination_buffer_metrics().buffered_bytes <= cap);
}

#[test]
fn mixed_compaction_uses_one_record_budget_for_all_staged_streams() {
    let mut destination = destination(DestinationFormat::Avro, WriteMode::Overwrite);
    destination.stream_overrides.insert(
        1,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::AppendDeduped),
            ..Default::default()
        },
    );
    let mut sink = ConfiguredRecordSink::new(
        Store::default(),
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    sink.page(0, &[row(1, 20), row(2, 20)]).unwrap();
    sink.page(1, &[row(3, 20)]).unwrap();
    let result = sink.finish_deduplicated_supervised_with_metrics(
        DeduplicationInput {
            committed_objects: BTreeMap::new(),
            primary_keys: BTreeMap::from([(1, vec![vec!["id".into()]])]),
            cursors: BTreeMap::new(),
            max_records: 2,
            max_bytes: 65536,
        },
        &mut NoopDeduplicationProgress,
    );
    assert!(matches!(result, Err(ExecutionError::Budget)));
}

#[test]
fn mixed_final_flush_checks_cancellation_before_writing() {
    struct Cancel;
    impl DeduplicationProgress for Cancel {
        fn checkpoint(&mut self) -> Result<(), ExecutionError> {
            Err(ExecutionError::Cancelled)
        }
        fn bound_write_timeout(&mut self, _: Duration) -> Result<Duration, ExecutionError> {
            Err(ExecutionError::Cancelled)
        }
    }
    let store = Store::default();
    let mut destination = destination(DestinationFormat::Avro, WriteMode::Overwrite);
    destination.stream_overrides.insert(
        1,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::AppendDeduped),
            ..Default::default()
        },
    );
    let mut sink = ConfiguredRecordSink::new(
        store.clone(),
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    sink.page(0, &[row(1, 20)]).unwrap();
    sink.page(1, &[row(2, 20)]).unwrap();
    let error = sink.finish_deduplicated_supervised_with_metrics(
        DeduplicationInput {
            committed_objects: BTreeMap::new(),
            primary_keys: BTreeMap::from([(1, vec![vec!["id".into()]])]),
            cursors: BTreeMap::new(),
            max_records: 10,
            max_bytes: 65536,
        },
        &mut Cancel,
    );
    assert!(matches!(error, Err(ExecutionError::Cancelled)));
    assert!(store.0.lock().unwrap().is_empty());
}

#[test]
fn mixed_compaction_failure_does_not_return_a_partial_completion() {
    let store = Store::default();
    let mut destination = destination(DestinationFormat::Avro, WriteMode::Overwrite);
    destination.stream_overrides.insert(
        1,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::AppendDeduped),
            ..Default::default()
        },
    );
    let mut sink = ConfiguredRecordSink::new(
        store.clone(),
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    sink.page(0, &[row(1, 20)]).unwrap();
    sink.page(
        1,
        &[json!({"name":"missing key","_runnel_record_json":"{}"})],
    )
    .unwrap();
    let result = sink.finish_deduplicated_supervised_with_metrics(
        DeduplicationInput {
            committed_objects: BTreeMap::new(),
            primary_keys: BTreeMap::from([(1, vec![vec!["id".into()]])]),
            cursors: BTreeMap::new(),
            max_records: 10,
            max_bytes: 65536,
        },
        &mut NoopDeduplicationProgress,
    );
    assert!(matches!(result, Err(ExecutionError::Response)));
    // A regular object may have staged, but no complete result was returned
    // for the commit protocol to publish.
    assert_eq!(store.0.lock().unwrap().len(), 1);
}

#[test]
fn many_small_streams_keep_aggregate_buffers_bounded_and_finish_exactly() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let store = Store::default();
        let cap = 32 * 1024;
        let mut sink = writer(store.clone(), format, WriteMode::Append, cap);
        let mut expected = BTreeMap::<usize, Vec<Value>>::new();
        for round in 0..3 {
            for stream in 0..128 {
                let value = row(round * 128 + stream, 180);
                sink.page(stream, std::slice::from_ref(&value)).unwrap();
                expected.entry(stream).or_default().push(value);
                assert!(sink.destination_buffer_metrics().buffered_bytes <= cap);
                let json_bytes = match &sink {
                    ConfiguredRecordSink::Avro(sink) => sink.buffer_usage().0,
                    ConfiguredRecordSink::Parquet(sink) => sink.buffer_usage().0,
                    _ => unreachable!(),
                };
                assert!(json_bytes <= cap);
            }
        }
        // Pressure must stage parts before finish although no stream reaches its part limit.
        assert!(!store.0.lock().unwrap().is_empty());
        let before = sink.destination_buffer_metrics().peak_buffered_bytes;
        let output = CompletingRecordSink::finish_with_metrics(sink).unwrap();
        assert_eq!(output.buffer_metrics.buffered_bytes, 0);
        assert!(output.buffer_metrics.peak_buffered_bytes >= before);
        println!(
            "{format:?}: 128 streams / 384 rows, cap={cap}, measured_peak={}",
            output.buffer_metrics.peak_buffered_bytes
        );
        let objects = store.0.lock().unwrap();
        let mut actual = BTreeMap::<usize, Vec<Value>>::new();
        let mut next_parts = BTreeMap::<usize, usize>::new();
        for reference in &output.objects {
            let (_, bytes) = objects
                .iter()
                .find(|(path, _)| path == &reference.path)
                .unwrap();
            let segments: Vec<_> = reference.path.split('/').collect();
            let stream = segments[segments.len() - 2]
                .trim_start_matches("stream-")
                .parse::<usize>()
                .unwrap();
            let part = segments[segments.len() - 1]
                .trim_start_matches("part-")
                .split('.')
                .next()
                .unwrap()
                .parse::<usize>()
                .unwrap();
            assert_eq!(part, *next_parts.entry(stream).or_default());
            *next_parts.get_mut(&stream).unwrap() += 1;
            let decoded = match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 10).unwrap(),
                DestinationFormat::Parquet => {
                    decode_parquet_records(bytes, bytes.len(), 10).unwrap()
                }
            };
            actual.entry(stream).or_default().extend(decoded);
        }
        assert_eq!(actual, expected);
    }
}

#[test]
fn aggregate_json_admission_flushes_largest_existing_part_first() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let cap = 256 * 1024;
        let store = Store::default();
        let mut sink = writer(store.clone(), format, WriteMode::Append, cap);
        sink.page(0, &[row(0, 10)]).unwrap();
        sink.page(1, &[row(1, 8192)]).unwrap();
        assert!(store.0.lock().unwrap().is_empty());
        let admitted = match &sink {
            ConfiguredRecordSink::Avro(sink) => sink.buffer_usage().0,
            ConfiguredRecordSink::Parquet(sink) => sink.buffer_usage().0,
            _ => unreachable!(),
        };
        sink.page(2, &[row(2, cap - admitted + 100)]).unwrap();
        assert!(
            store.0.lock().unwrap()[0]
                .0
                .contains("stream-00001/part-00000")
        );
        CompletingRecordSink::finish_with_metrics(sink).unwrap();
    }
}

#[test]
fn parquet_measurement_includes_unencoded_writer_memory_and_footer() {
    let mut sink = writer(
        Store::default(),
        DestinationFormat::Parquet,
        WriteMode::Append,
        1024 * 1024,
    );
    sink.page(0, &[row(1, 80)]).unwrap();
    let ConfiguredRecordSink::Parquet(inner) = &sink else {
        unreachable!()
    };
    let writer = inner.streams[&crate::parts::PartKey::unpartitioned(0)]
        .writer
        .as_ref()
        .unwrap();
    assert!(writer.memory_size() > 0);
    assert_eq!(
        sink.destination_buffer_metrics().buffered_bytes,
        writer.inner().capacity() + writer.memory_size()
    );
    let before = sink.destination_buffer_metrics().peak_buffered_bytes;
    let completed = CompletingRecordSink::finish_with_metrics(sink).unwrap();
    assert!(completed.buffer_metrics.peak_buffered_bytes >= before);
    assert!(completed.buffer_metrics.peak_buffered_bytes >= completed.objects[0].bytes as usize);
}

#[test]
fn buffer_override_and_record_admission_are_validated() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        for cap in [0, MAX_BUFFER_LIMIT + 1] {
            assert!(
                ConfiguredRecordSink::new(
                    Store::default(),
                    &destination(format, WriteMode::Append),
                    "conn".into(),
                    "run".into(),
                    "attempt".into(),
                    BatchLimits::run_default()
                )
                .unwrap()
                .with_buffer_limit(cap)
                .is_err()
            );
        }
        let store = Store::default();
        let mut sink = writer(store.clone(), format, WriteMode::Append, 100);
        assert_eq!(sink.page(0, &[row(0, 101)]), Err(ExecutionError::Budget));
        assert!(store.0.lock().unwrap().is_empty());
        let mut sink = writer(store, format, WriteMode::Append, 1024 * 1024);
        sink.page(0, &[row(0, 1)]).unwrap();
        assert!(sink.with_buffer_limit(100).is_err());
    }
}

#[test]
fn pressure_upload_failure_yields_no_completion_or_staged_reference() {
    struct Failing;
    impl ObjectPort for Failing {
        fn put(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
            Err(ExecutionError::Sink)
        }
    }
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let mut sink = writer(Failing, format, WriteMode::Append, 1024);
        let error = (0..128).find_map(|stream| sink.page(stream, &[row(stream, 100)]).err());
        assert_eq!(error, Some(ExecutionError::Sink));
        let staged = match &sink {
            ConfiguredRecordSink::Avro(sink) => &sink.staged,
            ConfiguredRecordSink::Parquet(sink) => &sink.staged,
            _ => unreachable!(),
        };
        assert!(staged.is_empty());
    }
}

#[test]
fn deduplicated_consuming_finish_preserves_format_buffer_peak_and_override() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let mut sink = writer(Store::default(), format, WriteMode::AppendDeduped, 4096);
        sink.owned_page(0, vec![row(1, 200), row(1, 250), row(2, 100)])
            .unwrap();
        let completed = sink
            .finish_deduplicated_supervised_with_metrics(
                DeduplicationInput {
                    committed_objects: BTreeMap::new(),
                    primary_keys: BTreeMap::from([(0, vec![vec!["id".into()]])]),
                    cursors: BTreeMap::new(),
                    max_records: 100,
                    max_bytes: 65536,
                },
                &mut NoopDeduplicationProgress,
            )
            .unwrap();
        assert_eq!(completed.buffer_metrics.limit_bytes, 4096);
        assert!(completed.buffer_metrics.peak_buffered_bytes > 0);
        assert_eq!(completed.buffer_metrics.buffered_bytes, 0);
        assert_eq!(
            completed
                .objects
                .iter()
                .map(|object| object.records)
                .sum::<u64>(),
            2
        );
    }
}

fn dedup_input(max_records: usize, committed: Vec<Vec<u8>>) -> DeduplicationInput {
    DeduplicationInput {
        committed_objects: BTreeMap::from([(0, committed)]),
        primary_keys: BTreeMap::from([(0, vec![vec!["id".into()]])]),
        cursors: BTreeMap::new(),
        max_records,
        max_bytes: 16 * 1024 * 1024,
    }
}

/// One committed Avro object holding `rows`, as an earlier run staged it.
fn committed_object(rows: &[Value]) -> Vec<u8> {
    let store = Store::default();
    let mut sink = writer(
        store.clone(),
        DestinationFormat::Avro,
        WriteMode::Append,
        1024 * 1024,
    );
    sink.page(0, rows).unwrap();
    sink.finish().unwrap();
    let objects = store.0.lock().unwrap();
    assert_eq!(objects.len(), 1);
    objects[0].1.clone()
}

#[test]
fn dedup_buffer_refuses_the_first_row_over_limit_without_rnl_dedup_spill_dir() {
    let limit = 16 * 1024;
    let mut sink = writer(
        Store::default(),
        DestinationFormat::Avro,
        WriteMode::AppendDeduped,
        limit,
    );
    let mut admitted = 0usize;
    let error = loop {
        match sink.page(0, &[row(admitted, 1_000)]) {
            Ok(()) => admitted += 1,
            Err(error) => break error,
        }
        assert!(admitted < 1_000, "the limit never applied");
    };
    assert_eq!(error, ExecutionError::DedupBufferExceeded);
    assert!(admitted > 0);
    let metrics = sink.destination_buffer_metrics();
    assert_eq!(metrics.limit_bytes, limit);
    // The record that crossed was refused, not retained: the meter never passed its limit and
    // holds exactly what was admitted.
    assert!(metrics.buffered_bytes <= limit);
    assert_eq!(metrics.peak_buffered_bytes, metrics.buffered_bytes);
    assert!(metrics.buffered_bytes >= admitted * 1_000);
}

#[test]
fn retained_dedup_memory_grows_with_rows_not_with_a_fixed_serialized_ceiling() {
    // Both sinks hold the same serialized bytes; wide rows of small values cost more heap.
    let narrow = (0..8).map(|id| row(id, 800)).collect::<Vec<_>>();
    let wide = (0..8)
        .map(|id| {
            json!({
                "id": id,
                "name": (0..100).map(|n| n.to_string()).collect::<Vec<_>>()
            })
        })
        .collect::<Vec<_>>();
    let metrics = |rows: &[Value]| {
        let mut sink = writer(
            Store::default(),
            DestinationFormat::Avro,
            WriteMode::AppendDeduped,
            1024 * 1024,
        );
        sink.page(0, rows).unwrap();
        sink.destination_buffer_metrics()
    };
    let serialized = |rows: &[Value]| serde_json::to_vec(rows).unwrap().len();
    assert!(metrics(&wide).buffered_bytes > metrics(&narrow).buffered_bytes);
    assert!(serialized(&wide) < 2 * serialized(&narrow));
}

#[test]
fn a_committed_view_that_does_not_fit_fails_before_anything_is_staged() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let committed = {
            let store = Store::default();
            let mut sink = writer(store.clone(), format, WriteMode::Append, 4 * 1024 * 1024);
            sink.page(0, &(0..200).map(|id| row(id, 400)).collect::<Vec<_>>())
                .unwrap();
            sink.finish().unwrap();
            let objects = store.0.lock().unwrap();
            objects
                .iter()
                .map(|(_, bytes)| bytes.clone())
                .collect::<Vec<_>>()
        };
        let output = Store::default();
        let mut sink = writer(output.clone(), format, WriteMode::AppendDeduped, 32 * 1024);
        sink.page(0, &[row(1_000, 100)]).unwrap();
        let result = sink.finish_deduplicated_supervised_with_metrics(
            dedup_input(100_000, committed),
            &mut NoopDeduplicationProgress,
        );
        assert_eq!(result.err(), Some(ExecutionError::Budget));
        assert!(output.0.lock().unwrap().is_empty());
    }
}

#[test]
fn dedup_keeps_the_same_winners_under_a_limit_that_fits_and_releases_what_it_held() {
    let committed = committed_object(&[row(1, 100), row(2, 100)]);
    let mut sink = writer(
        Store::default(),
        DestinationFormat::Avro,
        WriteMode::AppendDeduped,
        1024 * 1024,
    );
    sink.page(0, &[row(2, 150), row(3, 150)]).unwrap();
    let before = sink.destination_buffer_metrics();
    assert!(before.buffered_bytes > 0);
    let completed = sink
        .finish_deduplicated_supervised_with_metrics(
            dedup_input(100, vec![committed]),
            &mut NoopDeduplicationProgress,
        )
        .unwrap();
    assert_eq!(
        completed
            .objects
            .iter()
            .map(|object| object.records)
            .sum::<u64>(),
        3
    );
    assert_eq!(completed.buffer_metrics.buffered_bytes, 0);
    assert_eq!(completed.buffer_metrics.limit_bytes, 1024 * 1024);
    // The peak covers the committed rows decoded on top of the buffered ones.
    assert!(completed.buffer_metrics.peak_buffered_bytes > before.buffered_bytes);
}

#[test]
fn a_sink_confirms_each_complete_page_as_objects_the_final_output_no_longer_holds() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        for mode in [WriteMode::Append, WriteMode::Overwrite] {
            let store = Store::default();
            let inspect = store.clone();
            let plain = writer(store.clone(), format, mode, 64 * 1024 * 1024);
            assert!(!plain.confirms_pages(), "off unless the run asks for it");
            let mut sink = writer(store, format, mode, 64 * 1024 * 1024)
                .with_page_confirmation(true)
                .unwrap();
            assert!(sink.confirms_pages());
            assert!(!sink.page_confirmation_due(0), "nothing is buffered yet");

            sink.page(0, &(0..3).map(|id| row(id, 8)).collect::<Vec<_>>())
                .unwrap();
            let first = sink.take_confirmed_page_objects(0).unwrap().unwrap();
            assert_eq!(first.iter().map(|o| o.records).sum::<u64>(), 3);
            // Staged and uploaded by the time it is handed over: a crash now loses nothing of it.
            assert_eq!(inspect.0.lock().unwrap().len(), first.len());
            assert_eq!(
                sink.take_confirmed_page_objects(0).unwrap(),
                Some(Vec::new())
            );

            sink.page(0, &(3..5).map(|id| row(id, 8)).collect::<Vec<_>>())
                .unwrap();
            let last = sink.finish().unwrap().objects;
            assert_eq!(
                last.iter().map(|o| o.records).sum::<usize>(),
                2_usize,
                "the final output holds only what was not confirmed"
            );
            assert_eq!(
                first.len() + last.len(),
                inspect.0.lock().unwrap().len(),
                "every object is exactly one of the two"
            );
        }
    }
    // A deduplicating sink merges its whole run at the end: it cannot confirm pages.
    let deduped = ConfiguredRecordSink::new(
        Store::default(),
        &destination(DestinationFormat::Avro, WriteMode::AppendDeduped),
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    assert!(deduped.with_page_confirmation(true).is_err());
}

#[test]
fn a_part_of_a_megabyte_is_worth_confirming() {
    let mut sink = writer(
        Store::default(),
        DestinationFormat::Avro,
        WriteMode::Append,
        64 * 1024 * 1024,
    )
    .with_page_confirmation(true)
    .unwrap();
    sink.page(0, &(0..4).map(|id| row(id, 1024)).collect::<Vec<_>>())
        .unwrap();
    assert!(!sink.page_confirmation_due(0));
    sink.page(0, &(4..2048).map(|id| row(id, 1024)).collect::<Vec<_>>())
        .unwrap();
    assert!(sink.page_confirmation_due(0));
}

/// The fake GCS round trip for an Iceberg table: the sink writes pages with the table's field IDs, and the
/// Parquet object it stored carries exactly the IDs of the table schema the publication writes.
#[test]
fn iceberg_pages_written_to_a_fake_gcs_carry_the_table_field_ids() {
    use crate::iceberg::{IcebergFieldIds, iceberg_schema_with_ids};
    let store = Store::default();
    let mut sink = writer(
        store.clone(),
        DestinationFormat::Parquet,
        WriteMode::Overwrite,
        1 << 20,
    )
    .with_iceberg_field_ids(Some(IcebergFieldIds::default()))
    .unwrap();
    sink.page(0, &[row(1, 4), row(2, 4)]).unwrap();
    sink.finish().unwrap();

    let objects = store.0.lock().unwrap();
    let (_, bytes) = objects
        .iter()
        .find(|(path, _)| path.ends_with(".parquet"))
        .expect("the sink stored a Parquet object");
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::copy_from_slice(bytes),
    )
    .unwrap();
    let written: Vec<(String, String)> = builder
        .schema()
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                field.metadata()["PARQUET:field_id"].clone(),
            )
        })
        .collect();

    let schema = destination(DestinationFormat::Parquet, WriteMode::Overwrite).schema;
    let table = iceberg_schema_with_ids(&schema, &mut IcebergFieldIds::default()).unwrap();
    let expected: Vec<(String, String)> = table["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| {
            (
                field["name"].as_str().unwrap().to_owned(),
                field["id"].to_string(),
            )
        })
        .collect();
    assert_eq!(written, expected);
    assert_eq!(
        written,
        [
            ("id".to_owned(), "1".to_owned()),
            ("name".to_owned(), "2".to_owned()),
            ("_runnel_record_json".to_owned(), "1000000005".to_owned()),
        ]
    );
}

fn run_budget_of_instance(mib: u64) -> usize {
    use runnel_core::execution::{InstanceLimits, MIB, ResourceProfile};
    ResourceProfile::for_instance(InstanceLimits {
        memory_bytes: mib * MIB,
        cpus: 1,
    })
    .run_memory_bytes
}

/// Instance MiB, then the run budget and the writer buffer limit in MiB.
#[test]
fn the_writer_buffer_limit_is_half_the_run_budget_up_to_the_64_mib_default() {
    let mib = 1024 * 1024;
    for (instance, budget, buffer) in [
        (128, 72, 36),
        (256, 72, 36),
        (512, 128, 64),
        (1024, 256, 64),
        (8192, 256, 64),
    ] {
        let run_budget = run_budget_of_instance(instance);
        assert_eq!(run_budget, budget * mib, "run budget at {instance} MiB");
        assert_eq!(
            buffer_limit_for_run_budget(run_budget),
            buffer * mib,
            "buffer limit at {instance} MiB"
        );
    }
    assert_eq!(
        buffer_limit_for_run_budget(DEFAULT_BUFFER_LIMIT * 2),
        DEFAULT_BUFFER_LIMIT
    );
}

/// A run reserves the buffer limit and keeps 2 x (batch + record) free: the default limits are
/// admitted at every instance size, and under every budget validation accepts.
#[test]
fn the_default_writer_buffer_fits_the_run_budget_at_every_size() {
    use runnel_core::execution::ResourceLimits;
    let mut instance = 64;
    while instance <= 64 * 1024 {
        let memory_bytes = run_budget_of_instance(instance);
        let limits = ResourceLimits {
            memory_bytes,
            parent_cache_bytes: memory_bytes,
            ..ResourceLimits::default()
        };
        limits.validate().unwrap();
        let reserved = buffer_limit_for_run_budget(limits.memory_bytes)
            + 2 * (limits.batch_bytes + limits.record_bytes);
        assert!(
            reserved <= limits.memory_bytes,
            "{instance} MiB: {reserved}"
        );
        instance += 13;
    }
    // Whatever the budget, validation keeps 2 x (batch + record) to a quarter of it.
    let mut budget = 4 * 1024 * 1024;
    while budget <= 1024 * 1024 * 1024 {
        let limits = ResourceLimits {
            memory_bytes: budget,
            batch_bytes: budget / 16,
            record_bytes: budget / 16,
            parent_cache_bytes: budget,
            ..ResourceLimits::default()
        };
        limits.validate().unwrap();
        let reserved =
            buffer_limit_for_run_budget(budget) + 2 * (limits.batch_bytes + limits.record_bytes);
        assert!(reserved <= budget, "{budget}: {reserved}");
        budget += 3 * 1024 * 1024 + 17;
    }
}

/// Instance MiB, run budget MiB, and the dedup reservation MiB with default settings.
#[test]
fn dedup_buffer_limit_table_fits_the_instance_and_run_budget() {
    use runnel_core::execution::{InstanceLimits, MIB, ResourceProfile};
    for (instance_mib, budget_mib, buffer_mib) in [
        (256, 72, 32),
        (512, 128, 64),
        (1024, 256, 128),
        (2048, 256, 192),
        (4096, 256, 192),
        (8192, 256, 192),
        (65536, 256, 192),
    ] {
        let profile = ResourceProfile::for_instance(InstanceLimits {
            memory_bytes: instance_mib * MIB,
            cpus: 1,
        });
        assert_eq!(profile.run_memory_bytes, budget_mib * MIB as usize);
        assert_eq!(
            profile.dedup_buffer_for_run_budget(profile.run_memory_bytes),
            buffer_mib * MIB as usize,
            "instance {instance_mib} MiB"
        );
    }
    let profile = ResourceProfile::for_instance(InstanceLimits {
        memory_bytes: 2048 * MIB,
        cpus: 1,
    });
    assert_eq!(
        profile.dedup_buffer_for_run_budget(72 * MIB as usize),
        54 * MIB as usize
    );
    assert_eq!(
        profile.dedup_buffer_for_run_budget(512 * MIB as usize),
        256 * MIB as usize
    );
}

#[test]
fn plain_and_dedup_reservations_are_admitted_across_instance_sizes() {
    use runnel_core::execution::{
        InstanceLimits, MIB, MemoryBudget, ResourceLimits, ResourceProfile,
    };
    for mib in 64..=64 * 1024 {
        let instance = InstanceLimits {
            memory_bytes: mib * MIB,
            cpus: 1,
        };
        let limits = ResourceLimits::for_instance(instance);
        limits.validate().unwrap();
        let head = 2 * (limits.batch_bytes + limits.record_bytes);
        let dedup = ResourceProfile::for_instance(instance)
            .dedup_buffer_for_run_budget(limits.memory_bytes);
        for buffer in [buffer_limit_for_run_budget(limits.memory_bytes), dedup] {
            assert!(
                MemoryBudget::new(limits.memory_bytes)
                    .try_acquire_leaving(buffer, head)
                    .is_some(),
                "instance {mib} MiB: buffer {buffer}, head {head}, budget {}",
                limits.memory_bytes
            );
        }
    }
}

#[test]
fn dedup_reservation_fits_the_largest_valid_reader_reserve() {
    use runnel_core::execution::{
        InstanceLimits, MIB, MemoryBudget, ResourceLimits, ResourceProfile,
    };
    let profile = ResourceProfile::for_instance(InstanceLimits {
        memory_bytes: 8 * 1024 * MIB,
        cpus: 1,
    });
    for budget in (4..=1024).map(|mib| mib * MIB as usize + 7) {
        let limits = ResourceLimits {
            memory_bytes: budget,
            batch_bytes: budget / 16,
            record_bytes: budget / 16,
            parent_cache_bytes: budget,
            ..ResourceLimits::default()
        };
        limits.validate().unwrap();
        let head = 2 * (limits.batch_bytes + limits.record_bytes);
        let buffer = profile.dedup_buffer_for_run_budget(budget);
        assert!(
            MemoryBudget::new(budget)
                .try_acquire_leaving(buffer, head)
                .is_some()
        );
    }
}

#[test]
fn a_mixed_sink_reuses_the_committed_objects_of_its_deduplicated_stream() {
    let mut destination = destination(DestinationFormat::Avro, WriteMode::Append);
    destination.incremental_merge = true;
    destination.stream_overrides.insert(
        1,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::AppendDeduped),
            ..Default::default()
        },
    );
    let mut sink = ConfiguredRecordSink::new(
        Store::default(),
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    assert!(matches!(sink, ConfiguredRecordSink::Mixed(_)));
    let accepted = sink.merge_incrementally(&[1].into_iter().collect());
    sink.page(0, &[row(2, 10)]).unwrap();
    sink.page(1, &[row(3, 10)]).unwrap();
    let completion = sink
        .finish_deduplicated_supervised_with_metrics(
            DeduplicationInput {
                committed_objects: BTreeMap::from([(1, vec![committed_object(&[row(1, 10)])])]),
                primary_keys: BTreeMap::from([(1, vec![vec!["id".into()]])]),
                cursors: BTreeMap::new(),
                max_records: 100,
                max_bytes: 16 * 1024 * 1024,
            },
            &mut NoopDeduplicationProgress,
        )
        .unwrap();
    assert_eq!(completion.incremental, BTreeMap::from([(1, vec![])]));
    assert!(accepted);
    assert_eq!(
        completion
            .objects
            .iter()
            .map(|object| object.records)
            .sum::<u64>(),
        2
    );
}

/// A repair window of an `append_deduped` stream merges into the committed view by the stream's own
/// rule: the larger `seq` (the cursor) wins, and on a tie the row of the window, extracted later,
/// wins. These rows carry `seq` as the cursor.
mod repair_window_merge {
    use super::*;
    use runnel_core::dedup::{CursorColumn, CursorType};

    fn deduped_destination() -> DestinationConfig {
        let mut destination = destination(DestinationFormat::Avro, WriteMode::AppendDeduped);
        destination.schema = json!({"type":"object","properties":{
            "id":{"type":"integer"},"seq":{"type":"integer"},"name":{"type":"string"}}});
        destination
    }

    fn sink(store: &Store) -> ConfiguredRecordSink<Store> {
        sink_of_attempt(store, "attempt")
    }

    /// A sink of the attempt `attempt`: every process stages under the names of its own attempt.
    fn sink_of_attempt(store: &Store, attempt: &str) -> ConfiguredRecordSink<Store> {
        ConfiguredRecordSink::new(
            store.clone(),
            &deduped_destination(),
            "conn".into(),
            "run".into(),
            attempt.into(),
            BatchLimits::run_default(),
        )
        .unwrap()
    }

    fn entry(id: i64, seq: i64, name: &str) -> Value {
        json!({"id":id,"seq":seq,"name":name,"_runnel_record_json":"{}"})
    }

    fn input(committed: Vec<Vec<u8>>) -> DeduplicationInput {
        DeduplicationInput {
            committed_objects: BTreeMap::from([(0, committed)]),
            primary_keys: BTreeMap::from([(0, vec![vec!["id".into()]])]),
            cursors: BTreeMap::from([(
                0,
                CursorColumn {
                    field: "seq".into(),
                    kind: CursorType::Integer,
                },
            )]),
            max_records: 1_000,
            max_bytes: 16 * 1024 * 1024,
        }
    }

    /// The committed view as the objects of an earlier run stage it.
    fn view(rows: &[Value]) -> Vec<Vec<u8>> {
        let store = Store::default();
        let mut earlier = deduped_destination();
        earlier.write_mode = WriteMode::Append;
        let mut plain = ConfiguredRecordSink::new(
            store.clone(),
            &earlier,
            "conn".into(),
            "earlier".into(),
            "attempt".into(),
            BatchLimits::run_default(),
        )
        .unwrap();
        plain.page(0, rows).unwrap();
        plain.finish().unwrap();
        let objects = store.0.lock().unwrap();
        objects.iter().map(|(_, bytes)| bytes.clone()).collect()
    }

    /// One window: the rows are buffered, merged into `committed`, and the merged objects returned
    /// as bytes (the committed view after the window) with the window's object paths.
    fn merge(
        writer: &mut ConfiguredRecordSink<Store>,
        store: &Store,
        window: &[Value],
        committed: Vec<Vec<u8>>,
    ) -> (Vec<Vec<u8>>, Vec<String>) {
        writer.page(0, window).unwrap();
        assert!(writer.repair_merges_window());
        let objects = writer
            .merge_repair_window(0, input(committed), &mut NoopDeduplicationProgress)
            .unwrap();
        let stored = store.0.lock().unwrap();
        let bytes = objects
            .iter()
            .map(|object| {
                stored
                    .iter()
                    .find(|(path, _)| path == &object.path)
                    .unwrap()
                    .1
                    .clone()
            })
            .collect();
        (
            bytes,
            objects.into_iter().map(|object| object.path).collect(),
        )
    }

    fn rows_by_id(view: &[Vec<u8>]) -> BTreeMap<i64, (i64, String)> {
        view.iter()
            .flat_map(|bytes| decode_avro_records(bytes, bytes.len(), 1_000).unwrap())
            .map(|row| {
                (
                    row["id"].as_i64().unwrap(),
                    (
                        row["seq"].as_i64().unwrap(),
                        row["name"].as_str().unwrap().to_owned(),
                    ),
                )
            })
            .collect()
    }

    #[test]
    fn a_later_extraction_of_the_same_cursor_replaces_the_stored_row() {
        let store = Store::default();
        let mut writer = sink(&store);
        let committed = view(&[entry(1, 5, "stored")]);
        let (merged, _) = merge(&mut writer, &store, &[entry(1, 5, "repaired")], committed);
        assert_eq!(
            rows_by_id(&merged),
            BTreeMap::from([(1, (5, "repaired".to_owned()))])
        );
    }

    #[test]
    fn a_stored_row_with_a_newer_cursor_stays() {
        let store = Store::default();
        let mut writer = sink(&store);
        let committed = view(&[entry(1, 9, "stored")]);
        let (merged, _) = merge(&mut writer, &store, &[entry(1, 5, "repaired")], committed);
        assert_eq!(
            rows_by_id(&merged),
            BTreeMap::from([(1, (9, "stored".to_owned()))])
        );
    }

    #[test]
    fn a_new_key_is_added_and_the_keys_the_window_does_not_hold_stay_unchanged() {
        let store = Store::default();
        let mut writer = sink(&store);
        let committed = view(&[entry(1, 5, "one"), entry(4, 7, "four")]);
        let (merged, _) = merge(&mut writer, &store, &[entry(3, 2, "three")], committed);
        assert_eq!(
            rows_by_id(&merged),
            BTreeMap::from([
                (1, (5, "one".to_owned())),
                (3, (2, "three".to_owned())),
                (4, (7, "four".to_owned())),
            ])
        );
    }

    #[test]
    fn two_rows_of_one_key_in_a_window_keep_the_greater_cursor_then_the_later_row() {
        let store = Store::default();
        let mut writer = sink(&store);
        let window = [
            entry(1, 3, "first"),
            entry(1, 3, "second"),
            entry(2, 8, "high"),
            entry(2, 4, "low"),
        ];
        let (merged, _) = merge(&mut writer, &store, &window, view(&[]));
        assert_eq!(
            rows_by_id(&merged),
            BTreeMap::from([(1, (3, "second".to_owned())), (2, (8, "high".to_owned()))])
        );
    }

    #[test]
    fn a_window_without_rows_writes_nothing_and_the_sink_ends_empty() {
        let store = Store::default();
        let mut writer = sink(&store);
        let objects = writer
            .merge_repair_window(
                0,
                input(view(&[entry(1, 5, "one")])),
                &mut NoopDeduplicationProgress,
            )
            .unwrap();
        assert!(objects.is_empty());
        let finished = writer.finish().unwrap();
        assert!(finished.objects.is_empty());
    }

    #[test]
    fn the_windows_of_one_run_stage_under_names_of_their_own() {
        let store = Store::default();
        let mut writer = sink(&store);
        let (first_view, first) = merge(&mut writer, &store, &[entry(1, 1, "a")], view(&[]));
        let (_, second) = merge(&mut writer, &store, &[entry(2, 1, "b")], first_view);
        assert!(first.iter().all(|path| !second.contains(path)));
        let finished = writer.finish().unwrap();
        assert!(finished.objects.is_empty());
    }

    #[test]
    fn a_range_resumed_after_a_crash_merges_the_next_window_into_what_the_first_committed() {
        let store = Store::default();
        let mut before_the_crash = sink(&store);
        let (after_first, _) = merge(
            &mut before_the_crash,
            &store,
            &[entry(1, 4, "first-window")],
            view(&[entry(9, 1, "untouched")]),
        );
        // The process is lost here: a new process, with an attempt of its own, resumes with the
        // view the first window committed. Its window stages beside the first one, not over it.
        drop(before_the_crash);
        let mut resumed = sink_of_attempt(&store, "attempt-after-the-crash");
        let (after_second, _) = merge(
            &mut resumed,
            &store,
            &[entry(2, 6, "second-window"), entry(1, 3, "older")],
            after_first,
        );
        assert_eq!(
            rows_by_id(&after_second),
            BTreeMap::from([
                (1, (4, "first-window".to_owned())),
                (2, (6, "second-window".to_owned())),
                (9, (1, "untouched".to_owned())),
            ])
        );
    }
}
