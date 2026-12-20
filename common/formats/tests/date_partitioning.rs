//! Date-partitioning contract fixtures and unchanged-default regressions.
//! Configured execution conformance lives in date_partition_routing.rs.
use apache_avro::Schema;
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use runnel_core::{
    commit::*,
    date_partitioning::{
        self, DateFieldKind, DatePartitionError, DatePartitionPolicy, PARTITION_COLUMN,
    },
    dedup::{CursorColumn, CursorType},
    execution::{DestinationFormat, ExecutionError},
    mapping::Mapper,
};
use runnel_formats::{deduplicate_ranked, merge_output_records};
use serde_json::json;
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;

fn policy() -> DatePartitionPolicy {
    DatePartitionPolicy::new(vec!["modified".into()], DateFieldKind::DateTime).unwrap()
}

fn formats() -> [(DestinationFormat, &'static str); 2] {
    [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ]
}

#[test]
fn absent_null_invalid_utc_boundaries_and_nested_paths_have_explicit_outcomes() {
    let context = context();
    let policy = policy();
    for (row, expected) in [
        (json!({}), Ok("2026-10-31")),
        (
            json!({"modified":"2026-11-01T00:30:00+02:00"}),
            Ok("2026-10-31"),
        ),
        (
            json!({"modified":"2026-10-31T23:30:00-02:00"}),
            Ok("2026-11-01"),
        ),
        (json!({"modified":"2024-02-29T00:00:00Z"}), Ok("2024-02-29")),
        (json!({"modified":null}), Err(DatePartitionError::Null)),
        (
            json!({"modified":"2026-02-29T00:00:00Z"}),
            Err(DatePartitionError::InvalidDate),
        ),
        (
            json!({"modified":"2026-10-31T12:00:00"}),
            Err(DatePartitionError::InvalidDate),
        ),
        (
            json!({"modified":"2026-10-31"}),
            Err(DatePartitionError::InvalidDate),
        ),
        (
            json!({"modified":"0000-01-01T00:00:00Z"}),
            Err(DatePartitionError::InvalidDate),
        ),
        (
            json!({"modified":1730000000}),
            Err(DatePartitionError::InvalidDate),
        ),
        (json!({"modified":{}}), Err(DatePartitionError::InvalidDate)),
        (
            json!({PARTITION_COLUMN:"2026-10-31"}),
            Err(DatePartitionError::ColumnCollision),
        ),
        (json!([]), Err(DatePartitionError::Container)),
    ] {
        assert_eq!(
            policy
                .partition(&row, &context)
                .map(|day| day.column_value()),
            expected.map(str::to_owned),
            "{row}"
        );
    }
    let date = DatePartitionPolicy::new(vec!["changed_on".into()], DateFieldKind::Date).unwrap();
    assert_eq!(
        date.partition(&json!({"changed_on":"2024-02-29"}), &context)
            .unwrap()
            .path_segment(),
        "partition_date=2024-02-29"
    );
    for bad in ["2026-02-29", "2024-02-29T00:00:00Z", "+10000-01-01"] {
        assert_eq!(
            date.partition(&json!({"changed_on":bad}), &context),
            Err(DatePartitionError::InvalidDate)
        );
    }
    let nested =
        DatePartitionPolicy::new(vec!["details".into(), "a/b~c".into()], DateFieldKind::Date)
            .unwrap();
    assert_eq!(
        nested
            .partition(&json!({"details":{"a/b~c":"2026-10-30"}}), &context)
            .unwrap()
            .column_value(),
        "2026-10-30"
    );
    for absent in [json!({}), json!({"details":{}})] {
        assert_eq!(
            nested.partition(&absent, &context).unwrap().column_value(),
            "2026-10-31"
        );
    }
    for container in [
        json!({"details":null}),
        json!({"details":[]}),
        json!({"details":"x"}),
    ] {
        assert_eq!(
            nested.partition(&container, &context),
            Err(DatePartitionError::Container)
        );
    }
    assert_eq!(
        DatePartitionPolicy::new(vec![], DateFieldKind::Date),
        Err(DatePartitionError::Configuration)
    );
    assert_eq!(
        DatePartitionPolicy::new(vec!["".into()], DateFieldKind::Date),
        Err(DatePartitionError::Configuration)
    );
    let mut invalid_context = context;
    invalid_context.generation_id = 0;
    assert_eq!(
        policy.partition(&json!({}), &invalid_context),
        Err(DatePartitionError::Context)
    );
}

fn inspect_date_schema(format: DestinationFormat, bytes: &[u8]) {
    match format {
        DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Avro => {
            let reader = apache_avro::Reader::new(bytes).unwrap();
            let Schema::Record(record) = reader.writer_schema() else {
                panic!("record schema");
            };
            let column = record
                .fields
                .iter()
                .find(|field| field.name == PARTITION_COLUMN)
                .unwrap();
            assert_eq!(column.schema, Schema::Date);
        }
        DestinationFormat::Parquet => {
            let builder =
                ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes)).unwrap();
            let column = builder.schema().field_with_name(PARTITION_COLUMN).unwrap();
            assert_eq!(column.data_type(), &DataType::Date32);
            assert!(!column.is_nullable());
        }
    }
}

#[test]
fn real_files_have_native_date_columns_matching_paths_and_reader_filters_rows() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("reader-{name}"));
        let mapper = Mapper::compile(&schema(true), name).unwrap();
        let policy = policy();
        let rows = mapped(
            &mapper,
            &policy,
            &[
                json!({"id":1}),
                json!({"id":2,"modified":"2026-10-31T23:30:00-02:00"}),
                json!({"id":3,"modified":"2026-11-01T00:30:00+02:00"}),
            ],
            &context(),
        )
        .unwrap();
        let now = context().extracted_at;
        let (generation, fence) = claim(&mut store, "reader", "attempt", now);
        let objects = stage(&store, format, "reader", "attempt", &mapper, &rows, true);
        assert_eq!(objects.len(), 2);
        for object in &objects {
            let bytes = store.output_bytes(object);
            inspect_date_schema(format, &bytes);
            for row in decode(format, &bytes) {
                assert_eq!(
                    object.path,
                    format!(
                        "fixture/_runnel/staging/conn/reader/attempt/stream=items/partition_date={}/part-00000.{name}",
                        row[PARTITION_COLUMN].as_str().unwrap()
                    )
                );
            }
        }
        commit_selected_streams(
            &mut store,
            vec![prepared(
                "reader",
                policy.output_identity(&mapper).unwrap(),
                WriteMode::Overwrite,
                generation,
                objects,
                None,
            )],
            "worker",
            fence,
            now,
            TIMEOUT,
        )
        .unwrap();
        // This selected reader scans every pointer-visible object and filters decoded
        // native dates. It makes no byte skipping or directory-pruning claim.
        let view = store.visible();
        let mut objects_read = 0;
        let selected: Vec<_> = view
            .objects
            .iter()
            .flat_map(|object| {
                objects_read += 1;
                decode(format, &store.output_bytes(object))
            })
            .filter(|row| row[PARTITION_COLUMN] == "2026-11-01")
            .map(|row| row["id"].clone())
            .collect();
        assert_eq!(selected, vec![json!(2)]);
        assert_eq!(objects_read, 2);
    }
}

#[test]
fn durable_retry_crosses_midnight_without_changing_partition_or_raw_identity() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("retry-{name}"));
        let policy = policy();
        let mapper = Mapper::compile_with_metadata(&schema(true), name).unwrap();
        let first = at("2026-10-31T23:59:59Z");
        let (_, fence) = claim(&mut store, "retry", "attempt-1", first);
        let (_, original) = reserve(&mut store, "retry", "attempt-1", fence, first);
        let map = |context: &runnel_core::mapping::RecordContext| {
            let day = policy.partition(&json!({"id":1}), context).unwrap();
            mapper
                .map_record_with_context(
                    0,
                    0,
                    &json!({"id":1,PARTITION_COLUMN:day.column_value()}),
                    context,
                    &[],
                )
                .unwrap()
        };
        let original_row = map(&original);
        let abandoned = stage(
            &store,
            format,
            "retry",
            "attempt-1",
            &mapper,
            std::slice::from_ref(&original_row),
            true,
        );
        // Object destinations retry only after expiry recovery, never through
        // the DuckDB-only release path. This is beyond the 30s lease + 1s skew.
        let later = at("2026-11-01T00:01:00Z");
        let recovered = recover_expired_run(&mut store, "conn", later, TIMEOUT)
            .unwrap()
            .unwrap();
        assert!(recovered.ended_by_expiry);
        assert!(store.pointer().streams.is_empty());
        assert!(store.pointer().cursor_states.is_empty());
        let (_, retry_fence) = claim(&mut store, "retry", "attempt-2", later);
        let (generation, retried) = reserve(&mut store, "retry", "attempt-2", retry_fence, later);
        assert_eq!(retried.extracted_at, original.extracted_at);
        assert_ne!(retried.attempt_id, original.attempt_id);
        let retried_row = map(&retried);
        assert_eq!(retried_row[PARTITION_COLUMN], "2026-10-31");
        assert_eq!(
            retried_row["_runnel_raw_id"],
            original_row["_runnel_raw_id"]
        );
        let identity = policy.output_identity(&mapper).unwrap();
        let objects = stage(
            &store,
            format,
            "retry",
            "attempt-2",
            &mapper,
            &[retried_row],
            true,
        );
        assert!(objects[0].path.contains("/attempt-2/"));
        let mut output = prepared(
            "retry",
            identity.clone(),
            WriteMode::Overwrite,
            generation,
            objects.clone(),
            None,
        );
        output.attempt_id = "attempt-2".into();
        commit_selected_streams(
            &mut store,
            vec![output],
            "worker",
            retry_fence,
            later,
            TIMEOUT,
        )
        .unwrap();
        assert_eq!(store.visible().objects, objects);
        assert_eq!(store.visible().identity, identity);
        assert!(store.contains(&abandoned[0].path));
        assert!(!store.visible().objects.contains(&abandoned[0]));
        let physical_retry = visible_rows(&mut store, format);
        let physical_original = decode(format, &store.output_bytes(&abandoned[0]));
        assert_eq!(physical_retry[0][PARTITION_COLUMN], "2026-10-31");
        assert_eq!(
            physical_retry[0]["_runnel_raw_id"],
            physical_original[0]["_runnel_raw_id"]
        );
        assert_eq!(
            physical_retry[0]["_runnel_raw_id"],
            original_row["_runnel_raw_id"]
        );
    }
}

#[test]
fn moved_keys_append_duplicates_but_global_dedup_keeps_winner_partition_and_old_fallback_day() {
    for (format, name) in formats() {
        for (mode, incremental) in [
            (WriteMode::Append, false),
            (WriteMode::Append, true),
            (WriteMode::AppendDeduped, false),
            (WriteMode::AppendDeduped, true),
        ] {
            let mut store = Store::new(&format!("moved-{name}-{mode:?}-incremental-{incremental}"));
            let mapper = Mapper::compile(&schema(true), name).unwrap();
            let policy = policy();
            let identity = policy.output_identity(&mapper).unwrap();
            let first = context().extracted_at;
            let initial = mapped(
                &mapper,
                &policy,
                &[
                    json!({"id":1,"revision":2,"modified":"2026-10-30T00:00:00Z"}),
                    json!({"id":2,"revision":1}),
                    json!({"id":3,"revision":5,"modified":"2026-10-29T00:00:00Z"}),
                ],
                &context(),
            )
            .unwrap();
            let (generation, fence) = claim(&mut store, "first", "attempt", first);
            let old = stage(&store, format, "first", "attempt", &mapper, &initial, true);
            commit_selected_streams(
                &mut store,
                vec![prepared(
                    "first",
                    identity.clone(),
                    WriteMode::Overwrite,
                    generation,
                    old.clone(),
                    None,
                )],
                "worker",
                fence,
                first,
                TIMEOUT,
            )
            .unwrap();
            let next = at("2026-11-01T01:00:00Z");
            let mut current_context = context();
            current_context.extracted_at = next;
            current_context.loaded_at = next;
            let new = mapped(
                &mapper,
                &policy,
                &[
                    json!({"id":1,"revision":3,"modified":"2026-11-01T00:00:00Z"}),
                    json!({"id":3,"revision":4,"modified":"2026-11-02T00:00:00Z"}),
                ],
                &current_context,
            )
            .unwrap();
            let cursor = CursorColumn {
                field: "revision".into(),
                kind: CursorType::Integer,
            };
            let rows = if mode == WriteMode::AppendDeduped {
                let committed: Vec<_> = store
                    .visible()
                    .objects
                    .iter()
                    .map(|object| store.output_bytes(object))
                    .collect();
                merge_output_records(
                    format,
                    mapper.format_schema(),
                    &committed,
                    new,
                    &[vec!["id".into()]],
                    Some(&cursor),
                    MAX_ROWS,
                    MAX_BYTES,
                )
                .unwrap()
            } else {
                new
            };
            let (generation, fence) = claim(&mut store, "second", "attempt", next);
            let objects = stage(&store, format, "second", "attempt", &mapper, &rows, true);
            commit_selected_streams(
                &mut store,
                vec![prepared(
                    "second",
                    identity,
                    mode,
                    generation,
                    objects,
                    incremental.then_some(5),
                )],
                "worker",
                fence,
                next,
                TIMEOUT,
            )
            .unwrap();
            let rows = visible_rows(&mut store, format);
            if incremental {
                assert_eq!(store.pointer().cursor_states[STREAM].value, json!(5));
            } else {
                assert!(!store.pointer().cursor_states.contains_key(STREAM));
            }
            if mode == WriteMode::Append {
                assert_eq!(rows.len(), 5);
                assert_eq!(rows.iter().filter(|row| row["id"] == 1).count(), 2);
                assert!(store.visible().objects.contains(&old[0]));
            } else {
                assert_eq!(rows.len(), 3);
                for (id, day) in [(1, "2026-11-01"), (2, "2026-10-31"), (3, "2026-10-29")] {
                    assert_eq!(
                        rows.iter().find(|row| row["id"] == id).unwrap()[PARTITION_COLUMN],
                        day
                    );
                }
                assert!(
                    store
                        .visible()
                        .objects
                        .iter()
                        .all(|object| !old.contains(object))
                );
                assert!(
                    store
                        .visible()
                        .objects
                        .iter()
                        .all(|object| !object.path.contains("partition_date=2026-10-30/"))
                );
            }
            assert!(old.iter().all(|object| store.contains(&object.path)));
        }
    }
}

#[test]
fn full_refresh_overwrite_replaces_all_dates_and_overwrite_dedup_uses_shared_rank() {
    for (format, name) in formats() {
        for mode in [WriteMode::Overwrite, WriteMode::OverwriteDeduped] {
            let mut store = Store::new(&format!("overwrite-{name}-{mode:?}"));
            let mapper = Mapper::compile(&schema(true), name).unwrap();
            let policy = policy();
            let identity = policy.output_identity(&mapper).unwrap();
            let now = context().extracted_at;
            let initial = mapped(
                &mapper,
                &policy,
                &[
                    json!({"id":1,"modified":"2026-10-29T00:00:00Z"}),
                    json!({"id":2}),
                ],
                &context(),
            )
            .unwrap();
            let (generation, fence) = claim(&mut store, "old", "attempt", now);
            let old = stage(&store, format, "old", "attempt", &mapper, &initial, true);
            commit_selected_streams(
                &mut store,
                vec![prepared(
                    "old",
                    identity.clone(),
                    WriteMode::Overwrite,
                    generation,
                    old.clone(),
                    None,
                )],
                "worker",
                fence,
                now,
                TIMEOUT,
            )
            .unwrap();
            let new = mapped(
                &mapper,
                &policy,
                &[
                    json!({"id":3,"revision":3,"modified":"2026-11-01T00:00:00Z"}),
                    json!({"id":3,"revision":2,"modified":"2026-10-28T00:00:00Z"}),
                ],
                &context(),
            )
            .unwrap();
            let rows = if mode == WriteMode::OverwriteDeduped {
                deduplicate_ranked(
                    new.into_iter().map(|row| (row, true)),
                    &[vec!["id".into()]],
                    Some(&CursorColumn {
                        field: "revision".into(),
                        kind: CursorType::Integer,
                    }),
                    MAX_ROWS,
                    MAX_BYTES,
                )
                .unwrap()
            } else {
                new
            };
            let (generation, fence) = claim(&mut store, "refresh", "attempt", now);
            let objects = stage(&store, format, "refresh", "attempt", &mapper, &rows, true);
            commit_selected_streams(
                &mut store,
                vec![prepared(
                    "refresh",
                    identity,
                    mode,
                    generation,
                    objects.clone(),
                    None,
                )],
                "worker",
                fence,
                now,
                TIMEOUT,
            )
            .unwrap();
            assert_eq!(store.visible().objects, objects);
            let rows = visible_rows(&mut store, format);
            assert!(rows.iter().all(|row| row["id"] == 3));
            assert_eq!(
                rows.len(),
                if mode == WriteMode::OverwriteDeduped {
                    1
                } else {
                    2
                }
            );
            if mode == WriteMode::OverwriteDeduped {
                assert_eq!(rows[0][PARTITION_COLUMN], "2026-11-01");
            }
            assert!(old.iter().all(|object| store.contains(&object.path)));
        }
    }
}

#[test]
fn identity_migration_rejects_append_and_allows_explicit_full_refresh_replacement() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("migration-{name}"));
        let default_mapper = Mapper::compile(&schema(false), name).unwrap();
        let mapper = Mapper::compile(&schema(true), name).unwrap();
        let policy = policy();
        let new_identity = policy.output_identity(&mapper).unwrap();
        assert_ne!(new_identity, default_mapper.identity());
        assert_ne!(new_identity, mapper.identity());
        assert_eq!(new_identity.format, default_mapper.identity().format);
        record_output_schema(
            &mut store,
            "conn",
            &default_mapper.identity(),
            default_mapper.identity_document(),
            TIMEOUT,
        )
        .unwrap();
        record_output_schema(
            &mut store,
            "conn",
            &new_identity,
            &policy.identity_document(&mapper),
            TIMEOUT,
        )
        .unwrap();
        assert!(
            !evolution_allowed(
                &mut store,
                "conn",
                &default_mapper.identity(),
                &new_identity,
                TIMEOUT
            )
            .unwrap()
        );
        for changed in [
            DatePartitionPolicy::new(vec!["other".into()], DateFieldKind::DateTime).unwrap(),
            DatePartitionPolicy::new(vec!["modified".into()], DateFieldKind::Date).unwrap(),
        ] {
            assert_ne!(changed.output_identity(&mapper).unwrap(), new_identity);
        }
        let now = context().extracted_at;
        let (generation, fence) = claim(&mut store, "default", "attempt", now);
        let original = default_mapper.map_record(0, 0, &json!({"id":1})).unwrap();
        let old = stage(
            &store,
            format,
            "default",
            "attempt",
            &default_mapper,
            &[original],
            false,
        );
        assert_eq!(
            old[0].path,
            format!("fixture/_runnel/staging/conn/default/attempt/stream-00000/part-00000.{name}")
        );
        commit_selected_streams(
            &mut store,
            vec![prepared(
                "default",
                default_mapper.identity(),
                WriteMode::Overwrite,
                generation,
                old.clone(),
                None,
            )],
            "worker",
            fence,
            now,
            TIMEOUT,
        )
        .unwrap();
        let count = store.object_count();
        for mode in [WriteMode::Append, WriteMode::AppendDeduped] {
            assert_eq!(
                preflight_full_refresh(&mut store, "conn", STREAM, &new_identity, mode, TIMEOUT),
                Err(CommitError::AppendIdentityMismatch)
            );
        }
        assert_eq!(store.object_count(), count);
        preflight_full_refresh(
            &mut store,
            "conn",
            STREAM,
            &new_identity,
            WriteMode::Overwrite,
            TIMEOUT,
        )
        .unwrap();
        let (generation, fence) = claim(&mut store, "migration", "attempt", now);
        let rows = mapped(&mapper, &policy, &[json!({"id":2})], &context()).unwrap();
        let objects = stage(&store, format, "migration", "attempt", &mapper, &rows, true);
        commit_selected_streams(
            &mut store,
            vec![prepared(
                "migration",
                new_identity.clone(),
                WriteMode::Overwrite,
                generation,
                objects,
                None,
            )],
            "worker",
            fence,
            now,
            TIMEOUT,
        )
        .unwrap();
        assert_eq!(store.visible().identity, new_identity);
        assert_eq!(visible_rows(&mut store, format)[0]["id"], 2);
        assert!(store.contains(&old[0].path));
        let changed =
            DatePartitionPolicy::new(vec!["other".into()], DateFieldKind::DateTime).unwrap();
        let changed_identity = changed.output_identity(&mapper).unwrap();
        record_output_schema(
            &mut store,
            "conn",
            &changed_identity,
            &changed.identity_document(&mapper),
            TIMEOUT,
        )
        .unwrap();
        for target in [changed_identity, default_mapper.identity()] {
            assert_eq!(
                preflight_full_refresh(
                    &mut store,
                    "conn",
                    STREAM,
                    &target,
                    WriteMode::Append,
                    TIMEOUT
                ),
                Err(CommitError::AppendIdentityMismatch)
            );
        }
    }
}

#[test]
fn invalid_input_and_failed_verification_keep_visible_rows_and_cursor_authoritative() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("failure-{name}"));
        let mapper = Mapper::compile(&schema(true), name).unwrap();
        let policy = policy();
        let identity = policy.output_identity(&mapper).unwrap();
        let now = context().extracted_at;
        let (generation, fence) = claim(&mut store, "first", "attempt", now);
        let rows = mapped(&mapper, &policy, &[json!({"id":1})], &context()).unwrap();
        let objects = stage(&store, format, "first", "attempt", &mapper, &rows, true);
        commit_selected_streams(
            &mut store,
            vec![prepared(
                "first",
                identity.clone(),
                WriteMode::Append,
                generation,
                objects,
                Some(1),
            )],
            "worker",
            fence,
            now,
            TIMEOUT,
        )
        .unwrap();
        let before = store.pointer();
        let count = store.object_count();
        assert_eq!(
            mapped(
                &mapper,
                &policy,
                &[json!({"id":2}), json!({"id":3,"modified":null})],
                &context()
            ),
            Err(DatePartitionError::Null)
        );
        assert_eq!(store.object_count(), count);
        let (generation, fence) = claim(&mut store, "second", "attempt", now);
        let rows = mapped(&mapper, &policy, &[json!({"id":2})], &context()).unwrap();
        let objects = stage(&store, format, "second", "attempt", &mapper, &rows, true);
        let output = prepared(
            "second",
            identity,
            WriteMode::Append,
            generation,
            objects,
            Some(2),
        );
        let mut unsupported = output.clone();
        unsupported.mode = WriteMode::Overwrite;
        assert_eq!(
            commit_selected_streams(&mut store, vec![unsupported], "worker", fence, now, TIMEOUT),
            Err(CommitError::IncrementalRequiresAppend)
        );
        store.fail_verification(true);
        assert_eq!(
            commit_selected_streams(&mut store, vec![output], "worker", fence, now, TIMEOUT),
            Err(CommitError::StoreFailure)
        );
        store.fail_verification(false);
        assert_eq!(store.pointer().streams, before.streams);
        assert_eq!(store.pointer().cursor_states, before.cursor_states);
        assert_eq!(visible_rows(&mut store, format).len(), 1);
        assert_eq!(visible_rows(&mut store, format)[0]["id"], 1);
        assert!(matches!(
            merge_output_records(
                format,
                mapper.format_schema(),
                &[],
                vec![json!({"id":1}), json!({"id":2})],
                &[vec!["id".into()]],
                None,
                1,
                MAX_BYTES
            ),
            Err(ExecutionError::Budget)
        ));
    }
}

#[test]
fn date_configuration_is_explicit_and_default_mapping_is_unchanged() {
    assert!(runnel_core::destinations::OBJECT_DESTINATION_FIELDS.contains(&"date_partitioning"));
    for (_, name) in formats() {
        let mapper = Mapper::compile(&schema(false), name).unwrap();
        assert!(
            mapper.format_schema()["properties"]
                .get(PARTITION_COLUMN)
                .is_none()
        );
        assert!(
            mapper
                .identity_document()
                .get("date_partitioning")
                .is_none()
        );
        // Pinned over this literal fixture schema; format identity is unchanged while schema
        // identity reflects the simplified mapper identity document. The schema digest changed
        // with output contract version 3, because the mapping policy it hashes is now
        // `runnel-output-mapping-v10` and names `_runnel_record_json`; the format digest hashes
        // only the format name.
        assert_eq!(
            mapper.identity().schema,
            "0f1c6d517971f7da2e527d1417af0f65ad52d8e0a326e0d4d2e994828bca462e"
        );
        assert_eq!(
            mapper.identity().format,
            match name {
                "avro" => "87546002d52cbaeb977609fa0f47d859fc24300f1b27f68bfdbd1dde055fd858",
                "parquet" => "e54a1a226ca751b5f60b214c42af08fbf552aa84fe62f1f1fdf6ce94ed564dbd",
                _ => unreachable!(),
            }
        );
    }
}
