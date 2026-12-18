//! Actual encoded files read by the date scan and rewritten by the resumable maintenance.
#![allow(dead_code, unused_imports)]
use runnel_core::{
    commit::*,
    date_partitioning::{self, PARTITION_COLUMN},
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
};
use runnel_formats::{
    BatchLimits, ConfiguredRecordSink, DateScanLimits, RepartitionMapping, RepartitionWriter,
    scan_visible_dates,
};
use serde_json::{Value, json};
use std::time::Duration;

#[allow(dead_code)]
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

#[path = "repartition_duckdb_qualification/mod.rs"]
mod duckdb_qualification;

struct FixtureProgress;
impl runnel_core::execution::DeduplicationProgress for FixtureProgress {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }
    fn bound_write_timeout(&mut self, timeout: Duration) -> Result<Duration, ExecutionError> {
        Ok(timeout)
    }
}

fn policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(300),
        Duration::from_secs(10),
    )
    .unwrap()
}

fn maintenance_plan(
    store: &mut Store,
    target: &runnel_core::ValidatedConfiguration,
) -> RepartitionPlan {
    maintenance_plan_at(store, target, 0)
}

fn maintenance_plan_at(
    store: &mut Store,
    target: &runnel_core::ValidatedConfiguration,
    index: usize,
) -> RepartitionPlan {
    let inputs = target.plan.manifest_inputs();
    let selected = target.plan.selected_stream_descriptors();
    let stream = selected
        .iter()
        .find(|stream| stream.source_index == index)
        .unwrap();
    plan_repartition_segmented(
        store,
        "conn",
        &stream.stream_key,
        &inputs.source_semantic_sha256,
        &inputs.pipeline_semantic_sha256,
        &inputs.destination_semantic_sha256,
        &target.destination_type,
        &target.plan.destination().unwrap().bucket,
        &target.plan.destination().unwrap().prefix,
        WriteMode::Append,
        target.plan.output_identity_of(index).unwrap().clone(),
        TIMEOUT,
    )
    .unwrap()
}

fn rewrite(
    store: &mut Store,
    target: &runnel_core::ValidatedConfiguration,
    plan: &RepartitionPlan,
    run_id: &str,
) -> Result<RepartitionOutcome, CommitError> {
    let source_document =
        read_schema_document(store, "conn", &plan.source_identity.schema, TIMEOUT)?
            .ok_or(CommitError::InvalidPreparedOutput)?;
    let selected = target.plan.selected_stream_descriptors();
    let index = selected
        .iter()
        .find(|stream| stream.stream_key == plan.stream)
        .unwrap()
        .source_index;
    let mapper = target.plan.mapper_of(index).unwrap();
    record_output_schema(
        store,
        "conn",
        &plan.target_identity,
        mapper.identity_document(),
        TIMEOUT,
    )?;
    let destination = target.plan.destination().unwrap();
    let mapping = RepartitionMapping::new(
        &source_document,
        &plan.source_identity,
        mapper.identity_document(),
        &plan.target_identity,
        destination.format,
        destination.date_partitioning.clone().unwrap(),
    )
    .map_err(|_| CommitError::InvalidPreparedOutput)?;
    let output = store.clone();
    let mut inputs = target.plan.manifest_inputs().clone();
    inputs.selected_streams = 1;
    inputs.selected_stream_names = vec![plan.stream.clone()];
    let binding = "c".repeat(64);
    run_repartition_resumable(
        store,
        plan,
        run_id,
        "rewrite",
        "worker",
        &|| at("2026-11-03T00:00:00Z"),
        &NeverCancelled,
        policy(),
        TIMEOUT,
        inputs,
        &binding,
        |control, plan, handle, mut position| {
            let mut writer = RepartitionWriter::new(
                mapping,
                output,
                destination,
                "conn".into(),
                run_id.into(),
                "rewrite".into(),
                BatchLimits {
                    records: 2,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
                8 * MAX_BYTES,
                index,
                32,
            )
            .and_then(|writer| writer.with_confirmed_output_objects(position.output_objects))
            .and_then(|writer| writer.with_boundary_object_limit(MAX_CONTINUATION_PAGE_OBJECTS))
            .map_err(|_| CommitError::InvalidPreparedOutput)?;
            let mut cursor = RepartitionCursor::new(plan)?;
            cursor.seek(position.next_input)?;
            while position.next_input < plan.source_object_count() {
                let batch = cursor.next_batch(control, TIMEOUT)?;
                if batch.is_empty() {
                    return Err(CommitError::InvalidPointer);
                }
                for object in batch {
                    let bytes = control.read_output(&object, MAX_BYTES, TIMEOUT)?;
                    let count = writer
                        .rewrite_object(&bytes, MAX_ROWS, &mut FixtureProgress)
                        .map_err(|_| CommitError::InvalidPreparedOutput)?;
                    assert_eq!(count as u64, object.records);
                    // Each input object is confirmed with the outputs it completed.
                    let objects = writer
                        .finish_input_object()
                        .map_err(|_| CommitError::InvalidPreparedOutput)?;
                    position.next_input += 1;
                    position.input_bytes += object.bytes;
                    position.input_records += object.records;
                    position.output_objects += objects.len() as u64;
                    confirm_repartition_input(
                        control,
                        handle,
                        position.clone(),
                        objects,
                        &|| at("2026-11-03T00:00:00Z"),
                        TIMEOUT,
                    )?;
                }
            }
            if !writer
                .finish()
                .map_err(|_| CommitError::InvalidPreparedOutput)?
                .objects
                .is_empty()
            {
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(())
        },
    )
}

fn strip_partition(rows: Vec<Value>) -> Vec<Value> {
    rows.into_iter()
        .map(|mut row| {
            row.as_object_mut().unwrap().remove(PARTITION_COLUMN);
            row
        })
        .collect()
}

#[test]
fn date_scan_reads_actual_committed_stream_write_mode_output() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut store = Store::new(&format!("mode-scan-{name}"));
        let mut project = Project::new("mode-scan", name, "append", false, true);
        project.pipeline["streams"][0]["write_mode"] = json!("append");
        let loaded = project.load().unwrap();
        let mapper = loaded.plan.mapper_of(0).unwrap();
        assert_eq!(
            mapper.identity_document()["stream_write_mode"]["mode"],
            "append"
        );
        run(
            &loaded,
            &mut store,
            "scan-source",
            "attempt",
            &mut Http::rows(vec![
                json!({"id":1,"revision":1,"modified":"2026-11-01T00:00:00Z"}),
                json!({"id":2,"revision":2,"modified":"2026-11-02T00:00:00Z"}),
            ]),
            &mut Time::new("2026-11-03T00:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let day = chrono::NaiveDate::from_ymd_opt(2026, 11, 2).unwrap();
        let mut selected = Vec::new();
        let metrics = scan_visible_dates(
            &mut store,
            "conn",
            STREAM,
            loaded.plan.output_identity_of(0).unwrap(),
            mapper.identity_document(),
            format,
            day,
            day,
            DateScanLimits {
                max_objects: 32,
                max_object_bytes: MAX_BYTES,
                max_input_bytes: 32 * MAX_BYTES as u64,
                max_records: 32,
                memory_bytes: 8 * MAX_BYTES,
            },
            TIMEOUT,
            |row| {
                selected.push(row);
                Ok(())
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(metrics.records_read, 2);
        assert_eq!(metrics.records_matched, 1);
        assert_eq!(selected[0]["id"], 2);
        assert_eq!(selected[0][PARTITION_COLUMN], "2026-11-02");
    }
}

#[test]
fn actual_files_repartition_twice_preserving_state_then_resume_incremental() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut store = Store::new(&format!("maintenance-{name}"));
        let mut project = Project::new("maintenance", name, "append", true, true);
        project
            .destination
            .as_object_mut()
            .unwrap()
            .remove("date_partitioning");
        let initial = project.load().unwrap();
        let rows = vec![
            json!({"id":1,"revision":1,"modified":"2026-11-01T00:30:00+02:00"}),
            json!({"id":2,"revision":2}),
            json!({"id":1,"revision":3,"modified":"2026-11-02T00:00:00Z"}),
            json!({"id":1,"revision":3,"modified":"2026-11-02T00:00:00Z"}),
        ];
        run(
            &initial,
            &mut store,
            "extract",
            "original",
            &mut Http::rows(rows),
            &mut Time::new("2026-10-31T23:59:59Z"),
            &NeverCancelled,
        )
        .unwrap();
        let before_rows = visible_rows(&mut store, format);
        assert_eq!(before_rows.len(), 4);
        let before = store.pointer();
        project.destination["date_partitioning"] =
            json!({"source_path":["modified"],"source_type":"date-time"});
        let target = project.load().unwrap();
        let plan = maintenance_plan(&mut store, &target);
        assert!(
            !rewrite(&mut store, &target, &plan, "maintenance-1")
                .unwrap()
                .reused
        );
        let after_rows = visible_rows(&mut store, format);
        assert_eq!(
            after_rows
                .iter()
                .map(|row| row[PARTITION_COLUMN].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["2026-10-31", "2026-10-31", "2026-11-02", "2026-11-02"]
        );
        let expected_selected = after_rows[2..].to_vec();
        assert_eq!(strip_partition(after_rows), before_rows);
        // The old extraction objects and this staged copy are physically present but
        // neither belongs to the replacement view.
        let visible = store.visible();
        let staged_bytes = store.output_bytes(&visible.objects[0]);
        store.clone().put("fixture/staging/conn/unpublished/attempt/stream=items/partition_date=2026-11-02/part-00000.avro", staged_bytes, TIMEOUT).unwrap();
        let limits = DateScanLimits {
            max_objects: 32,
            max_object_bytes: 16 * MAX_BYTES,
            max_input_bytes: 32 * MAX_BYTES as u64,
            max_records: 32,
            memory_bytes: 8 * MAX_BYTES,
        };
        let start = chrono::NaiveDate::from_ymd_opt(2026, 11, 2).unwrap();
        let mut selected = Vec::new();
        let metrics = scan_visible_dates(
            &mut store,
            "conn",
            STREAM,
            target.plan.output_identity_of(0).unwrap(),
            target.plan.mapper_of(0).unwrap().identity_document(),
            format,
            start,
            start,
            limits,
            TIMEOUT,
            |row| {
                selected.push(row);
                Ok(())
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(metrics.objects_read as usize, visible.objects.len());
        assert_eq!(metrics.records_read, 4);
        assert_eq!(metrics.records_matched, 2);
        assert_eq!(store.last_read_limit(), Some(limits.memory_bytes));
        assert_eq!(
            selected
                .iter()
                .map(|row| row["id"].clone())
                .collect::<Vec<_>>(),
            vec![json!(1), json!(1)]
        );
        assert_eq!(selected, expected_selected);
        assert!(visible.objects.len() > 1);
        let first_bytes = visible.objects[0].bytes;
        assert!(first_bytes > 1);
        let scan_with_limits = |store: &mut Store, limits| {
            scan_visible_dates(
                store,
                "conn",
                STREAM,
                target.plan.output_identity_of(0).unwrap(),
                target.plan.mapper_of(0).unwrap().identity_document(),
                format,
                start,
                start,
                limits,
                TIMEOUT,
                |_| Ok(()),
            )
        };
        let exact = DateScanLimits {
            max_objects: visible.objects.len() as u64,
            max_input_bytes: visible.objects.iter().map(|object| object.bytes).sum(),
            ..limits
        };
        assert_eq!(
            scan_with_limits(&mut store, exact)
                .unwrap()
                .unwrap()
                .objects_read,
            visible.objects.len() as u64
        );
        for (restricted, expected_reads) in [
            (
                DateScanLimits {
                    memory_bytes: (first_bytes - 1) as usize,
                    ..limits
                },
                0,
            ),
            (
                DateScanLimits {
                    max_objects: 1,
                    ..limits
                },
                1,
            ),
            (
                DateScanLimits {
                    max_input_bytes: first_bytes,
                    ..limits
                },
                1,
            ),
        ] {
            let before_reads = store.output_reads();
            assert_eq!(
                scan_with_limits(&mut store, restricted),
                Err(CommitError::InvalidPreparedOutput)
            );
            assert_eq!(store.output_reads() - before_reads, expected_reads);
        }
        let mut wrong_schema = target
            .plan
            .mapper_of(0)
            .unwrap()
            .identity_document()
            .clone();
        wrong_schema["unexpected"] = json!(true);
        assert!(
            scan_visible_dates(
                &mut store,
                "conn",
                STREAM,
                target.plan.output_identity_of(0).unwrap(),
                &wrong_schema,
                format,
                start,
                start,
                limits,
                TIMEOUT,
                |_| Ok(()),
            )
            .is_err()
        );
        store.fail_verification(true);
        assert!(
            scan_visible_dates(
                &mut store,
                "conn",
                STREAM,
                target.plan.output_identity_of(0).unwrap(),
                target.plan.mapper_of(0).unwrap().identity_document(),
                format,
                start,
                start,
                limits,
                TIMEOUT,
                |_| Ok(()),
            )
            .is_err()
        );
        store.fail_verification(false);
        let reference = &visible.objects[0];
        let original = store.replace_for_test(&reference.path, None).unwrap();
        assert!(
            scan_visible_dates(
                &mut store,
                "conn",
                STREAM,
                target.plan.output_identity_of(0).unwrap(),
                target.plan.mapper_of(0).unwrap().identity_document(),
                format,
                start,
                start,
                limits,
                TIMEOUT,
                |_| Ok(()),
            )
            .is_err()
        );
        let mut wrong_generation = original.clone();
        wrong_generation.generation += 1;
        store.replace_for_test(&reference.path, Some(wrong_generation));
        assert!(
            scan_visible_dates(
                &mut store,
                "conn",
                STREAM,
                target.plan.output_identity_of(0).unwrap(),
                target.plan.mapper_of(0).unwrap().identity_document(),
                format,
                start,
                start,
                limits,
                TIMEOUT,
                |_| Ok(()),
            )
            .is_err()
        );
        let mut corrupt = original.clone();
        corrupt.bytes.push(0);
        store.replace_for_test(&reference.path, Some(corrupt));
        assert!(
            scan_visible_dates(
                &mut store,
                "conn",
                STREAM,
                target.plan.output_identity_of(0).unwrap(),
                target.plan.mapper_of(0).unwrap().identity_document(),
                format,
                start,
                start,
                limits,
                TIMEOUT,
                |_| Ok(()),
            )
            .is_err()
        );
        store.replace_for_test(&reference.path, Some(original));
        assert!(
            scan_visible_dates(
                &mut store,
                "conn",
                STREAM,
                target.plan.output_identity_of(0).unwrap(),
                target.plan.mapper_of(0).unwrap().identity_document(),
                format,
                start,
                start,
                DateScanLimits {
                    max_records: 1,
                    ..limits
                },
                TIMEOUT,
                |_| Ok(()),
            )
            .is_err()
        );
        let after = store.pointer();
        assert_eq!(after.cursor_states, before.cursor_states);
        assert_eq!(after.metadata_generations, before.metadata_generations);
        assert_eq!(after.history, before.history);
        assert_eq!(after.continuations, before.continuations);
        assert_eq!(after.schema_version, POINTER_SCHEMA_VERSION_LOADED_AT);
        let object_count = store.object_count();
        assert!(
            rewrite(&mut store, &target, &plan, "maintenance-1")
                .unwrap()
                .reused
        );
        assert_eq!(store.object_count(), object_count);

        // A second policy uses the original stored extraction day for every absent path.
        project.destination["date_partitioning"]["source_path"] = json!(["another_date"]);
        let target = project.load().unwrap();
        let second_plan = maintenance_plan(&mut store, &target);
        rewrite(&mut store, &target, &second_plan, "maintenance-2").unwrap();
        let second = visible_rows(&mut store, format);
        assert!(
            second
                .iter()
                .all(|row| row[PARTITION_COLUMN] == "2026-10-31")
        );
        assert_eq!(strip_partition(second), before_rows);
        assert_eq!(store.pointer().cursor_states, before.cursor_states);
        assert_eq!(
            store.pointer().metadata_generations,
            before.metadata_generations
        );

        // A source execution with the target config can continue from the preserved cursor.
        run(
            &target,
            &mut store,
            "next-extract",
            "next",
            &mut Http::rows(vec![
                json!({"id":3,"revision":4,"another_date":"2026-11-04T00:00:00Z"}),
            ]),
            &mut Time::new("2026-11-04T12:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let final_rows = visible_rows(&mut store, format);
        assert_eq!(final_rows.len(), 5);
        assert_eq!(strip_partition(final_rows[..4].to_vec()), before_rows);
        assert_eq!(final_rows[4][PARTITION_COLUMN], "2026-11-04");
        assert_ne!(store.pointer().cursor_states, before.cursor_states);
        assert_eq!(
            store.pointer().schema_version,
            POINTER_SCHEMA_VERSION_LOADED_AT
        );
    }
}

#[test]
fn invalid_historical_date_fails_without_publishing_or_advancing_state() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut store = Store::new(name);
        let mut project = Project::new("invalid-historical", name, "append", true, true);
        project
            .destination
            .as_object_mut()
            .unwrap()
            .remove("date_partitioning");
        let initial = project.load().unwrap();
        run(
            &initial,
            &mut store,
            "extract",
            "original",
            &mut Http::rows(vec![json!({"id":1,"revision":1,"modified":null})]),
            &mut Time::new("2026-10-31T00:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let before = store.pointer();
        let before_rows = visible_rows(&mut store, format);
        project.destination["date_partitioning"] =
            json!({"source_path":["modified"],"source_type":"date-time"});
        let target = project.load().unwrap();
        let plan = maintenance_plan(&mut store, &target);
        assert!(rewrite(&mut store, &target, &plan, "invalid-rewrite").is_err());
        let after = store.pointer();
        assert_eq!(after.streams, before.streams);
        assert_eq!(after.cursor_states, before.cursor_states);
        assert_eq!(after.metadata_generations, before.metadata_generations);
        assert!(after.active_run.is_none());
        assert_eq!(
            read_run_manifest(&mut store, "conn", "invalid-rewrite", TIMEOUT)
                .unwrap()
                .status,
            TerminalStatus::Failed
        );
        assert_eq!(visible_rows(&mut store, format), before_rows);
    }
}

#[test]
fn one_stream_maintenance_preserves_other_streams_in_the_original_pipeline_selection() {
    for name in ["avro", "parquet"] {
        let mut store = Store::new(name);
        let mut project = Project::new("multiple-streams", name, "append", true, true);
        project
            .destination
            .as_object_mut()
            .unwrap()
            .remove("date_partitioning");
        let mut other = project.source["streams"][0].clone();
        other["name"] = json!("other");
        project.source["streams"]
            .as_array_mut()
            .unwrap()
            .push(other);
        project.pipeline["streams"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"other","sync_mode":"incremental"}));
        let initial = project.load().unwrap();
        let mut http = Http::rows(Vec::new());
        http.replies = std::collections::VecDeque::from([
            json!({"items":[{"id":1,"revision":1,"modified":"2026-11-01T00:00:00Z"}],"next":null}),
            json!({"items":[{"id":2,"revision":2,"modified":"2026-11-02T00:00:00Z"}],"next":null}),
        ]);
        run(
            &initial,
            &mut store,
            "extract",
            "original",
            &mut http,
            &mut Time::new("2026-10-31T00:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let before = store.pointer();
        assert_eq!(before.streams.len(), 2);
        project.destination["date_partitioning"] =
            json!({"source_path":["modified"],"source_type":"date-time"});
        let target = project.load().unwrap();
        assert_eq!(
            initial.report.pipeline_semantic_sha256,
            target.report.pipeline_semantic_sha256
        );
        let first = maintenance_plan_at(&mut store, &target, 0);
        rewrite(&mut store, &target, &first, "first-stream").unwrap();
        let after_first = store.pointer();
        let other_key = target.plan.selected_stream_descriptors()[1]
            .stream_key
            .clone();
        assert_eq!(after_first.streams[&other_key], before.streams[&other_key]);
        assert_eq!(after_first.cursor_states, before.cursor_states);
        assert_eq!(
            after_first.metadata_generations,
            before.metadata_generations
        );
        let second = maintenance_plan_at(&mut store, &target, 1);
        rewrite(&mut store, &target, &second, "second-stream").unwrap();
        let after_second = store.pointer();
        assert_eq!(
            after_second.streams[&first.stream],
            after_first.streams[&first.stream]
        );
        assert_eq!(
            after_second.streams[&other_key].identity,
            second.target_identity
        );
        assert_eq!(after_second.cursor_states, before.cursor_states);
        assert_eq!(
            after_second.metadata_generations,
            before.metadata_generations
        );
    }
}
