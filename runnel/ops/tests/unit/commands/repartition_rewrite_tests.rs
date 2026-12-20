//! Exercise the production CLI rewrite against the same in-memory ports as the format tests.
use super::{Limits, PlanFile, rewrite_resumable};
// The included format-test modules read these through `super::`.
#[allow(unused_imports)]
use runnel_core::{
    commit::*,
    date_partitioning::{self, PARTITION_COLUMN},
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
};
#[allow(unused_imports)]
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
#[allow(unused_imports)]
use serde_json::{Value, json};
use std::time::{Duration, Instant};

#[allow(dead_code)]
#[path = "../../../../../common/formats/tests/date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "../../../../../common/formats/tests/date_partitioning/execution.rs"]
mod execution;
use execution::{Http, Project, Time, run_parts};

#[test]
fn production_rewrite_preserves_visible_order_duplicates_and_extraction_state() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut store = Store::new(&format!("cli-repartition-{name}"));
        let mut project = Project::new("cli-rewrite", name, "append", true, true);
        project
            .destination
            .as_object_mut()
            .unwrap()
            .remove("date_partitioning");
        let initial = project.load().unwrap();
        let duplicate = json!({"id":1,"revision":1,"modified":"2026-11-01T02:00:00Z"});
        let rows = vec![
            duplicate.clone(),
            json!({"id":2,"revision":2,"modified":"2026-11-01T03:00:00Z"}),
            duplicate,
            json!({"id":3,"revision":3,"modified":"2026-11-01T04:00:00Z"}),
        ];
        run_parts(
            &initial,
            &mut store,
            ("extract", "original"),
            &mut Http::rows(rows),
            &mut Time::new("2026-10-31T23:59:59Z"),
            &NeverCancelled,
            2,
        )
        .unwrap();
        let original_rows = visible_rows(&mut store, format);
        assert_eq!(original_rows.len(), 4);
        assert_eq!(
            original_rows[0]["_runnel_record_json"],
            original_rows[2]["_runnel_record_json"]
        );
        let before = store.pointer();
        project.destination["date_partitioning"] =
            json!({"source_path":["modified"],"source_type":"date-time"});
        let target = project.load().unwrap();
        let destination = target.plan.destination().unwrap();
        let selected = target.plan.selected_stream_descriptors();
        let index = selected[0].source_index;
        let inputs = target.plan.manifest_inputs();
        let plan = plan_repartition_segmented(
            &mut store,
            "conn",
            &selected[0].stream_key,
            &inputs.source_semantic_sha256,
            &inputs.pipeline_semantic_sha256,
            &inputs.destination_semantic_sha256,
            &target.destination_type,
            &destination.bucket,
            &destination.prefix,
            WriteMode::Append,
            target.plan.output_identity_of(index).unwrap().clone(),
            TIMEOUT,
        )
        .unwrap();
        assert!(
            plan.source_object_count() >= 2,
            "fixture must span multiple committed objects"
        );
        let old_schema =
            read_schema_document(&mut store, "conn", &plan.source_identity.schema, TIMEOUT)
                .unwrap()
                .unwrap();
        let mapper = target.plan.mapper_of(index).unwrap();
        let mapping = runnel_formats::RepartitionMapping::new(
            &old_schema,
            &plan.source_identity,
            mapper.identity_document(),
            &plan.target_identity,
            format,
            destination.date_partitioning.clone().unwrap(),
        )
        .unwrap();
        let limits = Limits {
            max_objects: 32,
            max_object_bytes: MAX_BYTES,
            max_input_bytes: 4 * MAX_BYTES as u64,
            max_records: MAX_ROWS as u64,
            memory_bytes: 8 * MAX_BYTES,
            max_output_objects: 32,
            timeout_seconds: 300,
        };
        let file = PlanFile {
            version: 2,
            run_id: uuid::Uuid::new_v4().to_string(),
            limits,
            evidence: plan,
        };
        file.validate().unwrap();
        let binding = file.binding_sha256().unwrap();
        let mut maintenance_inputs = target.plan.manifest_inputs().clone();
        maintenance_inputs.selected_streams = 1;
        maintenance_inputs.selected_stream_names = vec![file.evidence.stream.clone()];
        let output_store = store.clone();
        let started = Instant::now();
        let policy = object_run_lease_policy(300).unwrap();
        let result = run_repartition_resumable(
            &mut store,
            &file.evidence,
            &file.run_id,
            "rewrite",
            "worker",
            &chrono::Utc::now,
            &NeverCancelled,
            policy,
            Duration::from_secs(60),
            maintenance_inputs,
            &binding,
            |control, evidence, handle, position| {
                rewrite_resumable(
                    control,
                    evidence,
                    handle,
                    position,
                    &target,
                    mapping,
                    output_store,
                    &file.limits,
                    &file.run_id,
                    "rewrite",
                    started,
                )?;
                Ok(())
            },
        )
        .unwrap();
        assert!(!result.reused);
        let after_rows = visible_rows(&mut store, format);
        assert!(
            after_rows
                .iter()
                .all(|row| row[PARTITION_COLUMN] == "2026-11-01")
        );
        let without_partition = after_rows
            .into_iter()
            .map(|mut row| {
                row.as_object_mut().unwrap().remove(PARTITION_COLUMN);
                row
            })
            .collect::<Vec<_>>();
        assert_eq!(
            without_partition, original_rows,
            "ordered physical rows and control columns changed"
        );
        let after = store.pointer();
        assert_eq!(after.cursor_states, before.cursor_states);
        assert_eq!(after.metadata_generations, before.metadata_generations);
        assert!(
            repartition_completed_resumable(
                &mut store,
                &file.evidence,
                &file.run_id,
                &binding,
                TIMEOUT
            )
            .unwrap()
        );
    }
}

#[test]
fn production_resumes_after_a_confirmed_input_in_both_formats() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        for fault in ["read", "put"] {
            let mut store = Store::new(&format!("cli-resume-{name}-{fault}"));
            let mut project = Project::new("cli-resume", name, "append", true, true);
            project
                .destination
                .as_object_mut()
                .unwrap()
                .remove("date_partitioning");
            let initial = project.load().unwrap();
            let duplicate = json!({"id":1,"revision":1,"modified":"2026-11-01T02:00:00Z"});
            let rows = vec![
                duplicate.clone(),
                json!({"id":2,"revision":2,"modified":"2026-11-02T03:00:00Z"}),
                duplicate,
                json!({"id":3,"revision":3,"modified":"2026-11-01T04:00:00Z"}),
            ];
            run_parts(
                &initial,
                &mut store,
                ("extract", "original"),
                &mut Http::rows(rows),
                &mut Time::new("2026-10-31T23:59:59Z"),
                &NeverCancelled,
                2,
            )
            .unwrap();
            let original_rows = visible_rows(&mut store, format);
            let before = store.pointer();
            project.destination["date_partitioning"] =
                json!({"source_path":["modified"],"source_type":"date-time"});
            let target = project.load().unwrap();
            let destination = target.plan.destination().unwrap();
            let selected = target.plan.selected_stream_descriptors();
            let index = selected[0].source_index;
            let inputs = target.plan.manifest_inputs();
            let evidence = plan_repartition_segmented(
                &mut store,
                "conn",
                &selected[0].stream_key,
                &inputs.source_semantic_sha256,
                &inputs.pipeline_semantic_sha256,
                &inputs.destination_semantic_sha256,
                &target.destination_type,
                &destination.bucket,
                &destination.prefix,
                WriteMode::Append,
                target.plan.output_identity_of(index).unwrap().clone(),
                TIMEOUT,
            )
            .unwrap();
            assert!(evidence.source_object_count() >= 2);
            let file = PlanFile {
                version: 2,
                run_id: uuid::Uuid::new_v4().to_string(),
                limits: Limits {
                    max_objects: 32,
                    max_object_bytes: MAX_BYTES,
                    max_input_bytes: 4 * MAX_BYTES as u64,
                    max_records: MAX_ROWS as u64,
                    memory_bytes: 8 * MAX_BYTES,
                    max_output_objects: 32,
                    timeout_seconds: 300,
                },
                evidence,
            };
            file.validate().unwrap();
            let binding = file.binding_sha256().unwrap();
            let plan_path =
                std::env::temp_dir().join(format!("runnel-resume-plan-{}", uuid::Uuid::new_v4()));
            super::super::repartition_plan_file::write_new(&plan_path, &file).unwrap();
            let restored: PlanFile = super::super::repartition_plan_file::read(&plan_path).unwrap();
            std::fs::remove_file(plan_path).unwrap();
            restored.validate().unwrap();
            assert_eq!(restored.binding_sha256().unwrap(), binding);
            let mut altered = file.limits.clone();
            altered.max_records -= 1;
            let altered_file = PlanFile {
                version: file.version,
                run_id: file.run_id.clone(),
                limits: altered,
                evidence: file.evidence.clone(),
            };
            assert_ne!(binding, altered_file.binding_sha256().unwrap());
            let attempt = |store: &mut Store, attempt_id: &str| {
                let old = read_schema_document(
                    store,
                    "conn",
                    &file.evidence.source_identity.schema,
                    TIMEOUT,
                )
                .unwrap()
                .unwrap();
                let mapper = target.plan.mapper_of(index).unwrap();
                let mapping = runnel_formats::RepartitionMapping::new(
                    &old,
                    &file.evidence.source_identity,
                    mapper.identity_document(),
                    &file.evidence.target_identity,
                    format,
                    destination.date_partitioning.clone().unwrap(),
                )
                .unwrap();
                let mut manifest_inputs = target.plan.manifest_inputs().clone();
                manifest_inputs.selected_streams = 1;
                manifest_inputs.selected_stream_names = vec![file.evidence.stream.clone()];
                let output_store = store.clone();
                run_repartition_resumable(
                    store,
                    &file.evidence,
                    &file.run_id,
                    attempt_id,
                    "worker",
                    &chrono::Utc::now,
                    &NeverCancelled,
                    object_run_lease_policy(300).unwrap(),
                    Duration::from_secs(60),
                    manifest_inputs,
                    &binding,
                    |control, evidence, handle, position| {
                        rewrite_resumable(
                            control,
                            evidence,
                            handle,
                            position,
                            &target,
                            mapping,
                            output_store,
                            &file.limits,
                            &file.run_id,
                            attempt_id,
                            Instant::now(),
                        )?;
                        Ok(())
                    },
                )
            };
            if fault == "read" {
                store.fail_output_read_after(1);
            } else {
                // The first input has two dates, so its two outputs are confirmed first.
                store.fail_output_put_after(2);
            }
            assert!(attempt(&mut store, "attempt-1").is_err());
            let interrupted = store.pointer();
            assert_eq!(interrupted.streams, before.streams);
            assert_eq!(interrupted.cursor_states, before.cursor_states);
            assert_eq!(
                interrupted.metadata_generations,
                before.metadata_generations
            );
            let reads_before_retry = store.output_reads();
            assert!(!attempt(&mut store, "attempt-2").unwrap().reused);
            assert_eq!(
                store.output_reads() - reads_before_retry,
                file.evidence.source_object_count() as usize - 1
            );
            let after = store.pointer();
            assert_eq!(after.cursor_states, before.cursor_states);
            assert_eq!(after.metadata_generations, before.metadata_generations);
            let visible = visible_rows(&mut store, format);
            assert_eq!(
                visible
                    .iter()
                    .map(|row| row[PARTITION_COLUMN].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["2026-11-01", "2026-11-02", "2026-11-01", "2026-11-01"]
            );
            let actual = visible
                .into_iter()
                .map(|mut row| {
                    row.as_object_mut().unwrap().remove(PARTITION_COLUMN);
                    row
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, original_rows);
            assert!(attempt(&mut store, "attempt-3").unwrap().reused);
        }
    }
}
