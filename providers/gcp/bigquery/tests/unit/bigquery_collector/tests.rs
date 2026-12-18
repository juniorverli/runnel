use super::*;
use crate::tests::RecordingStager;
use chrono::DateTime;

fn collector_config(layout: Option<&str>) -> crate::bigquery_planner::DestinationConfig {
    let mut value = serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"},"name":{"type":"string"}}
        }
    });
    if let Some(layout) = layout {
        value["record_layout"] = serde_json::json!(layout);
    }
    crate::bigquery_planner::DestinationConfig::parse(&value).unwrap()
}

fn one_stream(index: usize) -> Vec<SelectedStreamDescriptor> {
    vec![SelectedStreamDescriptor {
        source_index: index,
        stream_key: format!("[null,\"stream{index}\"]"),
        source_mode: runnel_core::commit::SourceSyncMode::FullRefresh,
        primary_key_paths: Vec::new(),
        cursor_field: None,
    }]
}

fn wide_row(id: usize) -> Value {
    serde_json::json!({"id": id, "name": "x".repeat(1024)})
}

fn collector_for<'a>(
    selected: Vec<SelectedStreamDescriptor>,
    limits: BigQueryStageLimits,
    stager: &RecordingStager,
) -> BigQueryRecordCollector<'a> {
    crate::tests::collector(
        collector_config(None),
        "run-1",
        DateTime::parse_from_rfc3339("2026-10-28T12:00:00Z")
            .unwrap()
            .to_utc(),
        selected,
        limits,
        Box::new(stager.clone()),
    )
    .unwrap()
}

const BIG: BigQueryStageLimits = BigQueryStageLimits {
    records: 1_000_000,
    bytes: 256 * 1024 * 1024,
};

#[test]
fn bigquery_record_collector_uses_validated_stream_selection_and_bounds_pages() {
    use runnel_core::{
        commit::{CursorCheckpoint, CursorIdentity, SourceSyncMode},
        execution::{RecordSink, SelectedStreamDescriptor},
    };

    let value = serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"}}
        }
    });
    let config = crate::bigquery_planner::DestinationConfig::parse(&value).unwrap();
    let selected = vec![SelectedStreamDescriptor {
        source_index: 4,
        stream_key: "[null,\"items\"]".into(),
        source_mode: SourceSyncMode::Incremental,
        primary_key_paths: vec![vec!["id".into()]],
        cursor_field: None,
    }];
    let extracted_at = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let limits = BigQueryStageLimits {
        records: 2,
        bytes: 4096,
    };
    let stager = RecordingStager::default();
    let mut collector = crate::tests::collector(
        config.clone(),
        "run-1",
        extracted_at,
        selected.clone(),
        limits,
        Box::new(stager.clone()),
    )
    .unwrap();
    collector.page(4, &[serde_json::json!({"id":1})]).unwrap();
    collector.page(4, &[serde_json::json!({"id":2})]).unwrap();
    collector.source_schema_observations(&BTreeMap::from([(
        4,
        runnel_core::execution::SourceSchemaObservation {
            examined: 1,
            matching: 1,
            mismatching: 0,
        },
    )]));
    collector.source_schema_observations(&BTreeMap::from([(
        4,
        runnel_core::execution::SourceSchemaObservation {
            examined: 3,
            matching: 2,
            mismatching: 1,
        },
    )]));
    collector.partition_states_evicted(4, 8);
    collector.partition_states_evicted(4, 5);
    assert_eq!(collector.page(9, &[]), Err(ExecutionError::Sink));
    let checkpoint = CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: 2,
        identity: CursorIdentity {
            manifest_version: "0.1.0".into(),
            manifest_sha256: "c".repeat(64),
            cursor_definition_sha256: "d".repeat(64),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        kind: runnel_core::commit::CursorStateKind::Datetime,
        value: serde_json::json!({"updated_at":"2026-09-29T11:00:00Z"}),
        previous: None,
    };
    let staged = collector
        .into_staged_run(&std::collections::BTreeMap::from([(4, checkpoint.clone())]))
        .unwrap();
    // The rows are in the staging table, not in the input.
    assert_eq!(staged.staged_records[&selected[0].stream_key], 2);
    let stream_inputs = staged.streams;
    assert_eq!(stream_inputs.len(), 1);
    assert_eq!(stream_inputs[0].source_mode, SourceSyncMode::Incremental);
    assert_eq!(stream_inputs[0].primary_keys, vec!["id"]);
    assert_eq!(stream_inputs[0].cursor_checkpoint, Some(checkpoint));
    assert!(stream_inputs[0].records.is_empty());
    assert_eq!(stream_inputs[0].partition_states_evicted, 13);
    assert_eq!(
        stream_inputs[0].source_schema_observation,
        Some(runnel_core::execution::SourceSchemaObservation {
            examined: 3,
            matching: 2,
            mismatching: 1
        })
    );
    let batches = stager.batches.borrow();
    assert_eq!(
        batches.len(),
        1,
        "both pages are one batch staged at the end"
    );
    assert_eq!(batches[0].0, 4);
    assert_eq!(batches[0].1.first_ordinal, 0);
    assert_eq!(batches[0].2.len(), 2);
    for (ordinal, source) in [serde_json::json!({"id":1}), serde_json::json!({"id":2})]
        .iter()
        .enumerate()
    {
        let metadata =
            crate::tests::output_metadata("run-1", &selected[0].stream_key, ordinal, extracted_at)
                .unwrap();
        assert_eq!(
            batches[0].2[ordinal],
            config
                .map_configured_record(source, &metadata, &["id"])
                .unwrap()
        );
    }

    let mut bounded = crate::tests::collector(
        config,
        "run-1",
        extracted_at,
        selected,
        BigQueryStageLimits {
            records: 1,
            bytes: 4096,
        },
        Box::new(RecordingStager::default()),
    )
    .unwrap();
    assert_eq!(
        bounded.page(
            4,
            &[serde_json::json!({"id":1}), serde_json::json!({"id":2})]
        ),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn bigquery_metadata_ordinals_are_stable_per_stream_when_pages_arrive_out_of_order() {
    use runnel_core::{
        commit::SourceSyncMode,
        execution::{RecordSink, SelectedStreamDescriptor},
    };

    let config = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"}}
        }
    }))
    .unwrap();
    let selected = vec![
        SelectedStreamDescriptor {
            source_index: 2,
            stream_key: "[null,\"first\"]".into(),
            source_mode: SourceSyncMode::FullRefresh,
            primary_key_paths: Vec::new(),
            cursor_field: None,
        },
        SelectedStreamDescriptor {
            source_index: 4,
            stream_key: "[null,\"second\"]".into(),
            source_mode: SourceSyncMode::FullRefresh,
            primary_key_paths: Vec::new(),
            cursor_field: None,
        },
    ];
    let extracted_at = DateTime::parse_from_rfc3339("2026-10-04T12:00:00Z")
        .unwrap()
        .to_utc();
    let stager = RecordingStager::default();
    let mut collector = crate::tests::collector(
        config.clone(),
        "run-concurrent",
        extracted_at,
        selected,
        BigQueryStageLimits {
            records: 4,
            bytes: 4096,
        },
        Box::new(stager.clone()),
    )
    .unwrap();

    // Model the later manifest stream completing first, then the earlier
    // stream's pages. Each stream's extraction position must remain local.
    collector.page(4, &[serde_json::json!({"id":41})]).unwrap();
    collector
        .page(
            2,
            &[serde_json::json!({"id":21}), serde_json::json!({"id":22})],
        )
        .unwrap();
    collector.page(4, &[serde_json::json!({"id":42})]).unwrap();
    let inputs = collector
        .into_staged_run(&std::collections::BTreeMap::new())
        .unwrap()
        .streams;
    assert_eq!(inputs.len(), 2);

    // Each stream's rows were staged in the order they arrived, numbered from its own 0.
    let batches = stager.batches.borrow();
    let mut raw_ids = Vec::new();
    for (input, index, first_id) in [(&inputs[0], 2, 21), (&inputs[1], 4, 41)] {
        let rows = batches
            .iter()
            .filter(|(stream, _, _)| *stream == index)
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1.first_ordinal, 0);
        assert_eq!(rows[0].2.len(), 2);
        for (ordinal, row) in rows[0].2.iter().enumerate() {
            let source = serde_json::json!({"id": first_id + ordinal});
            let expected = crate::tests::output_metadata(
                "run-concurrent",
                &input.stream_key,
                ordinal,
                extracted_at,
            )
            .unwrap();
            assert_eq!(
                row,
                &config
                    .map_configured_record(&source, &expected, &[])
                    .unwrap()
            );
        }
        raw_ids.push(rows[0].2[0].clone());
    }
    assert_ne!(raw_ids[0], raw_ids[1]);
}

#[test]
fn rows_are_staged_before_the_source_ends_and_retained_memory_does_not_grow_with_the_run() {
    // The same fixed-width rows, four times as many: staging keeps up with the source, so
    // the most the collector ever holds is the same, and it is staged before the source ends.
    let run = |rows: usize| {
        let stager = RecordingStager::default();
        let mut collector = collector_for(one_stream(2), BIG, &stager);
        for page in 0..rows / 100 {
            collector
                .page(
                    2,
                    &(0..100)
                        .map(|n| wide_row(page * 100 + n))
                        .collect::<Vec<_>>(),
                )
                .unwrap();
            assert!(collector.destination_buffer_metrics().buffered_bytes < STAGE_BUFFER_BYTES);
        }
        let staged_before_the_end = stager
            .batches
            .borrow()
            .iter()
            .map(|b| b.2.len())
            .sum::<usize>();
        let metrics = collector.destination_buffer_metrics();
        let finished = collector.into_staged_run(&BTreeMap::new()).unwrap();
        let staged_total = stager
            .batches
            .borrow()
            .iter()
            .map(|b| b.2.len())
            .sum::<usize>();
        assert_eq!(staged_total, rows);
        assert_eq!(
            finished.staged_records[&one_stream(2)[0].stream_key],
            rows as u64
        );
        assert!(finished.streams[0].records.is_empty());
        (
            staged_before_the_end,
            metrics.peak_buffered_bytes,
            stager.batches.borrow().len(),
        )
    };
    let (early_small, peak_small, batches_small) = run(5_000);
    let (early_large, peak_large, batches_large) = run(20_000);
    println!(
        "collector scaling (1 KiB rows): 5000 rows staged_before_end={early_small} peak_retained_estimate={peak_small}B batches={batches_small}; 20000 rows staged_before_end={early_large} peak_retained_estimate={peak_large}B batches={batches_large}"
    );
    assert!(early_small > 0 && early_large > early_small);
    assert_eq!(
        peak_small, peak_large,
        "peak retained must not scale with the run"
    );
    assert!(peak_large <= STAGE_BATCH_BYTES + 4096);
    assert!(batches_large >= 3 * batches_small);
}

#[test]
fn staged_batches_are_numbered_deterministically_and_contiguously() {
    let batches = |rows: usize| {
        let stager = RecordingStager::default();
        let mut collector = collector_for(one_stream(2), BIG, &stager);
        collector
            .page(2, &(0..rows).map(wide_row).collect::<Vec<_>>())
            .unwrap();
        collector.into_staged_run(&BTreeMap::new()).unwrap();
        stager.batches.borrow().clone()
    };
    let first = batches(3_000);
    let again = batches(3_000);
    assert_eq!(
        first, again,
        "a retried attempt restages the same rows under the same identity"
    );
    assert!(first.len() > 1);
    let mut next = 0;
    for (position, (_, batch, rows)) in first.iter().enumerate() {
        assert_eq!(batch.index, position as u64);
        assert_eq!(batch.first_ordinal, next);
        next += rows.len() as u64;
    }
    assert_eq!(next, 3_000);
}

#[test]
fn many_open_streams_share_one_bounded_stage_buffer() {
    let selected = (0..16).flat_map(one_stream).collect::<Vec<_>>();
    let stager = RecordingStager::default();
    let mut collector = collector_for(selected, BIG, &stager);
    // Pages of 16 streams interleave; none alone is big enough to be staged by size.
    for round in 0..200 {
        for index in 0..16 {
            collector.page(index, &[wide_row(round)]).unwrap();
            let metrics = collector.destination_buffer_metrics();
            assert!(metrics.buffered_bytes <= STAGE_BUFFER_BYTES);
            assert_eq!(metrics.limit_bytes, STAGE_BUFFER_BYTES);
        }
    }
    assert!(collector.destination_buffer_metrics().peak_buffered_bytes <= STAGE_BUFFER_BYTES);
    let finished = collector.into_staged_run(&BTreeMap::new()).unwrap();
    assert!(finished.staged_records.values().all(|count| *count == 200));
}

#[test]
fn a_failed_stage_releases_every_pending_row_and_keeps_the_error_kind() {
    for (error, expected) in [
        (BigQueryApiError::Cancelled, ExecutionError::Cancelled),
        (BigQueryApiError::Deadline, ExecutionError::Deadline),
        (
            BigQueryApiError::TableNotOwned,
            ExecutionError::Configuration,
        ),
        (BigQueryApiError::Transport, ExecutionError::Sink),
    ] {
        let stager = RecordingStager {
            fail_at: Some((1, error)),
            ..RecordingStager::default()
        };
        let mut collector = collector_for(
            one_stream(2).into_iter().chain(one_stream(4)).collect(),
            BIG,
            &stager,
        );
        collector.page(4, &[wide_row(0)]).unwrap();
        let failure = (0..10_000).find_map(|id| collector.page(2, &[wide_row(id)]).err());
        assert_eq!(failure, Some(expected));
        let metrics = collector.destination_buffer_metrics();
        assert_eq!(
            metrics.buffered_bytes, 0,
            "the other stream's rows are released too"
        );
        assert!(metrics.peak_buffered_bytes > 0);
        assert_eq!(
            stager.batches.borrow().len(),
            1,
            "nothing is staged for the failed call"
        );
    }
}

#[test]
fn dedup_modes_reject_records_without_a_primary_key_before_staging_them() {
    for write_mode in ["append_deduped", "overwrite_deduped"] {
        let value = serde_json::json!({
            "type": "bigquery",
            "project_id": "demo-project",
            "dataset_id": "analytics",
            "location": "US",
            "table_prefix": "runnel",
            "write_mode": write_mode,
            "schema": {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
            }
        });
        let config = crate::bigquery_planner::DestinationConfig::parse(&value).unwrap();
        let selected = vec![SelectedStreamDescriptor {
            source_index: 2,
            stream_key: r#"[null,"stream2"]"#.into(),
            source_mode: runnel_core::commit::SourceSyncMode::Incremental,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: None,
        }];
        for bad in [
            serde_json::json!({"name": "missing-id"}),
            serde_json::json!({"id": null, "name": "null-id"}),
        ] {
            let stager = RecordingStager::default();
            let mut collector = crate::tests::collector(
                config.clone(),
                "run-1",
                DateTime::parse_from_rfc3339("2026-10-28T12:00:00Z")
                    .unwrap()
                    .to_utc(),
                selected.clone(),
                BIG,
                Box::new(stager.clone()),
            )
            .unwrap();
            let err = collector
                .page(2, &[serde_json::json!({"id": 1, "name": "ok"}), bad])
                .unwrap_err();
            match err {
                ExecutionError::Mapping(mapping) => {
                    assert_eq!(mapping.code(), runnel_core::dedup::PRIMARY_KEY_MISSING_CODE);
                    assert_eq!(mapping.stream_index(), 2);
                    assert_eq!(mapping.record_index(), 1);
                    assert_eq!(mapping.path(), "/id");
                }
                other => panic!("expected Mapping error, got {other:?}"),
            }
            assert!(stager.batches.borrow().is_empty());
            assert_eq!(collector.destination_buffer_metrics().buffered_bytes, 0);
        }
    }
}

#[test]
fn a_row_larger_than_the_stage_buffer_is_refused_and_nothing_is_staged() {
    let stager = RecordingStager::default();
    let mut collector = collector_for(one_stream(2), BIG, &stager);
    let giant = serde_json::json!({"id": 1, "name": "x".repeat(STAGE_BUFFER_BYTES)});
    assert_eq!(collector.page(2, &[giant]), Err(ExecutionError::Budget));
    assert!(stager.batches.borrow().is_empty());
    assert_eq!(collector.destination_buffer_metrics().buffered_bytes, 0);
}

#[test]
fn the_run_quota_still_ends_a_run_that_staging_keeps_small() {
    let stager = RecordingStager::default();
    let mut collector = collector_for(
        one_stream(2),
        BigQueryStageLimits {
            records: 1_000,
            bytes: 256 * 1024 * 1024,
        },
        &stager,
    );
    let failure = (0..2_000).find_map(|id| collector.page(2, &[wide_row(id)]).err());
    assert_eq!(failure, Some(ExecutionError::Budget));
}
