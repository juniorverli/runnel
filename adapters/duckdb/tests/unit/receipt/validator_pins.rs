use super::*;
use runnel_core::commit::{
    CURSOR_STATE_SCHEMA_VERSION, CursorIdentity, CursorStateKind, MANIFEST_INPUTS_SCHEMA_VERSION,
    POINTER_SCHEMA_VERSION, WriteMode,
};
use runnel_core::execution::MemoryMetrics;
use runnel_core::mapping::OutputIdentity;

const PIPELINE: &str = "conn-1";
const RUN: &str = "run-1";
const ATTEMPT: &str = "attempt-1";

// Literals captured from the code before the validators moved; the adapters must keep producing them.
const PINNED_RECORD_JSON: &str = r##"{"memory_estimate":{"limit_bytes":1048576,"peak_bytes":4096,"waits":0,"wait_micros":0,"forced_admissions":0,"rejections":0,"streamed_pages":0,"selected_pages":0,"buffered_pages":0},"schema_version":1,"pipeline_id":"conn-1","run_id":"run-1","attempt_id":"attempt-1","destination_identity":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee","created_at":"2026-11-01T10:00:00Z","finished_at":"2026-11-01T10:05:00Z","manifest_inputs":{"schema_version":1,"source_sha256":"1111111111111111111111111111111111111111111111111111111111111111","source_semantic_sha256":"2222222222222222222222222222222222222222222222222222222222222222","pipeline_sha256":"3333333333333333333333333333333333333333333333333333333333333333","pipeline_semantic_sha256":"4444444444444444444444444444444444444444444444444444444444444444","destination_sha256":"5555555555555555555555555555555555555555555555555555555555555555","destination_semantic_sha256":"6666666666666666666666666666666666666666666666666666666666666666","source_type":null,"destination_type":"duckdb","destination_bucket":"","selected_streams":2,"selected_stream_names":["orders","customers"],"runtime_execution_id":"jobs/runnel-1/executions/run-1"},"cursor_boundaries":{"orders":"7777777777777777777777777777777777777777777777777777777777777777"},"resolved_secret_versions":{},"outputs":[{"stream":"orders","identity":{"schema":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","format":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},"target":{"project":"local","dataset":"raw","table":"orders"},"mode":"append","source_mode":"incremental","records":3},{"stream":"customers","identity":{"schema":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","format":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"},"target":{"project":"local","dataset":"raw","table":"customers"},"mode":"overwrite","source_mode":"full_refresh","records":2}],"cursor_states":{"orders":{"schema_version":2,"kind":"datetime","identity":{"manifest_version":"1","manifest_sha256":"8888888888888888888888888888888888888888888888888888888888888888","cursor_definition_sha256":"9999999999999999999999999999999999999999999999999999999999999999"},"sync_mode":"incremental","value":"2026-11-01T10:00:00Z"}},"total_records":5,"windows_remaining":true,"partition_states_evicted":3}"##;
const PINNED_RECORD_SHA256: &str =
    "f0865d6c353c968d7681169607815634c3c3c082d3e5e33cbb9faf8a531d4c4c";
const PINNED_MANIFEST_JSON: &str = r##"{"schema_version":1,"pipeline_id":"conn-1","run_id":"run-1","attempt_id":"attempt-1","status":"succeeded","created_at":"2026-11-01T10:00:00Z","finished_at":"2026-11-01T10:05:00Z","configuration":{"schema_version":1,"source_sha256":"1111111111111111111111111111111111111111111111111111111111111111","source_semantic_sha256":"2222222222222222222222222222222222222222222222222222222222222222","pipeline_sha256":"3333333333333333333333333333333333333333333333333333333333333333","pipeline_semantic_sha256":"4444444444444444444444444444444444444444444444444444444444444444","destination_sha256":"5555555555555555555555555555555555555555555555555555555555555555","destination_semantic_sha256":"6666666666666666666666666666666666666666666666666666666666666666","source_type":null,"destination_type":"duckdb","destination_bucket":"","selected_streams":2,"selected_stream_names":["orders","customers"],"runtime_execution_id":"jobs/runnel-1/executions/run-1"},"counts":{"records":5,"output_objects":0,"output_tables":2},"outputs":[],"external_outputs":[{"stream":"orders","identity":{"schema":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","format":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},"target":{"project":"local","dataset":"raw","table":"orders"},"mode":"append","source_mode":"incremental","records":3},{"stream":"customers","identity":{"schema":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","format":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"},"target":{"project":"local","dataset":"raw","table":"customers"},"mode":"overwrite","source_mode":"full_refresh","records":2}],"cursor_boundaries":{"orders":"7777777777777777777777777777777777777777777777777777777777777777"},"safe_error_code":null,"memory_estimate":{"limit_bytes":1048576,"peak_bytes":4096,"waits":0,"wait_micros":0,"forced_admissions":0,"rejections":0,"streamed_pages":0,"selected_pages":0,"buffered_pages":0},"windows_remaining":true,"partition_states_evicted":3}"##;
const PINNED_STATUS_DEBUG: &str = r##"TerminalRunStatus { status: Succeeded, attempt_id: "attempt-1", created_at: 2026-11-01T10:00:00Z, finished_at: 2026-11-01T10:05:00Z, destination_bucket: "", destination_type: "duckdb", runtime_execution_id: Some("jobs/runnel-1/executions/run-1"), safe_error_code: None, http_error: None, memory_estimate: Some(MemoryMetrics { limit_bytes: 1048576, peak_bytes: 4096, waits: 0, wait_micros: 0, forced_admissions: 0, rejections: 0, streamed_pages: 0, skipped_read_ahead: 0, selected_pages: 0, buffered_pages: 0 }) }"##;

fn digest(fill: char) -> String {
    fill.to_string().repeat(64)
}

fn record_path(attempt: &str) -> String {
    format!("{DUCKDB_COMMIT_PREFIX}/{PIPELINE}/{RUN}/{attempt}.json")
}

/// One incremental stream (`orders`, append, with a cursor) and one full-refresh
/// stream (`customers`, overwrite), so every rule has a case to bite on.
fn fixed_record() -> DuckDbCommitRecord {
    let outputs = vec![
        ExternalCommittedOutput {
            stream: "orders".into(),
            identity: OutputIdentity {
                schema: digest('a'),
                format: digest('b'),
            },
            target: ExternalTableRef {
                project: "local".into(),
                dataset: "raw".into(),
                table: "orders".into(),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            records: 3,
            evolution: None,
        },
        ExternalCommittedOutput {
            stream: "customers".into(),
            identity: OutputIdentity {
                schema: digest('c'),
                format: digest('d'),
            },
            target: ExternalTableRef {
                project: "local".into(),
                dataset: "raw".into(),
                table: "customers".into(),
            },
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            records: 2,
            evolution: None,
        },
    ];
    let cursor = CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind: CursorStateKind::Datetime,
        identity: CursorIdentity {
            manifest_version: "1".into(),
            manifest_sha256: digest('8'),
            cursor_definition_sha256: digest('9'),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        value: serde_json::json!("2026-11-01T10:00:00Z"),
        previous: None,
    };
    DuckDbCommitRecord {
        memory_estimate: Some(MemoryMetrics {
            limit_bytes: 1 << 20,
            peak_bytes: 4096,
            ..Default::default()
        }),
        source_schema_observations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: PIPELINE.into(),
        run_id: RUN.into(),
        attempt_id: ATTEMPT.into(),
        destination_identity: digest('e'),
        created_at: "2026-11-01T10:00:00Z".parse().unwrap(),
        finished_at: "2026-11-01T10:05:00Z".parse().unwrap(),
        manifest_inputs: ManifestInputs {
            schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256: digest('1'),
            source_semantic_sha256: digest('2'),
            pipeline_sha256: digest('3'),
            pipeline_semantic_sha256: digest('4'),
            destination_sha256: digest('5'),
            destination_semantic_sha256: digest('6'),
            source_type: None,
            destination_type: crate::DESTINATION_TYPE.into(),
            destination_bucket: String::new(),
            selected_streams: 2,
            selected_stream_names: vec!["orders".into(), "customers".into()],
            runtime_execution_id: Some("jobs/runnel-1/executions/run-1".into()),
        },
        cursor_boundaries: BTreeMap::from([("orders".to_owned(), digest('7'))]),
        resolved_secret_versions: BTreeMap::new(),
        outputs,
        cursor_states: BTreeMap::from([("orders".to_owned(), cursor)]),
        total_records: 5,
        windows_remaining: true,
        partition_states_evicted: 3,
    }
}

fn register_destination() {
    crate::config::register().unwrap();
}

/// Rename the incremental stream everywhere it is named, so only the key rule can fail.
fn rename_orders(record: &mut DuckDbCommitRecord, to: &str) {
    for output in record
        .outputs
        .iter_mut()
        .filter(|output| output.stream == "orders")
    {
        output.stream = to.to_owned();
    }
    for name in record
        .manifest_inputs
        .selected_stream_names
        .iter_mut()
        .filter(|name| *name == "orders")
    {
        *name = to.to_owned();
    }
    if let Some(boundary) = record.cursor_boundaries.remove("orders") {
        record.cursor_boundaries.insert(to.to_owned(), boundary);
    }
    if let Some(state) = record.cursor_states.remove("orders") {
        record.cursor_states.insert(to.to_owned(), state);
    }
}

#[test]
fn duckdb_terminal_projection_is_pinned() {
    register_destination();
    let record = fixed_record();
    let bytes = serde_json::to_vec(&record).unwrap();
    let reference = object_ref(&record_path(ATTEMPT), 1, &bytes).unwrap();
    assert_eq!(
        String::from_utf8(bytes.clone()).unwrap(),
        PINNED_RECORD_JSON
    );
    assert_eq!(reference.sha256, PINNED_RECORD_SHA256);
    let manifest = DuckDbTerminalRecords
        .run_manifest(&reference, &bytes, PIPELINE, RUN)
        .unwrap();
    assert_eq!(
        serde_json::to_string(&manifest).unwrap(),
        PINNED_MANIFEST_JSON
    );
    let status = DuckDbTerminalRecords
        .run_status(&reference, &bytes, PIPELINE, RUN)
        .unwrap();
    assert_eq!(format!("{status:?}"), PINNED_STATUS_DEBUG);
}

#[test]
fn duckdb_validator_matrix_is_pinned() {
    register_destination();
    type EditRecord = fn(&mut DuckDbCommitRecord);
    type EditReference = fn(&mut ObjectRef);
    let cases: &[(&str, EditRecord, EditReference, bool)] = &[
        ("baseline", |_| {}, |_| {}, true),
        ("schema version", |r| r.schema_version += 1, |_| {}, false),
        (
            "pipeline",
            |r| r.pipeline_id = "other".into(),
            |_| {},
            false,
        ),
        ("run", |r| r.run_id = "other".into(), |_| {}, false),
        ("path", |_| {}, |f| f.path = record_path("other"), false),
        ("generation zero", |_| {}, |f| f.generation = 0, false),
        ("record total", |r| r.total_records += 1, |_| {}, false),
        (
            "created after finished",
            |r| r.created_at = "2026-11-01T10:10:00Z".parse().unwrap(),
            |_| {},
            false,
        ),
        (
            "destination type",
            |r| r.manifest_inputs.destination_type = "bigquery".into(),
            |_| {},
            false,
        ),
        (
            "non-empty bucket",
            |r| r.manifest_inputs.destination_bucket = "bucket-1".into(),
            |_| {},
            false,
        ),
        (
            "bad stream key",
            |r| rename_orders(r, "bad\u{7}key"),
            |_| {},
            false,
        ),
        (
            "project not local",
            |r| r.outputs[0].target.project = "other".into(),
            |_| {},
            false,
        ),
        (
            "append deduped on full refresh",
            |r| r.outputs[1].mode = WriteMode::AppendDeduped,
            |_| {},
            false,
        ),
        (
            "cursor state on full refresh stream",
            |r| {
                let state = r.cursor_states["orders"].clone();
                r.cursor_states.insert("customers".to_owned(), state);
            },
            |_| {},
            false,
        ),
        (
            "bad boundary digest",
            |r| {
                r.cursor_boundaries
                    .insert("orders".to_owned(), "not-a-digest".to_owned());
            },
            |_| {},
            false,
        ),
        (
            "bad destination identity",
            |r| r.destination_identity = "not-a-digest".into(),
            |_| {},
            false,
        ),
    ];
    let mut mismatches = Vec::new();
    for (name, edit_record, edit_reference, expect_ok) in cases {
        let mut record = fixed_record();
        edit_record(&mut record);
        let bytes = serde_json::to_vec(&record).unwrap();
        let mut reference = object_ref(&record_path(ATTEMPT), 1, &bytes).unwrap();
        edit_reference(&mut reference);
        let result = validate_commit_record(&record, &reference, PIPELINE, RUN);
        let observed = match result {
            Ok(()) => true,
            Err(CommitError::InvalidManifest) => false,
            Err(other) => {
                mismatches.push(format!("{name}: unexpected error {other:?}"));
                continue;
            }
        };
        if observed != *expect_ok {
            mismatches.push(format!("{name}: expected ok={expect_ok}, got {result:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
