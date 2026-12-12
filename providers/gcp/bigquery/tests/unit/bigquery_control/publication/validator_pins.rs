use super::*;
use runnel_core::commit::{
    ExternalTableRef, MANIFEST_INPUTS_SCHEMA_VERSION, ManifestInputs, WriteMode,
};
use runnel_core::mapping::OutputIdentity;
use std::collections::BTreeMap;

const CONNECTION: &str = "conn-1";
const RUN: &str = "run-1";
const ATTEMPT: &str = "attempt-1";

// Literals captured from the code before the validators moved; the adapters must keep producing them.
const PINNED_RECORD_JSON: &str = r##"{"schema_version":1,"connection_id":"conn-1","run_id":"run-1","attempt_id":"attempt-1","job_id":"job-1","query_sha256":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee","created_at":"2026-11-01T10:00:00Z","finished_at":"2026-11-01T10:05:00Z","manifest_inputs":{"schema_version":1,"source_sha256":"1111111111111111111111111111111111111111111111111111111111111111","source_semantic_sha256":"2222222222222222222222222222222222222222222222222222222222222222","connection_sha256":"3333333333333333333333333333333333333333333333333333333333333333","connection_semantic_sha256":"4444444444444444444444444444444444444444444444444444444444444444","destination_sha256":"5555555555555555555555555555555555555555555555555555555555555555","destination_semantic_sha256":"6666666666666666666666666666666666666666666666666666666666666666","source_type":null,"destination_type":"bigquery","destination_bucket":"","selected_streams":2,"selected_stream_names":["orders","customers"],"runtime_execution_id":"jobs/runnel-1/executions/run-1"},"cursor_boundaries":{"orders":"7777777777777777777777777777777777777777777777777777777777777777"},"resolved_secret_versions":{},"outputs":[{"stream":"orders","identity":{"schema":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","format":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},"target":{"project":"runnel-project1","dataset":"analytics_1","table":"orders"},"mode":"append","source_mode":"incremental","records":3},{"stream":"customers","identity":{"schema":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","format":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"},"target":{"project":"runnel-project1","dataset":"analytics_1","table":"customers"},"mode":"overwrite","source_mode":"full_refresh","records":2}],"total_records":5,"windows_remaining":true,"partition_states_evicted":3}"##;
const PINNED_RECORD_SHA256: &str =
    "8026c9bab591a4e23dec710052c0af7cbfaca83ff9f4b4579121c93d240b5fa8";
const PINNED_MANIFEST_JSON: &str = r##"{"schema_version":1,"connection_id":"conn-1","run_id":"run-1","attempt_id":"attempt-1","status":"succeeded","created_at":"2026-11-01T10:00:00Z","finished_at":"2026-11-01T10:05:00Z","configuration":{"schema_version":1,"source_sha256":"1111111111111111111111111111111111111111111111111111111111111111","source_semantic_sha256":"2222222222222222222222222222222222222222222222222222222222222222","connection_sha256":"3333333333333333333333333333333333333333333333333333333333333333","connection_semantic_sha256":"4444444444444444444444444444444444444444444444444444444444444444","destination_sha256":"5555555555555555555555555555555555555555555555555555555555555555","destination_semantic_sha256":"6666666666666666666666666666666666666666666666666666666666666666","source_type":null,"destination_type":"bigquery","destination_bucket":"","selected_streams":2,"selected_stream_names":["orders","customers"],"runtime_execution_id":"jobs/runnel-1/executions/run-1"},"counts":{"records":5,"output_objects":0,"output_tables":2},"outputs":[],"external_outputs":[{"stream":"orders","identity":{"schema":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","format":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},"target":{"project":"runnel-project1","dataset":"analytics_1","table":"orders"},"mode":"append","source_mode":"incremental","records":3},{"stream":"customers","identity":{"schema":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","format":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"},"target":{"project":"runnel-project1","dataset":"analytics_1","table":"customers"},"mode":"overwrite","source_mode":"full_refresh","records":2}],"cursor_boundaries":{"orders":"7777777777777777777777777777777777777777777777777777777777777777"},"safe_error_code":null,"windows_remaining":true,"partition_states_evicted":3}"##;
const PINNED_STATUS_DEBUG: &str = r##"TerminalRunStatus { status: Succeeded, attempt_id: "attempt-1", created_at: 2026-11-01T10:00:00Z, finished_at: 2026-11-01T10:05:00Z, destination_bucket: "", destination_type: "bigquery", runtime_execution_id: Some("jobs/runnel-1/executions/run-1"), safe_error_code: None, http_error: None, memory_estimate: None }"##;

fn digest(fill: char) -> String {
    fill.to_string().repeat(64)
}

fn record_path(attempt: &str) -> String {
    format!("{BIGQUERY_COMMIT_PREFIX}/{CONNECTION}/{RUN}/{attempt}.json")
}

/// The same shape as the DuckDB pin: `orders` incremental, `customers` full refresh.
fn fixed_record() -> BigQueryCommitRecord {
    let outputs = vec![
        BigQueryCommittedOutput {
            stream: "orders".into(),
            identity: OutputIdentity {
                schema: digest('a'),
                format: digest('b'),
            },
            target: ExternalTableRef {
                project: "runnel-project1".into(),
                dataset: "analytics_1".into(),
                table: "orders".into(),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            records: 3,
            evolution: None,
        },
        BigQueryCommittedOutput {
            stream: "customers".into(),
            identity: OutputIdentity {
                schema: digest('c'),
                format: digest('d'),
            },
            target: ExternalTableRef {
                project: "runnel-project1".into(),
                dataset: "analytics_1".into(),
                table: "customers".into(),
            },
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            records: 2,
            evolution: None,
        },
    ];
    BigQueryCommitRecord {
        source_schema_observations: BTreeMap::new(),
        schema_version: POINTER_SCHEMA_VERSION,
        connection_id: CONNECTION.into(),
        run_id: RUN.into(),
        attempt_id: ATTEMPT.into(),
        job_id: "job-1".into(),
        query_sha256: digest('e'),
        created_at: "2026-11-01T10:00:00Z".parse().unwrap(),
        finished_at: "2026-11-01T10:05:00Z".parse().unwrap(),
        manifest_inputs: ManifestInputs {
            schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256: digest('1'),
            source_semantic_sha256: digest('2'),
            connection_sha256: digest('3'),
            connection_semantic_sha256: digest('4'),
            destination_sha256: digest('5'),
            destination_semantic_sha256: digest('6'),
            source_type: None,
            destination_type: BIGQUERY_DESTINATION_TYPE.into(),
            destination_bucket: String::new(),
            selected_streams: 2,
            selected_stream_names: vec!["orders".into(), "customers".into()],
            runtime_execution_id: Some("jobs/runnel-1/executions/run-1".into()),
        },
        cursor_boundaries: BTreeMap::from([("orders".to_owned(), digest('7'))]),
        resolved_secret_versions: BTreeMap::new(),
        outputs,
        total_records: 5,
        windows_remaining: true,
        partition_states_evicted: 3,
    }
}

fn register_destination() {
    super::super::contract::register().unwrap();
}

/// The reference a pointer would carry for these bytes: generation 1, as written.
fn reference_for(path: &str, bytes: &[u8], records: u64) -> ObjectRef {
    ObjectRef {
        path: path.to_owned(),
        generation: 1,
        sha256: hex::encode(sha2::Sha256::digest(bytes)),
        bytes: bytes.len() as u64,
        records,
    }
}

/// Rename the incremental stream everywhere it is named, so only the key rule can fail.
fn rename_orders(record: &mut BigQueryCommitRecord, to: &str) {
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
}

#[test]
fn bigquery_terminal_projection_is_pinned() {
    register_destination();
    let record = fixed_record();
    let bytes = serde_json::to_vec(&record).unwrap();
    let reference = reference_for(&record_path(ATTEMPT), &bytes, record.total_records);
    assert_eq!(
        String::from_utf8(bytes.clone()).unwrap(),
        PINNED_RECORD_JSON
    );
    assert_eq!(reference.sha256, PINNED_RECORD_SHA256);
    let manifest = BigQueryTerminalRecords
        .run_manifest(&reference, &bytes, CONNECTION, RUN)
        .unwrap();
    assert_eq!(
        serde_json::to_string(&manifest).unwrap(),
        PINNED_MANIFEST_JSON
    );
    let status = BigQueryTerminalRecords
        .run_status(&reference, &bytes, CONNECTION, RUN)
        .unwrap();
    assert_eq!(format!("{status:?}"), PINNED_STATUS_DEBUG);
}

#[test]
fn bigquery_validator_keeps_its_current_looseness() {
    register_destination();
    type EditRecord = fn(&mut BigQueryCommitRecord);
    type EditReference = fn(&mut ObjectRef);
    // The record has no `cursor_states` or `destination_identity` field, so those rules do not apply.
    let cases: &[(&str, EditRecord, EditReference, bool)] = &[
        ("baseline", |_| {}, |_| {}, true),
        ("schema version", |r| r.schema_version += 1, |_| {}, false),
        (
            "connection",
            |r| r.connection_id = "other".into(),
            |_| {},
            false,
        ),
        ("run", |r| r.run_id = "other".into(), |_| {}, false),
        ("path", |_| {}, |f| f.path = record_path("other"), false),
        ("generation zero", |_| {}, |f| f.generation = 0, true),
        ("record total", |r| r.total_records += 1, |_| {}, false),
        (
            "created after finished",
            |r| r.created_at = "2026-11-01T10:10:00Z".parse().unwrap(),
            |_| {},
            false,
        ),
        (
            "destination type",
            |r| r.manifest_inputs.destination_type = "duckdb".into(),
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
            "project outside local",
            |r| r.outputs[0].target.project = "other-project".into(),
            |_| {},
            true,
        ),
        (
            "append deduped on full refresh",
            |r| r.outputs[1].mode = WriteMode::AppendDeduped,
            |_| {},
            true,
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
        ("bad job id", |r| r.job_id = "bad job".into(), |_| {}, false),
        (
            "bad query digest",
            |r| r.query_sha256 = "not-a-digest".into(),
            |_| {},
            false,
        ),
    ];
    let mut mismatches = Vec::new();
    for (name, edit_record, edit_reference, expect_ok) in cases {
        let mut record = fixed_record();
        edit_record(&mut record);
        let bytes = serde_json::to_vec(&record).unwrap();
        let mut reference = reference_for(&record_path(ATTEMPT), &bytes, record.total_records);
        edit_reference(&mut reference);
        let result = validate_bigquery_commit_record(&record, &reference, CONNECTION, RUN);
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
