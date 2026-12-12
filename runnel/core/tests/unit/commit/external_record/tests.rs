use super::*;

#[test]
fn external_terminal_status_carries_the_success_facts() {
    let inputs = ManifestInputs {
        destination_type: "example".to_owned(),
        ..Default::default()
    };
    let cursor_boundaries = BTreeMap::new();
    let resolved_secret_versions = BTreeMap::new();
    let source_schema_observations = BTreeMap::new();
    let created_at: DateTime<Utc> = "2026-11-01T10:00:00Z".parse().unwrap();
    let facts = ExternalRecordFacts {
        schema_version: POINTER_SCHEMA_VERSION,
        connection_id: "connection-1",
        run_id: "run-1",
        attempt_id: "attempt-1",
        created_at,
        finished_at: created_at,
        manifest_inputs: &inputs,
        cursor_boundaries: &cursor_boundaries,
        resolved_secret_versions: &resolved_secret_versions,
        outputs: &[],
        source_schema_observations: &source_schema_observations,
        total_records: 0,
    };
    let memory = MemoryMetrics {
        limit_bytes: 1024,
        peak_bytes: 512,
        ..Default::default()
    };
    let manifest = external_run_manifest(
        &facts,
        ExternalRunExtras {
            memory_estimate: Some(memory),
            destination_buffer_peak_bytes: None,
            windows_remaining: false,
            partition_states_evicted: 0,
        },
    );
    assert_eq!(manifest.status, TerminalStatus::Succeeded);

    let status = manifest.external_terminal_status("example");
    assert_eq!(status.status, TerminalStatus::Succeeded);
    assert_eq!(status.attempt_id, "attempt-1");
    assert_eq!(status.destination_bucket, "");
    assert_eq!(status.destination_type, "example");
    assert_eq!(status.memory_estimate, Some(memory));
}
