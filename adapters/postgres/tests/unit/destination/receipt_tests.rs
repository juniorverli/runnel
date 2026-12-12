use super::*;

fn record_bytes(total: u64) -> Vec<u8> {
    let now = Utc::now();
    let record = PostgresCommitRecord {
        memory_estimate: None,
        source_schema_observations: BTreeMap::new(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        connection_id: "c1".to_owned(),
        run_id: "r1".to_owned(),
        attempt_id: "a1".to_owned(),
        destination_identity: "0".repeat(64),
        created_at: now,
        finished_at: now,
        manifest_inputs: ManifestInputs::default(),
        cursor_boundaries: BTreeMap::new(),
        resolved_secret_versions: BTreeMap::new(),
        outputs: Vec::new(),
        cursor_states: BTreeMap::new(),
        total_records: total,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    serde_json::to_vec(&record).unwrap()
}

#[test]
fn the_reference_carries_the_digest_size_and_row_count_of_the_bytes() {
    let bytes = record_bytes(42);
    let reference = object_ref("postgres-commits/c1/r1/a1.json", 1, &bytes).unwrap();
    assert_eq!(reference.path, "postgres-commits/c1/r1/a1.json");
    assert_eq!(reference.generation, 1);
    assert_eq!(reference.bytes, bytes.len() as u64);
    assert_eq!(reference.records, 42);
    assert_eq!(reference.sha256, runnel_core::digest::sha256_hex(&bytes));
}

#[test]
fn bytes_that_are_not_a_record_have_no_reference() {
    assert!(object_ref("p", 1, b"{}").is_err());
    assert!(object_ref("p", 1, b"not json").is_err());
}

#[test]
fn a_record_with_no_outputs_is_not_valid() {
    let bytes = record_bytes(0);
    let reference = object_ref("postgres-commits/c1/r1/a1.json", 1, &bytes).unwrap();
    let record: PostgresCommitRecord = serde_json::from_slice(&bytes).unwrap();
    assert!(validate_commit_record(&record, &reference, "c1", "r1").is_err());
}

#[test]
fn a_record_is_not_valid_for_another_connection_or_run() {
    let bytes = record_bytes(0);
    let reference = object_ref("postgres-commits/c1/r1/a1.json", 1, &bytes).unwrap();
    let record: PostgresCommitRecord = serde_json::from_slice(&bytes).unwrap();
    assert!(validate_commit_record(&record, &reference, "other", "r1").is_err());
    assert!(validate_commit_record(&record, &reference, "c1", "other").is_err());
}

#[test]
fn the_record_survives_a_round_trip_unchanged() {
    let bytes = record_bytes(7);
    let record: PostgresCommitRecord = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(serde_json::to_vec(&record).unwrap(), bytes);
}
