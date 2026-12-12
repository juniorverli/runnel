use super::*;
use serde_json::json;

#[test]
fn sync_state_validates_opaque_strings_empty_markers_and_size() {
    for value in [
        json!({"state_type":"sync_token"}),
        json!({"state_type":"sync_token","token":"0"}),
        json!({"state_type":"sync_token","token":"opaque/%?+","committed_at":"2026-11-01T01:02:03.456Z"}),
    ] {
        assert!(sync_token_state_is_valid(&value));
    }
    for value in [
        Value::Null,
        json!({}),
        json!({"state_type":"datetime","token":"x"}),
        json!({"state_type":"sync_token","token":0}),
        json!({"state_type":"sync_token","token":""}),
        json!({"state_type":"sync_token","token":false}),
        json!({"state_type":"sync_token","states":[]}),
        json!({"state_type":"sync_token","committed_at":"2026-11-01T00:00:00Z"}),
        json!({"state_type":"sync_token","token":"x","committed_at":"invalid"}),
        json!({"state_type":"sync_token","token":"x".repeat(MAX_SYNC_TOKEN_BYTES + 1)}),
    ] {
        assert!(!sync_token_state_is_valid(&value));
    }
}

#[test]
fn checkpoint_boundary_counts_are_bounded_and_preserve_legacy_encoding() {
    let legacy = json!({
        "schema_version": CURSOR_STATE_SCHEMA_VERSION,
        "kind": "datetime",
        "identity": {
            "manifest_version": "test",
            "manifest_sha256": "a".repeat(64),
            "cursor_definition_sha256": "b".repeat(64)
        },
        "sync_mode": "incremental",
        "value": "2026-09-01"
    });
    let mut checkpoint: CursorCheckpoint = serde_json::from_value(legacy.clone()).unwrap();
    assert!(checkpoint.boundary_records.is_empty());
    assert_eq!(serde_json::to_value(&checkpoint).unwrap(), legacy);
    assert!(validate_checkpoint(&checkpoint).is_ok());

    checkpoint.boundary_records.insert("c".repeat(64), 2);
    assert!(validate_checkpoint(&checkpoint).is_ok());
    let bytes = serde_json::to_vec(&checkpoint).unwrap();
    let restored: CursorCheckpoint = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(restored, checkpoint);

    checkpoint.kind = CursorStateKind::Incrementing;
    assert_eq!(
        validate_checkpoint(&checkpoint),
        Err(CommitError::InvalidPreparedOutput)
    );
    checkpoint.kind = CursorStateKind::Datetime;
    checkpoint.boundary_records.insert("d".repeat(64), 0);
    assert_eq!(
        validate_checkpoint(&checkpoint),
        Err(CommitError::InvalidPreparedOutput)
    );
    checkpoint.boundary_records = (0..=MAX_BOUNDARY_RECORD_DIGESTS)
        .map(|index| (format!("{index:064x}"), 1))
        .collect();
    assert_eq!(
        validate_checkpoint(&checkpoint),
        Err(CommitError::InvalidPreparedOutput)
    );
}
