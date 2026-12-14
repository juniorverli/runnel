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

fn validators_for(url: &str) -> HttpValidators {
    HttpValidators {
        etag: Some("\"snapshot-17\"".into()),
        last_modified: Some("Sun, 13 Dec 2026 04:00:00 GMT".into()),
        url_sha256: crate::digest::sha256_hex(url),
    }
}

fn incrementing_checkpoint() -> CursorCheckpoint {
    serde_json::from_value(json!({
        "schema_version": CURSOR_STATE_SCHEMA_VERSION,
        "kind": "incrementing",
        "identity": {
            "manifest_version": "test",
            "manifest_sha256": "a".repeat(64),
            "cursor_definition_sha256": "b".repeat(64)
        },
        "sync_mode": "incremental",
        "value": 1_765_000_000
    }))
    .unwrap()
}

/// A checkpoint written before `http_validators` existed has no such key: it reads with no
/// validators, and written again it is the same bytes, so no digest of an old record moves.
#[test]
fn a_checkpoint_written_before_validators_existed_reads_without_them() {
    let old = json!({
        "schema_version": CURSOR_STATE_SCHEMA_VERSION,
        "kind": "datetime",
        "identity": {
            "manifest_version": "test",
            "manifest_sha256": "a".repeat(64),
            "cursor_definition_sha256": "b".repeat(64)
        },
        "sync_mode": "incremental",
        "value": "2026-09-01",
        "boundary_records": {"c".repeat(64): 2}
    });
    let checkpoint: CursorCheckpoint = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(checkpoint.http_validators, None);
    assert!(validate_checkpoint(&checkpoint).is_ok());
    assert_eq!(serde_json::to_value(&checkpoint).unwrap(), old);
}

#[test]
fn validators_round_trip_and_an_absent_validator_stays_absent() {
    let mut checkpoint = incrementing_checkpoint();
    checkpoint.http_validators = Some(validators_for("https://feeds.example/vehicles"));
    assert!(validate_checkpoint(&checkpoint).is_ok());
    let bytes = serde_json::to_vec(&checkpoint).unwrap();
    let restored: CursorCheckpoint = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(restored, checkpoint);

    // A server that sends only a `Last-Modified` leaves the `ETag` out of the record.
    checkpoint.http_validators.as_mut().unwrap().etag = None;
    let written = serde_json::to_value(&checkpoint).unwrap();
    assert!(written["http_validators"].get("etag").is_none());
    assert!(written["http_validators"].get("last_modified").is_some());
    let restored: CursorCheckpoint = serde_json::from_value(written).unwrap();
    assert_eq!(restored, checkpoint);
}

#[test]
fn validators_are_bounded_and_belong_to_a_scalar_incrementing_checkpoint() {
    let good = validators_for("https://feeds.example/vehicles");
    let refused = |mutate: &dyn Fn(&mut CursorCheckpoint)| {
        let mut checkpoint = incrementing_checkpoint();
        checkpoint.http_validators = Some(good.clone());
        mutate(&mut checkpoint);
        assert_eq!(
            validate_checkpoint(&checkpoint),
            Err(CommitError::InvalidPreparedOutput)
        );
    };
    // No validator at all.
    refused(&|c| {
        let v = c.http_validators.as_mut().unwrap();
        v.etag = None;
        v.last_modified = None;
    });
    // Empty, over the bound, or not printable ASCII.
    refused(&|c| c.http_validators.as_mut().unwrap().etag = Some(String::new()));
    refused(&|c| {
        c.http_validators.as_mut().unwrap().etag = Some("x".repeat(MAX_HTTP_VALIDATOR_BYTES + 1));
    });
    refused(&|c| {
        c.http_validators.as_mut().unwrap().last_modified = Some("a\r\nb: c".into());
    });
    // A digest that is not 64 lower-case hex digits.
    refused(&|c| c.http_validators.as_mut().unwrap().url_sha256 = "A".repeat(64));
    refused(&|c| c.http_validators.as_mut().unwrap().url_sha256 = "a".repeat(63));
    // Another kind of cursor, or per-partition states, never carries validators.
    refused(&|c| c.kind = CursorStateKind::Datetime);
    refused(&|c| c.schema_version = PARTITIONED_CURSOR_STATE_SCHEMA_VERSION);
    // The longest accepted values still pass.
    let mut checkpoint = incrementing_checkpoint();
    checkpoint.http_validators = Some(HttpValidators {
        etag: Some("e".repeat(MAX_HTTP_VALIDATOR_BYTES)),
        last_modified: Some("m".repeat(MAX_HTTP_VALIDATOR_BYTES)),
        url_sha256: "0".repeat(64),
    });
    assert!(validate_checkpoint(&checkpoint).is_ok());
}
