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

fn datetime_under(digest: &str, value: &str) -> CursorCheckpoint {
    let mut checkpoint: CursorCheckpoint = serde_json::from_value(json!({
        "schema_version": CURSOR_STATE_SCHEMA_VERSION,
        "kind": "datetime",
        "identity": {
            "manifest_version": "test",
            "manifest_sha256": "a".repeat(64),
            "cursor_definition_sha256": digest
        },
        "sync_mode": "incremental",
        "value": value
    }))
    .unwrap();
    checkpoint.previous = None;
    checkpoint
}

/// A record written before the `previous` slot existed reads with an empty slot, and written
/// again it is the same bytes, so no digest of an old record moves.
#[test]
fn a_checkpoint_written_before_the_previous_slot_existed_reads_with_an_empty_one() {
    let checkpoint = datetime_under(&"b".repeat(64), "2026-09-01");
    let bytes = serde_json::to_value(&checkpoint).unwrap();
    assert!(bytes.get("previous").is_none(), "{bytes}");
    let restored: CursorCheckpoint = serde_json::from_value(bytes).unwrap();
    assert_eq!(restored.previous, None);
}

#[test]
fn a_changed_cursor_keeps_the_one_it_replaced_and_an_ordinary_run_keeps_the_slot() {
    let first = datetime_under(&"1".repeat(64), "2026-01-01");
    // No stored cursor: nothing to keep.
    let fresh = carry_previous_cursor(None, first.clone());
    assert_eq!(fresh.previous, None);
    // The same cursor definition: nothing changed, the slot stays as it was.
    let ordinary =
        carry_previous_cursor(Some(&first), datetime_under(&"1".repeat(64), "2026-02-01"));
    assert_eq!(ordinary.previous, None);

    // Another cursor definition: the replaced checkpoint, identity and value, goes in the slot.
    let second = carry_previous_cursor(Some(&first), datetime_under(&"2".repeat(64), "2026-03-01"));
    let kept = second.previous.clone().unwrap();
    assert_eq!(kept.identity, first.identity);
    assert_eq!(kept.value, json!("2026-01-01"));
    assert_eq!(kept.kind, CursorStateKind::Datetime);
    assert!(validate_checkpoint(&second).is_ok());

    // A run under the new definition keeps the slot unchanged.
    let third = carry_previous_cursor(Some(&second), datetime_under(&"2".repeat(64), "2026-04-01"));
    assert_eq!(third.previous, second.previous);

    // The next change replaces the slot.
    let fourth = carry_previous_cursor(Some(&third), datetime_under(&"3".repeat(64), "2026-05-01"));
    let kept = fourth.previous.unwrap();
    assert_eq!(kept.identity, third.identity);
    assert_eq!(kept.value, json!("2026-04-01"));
}

#[test]
fn a_definition_the_new_one_accepts_is_not_a_change_and_a_kind_change_is() {
    let first = datetime_under(&"1".repeat(64), "2026-01-01");
    let mut accepting = datetime_under(&"2".repeat(64), "2026-02-01");
    accepting.identity.accepts = Some("1".repeat(64));
    assert_eq!(
        carry_previous_cursor(Some(&first), accepting).previous,
        None
    );

    let mut other_kind = datetime_under(&"1".repeat(64), "2026-02-01");
    other_kind.kind = CursorStateKind::SyncToken;
    other_kind.value = json!({"state_type": "sync_token", "token": "t"});
    let kept = carry_previous_cursor(Some(&first), other_kind)
        .previous
        .unwrap();
    assert_eq!(kept.kind, CursorStateKind::Datetime);
}

#[test]
fn a_value_too_large_to_keep_leaves_only_the_identity_in_the_slot() {
    let mut first = datetime_under(&"1".repeat(64), "2026-01-01");
    first.value = json!("x".repeat(MAX_CURSOR_STATE_BYTES - 100));
    let second = carry_previous_cursor(Some(&first), datetime_under(&"2".repeat(64), "2026-03-01"));
    let kept = second.previous.clone().unwrap();
    assert_eq!(kept.value, Value::Null);
    assert_eq!(kept.identity, first.identity);
    assert!(validate_checkpoint(&second).is_ok());
}
