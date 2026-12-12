use super::*;

#[test]
fn the_logical_run_id_is_the_uuid_v5_that_runnel_run_derives() {
    assert_eq!(
        logical_run_id("derived-pokemon", "key-1"),
        "7a83e649-48c6-5559-a019-2cc5173a672b"
    );
    assert_eq!(
        logical_run_id("c", "k"),
        "385701ea-6d15-5493-8422-d347e79bfec4"
    );
    assert_ne!(logical_run_id("c", "k"), logical_run_id("c", "k2"));
    assert_ne!(logical_run_id("c", "k"), logical_run_id("c2", "k"));
}

#[test]
fn a_chain_keeps_the_first_run_id_and_derives_the_next_ones_from_the_key() {
    assert_eq!(chained_run_id("c", "k", 1), logical_run_id("c", "k"));
    assert_eq!(chained_run_id("c", "k", 2), logical_run_id("c", "k:2"));
    assert_ne!(chained_run_id("c", "k", 1), chained_run_id("c", "k", 2));
}

#[test]
fn a_chain_runs_again_only_after_a_success_that_left_windows_and_while_runs_are_left() {
    let mut manifest: RunManifest = serde_json::from_value(serde_json::json!({
        "schema_version": 1, "connection_id": "c", "run_id": "r", "attempt_id": "a",
        "status": "succeeded", "created_at": "2026-01-01T00:00:00Z",
        "finished_at": "2026-01-01T00:00:00Z", "configuration": {
            "schema_version": 1, "source_sha256": "", "source_semantic_sha256": "",
            "connection_sha256": "", "connection_semantic_sha256": "", "destination_sha256": "",
            "destination_semantic_sha256": "", "destination_bucket": "b",
            "selected_streams": 1, "selected_stream_names": ["s"]},
        "counts": {"records": 0, "output_objects": 0}, "outputs": [],
        "cursor_boundaries": {}, "safe_error_code": null
    }))
    .unwrap();
    assert!(!runs_again(&manifest, 1, 5, false), "no windows remain");
    manifest.windows_remaining = true;
    assert!(runs_again(&manifest, 1, 5, false));
    assert!(!runs_again(&manifest, 5, 5, false));
    assert!(!runs_again(&manifest, 1, 5, true));
    manifest.status = TerminalStatus::Failed;
    assert!(!runs_again(&manifest, 1, 5, false));
}

#[test]
fn an_idempotency_key_is_one_to_128_safe_characters() {
    assert!(valid_idempotency_key("run-2026.11:19_a"));
    assert!(valid_idempotency_key(&"a".repeat(128)));
    assert!(!valid_idempotency_key(""));
    assert!(!valid_idempotency_key("has a space"));
    assert!(!valid_idempotency_key(&"a".repeat(129)));
}

#[test]
fn a_pin_matches_only_its_own_digest_or_when_unset() {
    let a = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    assert!(connection_digest_matches(a, None));
    assert!(connection_digest_matches(a, Some(&a.to_uppercase())));
    assert!(!connection_digest_matches(a, Some(&"f".repeat(64))));
    assert!(!connection_digest_matches(a, Some("short")));
}
