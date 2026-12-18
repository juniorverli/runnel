use super::*;

#[test]
fn the_logical_run_id_is_the_uuid_v5_that_runnel_run_derives() {
    assert_eq!(
        logical_run_id("derived-pokemon", "key-1"),
        "b3b62a2b-e7de-5eb8-a249-e061be87f473"
    );
    assert_eq!(
        logical_run_id("c", "k"),
        "be7e3144-f9a8-501d-b94b-392f45d17582"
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
        "schema_version": 1, "pipeline_id": "c", "run_id": "r", "attempt_id": "a",
        "status": "succeeded", "created_at": "2026-01-01T00:00:00Z",
        "finished_at": "2026-01-01T00:00:00Z", "configuration": {
            "schema_version": 1, "source_sha256": "", "source_semantic_sha256": "",
            "pipeline_sha256": "", "pipeline_semantic_sha256": "", "destination_sha256": "",
            "destination_semantic_sha256": "", "destination_type": "memory-objects",
            "destination_bucket": "b",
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
    assert!(pipeline_digest_matches(a, None));
    assert!(pipeline_digest_matches(a, Some(&a.to_uppercase())));
    assert!(!pipeline_digest_matches(a, Some(&"f".repeat(64))));
    assert!(!pipeline_digest_matches(a, Some("short")));
}

/// The vectors that `docs/operations/orchestrators.md` quotes for a caller that computes the run id
/// of its own key, so it can ask `runnel status` about it.
#[test]
fn the_run_ids_the_orchestrators_page_quotes_are_the_ones_derived() {
    let first = logical_run_id("example-pipeline", "airflow-demo-1");
    assert_eq!(first, "4292e6a0-80d6-58ea-9fab-5429880617b9");
    assert_eq!(
        chained_run_id("example-pipeline", "airflow-demo-1", 1),
        first
    );
    assert_eq!(
        chained_run_id("example-pipeline", "airflow-demo-1", 2),
        "158d271f-35f4-5f1b-a72e-d763707216d8"
    );
    // A retry key `<key>-r1` is a different key, so a different run.
    assert_eq!(
        logical_run_id("example-pipeline", "airflow-demo-1-r1"),
        "96f4ee55-b6ef-59da-b711-bc984d108351"
    );
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let page = std::fs::read_to_string(root.join("docs/operations/orchestrators.md"))
        .expect("the orchestrators page is in the repository");
    for quoted in [
        "runnel:pipeline:{pipeline_id}:invocation:{key}",
        "4292e6a0-80d6-58ea-9fab-5429880617b9",
        "158d271f-35f4-5f1b-a72e-d763707216d8",
        "96f4ee55-b6ef-59da-b711-bc984d108351",
    ] {
        assert!(page.contains(quoted), "the page does not quote {quoted}");
    }
}
