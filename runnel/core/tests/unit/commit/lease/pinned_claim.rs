use crate::commit::MemoryStore;
use crate::commit::tests::claim_run;

#[test]
fn claim_writes_the_pinned_active_run() {
    let mut store = MemoryStore::default();
    let claimed_at = chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .unwrap()
        .to_utc();
    let policy = crate::commit::object_run_lease_policy(60).unwrap();
    claim_run(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-a",
        claimed_at,
        policy,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let pointer: serde_json::Value =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(
        pointer["active_run"],
        serde_json::json!({
          "attempt_id": "attempt-1",
          "created_at": "2026-01-02T03:04:05Z",
          "cursor_boundaries": {},
          "fence": 1,
          "lease_deadline": "2026-01-02T03:05:07Z",
          "manifest_inputs": {
            "runtime_execution_id": null,
            "connection_semantic_sha256": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
            "connection_sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "destination_bucket": "test-bucket",
            "destination_semantic_sha256": "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            "destination_sha256": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            "destination_type": "gcs",
            "schema_version": 1,
            "selected_stream_names": [
              "items"
            ],
            "selected_streams": 1,
            "source_type": "api",
            "source_semantic_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "source_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          },
          "owner": "worker-a",
          "resolved_secret_versions": {},
          "run_id": "run-1"
        })
    );
}
