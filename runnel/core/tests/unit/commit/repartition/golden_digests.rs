use super::*;

fn golden_identity(tag: char) -> OutputIdentity {
    OutputIdentity {
        schema: tag.to_string().repeat(64),
        format: "e".repeat(64),
    }
}

/// A version 1 plan, so it needs no snapshot. `digest` is the function
/// `repartition_plan_digest` calls after `validate`, which needs a registered
/// destination contract that a unit test does not have.
fn golden_plan() -> RepartitionPlan {
    RepartitionPlan {
        version: 1,
        connection_id: "conn".into(),
        stream: "items".into(),
        source_semantic_sha256: "b".repeat(64),
        connection_semantic_sha256: "d".repeat(64),
        target_destination_semantic_sha256: "f".repeat(64),
        target_destination_type: "gcs".into(),
        target_bucket: "bucket".into(),
        target_prefix: "prefix".into(),
        expected_mode: crate::commit::WriteMode::Append,
        source_identity: golden_identity('s'),
        target_identity: golden_identity('t'),
        source_objects: vec![ObjectRef {
            path: "staging/conn/base/attempt/stream=items/part-00000.avro".into(),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 10,
            records: 2,
        }],
        snapshot: None,
        view_sha256: "1".repeat(64),
        checkpoint_sha256: "2".repeat(64),
        metadata_sha256: "3".repeat(64),
    }
}

#[test]
fn repartition_plan_digest_matches_the_recorded_literal() {
    assert_eq!(
        digest(&golden_plan()).unwrap(),
        "fa58a300bdf7239ba06f008e5b86d7155a39c2877c0ac249ad7a9130de1a6e68"
    );
}
