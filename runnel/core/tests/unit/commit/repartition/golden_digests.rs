use super::*;

fn golden_identity(tag: char) -> OutputIdentity {
    OutputIdentity {
        schema: tag.to_string().repeat(64),
        format: "e".repeat(64),
    }
}

/// A version 2 plan: no inline source objects, one segment in the snapshot's view. `digest` is
/// the function `repartition_plan_digest` calls after `validate`, which needs a registered
/// destination contract that a unit test does not have.
fn golden_plan() -> RepartitionPlan {
    RepartitionPlan {
        version: 2,
        pipeline_id: "conn".into(),
        stream: "items".into(),
        source_semantic_sha256: "b".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        target_destination_semantic_sha256: "f".repeat(64),
        target_destination_type: "gcs".into(),
        target_bucket: "bucket".into(),
        target_prefix: "prefix".into(),
        expected_mode: crate::commit::WriteMode::Append,
        source_identity: golden_identity('s'),
        target_identity: golden_identity('t'),
        source_objects: Vec::new(),
        snapshot: Some(RepartitionSnapshot {
            view: StreamView {
                identity: golden_identity('s'),
                objects: Vec::new(),
                segments: vec![crate::commit::ViewSegmentRef {
                    path: format!("pipelines/conn/view-segments/{}.json", "c".repeat(64)),
                    generation: 1,
                    sha256: "c".repeat(64),
                    bytes: 120,
                    objects: 1,
                }],
                previous_identities: Vec::new(),
                identity_reset: false,
            },
            objects: 1,
            bytes: 10,
            records: 2,
            max_object_bytes: 10,
        }),
        view_sha256: "1".repeat(64),
        checkpoint_sha256: "2".repeat(64),
        metadata_sha256: "3".repeat(64),
    }
}

#[test]
fn repartition_plan_digest_matches_the_recorded_literal() {
    assert_eq!(
        digest(&golden_plan()).unwrap(),
        "728cfd18c3cdde44b219d05d474baf863ff591e547b5e02376833b5a00db502e"
    );
}
